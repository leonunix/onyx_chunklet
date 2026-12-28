//! What a new LD is made of reads as zeros.
//!
//! A small write to a RAID5 or RAID6 set changes the parity by what changes in the data, so
//! the parity has to fit before the first of them. Zeros fit. What an earlier user of the disk
//! or a dropped LD left behind does not: the write goes well, and only once a disk is lost
//! does it turn out that its data cannot be computed any more. Copies of a mirror that nobody
//! has written yet would differ too, and look damaged to a scrub.
//!
//! So [`Pool::create_ld`] and [`Pool::extend_ld`] plan, have what they would take made zero,
//! and plan again, until all of it is. User IO that needs `manifest_lock` does not wait for
//! that long.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::MutexGuard;

use crate::error::ChunkletResult;
use crate::pd::PhysicalDisk;
use crate::pool::{PdHealth, Pool};
use crate::types::{LdMember, PdId};

/// How long the disks are at it before others get `manifest_lock`.
const ROUND: Duration = Duration::from_millis(50);

/// Chunklets by PD.
pub(super) type ToZero = BTreeMap<PdId, Vec<u32>>;

impl Pool {
    /// Those of `members`, which are not in use yet, that may not read as zeros.
    pub(super) fn not_zero(&self, members: &[LdMember]) -> ToZero {
        let state = self.state.read();
        let mut todo = ToZero::new();
        for m in members {
            if state.pds[&m.pd].not_zero(m.chunklet_index) > 0 {
                todo.entry(m.pd).or_default().push(m.chunklet_index);
            }
        }
        todo
    }

    /// Make them zeros, unless somebody took them meanwhile. All disks at the same time. One that
    /// is not to be used any more is left out: the caller plans again after this.
    pub(super) fn zero(&self, todo: ToZero) -> ChunkletResult<()> {
        let pds = self.state.read().pds.clone();
        self.zero_on(pds, todo)
    }

    fn zero_on(&self, pds: BTreeMap<PdId, Arc<PhysicalDisk>>, mut todo: ToZero) -> ChunkletResult<()> {
        for pd in todo.keys().filter_map(|pd_id| pds.get(pd_id)) {
            if pd.is_untried() {
                self.try_discard_on(pd);
            }
        }
        // A disk that is in use has to get to its other work too.
        let pause = if self.state.read().ld_list.lds.is_empty() { Duration::ZERO } else { ROUND };
        while !todo.is_empty() {
            let commit = self.manifest_lock.lock();
            // One that failed meanwhile and is back is another one: it can have data where this one
            // had none. Those that are left are the ones that a plan can have.
            {
                let now = self.state.read();
                todo.retain(|pd_id, _| {
                    let is_same = |pd: &Arc<PhysicalDisk>| Arc::ptr_eq(pd, &pds[pd_id]);
                    now.pds.get(pd_id).is_some_and(is_same)
                        && now.pd_health.get(pd_id) != Some(&PdHealth::Failed)
                });
            }
            std::thread::scope(|scope| {
                let disk = |(pd_id, chunklets)| {
                    let pd = &pds[pd_id];
                    scope.spawn(move || self.zero_some(pd, chunklets))
                };
                let disks: Vec<_> = todo.iter_mut().map(disk).collect();
                disks.into_iter().try_for_each(|disk| disk.join().expect("zeroing does not panic"))
            })?;
            MutexGuard::unlock_fair(commit);
            todo.retain(|_, chunklets| !chunklets.is_empty());
            std::thread::sleep(pause);
        }
        Ok(())
    }

    /// Work on `chunklets` for one [`ROUND`], and leave in there what is still to be done.
    fn zero_some(&self, pd: &Arc<PhysicalDisk>, chunklets: &mut Vec<u32>) -> ChunkletResult<()> {
        let begun = Instant::now();
        let mut unused: BTreeSet<u32> = pd.unused_chunklets().into_iter().collect();
        for m in self.state.read().ld_list.lds.iter().flat_map(|ld| &ld.members) {
            if m.pd == pd.pd_id() {
                unused.remove(&m.chunklet_index);
            }
        }
        chunklets.retain(|idx| unused.contains(idx));
        while let Some(idx) = chunklets.last() {
            if pd.zero_next(*idx)? == 0 {
                chunklets.pop();
            }
            if begun.elapsed() >= ROUND {
                break;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::RawDevice;
    use crate::pool::{LdSpec, PoolConfig};
    use tempfile::TempDir;

    #[test]
    fn disks_that_were_replaced_or_failed_meanwhile_are_left_alone() {
        let dir = TempDir::new().unwrap();
        let raw = |i| RawDevice::open_or_create(&dir.path().join(format!("pd{i}")), 4 << 30);
        let config = PoolConfig { spare_pct: 0, ..Default::default() };
        let pool = Pool::create((0..4).map(|i| raw(i).unwrap()).collect(), config).unwrap();
        let before = pool.state.read().pds.clone();
        let all: Vec<PdId> = before.keys().copied().collect();
        let (replaced, failed) = (all[0], all[1]);
        let at = (0..4).find(|i| before[&replaced].path().ends_with(format!("pd{i}"))).unwrap();
        pool.mark_pd_failed(replaced).unwrap();
        pool.reintegrate_wipe(raw(at).unwrap()).unwrap();
        // It is in use again, and by now something is on it.
        let id = pool.create_ld(LdSpec::mirror(4, 1, 1, 0)).unwrap();
        pool.open_ld(id).unwrap().write_at(0, &[7; 4096]).unwrap();
        pool.mark_pd_failed(failed).unwrap();

        let unused = |pd: &Arc<PhysicalDisk>| pd.unused_chunklets();
        let members = pool.find_ld(id).unwrap().members;
        let member_on = |pd_id| members.iter().find(|m| m.pd == pd_id).unwrap().chunklet_index;
        // For the old handle the chunklet with the data is not in use.
        assert!(members.iter().any(|m| unused(&before[&replaced]).contains(&m.chunklet_index)));
        let is_zero = |pd_id: PdId| {
            let own = unused(&before[&pd_id]);
            own.iter().filter(|idx| before[&pd_id].not_zero(**idx) == 0).count() == own.len()
        };
        let todo = before.iter().map(|(pd_id, pd)| (*pd_id, unused(pd))).collect();
        pool.zero_on(before.clone(), todo).unwrap();
        assert_eq!(all.iter().map(|id| is_zero(*id)).collect::<Vec<_>>(), [false, false, true, true]);
        for m in &members {
            let mut got = [0; 4096];
            let pd = pool.pd(m.pd).unwrap();
            pd.read_chunklet_user(member_on(m.pd), 0, &mut got).unwrap();
            assert_eq!(got, [7; 4096]);
        }
    }
}
