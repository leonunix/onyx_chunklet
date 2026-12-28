//! Discarding what is not in use, see [`crate::pd::PhysicalDisk::to_discard`].
//!
//! A chunklet is freed only after the lists that do not name it any more are on disk, and
//! under the `io_lock` of the LD that it was in. So no reader is left that could find zeros
//! in it, and no crash brings back a member that was discarded.

use std::sync::Arc;
use std::time::Duration;

use crate::pd::PhysicalDisk;
use crate::pool::{PdHealth, Pool};
use crate::types::{ChunkletState, PdId};

/// How long a disk has for other things after each piece of 64 MiB.
const PAUSE: Duration = Duration::from_millis(100);

impl Pool {
    /// Discard the chunklets that are not in use and that their disk was not told of since
    /// they were, and return how many bytes those are. Slow, so that user IO does not notice:
    /// a disk gets through 0.6 GiB per second. Nobody waits for one without data, so that is
    /// done first and as fast as it can. Ends early once `go_on` says no, and goes on from
    /// there the next time. Does nothing on a disk that is failed or was away: what is on it
    /// may still be looked at.
    pub fn discard_unused(&self, go_on: impl Fn() -> bool) -> u64 {
        self.discard_at_pace(PAUSE, go_on)
    }

    fn discard_at_pace(&self, pause: Duration, go_on: impl Fn() -> bool) -> u64 {
        let pds: Vec<Arc<PhysicalDisk>> = self.state.read().pds.values().cloned().collect();
        for pd in pds.iter().filter(|pd| pd.is_untried()) {
            self.try_discard_on(pd);
        }
        let usable = pds.iter().filter(|pd| self.may_discard_on(pd));
        let has_data = |pd: &&Arc<PhysicalDisk>| pd.snapshot().1.count(ChunkletState::Used) > 0;
        let (in_use, empty): (Vec<_>, Vec<_>) = usable.partition(has_data);
        self.discard_on(&empty, Duration::ZERO, &go_on) + self.discard_on(&in_use, pause, &go_on)
    }

    fn discard_on(
        &self,
        pds: &[&Arc<PhysicalDisk>],
        pause: Duration,
        go_on: &impl Fn() -> bool,
    ) -> u64 {
        let mut todo: Vec<_> = pds.iter().map(|pd| (pd, pd.to_discard())).collect();
        let mut discarded = 0;
        loop {
            todo.retain(|(_, chunklets)| !chunklets.is_empty());
            let pause = pause / todo.len().max(1) as u32;
            for (pd, chunklets) in &mut todo {
                if !go_on() {
                    return discarded;
                }
                std::thread::sleep(pause);
                let Some(&idx) = chunklets.last() else { continue };
                let _commit = self.manifest_lock.lock();
                if !self.may_discard_on(pd) {
                    chunklets.clear();
                    continue;
                }
                let done = match self.is_member(pd.pd_id(), idx) {
                    true => Ok((0, 0)),
                    false => pd.discard_next(idx),
                };
                match done {
                    Ok((bytes, left)) => {
                        discarded += bytes;
                        if left == 0 {
                            chunklets.pop();
                        }
                    }
                    Err(e) => {
                        chunklets.clear();
                        tracing::warn!(
                            "PD {} is not told any more what is unused, which makes it slower: {}",
                            pd.pd_id(),
                            e
                        );
                    }
                }
            }
            if todo.is_empty() {
                return discarded;
            }
        }
    }

    /// See [`PhysicalDisk::try_discard`].
    pub(super) fn try_discard_on(&self, pd: &PhysicalDisk) {
        let _commit = self.manifest_lock.lock();
        if !self.may_discard_on(pd) {
            return;
        }
        let is_member = |idx: &u32| self.is_member(pd.pd_id(), *idx);
        let unused = pd.unused_chunklets().into_iter().find(|idx| !is_member(idx));
        if let Some(idx) = unused {
            if let Err(e) = pd.try_discard(idx) {
                tracing::warn!("PD {} takes no discard: {}", pd.pd_id(), e);
            }
        }
    }

    fn may_discard_on(&self, pd: &PhysicalDisk) -> bool {
        self.pd_health(pd.pd_id()) == Some(PdHealth::Healthy)
            && !pd.is_out_of_date()
            && !pd.is_behind()
    }

    /// Whether an LD has data in it, whatever the bitmap of the PD says.
    fn is_member(&self, pd_id: PdId, chunklet_index: u32) -> bool {
        let state = self.state.read();
        let mut members = state.ld_list.lds.iter().flat_map(|ld| &ld.members);
        members.any(|m| m.pd == pd_id && m.chunklet_index == chunklet_index)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::os::unix::fs::MetadataExt;

    use super::*;
    use crate::io::RawDevice;
    use crate::pool::{LdSpec, PoolConfig, RebalanceOptions};
    use crate::pd::DISCARD_BYTES;
    use crate::types::{LdMember, CHUNKLET_HEADER_BYTES, CHUNKLET_SIZE};
    use tempfile::TempDir;

    const DATA: usize = 1 << 20;

    fn device(dir: &TempDir, name: &str) -> RawDevice {
        RawDevice::open_or_create(&dir.path().join(name), 6 << 30).unwrap()
    }

    fn devices(dir: &TempDir) -> Vec<RawDevice> {
        (0..3).map(|i| device(dir, &format!("pd{i}"))).collect()
    }

    fn make_pool(dir: &TempDir) -> Arc<Pool> {
        Pool::create(devices(dir), PoolConfig::default()).unwrap()
    }

    fn discard(pool: &Pool) -> u64 {
        pool.discard_at_pace(Duration::ZERO, || true)
    }

    /// What the sparse files take.
    fn stored(dir: &TempDir) -> u64 {
        let files = std::fs::read_dir(dir.path()).unwrap();
        files.map(|f| f.unwrap().metadata().unwrap().blocks() * 512).sum()
    }

    /// A mirror of two sets, with data at the start of each and in the middle.
    fn make_ld(pool: &Pool) -> Vec<LdMember> {
        let ld = pool.create_ld(LdSpec::mirror(2, 1, 2, 0)).unwrap();
        let handle = pool.open_ld(ld).unwrap();
        let set_bytes = CHUNKLET_SIZE - CHUNKLET_HEADER_BYTES;
        for at in [0, CHUNKLET_SIZE / 2] {
            handle.write_at(at, &vec![7; DATA]).unwrap();
            handle.write_at(set_bytes + at, &vec![7; DATA]).unwrap();
        }
        pool.find_ld(ld).unwrap().members
    }

    fn assert_all_discarded(pool: &Pool) {
        for pd in &pool.metrics().unwrap().pds {
            assert_eq!(pd.discarded_chunklets, pd.free_chunklets + pd.spare_chunklets);
            assert_eq!(pd.discard_error, None);
        }
    }

    #[test]
    fn what_is_freed_is_discarded_once() {
        let dir = TempDir::new().unwrap();
        let pool = make_pool(&dir);
        // The files are new, so their holes say that nothing is to be done.
        assert_eq!(discard(&pool), 0);
        assert_all_discarded(&pool);
        let before = stored(&dir);
        make_ld(&pool);
        assert!(stored(&dir) >= before + 8 * DATA as u64);
        assert_eq!(discard(&pool), 0);
        assert_all_discarded(&pool);
        pool.drop_ld(pool.list_lds()[0].id).unwrap();
        assert_eq!(discard(&pool), 4 * CHUNKLET_SIZE);
        assert!(stored(&dir) < before + DATA as u64);
        assert_eq!(discard(&pool), 0);
        // Taken and freed again, with nobody looking in between.
        let again = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
        pool.drop_ld(again).unwrap();
        assert_eq!(discard(&pool), 2 * CHUNKLET_SIZE);
        assert_all_discarded(&pool);
    }

    #[test]
    fn a_disk_without_data_is_not_slowed_down() {
        let dir = TempDir::new().unwrap();
        let pool = make_pool(&dir);
        let member = make_ld(&pool)[0];
        pool.admit(device(&dir, "new"), PoolConfig { spare_pct: 0, ..Default::default() }).unwrap();
        pool.drain_pd(member.pd).unwrap();
        let ends = std::time::Instant::now() + Duration::from_secs(20);
        // All that the others have to do waits for longer than that.
        let discarded = pool.discard_at_pace(Duration::from_secs(60), || {
            let metrics = pool.metrics().unwrap();
            let pd = metrics.pds.iter().find(|pd| pd.pd_id == member.pd).unwrap();
            pd.discarded_chunklets < pd.total_chunklets && std::time::Instant::now() < ends
        });
        assert!(discarded >= CHUNKLET_SIZE && std::time::Instant::now() < ends);
    }

    #[test]
    fn it_goes_on_where_it_ended() {
        let dir = TempDir::new().unwrap();
        let pool = make_pool(&dir);
        let before = stored(&dir);
        make_ld(&pool);
        pool.drop_ld(pool.list_lds()[0].id).unwrap();
        let some = |pool: &Pool, pieces: u32| {
            let left = Cell::new(pieces);
            pool.discard_at_pace(Duration::ZERO, || left.replace(left.get().max(1) - 1) > 0)
        };
        let first = some(&pool, 20);
        assert!(first > 0 && first <= 20 * DISCARD_BYTES);
        let left = 4 * CHUNKLET_SIZE - first;
        // Not so after a restart: what was begun shows its header, and begins again.
        let begun = 4 * CHUNKLET_SIZE;
        drop(pool);
        let pool = Pool::open(devices(&dir)).unwrap();
        let second = some(&pool, 30);
        assert!(second > 0 && second < begun);
        let third = discard(&pool);
        assert!(second + third > left && second + third <= begun);
        assert!(stored(&dir) < before + DATA as u64);
        drop(pool);
        // The next one finds nothing to do.
        let pool = Pool::open(devices(&dir)).unwrap();
        assert_eq!(discard(&pool), 0);
        assert_all_discarded(&pool);
    }

    /// Not even if the bitmap says that it is free, as after a commit that a disk missed.
    #[test]
    fn what_is_in_use_stays() {
        let dir = TempDir::new().unwrap();
        let pool = make_pool(&dir);
        let member = make_ld(&pool)[0];
        let pd = pool.pd(member.pd).unwrap();
        let mark = |state| {
            pd.commit_manifest(|_, bitmap| bitmap.set(member.chunklet_index, state)).unwrap()
        };
        mark(ChunkletState::Free);
        discard(&pool);
        mark(ChunkletState::Used);
        // Next to moves, which claim chunklets and free them.
        pool.admit(device(&dir, "new"), PoolConfig::default()).unwrap();
        std::thread::scope(|s| {
            let moves = s.spawn(|| pool.rebalance(RebalanceOptions::default()).unwrap());
            while !moves.is_finished() {
                discard(&pool);
            }
            assert!(moves.join().unwrap().moves_committed > 0);
        });
        assert!(discard(&pool) <= 2 * CHUNKLET_SIZE);
        assert_all_discarded(&pool);
        for member in &pool.list_lds()[0].members {
            for at in [0, CHUNKLET_SIZE / 2] {
                let mut got = vec![0; DATA];
                let pd = pool.pd(member.pd).unwrap();
                pd.read_chunklet_user(member.chunklet_index, at, &mut got).unwrap();
                assert!(got == [7; DATA], "{member:?} has lost its data");
            }
        }
    }

    #[test]
    fn a_failed_disk_is_left_alone() {
        let dir = TempDir::new().unwrap();
        let pool = make_pool(&dir);
        let members = make_ld(&pool);
        pool.drop_ld(pool.list_lds()[0].id).unwrap();
        let failed = members[0].pd;
        pool.mark_pd_failed(failed).unwrap();
        let on_others = members.iter().filter(|m| m.pd != failed).count();
        assert_eq!(discard(&pool), on_others as u64 * CHUNKLET_SIZE);
        let metrics = pool.metrics().unwrap();
        let on_it = metrics.pds.iter().find(|pd| pd.pd_id == failed).unwrap();
        assert_eq!(on_it.discarded_chunklets, 0);
    }
}
