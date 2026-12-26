//! Inline-degrade accounting for RAID writes.
//!
//! When a member PD returns a runtime IO error mid-write, the surviving members
//! of a redundant LD have ALREADY written durably — every `IoBackend` submits
//! and waits on every leg before returning (see
//! [`crate::io::backend::submit_writes_detailed`]). This module decides whether
//! the write can count as done without the members that failed it. If so it is a
//! *degraded success* (survivors hold the data; the missing copies are restored by
//! rebuild) and the failed members are out of date from then on, and reported as
//! [`SuspectMember`]s for fast isolation; if not, the error is surfaced.
//!
//! # What is left out
//!
//! An acknowledged write is on all members of its set that are not out of date. So
//! nothing is lost as long as no set of the pool has more members out of date than
//! its level tolerates. A disk that failed one write will probably fail others, so
//! the whole PD is left out if every set can do without it. If not, it holds the
//! last good copy of other data: then only the member that missed the write is. That
//! is on disk as a `Bad` chunklet, see `Pool::record_missed_members`.
//!
//! # Concurrency
//! [`FaultReporter::absorb`] runs under the stripe locks of the write. It does no
//! IO. After a failure it takes the lock of `unrecorded`, shared by all LDs of the
//! pool, so that writers decide one after the other. Under that one it reads the
//! pool's state: nobody may take it with the state locked.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use crossbeam_channel::Sender;
use parking_lot::Mutex;

use crate::error::{ChunkletError, ChunkletResult};
use crate::io::backend::StripWrite;
use crate::ld::intent::{WriteIntent, WriteIntents};
use crate::ld::LdDescriptor;
use crate::pd::PhysicalDisk;
use crate::pool::Pool;
use crate::types::{LdId, LdMember, PdId};

/// A member that failed a runtime write and should be isolated (`mark_pd_failed`)
/// so subsequent IO reopens degraded and a rebuild-to-spare restores redundancy.
/// Public because it crosses the crate boundary via [`crate::Pool::suspect_events`]
/// (onyx's isolation reactor consumes it).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SuspectMember {
    pub pd_id: PdId,
    pub chunklet_index: u32,
}

/// A set that is empty as long as no disk fails. Finding that out takes no lock.
pub(crate) struct RareSet<T> {
    any: AtomicBool,
    entries: Mutex<BTreeSet<T>>,
}

impl<T> Default for RareSet<T> {
    fn default() -> Self {
        Self {
            any: AtomicBool::new(false),
            entries: Mutex::default(),
        }
    }
}

impl<T: Ord + Copy> RareSet<T> {
    pub fn is_empty(&self) -> bool {
        !self.any.load(Ordering::Acquire)
    }

    pub fn all(&self) -> BTreeSet<T> {
        self.entries.lock().clone()
    }

    pub fn has_any(&self, of: &[T]) -> bool {
        if self.is_empty() {
            return false;
        }
        let entries = self.entries.lock();
        of.iter().any(|entry| entries.contains(entry))
    }

    pub fn update<R>(&self, change: impl FnOnce(&mut BTreeSet<T>) -> R) -> R {
        let mut entries = self.entries.lock();
        let out = change(&mut entries);
        self.any.store(!entries.is_empty(), Ordering::Release);
        out
    }
}

/// How an LD tells its pool that a member failed an IO which redundancy covered.
/// The default one, of an LD handle without a pool, tells nobody.
#[derive(Clone, Default)]
pub(crate) struct FaultReporter {
    suspect_tx: Option<Sender<SuspectMember>>,
    /// What missed a write, or will miss the next one, while the disks may not say so
    /// yet. See `Pool::record_missed_writes`. Entries go only under `manifest_lock`.
    pub unrecorded: Arc<RareSet<PdId>>,
    /// Members of this LD, by PD and chunklet. See `Pool::record_missed_members`.
    pub unrecorded_members: Arc<RareSet<(PdId, u32)>>,
    /// Stripes whose parity is not reliable, see [`Self::note_parity`].
    pub torn: Arc<RareSet<u64>>,
    /// Stripes that are fine as long as a lost member stays away. As long as it is not on disk
    /// that it missed something, it can come back with what it had. Then they have to be looked
    /// at again. See `Pool::settle_rechecks`.
    pub recheck: Arc<RareSet<u64>>,
    pub intents: Arc<WriteIntents>,
    pool: Arc<OnceLock<Weak<Pool>>>,
}

impl FaultReporter {
    pub fn new(suspect_tx: Sender<SuspectMember>) -> Self {
        Self {
            suspect_tx: Some(suspect_tx),
            ..Self::default()
        }
    }

    pub fn for_new_ld(&self) -> Self {
        Self {
            unrecorded_members: Arc::default(),
            torn: Arc::default(),
            recheck: Arc::default(),
            ..self.clone()
        }
    }

    /// Until then no other set of the pool is asked before a PD is left out.
    pub fn attach(&self, pool: Weak<Pool>) {
        self.intents.attach(pool.clone());
        let _ = self.pool.set(pool);
    }

    fn can_lose(&self, pd_id: PdId, gone: &BTreeSet<PdId>) -> bool {
        let pool = self.pool.get().and_then(Weak::upgrade);
        pool.is_none_or(|pool| pool.can_lose(pd_id, gone))
    }

    /// Have the writers count a PD as gone, if every set can do without it. Returns
    /// whether it is.
    pub fn give_up(&self, pd_id: PdId) -> bool {
        self.unrecorded.update(|gone| {
            let spare = self.can_lose(pd_id, gone);
            if spare {
                gone.insert(pd_id);
            }
            spare
        })
    }

    /// Undo [`Self::give_up`], unless a write left the PD out since.
    pub fn take_back(&self, pd: &PhysicalDisk) {
        self.unrecorded.update(|gone| {
            if !pd.is_out_of_date() {
                gone.remove(&pd.pd_id());
            }
        });
    }

    /// Best effort: nobody may be listening, and the IO itself is complete.
    pub fn report(&self, suspects: Vec<SuspectMember>) {
        if let Some(tx) = &self.suspect_tx {
            for s in suspects {
                let _ = tx.try_send(s);
            }
        }
    }

    /// [`WriteIntents::begin`], for a write that ends with [`Self::note_parity`].
    pub fn begin_write(
        &self,
        desc: &LdDescriptor,
        members: &[Option<Arc<PhysicalDisk>>],
        stripes: &[u64],
    ) -> ChunkletResult<WriteIntent<'_>> {
        let n = desc.set_size as usize;
        let first = stripes.first().map_or(0, |stripe| (stripe >> 32) as usize);
        let set = members.iter().skip(first * n).take(n).flatten();
        let pds = set.filter(|pd| !pd.is_out_of_date()).cloned().collect();
        self.intents.begin(desc, pds, stripes)
    }

    /// Note what `result`, of a write to `stripes` that the caller still has locked,
    /// says about their parity.
    ///
    /// After an error it can be that of the new data, of the old, or neither. The
    /// members are not left out then, so when they answer again the stripe looks
    /// good. Until its parity is computed from all of its data, no write may derive
    /// it from the old one: that would be wrong for good, and acknowledged.
    ///
    /// After a write that left out a member the stripes are fine without that one, but
    /// it is not on disk yet who that is.
    pub fn note_parity(
        &self,
        stripes: &[u64],
        intent: WriteIntent<'_>,
        result: ChunkletResult<()>,
    ) -> ChunkletResult<()> {
        let left_out = !self.unrecorded.is_empty() || !self.unrecorded_members.is_empty();
        if result.is_ok() && left_out {
            self.recheck.update(|recheck| recheck.extend(stripes));
        }
        if result.is_err() {
            self.torn.update(|torn| torn.extend(stripes));
        } else if !self.torn.is_empty() {
            self.torn.update(|torn| {
                for stripe in stripes {
                    torn.remove(stripe);
                }
                self.forget_records(intent.ld, torn);
            });
        }
        intent.finish(result.is_ok() && !left_out);
        if result.is_err() || left_out {
            let pool = self.pool.get().and_then(Weak::upgrade);
            if let (Some(ld), Some(pool)) = (self.intents.ld_to_merge(), pool) {
                pool.merge_records(ld);
            }
        }
        result
    }

    /// Let go of the records that are kept for the LD, if nothing is left to look at. Both are
    /// locked meanwhile: a write adds its stripes to one of them first, and keeps its record then.
    pub fn forget_records(&self, ld: LdId, torn: &BTreeSet<u64>) {
        self.recheck.update(|recheck| {
            if torn.is_empty() && recheck.is_empty() {
                self.intents.forget(ld);
            }
        });
    }

    /// A lost member comes back with what it had. No write is running.
    pub fn distrust_rechecks(&self) {
        self.torn.update(|torn| torn.extend(self.recheck.all()));
    }

    pub fn is_any_torn(&self, stripes: &[u64]) -> bool {
        self.torn.has_any(stripes)
    }

    /// Decide whether a batch of per-op write results can be absorbed as a
    /// degraded success. `results[i]` corresponds to `ops[i]`, a write of
    /// redundancy group `group_of[i]` (one per stripe segment), which is in set
    /// `set_of(group)` of the LD. A member that missed an earlier write is a lost
    /// one, whatever its disk says to this write.
    ///
    /// - `Ok`: the write is durable on the survivors of each group, and can be
    ///   acknowledged once it is recorded who missed it.
    /// - `Err`: a group lost more members than its level tolerates. The caller must
    ///   surface the error; what the stripes of that group hold is undefined.
    ///
    /// Either way the members that failed in the other groups are out of date now,
    /// and reported. The caller still holds the stripe locks.
    pub fn absorb(
        &self,
        desc: &LdDescriptor,
        members: &[Option<Arc<PhysicalDisk>>],
        ops: &[StripWrite<'_>],
        results: &[ChunkletResult<()>],
        group_of: &[u32],
        set_of: impl Fn(u32) -> usize,
    ) -> ChunkletResult<()> {
        debug_assert_eq!(ops.len(), results.len(), "results must align with ops");
        debug_assert_eq!(ops.len(), group_of.len(), "group_of must align with ops");

        let mut failed: BTreeMap<u32, Vec<usize>> = BTreeMap::new();
        for (i, (op, res)) in ops.iter().zip(results).enumerate() {
            if res.is_err() {
                op.pd.set_unreliable();
            }
            if res.is_err() || !op.pd.is_up_to_date(op.chunklet_index) {
                failed.entry(group_of[i]).or_default().push(i);
            }
        }
        if failed.is_empty() {
            return Ok(());
        }

        let set_size = desc.set_size as usize;
        let tolerance = desc.raid_level.tolerance(set_size);
        let mut error = None;
        let mut suspects: BTreeMap<PdId, SuspectMember> = BTreeMap::new();
        self.unrecorded.update(|gone| {
            for (group, failed) in &failed {
                let set = set_of(*group) * set_size..(set_of(*group) + 1) * set_size;
                let failed_here = |pd: &PhysicalDisk| {
                    failed.iter().any(|i| ops[*i].pd.pd_id() == pd.pd_id())
                };
                let is_lost = |(m, pd): &(&LdMember, &Option<Arc<PhysicalDisk>>)| {
                    let has_it =
                        |pd: &Arc<PhysicalDisk>| pd.is_up_to_date(m.chunklet_index) && !failed_here(pd);
                    !pd.as_ref().is_some_and(has_it)
                };
                let set = desc.members[set.clone()].iter().zip(&members[set]);
                let lost = set.filter(is_lost).count();
                if lost > tolerance {
                    let first = failed.iter().find_map(|i| results[*i].as_ref().err());
                    error.get_or_insert_with(|| {
                        ChunkletError::Io(std::io::Error::other(format!(
                            "write redundancy exceeded in group {}: {} members lost > {} (first: {})",
                            group,
                            lost,
                            tolerance,
                            first.map_or("out of date".into(), |e| e.to_string()),
                        )))
                    });
                    continue;
                }
                for (op, res) in failed.iter().map(|i| (&ops[*i], &results[*i])) {
                    let pd = &op.pd;
                    let member = (pd.pd_id(), op.chunklet_index);
                    if pd.is_out_of_date() || (res.is_err() && self.can_lose(member.0, gone)) {
                        pd.set_out_of_date(true);
                        gone.insert(member.0);
                    } else if pd.is_up_to_date(op.chunklet_index) {
                        pd.set_chunklet_out_of_date(op.chunklet_index, true);
                        self.unrecorded_members.update(|members| members.insert(member));
                    } else {
                        continue;
                    }
                    suspects.entry(member.0).or_insert(SuspectMember {
                        pd_id: member.0,
                        chunklet_index: op.chunklet_index,
                    });
                }
            }
        });
        self.report(suspects.into_values().collect());
        error.map_or(Ok(()), Err)
    }
}

/// True for a runtime read error from a member the LD still believes healthy —
/// the read-side analog of a write EIO. The reconstruct-on-read path absorbs
/// these (rebuilds the strip from surviving redundancy within budget) and emits
/// a [`SuspectMember`] so a fault surfaced only by reads still triggers fast
/// isolation.
///
/// Absorb `{Device, Io}`: `Device` is what the default `SyncBackend` and every
/// serial direct-PD read surface (`RawDevice::read_loop` / `PhysicalDisk`
/// read-fault hook), `Io` is what `UringBackend` / the write fault harness
/// produce. NEVER absorb `Crc` (silent corruption MUST surface), nor structural
/// errors (`Invariant` / `Format` / `WriteRedundancyExceeded` / `NoRoom` /
/// `Unsupported` / `PoolLocked` / `PoolMismatch` / `NoValidSuperblock` /
/// `Config`) — those are bugs or capacity walls, not a recoverable member IO
/// fault, and reconstructing over them would mask the real defect.
pub(crate) fn is_runtime_read_fault(e: &ChunkletError) -> bool {
    e.is_device_fault()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pd::PhysicalDisk;
    use crate::types::{HaDomain, LdId, LdRole, PoolId, RaidLevel};
    use std::sync::Arc;
    use tempfile::TempDir;

    fn test_pd(dir: &TempDir, name: &str) -> Arc<PhysicalDisk> {
        let raw =
            crate::io::RawDevice::open_or_create(&dir.path().join(name), 4 * 1024 * 1024 * 1024)
                .unwrap();
        PhysicalDisk::init(
            raw,
            PoolId::new_v4(),
            PdId::new_v4(),
            0,
            1,
            vec![],
            0,
            vec![],
            vec![],
        )
        .unwrap()
    }

    fn sw<'a>(pd: &Arc<PhysicalDisk>, buf: &'a [u8]) -> StripWrite<'a> {
        StripWrite {
            pd: pd.clone(),
            chunklet_index: 0,
            in_chunklet_off: 0,
            data: buf,
        }
    }

    /// [`FaultReporter::absorb`] for an LD that has a single mirror set, on the PDs
    /// of `ops`, and the PDs it reported.
    fn absorb(
        ops: &[StripWrite<'_>],
        results: &[ChunkletResult<()>],
        group_of: &[u32],
    ) -> (ChunkletResult<()>, Vec<PdId>) {
        let (tx, rx) = crossbeam_channel::unbounded();
        let faults = FaultReporter::new(tx);
        let mut set: BTreeMap<PdId, Option<Arc<PhysicalDisk>>> = BTreeMap::new();
        for op in ops {
            set.insert(op.pd.pd_id(), Some(op.pd.clone()));
        }
        let desc = LdDescriptor {
            id: LdId::new_v4(),
            raid_level: RaidLevel::Mirror,
            set_size: set.len() as u8,
            row_size: 1,
            num_rows: 1,
            strip_size_log2: 0,
            ha_domain: HaDomain::Pd,
            members: set
                .keys()
                .map(|pd| LdMember {
                    pd: *pd,
                    chunklet_index: 0,
                    role: LdRole::Data,
                    generation: 0,
                })
                .collect(),
        };
        let set: Vec<_> = set.into_values().collect();
        let res = faults.absorb(&desc, &set, ops, results, group_of, |_| 0);
        let reported: Vec<PdId> = rx.try_iter().map(|s| s.pd_id).collect();
        assert_eq!(faults.unrecorded.all(), reported.iter().copied().collect());
        for op in ops {
            assert!(op.pd.is_out_of_date() || !reported.contains(&op.pd.pd_id()));
        }
        (res, reported)
    }

    #[test]
    fn all_ok_yields_no_suspects() {
        let dir = TempDir::new().unwrap();
        let pd0 = test_pd(&dir, "pd0");
        let pd1 = test_pd(&dir, "pd1");
        let buf = [0u8; 4096];
        let ops = vec![sw(&pd0, &buf), sw(&pd1, &buf)];
        let results = vec![Ok(()), Ok(())];
        let (res, suspects) = absorb(&ops, &results, &[0, 0]);
        res.unwrap();
        assert!(suspects.is_empty());
    }

    #[test]
    fn mirror_one_leg_failed_is_absorbed_and_reports_suspect() {
        let dir = TempDir::new().unwrap();
        let pd0 = test_pd(&dir, "pd0");
        let pd1 = test_pd(&dir, "pd1");
        let buf = [0u8; 4096];
        let ops = vec![sw(&pd0, &buf), sw(&pd1, &buf)];
        // pd1's leg failed; the 2-copy group can lose it.
        let results = vec![
            Ok(()),
            Err(ChunkletError::Io(std::io::Error::from_raw_os_error(5))),
        ];
        let (res, suspects) = absorb(&ops, &results, &[0, 0]);
        res.unwrap();
        assert_eq!(suspects, [pd1.pd_id()]);
    }

    #[test]
    fn mirror_all_copies_failed_exceeds_budget() {
        let dir = TempDir::new().unwrap();
        let pd0 = test_pd(&dir, "pd0");
        let pd1 = test_pd(&dir, "pd1");
        let buf = [0u8; 4096];
        let ops = vec![sw(&pd0, &buf), sw(&pd1, &buf)];
        let results = vec![
            Err(ChunkletError::Io(std::io::Error::from_raw_os_error(5))),
            Err(ChunkletError::Io(std::io::Error::from_raw_os_error(5))),
        ];
        // No copy took it ⇒ Err.
        let (res, suspects) = absorb(&ops, &results, &[0, 0]);
        assert!(res.is_err() && suspects.is_empty());
    }

    #[test]
    fn suspects_dedup_across_groups_same_pd() {
        let dir = TempDir::new().unwrap();
        let pd0 = test_pd(&dir, "pd0");
        let pd1 = test_pd(&dir, "pd1");
        let buf = [0u8; 4096];
        // Two stripe segments (groups 0 and 1), each a 2-copy mirror on the same
        // two PDs. pd1 fails in BOTH segments — should surface as ONE suspect.
        let ops = vec![
            sw(&pd0, &buf),
            sw(&pd1, &buf),
            sw(&pd0, &buf),
            sw(&pd1, &buf),
        ];
        let results = vec![
            Ok(()),
            Err(ChunkletError::Io(std::io::Error::from_raw_os_error(5))),
            Ok(()),
            Err(ChunkletError::Io(std::io::Error::from_raw_os_error(5))),
        ];
        let (res, suspects) = absorb(&ops, &results, &[0, 0, 1, 1]);
        res.unwrap();
        assert_eq!(
            suspects,
            [pd1.pd_id()],
            "same PD failing in two groups dedups to one suspect"
        );
    }

    #[test]
    fn one_group_beyond_repair_fails_whole_batch() {
        let dir = TempDir::new().unwrap();
        let pd0 = test_pd(&dir, "pd0");
        let pd1 = test_pd(&dir, "pd1");
        let buf = [0u8; 4096];
        // group 0 can go on (1 fail), group 1 cannot (2 fails).
        let ops = vec![
            sw(&pd0, &buf),
            sw(&pd1, &buf),
            sw(&pd0, &buf),
            sw(&pd1, &buf),
        ];
        let results = vec![
            Ok(()),
            Err(ChunkletError::Io(std::io::Error::from_raw_os_error(5))),
            Err(ChunkletError::Io(std::io::Error::from_raw_os_error(5))),
            Err(ChunkletError::Io(std::io::Error::from_raw_os_error(5))),
        ];
        let (res, suspects) = absorb(&ops, &results, &[0, 0, 1, 1]);
        assert!(res.is_err());
        assert_eq!(suspects, [pd1.pd_id()], "group 0 goes on without it");
    }

    #[test]
    fn an_out_of_date_member_counts_as_failed_though_its_disk_answers() {
        let dir = TempDir::new().unwrap();
        let pd0 = test_pd(&dir, "pd0");
        let pd1 = test_pd(&dir, "pd1");
        let buf = [0u8; 4096];
        let ops = vec![sw(&pd0, &buf), sw(&pd1, &buf)];
        pd0.set_out_of_date(true);
        let (res, suspects) = absorb(&ops, &[Ok(()), Ok(())], &[0, 0]);
        res.unwrap();
        assert_eq!(suspects, [pd0.pd_id()]);
        let failed = Err(ChunkletError::Io(std::io::Error::from_raw_os_error(5)));
        let (res, _) = absorb(&ops, &[Ok(()), failed], &[0, 0]);
        assert!(res.is_err(), "only the old copy took it");
    }
}
