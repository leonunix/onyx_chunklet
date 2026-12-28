//! Pool: multi-PD container with cross-PD manifest consistency.
//!
//! # Concurrency
//!
//! - `manifest_lock: Mutex<()>` — held for the entire duration of any
//!   cross-PD commit (`view::commit_view`) and of any change to a PD's bitmap.
//!   Acquire **before** an LD's `io_lock` and before any PD lock.
//! - `state: RwLock<PoolState>` — read for normal queries (list_pds, find_pd),
//!   write only to publish a change that is on disk.
//!
//! # Invariants
//!
//! - All PDs in the pool share the same `pool_id` (simple-majority vote
//!   across opened PDs; mismatch returns `PoolMismatch`).
//! - `pd_seq_in_pool` is a stable, dense ordinal in `[0, pd_count)`.
//! - Every PD holds a copy of the pool's lists (PDs, LDs, CPGs). They are
//!   identical at rest; which copy counts when they are not, and how a change
//!   reaches all of them, is in [`view`].
//! - A PD that missed a write is marked failed on the other PDs before that
//!   write is acknowledged (`record_missed_writes`), so an open never takes its
//!   data for current.

#[cfg(test)]
mod crash_tests;
#[cfg(test)]
mod write_crash_tests;
mod backfill;
mod checked;
mod cpg;
mod discard;
mod discard_in_ld;
mod disk;
mod drain;
mod fsck;
mod ld_ops;
mod migrate;
mod open;
mod pace;
mod placement;
mod rebalance;
mod rebuild;
mod reintegrate;
mod resync;
mod room;
mod scrub;
mod view;
mod zero;

pub use cpg::{CpgDescriptor, CpgList, CpgSpec};
pub use disk::{AutoRecoverReport, LdRecoverReport, PdSpareRebalance, SpareRebalanceReport};
pub use checked::{CheckedRead, DiskPlace, ParityFit, Settled};
pub use drain::DrainReport;
pub use fsck::FsckReport;
pub use ld_ops::{set_unlocked_healthy_reads, unlocked_healthy_reads_enabled, LdSpec};
pub use pace::{RecoveryPriority, RecoveryStatus, RecoveryWork};
pub use rebalance::{RebalanceOptions, RebalanceReport};
pub use rebuild::RebuildReport;
pub use reintegrate::ReintegrateReport;
pub use resync::ResyncReport;
pub use room::RecoveryRoom;
pub use scrub::{ScrubMismatch, ScrubMismatchKind, ScrubReport};

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::{Mutex, RwLock};

use crossbeam_channel::Receiver;

use crate::error::{ChunkletError, ChunkletResult};
use crate::io::RawDevice;
use crate::ld::degrade::{FaultReporter, SuspectMember};
use crate::ld::descriptor::{LdDescriptor, LdList};
use crate::ld::StripeLockTable;
use crate::pd::{PdInfo, PhysicalDisk};
use crate::superblock::PoolPdEntry;
use crate::types::{LdId, PdId, PoolId};


#[derive(Clone, Debug)]
pub struct PoolConfig {
    pub spare_pct: u8,
    /// Cross-PD batched-write backend stamped onto every PD this pool
    /// owns. Defaults to `Sync` (`std::thread::scope` fan-out). Set to
    /// `Uring` to drive writes through a thread-local `io_uring`
    /// instance on Linux; non-Linux silently falls back to `Sync`.
    pub io_backend: crate::io::IoBackendKind,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            spare_pct: 5,
            io_backend: crate::io::IoBackendKind::Sync,
        }
    }
}

pub struct Pool {
    pool_id: PoolId,
    pub(crate) state: RwLock<PoolState>,
    pub(crate) manifest_lock: Mutex<()>,
    /// For the LD handles, which report to the pool what their writes missed.
    me: Weak<Pool>,
    /// No change of the pool's lists goes to disk below this generation; see
    /// [`view`].
    min_view_gen: AtomicU64,
    pace: pace::Pace,
    keep_recovery_room: AtomicBool,
    /// Where LD IO reports a member that failed it. An LD write that absorbs a
    /// member EIO via inline degrade (`crate::ld::degrade`) best-effort sends the
    /// failed member to `suspect_rx`; onyx's isolation reactor drains
    /// [`Pool::suspect_events`] and calls `mark_pd_failed` (which bumps the LD
    /// epoch so handles reopen degraded and a rebuild-to-spare starts). Unbounded
    /// so the write hot path never blocks; without a consumer (e.g. standalone
    /// chunklet tests) sends simply accumulate harmlessly.
    faults: FaultReporter,
    suspect_rx: Receiver<SuspectMember>,
    recovered_writes: Mutex<ResyncReport>,
    /// Per-LD lock-group-shift overrides supplied at open time, kept so the
    /// create-LD path ([`ld_ops::commit_new_ld`]) builds its `LdRuntime` under
    /// the same policy as the ones built by [`build_ld_runtime`].
    ///
    /// Immutable for the pool's life ON PURPOSE — see
    /// [`LockGroupOverrides`].
    lock_group_overrides: LockGroupOverrides,
}

pub(crate) struct PoolState {
    /// Live PDs (any PD that was successfully opened). Failed PDs (declared
    /// in pd_list but not present in `Pool::open_with_missing`'s devices)
    /// have no entry here.
    pub pds: BTreeMap<PdId, Arc<PhysicalDisk>>,
    /// See [`Pool::returned_pds`].
    pub returned: BTreeSet<PdId>,
    pub pd_seq_to_id: BTreeMap<u32, PdId>,
    /// Authoritative PD list, missing and failed PDs included. Do not read it
    /// back from a PD: one that was away or failed can hold an older list.
    pub pd_list: Vec<PoolPdEntry>,
    /// Health status keyed by PdId. Every PD declared in pool's pd_list has
    /// an entry. Set to `Healthy` if the PD is in `pds`, `Failed` otherwise.
    pub pd_health: BTreeMap<PdId, PdHealth>,
    /// PDs currently being drained (P7). Treated like Failed PDs by
    /// `Pool::rebuild_ld` / `Pool::drain_pd` so members get migrated off.
    pub draining: std::collections::BTreeSet<PdId>,
    /// Authoritative LD list, mirrored on every PD's manifest.
    pub ld_list: LdList,
    /// An LD of the list as it will be, while a change of its members is on the way
    /// to the disks.
    pub next_ld: Option<LdDescriptor>,
    /// Shared runtime gates for LD handles. Descriptors are persistent state;
    /// runtimes are process-local guards that make all handles for one LD
    /// share IO exclusion and stale-handle detection across rebuild/drop/scrub.
    pub ld_runtime: BTreeMap<LdId, Arc<LdRuntime>>,
    /// Authoritative CPG list, mirrored on every PD's manifest.
    pub cpg_list: cpg::CpgList,
    /// Number of bitmap entries fixed by forward reconciliation during the
    /// open that produced this Pool. 0 on a clean open.
    pub last_reconciliation_count: usize,
    /// Number of Used-but-unreferenced chunklets reclaimed by the most recent
    /// reverse-reconcile (at `Pool::open`) or `Pool::fsck`. 0 when clean.
    pub last_fsck_reclaimed: usize,
}

impl PoolState {
    pub(crate) fn set_pd_list(&mut self, list: Vec<PoolPdEntry>) {
        self.pd_seq_to_id = list.iter().map(|e| (e.pd_seq, e.pd_id)).collect();
        self.pd_list = list;
    }

    pub(crate) fn failed_pds(&self) -> BTreeSet<PdId> {
        self.pd_health
            .iter()
            .filter_map(|(id, h)| (*h == PdHealth::Failed).then_some(*id))
            .collect()
    }
}

/// Shared cell holding the in-progress online-rebuild plan for one LD, or
/// `None` when no rebuild is running. Lives in `LdRuntime` so every handle of
/// the LD (opened before or after the rebuild starts) AND the rebuild worker
/// observe the same plan + per-set cursor. Foreground writes re-read it on
/// every write (never cache) so a rebuild that starts mid-life is seen.
pub(crate) type RebuildCell = Arc<RwLock<Option<Arc<RebuildProgress>>>>;

pub(crate) fn new_rebuild_cell() -> RebuildCell {
    Arc::new(RwLock::new(None))
}

/// One online rebuild in flight. `targets_by_set[set_idx] == Some` iff that set
/// has failed members being backfilled onto shadow spares; a foreground write
/// to such a set write-forwards the reconstructed strip to the shadow for
/// stripes below the set's cursor (see `SetRebuild::cursor`).
pub(crate) struct RebuildProgress {
    pub work: RecoveryWork,
    pub targets_by_set: Vec<Option<SetRebuild>>,
    /// The workers give up what they are at. What is filled is still committed.
    pub stop: AtomicBool,
    /// Of the shadows, not filled yet.
    pub bytes_left: AtomicU64,
}

impl RebuildProgress {
    pub fn new(work: RecoveryWork, targets_by_set: Vec<Option<SetRebuild>>) -> Self {
        Self {
            work,
            targets_by_set,
            stop: AtomicBool::new(false),
            bytes_left: AtomicU64::new(0),
        }
    }

    /// The new members of the set, while they are not yet its members. A foreground write
    /// to the set has to take care of them.
    pub fn filling(&self, set_idx: usize) -> Option<&SetRebuild> {
        let set = self.targets_by_set.get(set_idx)?.as_ref()?;
        (!set.committed.load(Ordering::Relaxed)).then_some(set)
    }
}

pub(crate) struct SetRebuild {
    /// Count of set-stripes fully backfilled: stripes `[0, cursor)` are done in
    /// the shadow and kept current by foreground write-forward. Monotone, only
    /// advanced by the worker under the shared stripe lock.
    pub cursor: AtomicU64,
    pub shadows: Vec<ShadowTarget>,
    /// Members of the set without good data. Not all of them need to have a shadow: there
    /// can be too little room.
    lost: usize,
    /// The shadows are members now. Changes under `io_lock.write()`.
    pub committed: AtomicBool,
    /// A foreground write did not reach a shadow, or see [`LdRuntime::has_wrong_data`].
    /// The set is not forwarded to any more, and must not be committed.
    pub failed: AtomicBool,
}

impl SetRebuild {
    pub fn new(shadows: Vec<ShadowTarget>, lost: usize) -> Self {
        Self {
            cursor: AtomicU64::new(0),
            shadows,
            lost,
            committed: AtomicBool::new(false),
            failed: AtomicBool::new(false),
        }
    }

    /// How many members the set has lost, if this replaces any of them.
    pub fn lost(&self) -> usize {
        let replaces_lost = self.shadows.iter().any(|s| s.copy_source.is_none());
        if replaces_lost { self.lost } else { 0 }
    }

    /// Whether a foreground write to stripe `n` has to go to the shadows too. The caller
    /// holds the lock of that stripe.
    pub fn takes_writes_to(&self, n: u64) -> bool {
        n < self.cursor.load(Ordering::Acquire) && !self.failed.load(Ordering::Relaxed)
    }

    /// The foreground write itself is fine without the shadow.
    pub fn forward_failed(&self, set_idx: usize, shadow: &ShadowTarget, e: &ChunkletError) {
        tracing::error!(
            "online rebuild: write to the new member (set {} pos {} chunklet {}) failed: {}",
            set_idx,
            shadow.pos_in_set,
            shadow.chunklet_index,
            e
        );
        shadow.pd.set_unreliable();
        self.failed.store(true, Ordering::Relaxed);
    }
}

pub(crate) struct ShadowTarget {
    /// Member position within the set (`0..set_size`).
    pub pos_in_set: usize,
    pub pd: Arc<PhysicalDisk>,
    pub chunklet_index: u32,
    /// `Some((src_pd, src_idx))` for a data-rebalance move or a drain: Phase B
    /// backfills by COPYING the healthy source chunklet instead of reconstructing
    /// from the set. `None` if the source member is lost (→ reconstruct). The
    /// foreground `write_forward` path is identical either way — it mirrors the
    /// just-written strip to the shadow — so only the backfill differs.
    pub copy_source: Option<(Arc<PhysicalDisk>, u32)>,
}

pub(crate) struct LdRuntime {
    pub io_lock: RwLock<()>,
    pub range_locks: StripeLockTable,
    /// Per-stripe lock SHARED between every handle of this LD and the online
    /// rebuild worker (hoisted out of the per-`LdRaid*` instance so the worker
    /// and foreground write-forward serialize on the same key). Installed into
    /// the inner LD by `open_ld` via `attach_shared`.
    pub stripe_locks: Arc<StripeLockTable>,
    /// Healthy reads skip `range_locks` ([`Pool::set_unlocked_reads`]).
    pub unlocked_reads: AtomicBool,
    pub rebuild: RebuildCell,
    /// The pool's reporter, handed to each inner LD via `attach_shared` so an
    /// inline-degraded write can report the failed member without touching any
    /// pool lock on the hot path.
    pub faults: FaultReporter,
    /// Failed attempts of [`Pool::record_missed_members`].
    pub failed_marks: AtomicU64,
    /// See [`Pool::take_damaged_stripes`].
    pub damaged: Mutex<BTreeSet<(usize, u64)>>,
    epoch: AtomicU64,
    dropped: AtomicBool,
}

impl LdRuntime {
    /// `lock_group_shift` groups consecutive keys onto one bucket in BOTH lock
    /// tables — see [`StripeLockTable`] for why, and [`build_ld_runtime`] for how
    /// it is chosen. Both tables must use the same shift: they are keyed in
    /// different spaces but a batch pays each one's footprint, and the whole point
    /// is to bound that footprint.
    pub fn new(faults: FaultReporter, lock_group_shift: u32) -> Self {
        Self {
            io_lock: RwLock::new(()),
            range_locks: StripeLockTable::with_group_shift(lock_group_shift),
            stripe_locks: Arc::new(StripeLockTable::with_group_shift(lock_group_shift)),
            unlocked_reads: AtomicBool::new(false),
            rebuild: new_rebuild_cell(),
            faults: faults.for_new_ld(),
            failed_marks: AtomicU64::new(0),
            damaged: Mutex::default(),
            epoch: AtomicU64::new(0),
            dropped: AtomicBool::new(false),
        }
    }

    pub fn snapshot_epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    pub fn bump(&self) {
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }

    /// A member of set `set_idx` turned out to have wrong data. Then what a rebuild that
    /// runs took from it is wrong as well. (One that only misses writes from now on had
    /// good data until then.) The caller holds `io_lock`, so that no commit is under way; that
    /// of a write is not needed.
    pub fn has_wrong_data(&self, set_idx: usize) {
        let progress = self.rebuild.read();
        if let Some(sr) = progress.as_ref().and_then(|p| p.filling(set_idx)) {
            sr.failed.store(true, Ordering::Relaxed);
        }
    }

    pub fn mark_dropped(&self) {
        self.dropped.store(true, Ordering::Release);
        self.bump();
    }

    pub fn check_open(&self, ld_id: LdId, opened_epoch: u64) -> ChunkletResult<()> {
        if self.dropped.load(Ordering::Acquire) {
            return Err(ChunkletError::Invariant(format!(
                "LD {} handle is stale: LD was dropped",
                ld_id
            )));
        }
        let current = self.epoch.load(Ordering::Acquire);
        if current != opened_epoch {
            return Err(ChunkletError::Invariant(format!(
                "LD {} handle is stale: runtime epoch advanced from {} to {}",
                ld_id, opened_epoch, current
            )));
        }
        Ok(())
    }
}

/// Per-LD lock-group-shift overrides, chosen by the caller at pool open.
///
/// The default policy is per RAID LEVEL ([`lock_group_shift_for`]), which cannot
/// separate two LDs of the same level with opposite access patterns — and onyx
/// has exactly that pair: its LV2 ring log and the metadb page window are BOTH
/// RAID10. LV2 hands in ~512 contiguous 4 KiB keys per `write_many_at` and wants
/// them collapsed onto ~1 bucket; the metadb window writes scattered single pages
/// where grouping would only manufacture false sharing. So the discriminator has
/// to be the LD id, and only the caller knows which id plays which role.
///
/// ⚠ **Open-time only, and immutable afterwards.** A shift is not a tunable that
/// can be flipped while IO is in flight: [`StripeLockTable::bucket`] is the sole
/// key→bucket mapping, and two callers running under different shifts map the
/// same key to different buckets, i.e. exclude on different buckets — which is
/// not excluding at all. (They cannot AB-BA deadlock, since every acquisition
/// helper sorts bucket indices, but they do lose mutual exclusion.) Passing the
/// value into `open` makes immutability structural rather than a precondition
/// nobody can enforce.
pub type LockGroupOverrides = BTreeMap<LdId, u32>;

/// Largest accepted [`LockGroupOverrides`] shift.
///
/// Stripe keys are `(set_or_row_idx << 32) | strip_index` (`LdRaid6::stripe_key`,
/// `LdMirror::stripe_key`), so a shift of 32 or more erases the strip index
/// entirely and collapses a whole RAID set / mirror row onto ONE bucket — every
/// write to that set would serialize. `key >> shift` also has to stay a defined
/// u64 shift. 31 is therefore the mechanical wall, not a taste judgement;
/// useful values are small (the batched default is 10 = a 4 MiB group).
pub const MAX_LOCK_GROUP_SHIFT: u32 = 31;

fn validate_lock_group_overrides(overrides: &LockGroupOverrides) -> ChunkletResult<()> {
    for (ld_id, shift) in overrides {
        if *shift > MAX_LOCK_GROUP_SHIFT {
            return Err(ChunkletError::Config(format!(
                "lock_group_shift {} for LD {} exceeds the maximum {}",
                shift, ld_id, MAX_LOCK_GROUP_SHIFT
            )));
        }
    }
    Ok(())
}

pub(crate) fn build_ld_runtime(
    ld_list: &LdList,
    faults: &FaultReporter,
    overrides: &LockGroupOverrides,
) -> BTreeMap<LdId, Arc<LdRuntime>> {
    ld_list
        .lds
        .iter()
        .map(|desc| {
            let shift = lock_group_shift_for_ld(desc.id, desc.raid_level, overrides);
            (desc.id, Arc::new(LdRuntime::new(faults.clone(), shift)))
        })
        .collect()
}

/// Lock-table key grouping for one LD: the caller's per-id override if it named
/// this LD, else the per-RAID-level default.
pub(crate) fn lock_group_shift_for_ld(
    ld_id: LdId,
    raid_level: crate::RaidLevel,
    overrides: &LockGroupOverrides,
) -> u32 {
    match overrides.get(&ld_id) {
        Some(shift) => *shift,
        None => lock_group_shift_for(raid_level),
    }
}

/// Lock-table key grouping for one LD, by RAID level — the DEFAULT, overridable
/// per LD via [`LockGroupOverrides`].
///
/// Parity LDs are the ones that take large batched writes — onyx's LV3 flusher
/// hands in hundreds of stripes per `write_many_at` — so they are the ones whose
/// lock footprint has to be bounded ([`StripeLockTable`]).
///
/// Mirror/plain/raid0 default to ungrouped because a mirror LD *may* be carrying
/// scattered single-page traffic from independent callers (onyx's metadb page
/// window), where grouping only manufactures false sharing. It is NOT a
/// statement that mirrors never want grouping: a mirror LD whose concurrent
/// callers write far-apart contiguous RUNS (onyx's LV2 ring — one write lane per
/// buffer shard, shards 768 MiB apart, ~512 contiguous keys per call) has the
/// same unbounded-footprint problem as RAID6 and is the reason
/// [`LockGroupOverrides`] exists.
pub(crate) fn lock_group_shift_for(raid_level: crate::RaidLevel) -> u32 {
    match raid_level {
        crate::RaidLevel::Raid5 | crate::RaidLevel::Raid6 => {
            crate::ld::STRIPE_LOCK_GROUP_SHIFT_BATCHED
        }
        crate::RaidLevel::Plain | crate::RaidLevel::Mirror | crate::RaidLevel::Raid0 => 0,
    }
}

/// Per-PD health enum. Phase 5 only distinguishes Healthy / Failed (PD-level).
/// Phase 6 will add per-chunklet Bad tracking via bitmap state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PdHealth {
    Healthy,
    Failed,
}

impl Pool {
    /// Create a fresh pool from a list of blank devices. All devices are
    /// initialized with a freshly-generated `pool_id` and dense `pd_seq`s.
    pub fn create(devices: Vec<RawDevice>, cfg: PoolConfig) -> ChunkletResult<Arc<Self>> {
        if devices.is_empty() {
            return Err(ChunkletError::Config("create: no devices".into()));
        }
        // Claim the devices before writing any superblock, so a concurrent
        // create/open on the same PDs loses the race cleanly.
        lock_devices_exclusive(&devices)?;

        let pool_id = PoolId::new_v4();
        let pd_count = devices.len() as u32;

        let pd_ids: Vec<PdId> = (0..pd_count).map(|_| PdId::new_v4()).collect();
        let pd_list: Vec<PoolPdEntry> = pd_ids
            .iter()
            .enumerate()
            .map(|(i, &id)| PoolPdEntry {
                pd_id: id,
                pd_seq: i as u32,
                flags: 0,
            })
            .collect();

        let backend = crate::io::make_backend(cfg.io_backend);
        let mut pds = BTreeMap::new();
        let mut pd_seq_to_id = BTreeMap::new();
        for (i, raw) in devices.into_iter().enumerate() {
            let pd_id = pd_ids[i];
            let pd = PhysicalDisk::init(
                raw,
                pool_id,
                pd_id,
                i as u32,
                pd_count,
                pd_list.clone(),
                cfg.spare_pct,
                vec![], // fresh pool: empty LD list
                vec![], // fresh pool: empty CPG list
            )?;
            pd.set_backend(backend.clone());
            pds.insert(pd_id, pd);
            pd_seq_to_id.insert(i as u32, pd_id);
        }

        let state = PoolState {
            pd_health: pds.keys().map(|id| (*id, PdHealth::Healthy)).collect(),
            pds,
            returned: BTreeSet::new(),
            pd_seq_to_id,
            pd_list,
            draining: std::collections::BTreeSet::new(),
            ld_list: LdList::default(),
            ld_runtime: BTreeMap::new(),
            next_ld: None,
            cpg_list: cpg::CpgList::default(),
            last_reconciliation_count: 0,
            last_fsck_reclaimed: 0,
        };
        let (suspect_tx, suspect_rx) = crossbeam_channel::unbounded();
        // A fresh pool has no LDs yet; `create_ld` takes the per-level
        // default. The overrides ride the OPEN that follows.
        let overrides = LockGroupOverrides::new();
        let faults = FaultReporter::new(suspect_tx);
        Ok(Self::assemble(
            pool_id, state, 0, faults, suspect_rx, overrides,
        ))
    }

    fn assemble(
        pool_id: PoolId,
        state: PoolState,
        min_view_gen: u64,
        faults: FaultReporter,
        suspect_rx: Receiver<SuspectMember>,
        lock_group_overrides: LockGroupOverrides,
    ) -> Arc<Self> {
        let pool = Arc::new_cyclic(|me| Self {
            pool_id,
            state: RwLock::new(state),
            manifest_lock: Mutex::new(()),
            me: me.clone(),
            min_view_gen: AtomicU64::new(min_view_gen),
            pace: pace::Pace::new(),
            keep_recovery_room: AtomicBool::new(true),
            faults,
            suspect_rx,
            recovered_writes: Mutex::default(),
            lock_group_overrides,
        });
        pool.faults.attach(pool.me.clone());
        pool
    }

    /// Receiver for inline-degrade fast-isolation events. An LD write that rode
    /// through a member EIO on surviving redundancy sends the failed member
    /// here; the caller (onyx's isolation reactor) drains this and calls
    /// `mark_pd_failed` + starts a rebuild-to-spare, so the bad PD is isolated
    /// in ~ms instead of waiting for the slow liveness watchdog. The receiver is
    /// cloneable (crossbeam MPMC); a pool with no consumer simply lets events
    /// queue harmlessly (unbounded).
    pub fn suspect_events(&self) -> Receiver<SuspectMember> {
        self.suspect_rx.clone()
    }

    /// Lock-group shift in force for a live LD, read off the LD's actual
    /// `StripeLockTable` — i.e. what the LD got, not what was requested.
    /// `None` if the pool holds no such LD. Both of an LD's tables always carry
    /// the same shift ([`LdRuntime::new`]).
    pub fn lock_group_shift_of(&self, ld_id: LdId) -> Option<u32> {
        self.state
            .read()
            .ld_runtime
            .get(&ld_id)
            .map(|rt| rt.stripe_locks.group_shift())
    }

    /// Contention census of a live LD's two lock tables, `(range, stripe)`:
    /// the outer `range_locks` every runtime IO takes, and the inner
    /// `stripe_locks` the RAID write paths and rebuild share. `None` if the
    /// pool holds no such LD. Cumulative — difference two snapshots.
    pub fn lock_contention_of(
        &self,
        ld_id: LdId,
    ) -> Option<(
        crate::ld::LockContentionStats,
        crate::ld::LockContentionStats,
    )> {
        self.state.read().ld_runtime.get(&ld_id).map(|rt| {
            (
                rt.range_locks.contention_stats(),
                rt.stripe_locks.contention_stats(),
            )
        })
    }

    /// Switch a live LD's two key lock tables (outer range, inner stripe)
    /// between hashed buckets and exact range locks. Returns the previous mode,
    /// `None` if the pool holds no such LD.
    ///
    /// Quiesces the LD by taking its `io_lock` for write — it waits out
    /// in-flight IO and holds new IO for the instant of the switch. That is what
    /// makes the switch safe: every range and stripe acquisition (foreground,
    /// rebuild backfill, rebalance copy) happens under `io_lock.read()`, so
    /// neither table has a holder while the switch runs, and a holder of one
    /// implementation can never be missed by an acquirer of the other.
    pub fn set_exact_key_locks(&self, ld_id: LdId, exact: bool) -> Option<bool> {
        // Clone the runtime and drop the state guard BEFORE the io_lock: never
        // hold `state` across a wait for in-flight IO.
        let runtime = self.state.read().ld_runtime.get(&ld_id).cloned()?;
        let _quiesce = runtime.io_lock.write();
        let was = runtime.range_locks.is_exact();
        runtime.range_locks.set_exact(exact);
        runtime.stripe_locks.set_exact(exact);
        Some(was)
    }

    /// Let healthy reads of a live mirror LD skip its range lock. Returns the
    /// previous setting, `None` if the pool holds no such LD.
    ///
    /// ⚠ Only for an LD whose user never reads bytes it is writing: such a read
    /// may see a mix of old and new, and two of them may see the copies differ.
    /// Without it a read waits for any batch write that shares a lock bucket,
    /// and a batch of a few hundred scattered blocks holds a few hundred of them
    /// for its whole duration. Parity LDs follow
    /// [`set_unlocked_healthy_reads`] instead.
    pub fn set_unlocked_reads(&self, ld_id: LdId, unlocked: bool) -> Option<bool> {
        let runtime = self.state.read().ld_runtime.get(&ld_id).cloned()?;
        Some(runtime.unlocked_reads.swap(unlocked, Ordering::Relaxed))
    }

    /// `Failed` for a PD that is marked so, or that was not there at the open.
    pub fn pd_health(&self, id: PdId) -> Option<PdHealth> {
        self.state.read().pd_health.get(&id).copied()
    }

    /// Probe whether a live PD is still answering IO. `None` if `pd_id` has no
    /// live handle in the pool (already gone → treat as dead by the caller);
    /// `Some(true)` if its device answers a superblock read, `Some(false)` on
    /// IO error. This is the detection primitive for an external health
    /// watchdog (onyx) that decides when to `mark_pd_failed` — chunklet itself
    /// runs no background probe thread (its own recovery model is the external
    /// `run_recovery_cycle` re-open loop).
    pub fn probe_pd_liveness(&self, pd_id: PdId) -> Option<bool> {
        self.state
            .read()
            .pds
            .get(&pd_id)
            .map(|pd| pd.probe_liveness())
    }

    /// Returns IDs of all PDs marked as Failed. Empty for a fully healthy pool.
    pub fn failed_pds(&self) -> Vec<PdId> {
        self.state.read().failed_pds().into_iter().collect()
    }

    /// Failed PDs that were away when the pool marked them, and were back at the
    /// last open. They hold old data and an old copy of the pool's lists;
    /// [`Pool::reintegrate_wipe`] makes them usable again.
    pub fn returned_pds(&self) -> Vec<PdId> {
        self.state.read().returned.iter().copied().collect()
    }

    /// Add a new blank PD to the pool. Initializes the PD with the current
    /// pool view, then changes the existing PDs' lists to include the new
    /// entry. Works on a degraded pool: missing and failed PDs keep their entry,
    /// and the new PD takes a seq none of them uses.
    pub fn admit(&self, raw: RawDevice, cfg: PoolConfig) -> ChunkletResult<PdId> {
        self.add_pd(raw, cfg.spare_pct, None, &self.manifest_lock.lock())
    }

    /// [`Pool::admit`]. `given_up` is a failed PD that will not come back: its disk is what
    /// is added. The last argument is the guard of `manifest_lock`.
    fn add_pd(
        &self,
        raw: RawDevice,
        spare_pct: u8,
        given_up: Option<PdId>,
        _commit: &parking_lot::MutexGuard<'_, ()>,
    ) -> ChunkletResult<PdId> {
        // A newly admitted PD becomes a live pool member — lock it too so no
        // other process can grab the same device out from under us.
        lock_devices_exclusive(std::slice::from_ref(&raw))?;

        let new_pd_id = PdId::new_v4();
        let mut view = self.current_view()?;
        let new_pd_seq = view.pd_list.iter().map(|e| e.pd_seq + 1).max().unwrap_or(0);
        view.pd_list.push(PoolPdEntry {
            pd_id: new_pd_id,
            pd_seq: new_pd_seq,
            flags: 0,
        });
        for entry in view.pd_list.iter_mut().filter(|entry| Some(entry.pd_id) == given_up) {
            entry.flags |= view::RECORDED;
        }

        let new_pd = self.commit_new_pd(raw, new_pd_id, &view, spare_pct)?;
        // Inherit the backend from any existing PD so the new member
        // matches the rest of the pool's IO discipline.
        if let Some(existing_pd) = self.state.read().pds.values().next() {
            new_pd.set_backend(existing_pd.backend());
        }

        let mut s = self.state.write();
        s.pds.insert(new_pd_id, new_pd);
        s.set_pd_list(view.pd_list);
        s.pd_health.insert(new_pd_id, PdHealth::Healthy);
        Ok(new_pd_id)
    }

    pub fn id(&self) -> PoolId {
        self.pool_id
    }

    /// Swap the IO backend used by every PD in the pool. Useful for tests
    /// + for `chunkletctl`-style runtime backend selection (e.g. open a
    /// pool the default Sync way, then upgrade to Uring before doing IO).
    pub fn set_io_backend(&self, kind: crate::io::IoBackendKind) {
        let backend = crate::io::make_backend(kind);
        self.install_io_backend(backend);
    }

    /// Swap every PD to a backend built with an explicit persistent io_uring
    /// execution-pool layout. Non-uring backends ignore the uring-only config.
    pub fn set_io_backend_with_uring_pool_config(
        &self,
        kind: crate::io::IoBackendKind,
        uring: crate::io::UringPoolConfig,
    ) {
        let backend = crate::io::make_backend_with_uring_pool_config(kind, uring);
        self.install_io_backend(backend);
    }

    fn install_io_backend(&self, backend: Arc<dyn crate::io::IoBackend>) {
        let s = self.state.read();
        for pd in s.pds.values() {
            pd.set_backend(backend.clone());
        }
    }

    /// Install one pool-shared per-PD block scheduler around the selected IO
    /// backend. Every live and subsequently admitted PD receives the same
    /// backend `Arc`, so class reservations are enforced across all LD roles.
    pub fn set_scheduled_io_backend(
        &self,
        kind: crate::io::IoBackendKind,
        config: crate::io::SchedulerConfig,
    ) -> ChunkletResult<()> {
        let inner = crate::io::make_backend(kind);
        self.install_scheduled_io_backend(inner, config)
    }

    /// Install per-PD admission around a backend with an explicit persistent
    /// io_uring execution-pool layout.
    pub fn set_scheduled_io_backend_with_uring_pool_config(
        &self,
        kind: crate::io::IoBackendKind,
        scheduler: crate::io::SchedulerConfig,
        uring: crate::io::UringPoolConfig,
    ) -> ChunkletResult<()> {
        let backend =
            crate::io::make_scheduled_backend_with_uring_pool_config(kind, scheduler, uring)?;
        self.install_io_backend(backend);
        Ok(())
    }

    fn install_scheduled_io_backend(
        &self,
        inner: Arc<dyn crate::io::IoBackend>,
        config: crate::io::SchedulerConfig,
    ) -> ChunkletResult<()> {
        let backend: Arc<dyn crate::io::IoBackend> =
            Arc::new(crate::io::ScheduledBackend::new(inner, config)?);
        self.install_io_backend(backend);
        Ok(())
    }

    /// Snapshot the pool-shared per-PD scheduler, if one is installed.
    /// Clone the backend while holding the pool lock, then release it before
    /// taking the scheduler mutex so status collection cannot invert locks.
    pub fn io_scheduler_snapshot(&self) -> Option<crate::io::SchedulerSnapshot> {
        let backend = {
            let s = self.state.read();
            s.pds.values().next().map(|pd| pd.backend())
        }?;
        backend.scheduler_snapshot()
    }

    /// Snapshot the persistent write-execution pools, whether installed
    /// directly or wrapped by per-PD admission.
    pub fn io_execution_snapshot(&self) -> Option<crate::io::IoExecutionSnapshot> {
        let backend = {
            let s = self.state.read();
            s.pds.values().next().map(|pd| pd.backend())
        }?;
        backend.execution_snapshot()
    }

    pub fn pd_count(&self) -> usize {
        self.state.read().pds.len()
    }

    pub fn list_pds(&self) -> Vec<PdInfo> {
        let s = self.state.read();
        // Only PDs with a live handle. A declared-but-missing PD (Failed
        // tombstone after `open_with_missing`) is in `pd_seq_to_id` but NOT in
        // `pds`, so indexing `s.pds[id]` would PANIC — which killed the whole
        // watchdog thread (it calls this every sweep) on any degraded-open pool,
        // silently disabling all auto failover/reintegrate/rebalance. Missing
        // PDs surface via `failed_pds()` / `pd_health()` instead.
        s.pd_seq_to_id
            .values()
            .filter_map(|id| s.pds.get(id).map(|pd| pd.info()))
            .collect()
    }

    pub fn pd(&self, id: PdId) -> Option<Arc<PhysicalDisk>> {
        self.state.read().pds.get(&id).cloned()
    }

    /// The PD whose device `raw` is, if the pool has it open. A disk that was
    /// pulled and plugged in again is a new device.
    pub fn attached_pd(&self, raw: &RawDevice) -> Option<PdId> {
        let s = self.state.read();
        s.pds
            .iter()
            .find(|(_, pd)| pd.is_on(raw))
            .map(|(pd_id, _)| *pd_id)
    }

    pub fn pd_by_seq(&self, seq: u32) -> Option<Arc<PhysicalDisk>> {
        let s = self.state.read();
        s.pd_seq_to_id
            .get(&seq)
            .and_then(|id| s.pds.get(id))
            .cloned()
    }

    /// Number of bitmap entries forward-reconciliation fixed during the last
    /// `Pool::open` / `Pool::open_with_missing` call. 0 on a clean open;
    /// non-zero indicates that a change of the LD list didn't fully land. Mainly for tests + diagnostics.
    pub fn last_reconciliation_count(&self) -> usize {
        self.state.read().last_reconciliation_count
    }

    /// Persistently mark a chunklet `Bad` on its owning PD. Future LD opens
    /// will see this via `resolve_members` and route reads/writes around the
    /// chunklet (mirror falls back to surviving copies; R5/R6 reconstructs).
    /// Idempotent — already-Bad stays Bad.
    ///
    /// Used by scrub when it identifies a divergent / corrupt copy, and by
    /// admin tooling when a chunklet is known-bad outside the scrub path.
    /// Out-of-range `chunklet_index` returns `Invariant`.
    ///
    /// The mark is about the data: it ends when the LD gives the chunklet up.
    pub fn mark_chunklet_bad(&self, pd_id: PdId, chunklet_index: u32) -> ChunkletResult<()> {
        let _commit = self.manifest_lock.lock();
        let (pd, affected) = {
            let s = self.state.read();
            let pd = s
                .pds
                .get(&pd_id)
                .cloned()
                .ok_or_else(|| ChunkletError::Invariant(format!("PD {} not in pool", pd_id)))?;
            let mut affected = s
                .ld_list
                .lds
                .iter()
                .filter_map(|desc| {
                    let place = desc
                        .members
                        .iter()
                        .position(|m| m.pd == pd_id && m.chunklet_index == chunklet_index)?;
                    let set_idx = place / desc.set_size as usize;
                    let runtime = s.ld_runtime.get(&desc.id).cloned()?;
                    Some((desc.id, set_idx, runtime))
                })
                .collect::<Vec<_>>();
            affected.sort_by_key(|(ld_id, _, _)| *ld_id);
            (pd, affected)
        };
        let _io_guards = affected
            .iter()
            .map(|(_, _, runtime)| runtime.io_lock.write())
            .collect::<Vec<_>>();
        self.commit_on_pd(&pd, move |_body, bitmap| {
            bitmap.set(chunklet_index, crate::types::ChunkletState::Bad)
        })?;
        // A rebuild that runs opened its members before.
        pd.set_chunklet_out_of_date(chunklet_index, true);
        for (_, set_idx, runtime) in &affected {
            runtime.has_wrong_data(*set_idx);
            runtime.bump();
        }
        Ok(())
    }
}

/// Walk every PD's bitmap and collect chunklet indices in the requested
/// "free-ish" states, sorted ascending. The single source of truth for
/// `Pool::snapshot_free_views` (allocator: regular alloc, no spare) and
/// `Pool::snapshot_working_free` (rebuild: regular alloc + spare pool
/// because rebuild is allowed to dip into reserved spares when normal
/// free is exhausted).
pub(crate) fn collect_free_indices_per_pd(
    pds: &BTreeMap<PdId, Arc<PhysicalDisk>>,
    include_spare: bool,
) -> ChunkletResult<BTreeMap<PdId, Vec<u32>>> {
    use crate::superblock::pool_pd_flags;
    use crate::types::ChunkletState;
    let mut out = BTreeMap::new();
    for (pd_id, pd) in pds {
        let (body, bitmap, _) = pd.snapshot();
        let is_drained = body
            .pd_list
            .iter()
            .find(|entry| entry.pd_id == *pd_id)
            .map(|entry| entry.flags & pool_pd_flags::DRAINED != 0)
            .unwrap_or(false);
        if is_drained || pd.is_out_of_date() {
            continue;
        }
        let mut indices = Vec::new();
        for i in 0..bitmap.len() {
            let st = bitmap.get(i)?;
            let want = st == ChunkletState::Free || (include_spare && st == ChunkletState::Spare);
            if want {
                indices.push(i);
            }
        }
        out.insert(*pd_id, indices);
    }
    Ok(out)
}

/// Forward bitmap reconciliation: walk every loaded LD descriptor and ensure
/// the chunklet referenced by each member is marked `Used` on its owning PD.
///
/// A change of the LD list is not atomic across PDs. If a crash leaves a PD
/// without its bitmap update while the open takes the new list, the result is
/// "descriptor says chunklet X is mine" but bitmap says Free. Untouched, the
/// allocator could later hand X out to a different LD → double-allocation.
///
/// Only `Free` → `Used` is auto-corrected. `Bad` / `Spare` / `Migrating`
/// states are deliberate signals (scrub flagged corruption, spare pool
/// reservation, in-flight migration) and we WARN-log without overwriting.
/// FORWARD-only: bitmap entries claimed by no descriptor stay where they
/// are; cleaning those (the `drop_ld` half-commit case) is left to a
/// future `Pool::fsck`.
///
/// Returns the number of `(pd, chunklet_index)` pairs flipped to Used.
fn forward_reconcile_bitmaps(
    ld_list: &LdList,
    pds: &BTreeMap<PdId, Arc<PhysicalDisk>>,
) -> ChunkletResult<usize> {
    use crate::types::ChunkletState;
    let mut fixes_by_pd: BTreeMap<PdId, Vec<u32>> = BTreeMap::new();
    for ld in &ld_list.lds {
        for member in &ld.members {
            let pd = match pds.get(&member.pd) {
                Some(pd) => pd,
                None => continue, // member's PD missing
            };
            let state = match pd.chunklet_state(member.chunklet_index) {
                Ok(s) => s,
                Err(_) => continue, // out-of-range index; superblock corrupt? skip silently
            };
            match state {
                ChunkletState::Used => {} // already correct
                // Free: a non-atomic cross-PD commit left this PD's bitmap
                // behind. Migrating: an online rebuild's Phase C swapped this
                // spare INTO the descriptor (so it is now referenced + valid)
                // but this PD's Migrating->Used flip lagged. Both → Used.
                ChunkletState::Free | ChunkletState::Migrating => {
                    fixes_by_pd
                        .entry(member.pd)
                        .or_default()
                        .push(member.chunklet_index);
                }
                other => {
                    // Bad / Spare — descriptor still references this chunklet
                    // but operator/scrub flagged it. Don't clobber, just warn.
                    tracing::warn!(
                        "forward reconcile: ld {} references PD {} chunklet {} but bitmap says {:?}; leaving as-is",
                        ld.id,
                        member.pd,
                        member.chunklet_index,
                        other
                    );
                }
            }
        }
    }

    let mut total = 0usize;
    for (pd_id, indices) in fixes_by_pd {
        let pd = pds.get(&pd_id).expect("pd_id keyed from pds map");
        let n = indices.len();
        let captured = indices.clone();
        pd.commit_manifest(move |_body, bitmap| {
            for idx in &captured {
                bitmap.set(*idx, ChunkletState::Used)?;
            }
            Ok(())
        })?;
        tracing::warn!(
            "forward reconcile fixed {} Free->Used bitmap entries on PD {}",
            n,
            pd_id
        );
        total += n;
    }
    Ok(total)
}

/// Reclaim abandoned online-rebuild shadow chunklets at open.
///
/// An online rebuild (see `pool/rebuild.rs`) marks its shadow spare chunklets
/// `Migrating` in Phase A and only swaps them into the descriptor (flipping
/// them `Migrating->Used`) in Phase C. `ChunkletState::Migrating` is written by
/// NO other code path, so at open any `Migrating` chunklet that is NOT
/// referenced by an authoritative descriptor member is unambiguously the
/// leftover of a rebuild that crashed before Phase C committed. Reclaim it to
/// `Free`: the descriptor still names the original (failed) member, the LD is
/// its pre-rebuild degraded-but-redundant self, and the shadow was never
/// authoritative (reads never read it) — so this loses nothing and a fresh
/// rebuild can re-run. Referenced `Migrating` members are handled by
/// `forward_reconcile_bitmaps` (Migrating->Used); this only touches orphans.
///
/// Returns the number of chunklets reclaimed. Called after
/// `forward_reconcile_bitmaps` by every open.
fn reclaim_orphan_migrating(
    ld_list: &LdList,
    pds: &BTreeMap<PdId, Arc<PhysicalDisk>>,
) -> ChunkletResult<usize> {
    use crate::types::ChunkletState;
    // All (pd, chunklet) referenced by any live descriptor member (shared with
    // the Used-orphan reclaim in fsck.rs).
    let referenced = fsck::referenced_chunklets(ld_list);
    let mut total = 0usize;
    for (pd_id, pd) in pds {
        let (_, bitmap, _) = pd.snapshot();
        let mut orphans: Vec<u32> = Vec::new();
        for idx in 0..bitmap.len() {
            if matches!(bitmap.get(idx), Ok(ChunkletState::Migrating))
                && !referenced.contains(&(*pd_id, idx))
            {
                orphans.push(idx);
            }
        }
        if orphans.is_empty() {
            continue;
        }
        let n = orphans.len();
        let captured = orphans.clone();
        pd.commit_manifest(move |_body, bitmap| {
            for idx in &captured {
                bitmap.set(*idx, ChunkletState::Free)?;
            }
            Ok(())
        })?;
        tracing::warn!(
            "reclaimed {} orphan Migrating (abandoned online-rebuild shadow) chunklets on PD {} -> Free",
            n,
            pd_id
        );
        total += n;
    }
    Ok(total)
}

/// Convenience: open a list of paths as raw devices. Used by `chunkletctl`.
pub fn open_paths(paths: &[impl AsRef<Path>]) -> ChunkletResult<Vec<RawDevice>> {
    let mut out = Vec::with_capacity(paths.len());
    for p in paths {
        out.push(RawDevice::open(p.as_ref())?);
    }
    Ok(out)
}

/// Take an advisory exclusive lock (`flock(LOCK_EX | LOCK_NB)`) on every device
/// before it becomes a live pool member.
///
/// This is the pool's cross-process mutex: a second process — or a stray
/// same-process double-open — that tries to `Pool::open`/`create` the same PDs
/// is rejected with `PoolLocked` instead of racing us on the superblock COW
/// pair (and, once onyx parks its metadb on a pool LD, tearing the durable
/// metadata pages that live there). The lock rides the open file description
/// owned by each `RawDevice`, so it is held for exactly as long as the `Pool`
/// keeps the PD alive and is released by the kernel when the last fd closes.
///
/// Locks are taken **before** any superblock read/write; on failure the caller
/// returns `Err`, dropping the devices/PDs it built so far and releasing every
/// lock already acquired.
///
/// udev locks a block device too, shared and for some milliseconds, to probe it
/// each time somebody closes it after opening it for writing, as the previous
/// owner of the pool has just done. So a lock that is taken gets [`LOCK_WAIT`]
/// to go away before the answer is `PoolLocked`.
fn lock_devices_exclusive(devices: &[RawDevice]) -> ChunkletResult<()> {
    use std::os::fd::AsRawFd;
    let give_up = std::time::Instant::now() + LOCK_WAIT;
    for dev in devices {
        // SAFETY: `dev` owns a valid open fd for the duration of this call; the
        // fd stays valid afterwards because ownership moves into the PhysicalDisk
        // the pool keeps alive.
        while unsafe { libc::flock(dev.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            let err = std::io::Error::last_os_error();
            if !matches!(err.raw_os_error(), Some(libc::EWOULDBLOCK)) {
                return Err(ChunkletError::Device {
                    path: dev.path().to_path_buf(),
                    reason: format!("flock(LOCK_EX|LOCK_NB): {}", err),
                });
            }
            if std::time::Instant::now() >= give_up {
                return Err(ChunkletError::PoolLocked {
                    path: dev.path().to_path_buf(),
                });
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }
    Ok(())
}

/// Longer than udev needs for the disks of a pool, short enough to wait for when
/// another process really has it.
const LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ld::LogicalDisk;
    use std::time::Duration;
    use tempfile::TempDir;

    const PD_SIZE: u64 = 4 * 1024 * 1024 * 1024;

    /// Serializes the tests that flip the process-wide unlocked-read switch.
    static UNLOCKED_READS_SWITCH: Mutex<()> = Mutex::new(());

    /// A RAID6 LD holding `blocks` blocks of known bytes, and its runtime.
    fn raid6_with_payload(
        dir: &TempDir,
        blocks: usize,
    ) -> (Arc<Pool>, Arc<dyn LogicalDisk>, Arc<LdRuntime>, Vec<u8>) {
        let names = ["pd0", "pd1", "pd2", "pd3", "pd4"];
        let pool = Pool::create(
            names.iter().map(|n| sparse(dir, n)).collect(),
            PoolConfig {
                spare_pct: 0,
                ..Default::default()
            },
        )
        .unwrap();
        let id = pool.create_ld(ld_ops::LdSpec::raid6(3, 1, 1, 0)).unwrap();
        let ld = pool.open_ld(id).unwrap();
        let block = crate::types::BLOCK_SIZE as usize;
        let payload: Vec<u8> = (0..blocks * block)
            .map(|i| ((i * 13 + 5) % 251) as u8)
            .collect();
        ld.write_at(0, &payload).unwrap();
        let runtime = pool.state.read().ld_runtime.get(&id).cloned().unwrap();
        (pool, ld, runtime, payload)
    }

    /// Reads block 1 of `ld` on another thread; the receiver yields the bytes.
    fn read_block_one(ld: &Arc<dyn LogicalDisk>) -> Receiver<Vec<u8>> {
        let ld = ld.clone();
        let (tx, rx) = crossbeam_channel::bounded(1);
        std::thread::spawn(move || {
            let block = crate::types::BLOCK_SIZE as usize;
            let mut buf = vec![0u8; block];
            let mut ops = [(block as u64, buf.as_mut_slice())];
            ld.read_many_at(&mut ops).unwrap();
            let _ = tx.send(buf);
        });
        rx
    }

    /// The mechanism behind `set_unlocked_healthy_reads`: a writer holding the
    /// range-lock bucket of a block (on onyx's fragmented LV3, a batch writing
    /// the FREE blocks around a live one) stalls a read of that block only on
    /// the locked path.
    #[test]
    fn healthy_raid6_read_skips_the_range_lock_only_when_switched_on() {
        let _switch = UNLOCKED_READS_SWITCH.lock();
        let dir = TempDir::new().unwrap();
        let (_pool, ld, runtime, payload) = raid6_with_payload(&dir, 8);
        let block = crate::types::BLOCK_SIZE as usize;
        let want = &payload[block..2 * block];
        let held = runtime.range_locks.write_key_range(0, 7);

        set_unlocked_healthy_reads(true);
        let unlocked = read_block_one(&ld).recv_timeout(Duration::from_secs(5));
        set_unlocked_healthy_reads(false);
        assert_eq!(
            unlocked.expect("a healthy read must not wait for the range-lock writer"),
            want
        );

        let locked = read_block_one(&ld);
        assert!(
            locked.recv_timeout(Duration::from_millis(200)).is_err(),
            "with the switch off the read must still wait for the writer"
        );
        drop(held);
        assert_eq!(locked.recv_timeout(Duration::from_secs(5)).unwrap(), want);
    }

    /// A read that would need a reconstruct never runs unlocked: it falls back,
    /// re-reads the same buffers under the range lock, and returns the
    /// reconstructed bytes.
    #[test]
    fn unlocked_raid6_read_falls_back_to_the_locked_reconstruct() {
        let _switch = UNLOCKED_READS_SWITCH.lock();
        let dir = TempDir::new().unwrap();
        let (pool, ld, _runtime, payload) = raid6_with_payload(&dir, 8);
        let block = crate::types::BLOCK_SIZE as usize;
        let desc = pool.find_ld(ld.id()).unwrap();
        pool.pd(desc.members[0].pd).unwrap().set_read_faulting(true);
        let before = crate::write_path::stats();
        set_unlocked_healthy_reads(true);
        let mut got = vec![0u8; 8 * block];
        let result = ld.read_at(0, &mut got);
        set_unlocked_healthy_reads(false);
        result.unwrap();
        assert_eq!(got, payload);
        let after = crate::write_path::stats();
        assert!(after.rt_read_unlocked_fallbacks > before.rt_read_unlocked_fallbacks);
    }

    /// A RAID10 LD holding 8 blocks of known bytes, and its runtime.
    fn mirror_with_payload(
        dir: &TempDir,
    ) -> (Arc<Pool>, Arc<dyn LogicalDisk>, Arc<LdRuntime>, Vec<u8>) {
        let names = ["pd0", "pd1", "pd2", "pd3"];
        let pool = Pool::create(
            names.iter().map(|n| sparse(dir, n)).collect(),
            PoolConfig {
                spare_pct: 0,
                ..Default::default()
            },
        )
        .unwrap();
        let id = pool.create_ld(ld_ops::LdSpec::mirror(2, 2, 1, 0)).unwrap();
        let ld = pool.open_ld(id).unwrap();
        let block = crate::types::BLOCK_SIZE as usize;
        let payload: Vec<u8> = (0..8 * block).map(|i| ((i * 7 + 3) % 251) as u8).collect();
        ld.write_at(0, &payload).unwrap();
        let runtime = pool.state.read().ld_runtime.get(&id).cloned().unwrap();
        (pool, ld, runtime, payload)
    }

    /// A mirror's reads skip the range lock only when that LD was opted in; the
    /// process-wide switch does not reach it.
    #[test]
    fn mirror_reads_skip_the_range_lock_only_when_opted_in() {
        let _switch = UNLOCKED_READS_SWITCH.lock();
        let dir = TempDir::new().unwrap();
        let (pool, ld, runtime, payload) = mirror_with_payload(&dir);
        let block = crate::types::BLOCK_SIZE as usize;
        let want = &payload[block..2 * block];
        let held = runtime.range_locks.write_key_range(0, 7);

        set_unlocked_healthy_reads(true);
        let locked = read_block_one(&ld);
        let early = locked.recv_timeout(Duration::from_millis(200));
        set_unlocked_healthy_reads(false);
        assert!(early.is_err(), "a mirror nobody opted in must still wait");

        assert_eq!(pool.set_unlocked_reads(ld.id(), true), Some(false));
        assert_eq!(
            read_block_one(&ld)
                .recv_timeout(Duration::from_secs(5))
                .expect("an opted-in mirror read must not wait for the writer"),
            want
        );
        drop(held);
        assert_eq!(locked.recv_timeout(Duration::from_secs(5)).unwrap(), want);
    }

    /// A copy that faults under an unlocked mirror read: the read goes back to
    /// the locked path, which returns the sibling's bytes.
    #[test]
    fn unlocked_mirror_read_falls_back_to_the_other_copy() {
        let dir = TempDir::new().unwrap();
        let (pool, ld, _runtime, payload) = mirror_with_payload(&dir);
        pool.set_unlocked_reads(ld.id(), true).unwrap();
        let desc = pool.find_ld(ld.id()).unwrap();
        pool.pd(desc.members[0].pd).unwrap().set_read_faulting(true);
        // Two reads, so that one of them starts with the faulting copy.
        for _ in 0..2 {
            let mut got = vec![0u8; payload.len()];
            ld.read_at(0, &mut got).unwrap();
            assert_eq!(got, payload);
        }
    }

    fn sparse(dir: &TempDir, name: &str) -> RawDevice {
        let path = dir.path().join(name);
        RawDevice::open_or_create(&path, PD_SIZE).unwrap()
    }

    fn collect_paths(dir: &TempDir, names: &[&str]) -> Vec<std::path::PathBuf> {
        names.iter().map(|n| dir.path().join(n)).collect()
    }

    /// The whole point of a per-ID override: onyx's LV2 ring and its metadb page
    /// window are BOTH RAID10, so a policy keyed on the RAID level cannot tell
    /// them apart. Overriding one must not move the other, and must survive into
    /// the LD's live lock table.
    #[test]
    fn lock_group_override_reaches_only_the_named_ld() {
        let dir = TempDir::new().unwrap();
        let names = ["pd0", "pd1", "pd2", "pd3"];
        let pool = Pool::create(
            names.iter().map(|n| sparse(&dir, n)).collect(),
            PoolConfig::default(),
        )
        .unwrap();
        // Two mirror LDs — the LV2-vs-metadb shape.
        let lv2 = pool.create_ld(ld_ops::LdSpec::mirror(2, 2, 1, 0)).unwrap();
        let meta = pool.create_ld(ld_ops::LdSpec::mirror(2, 2, 1, 0)).unwrap();
        // create_ld with no overrides installed keeps the per-level default.
        assert_eq!(pool.lock_group_shift_of(lv2), Some(0));
        drop(pool);

        let paths = collect_paths(&dir, &names);
        let mut overrides = LockGroupOverrides::new();
        overrides.insert(lv2, crate::ld::STRIPE_LOCK_GROUP_SHIFT_BATCHED);
        let pool =
            Pool::open_with_lock_group_overrides(open_paths(&paths).unwrap(), overrides).unwrap();
        assert_eq!(
            pool.lock_group_shift_of(lv2),
            Some(crate::ld::STRIPE_LOCK_GROUP_SHIFT_BATCHED),
            "the named mirror LD must pick up the override"
        );
        assert_eq!(
            pool.lock_group_shift_of(meta),
            Some(0),
            "the OTHER mirror LD must keep the per-level default"
        );
        assert_eq!(pool.lock_group_shift_of(LdId::new_v4()), None);
        drop(pool);

        // A plain reopen with no overrides is back to the default everywhere.
        let pool = Pool::open(open_paths(&paths).unwrap()).unwrap();
        assert_eq!(pool.lock_group_shift_of(lv2), Some(0));
    }

    #[test]
    fn lock_group_override_beyond_the_key_space_is_rejected() {
        let dir = TempDir::new().unwrap();
        let names = ["pd0", "pd1"];
        let pool = Pool::create(
            names.iter().map(|n| sparse(&dir, n)).collect(),
            PoolConfig::default(),
        )
        .unwrap();
        drop(pool);

        let paths = collect_paths(&dir, &names);
        let mut overrides = LockGroupOverrides::new();
        // 32 erases the strip index out of `(set << 32) | strip` entirely.
        overrides.insert(LdId::new_v4(), MAX_LOCK_GROUP_SHIFT + 1);
        match Pool::open_with_lock_group_overrides(open_paths(&paths).unwrap(), overrides.clone()) {
            Err(ChunkletError::Config(_)) => {}
            Err(other) => panic!("expected a Config rejection, got {other:?}"),
            Ok(_) => panic!("an out-of-range lock_group_shift must be rejected"),
        }
        // Rejected before the devices are claimed, and by both entry points.
        assert!(Pool::open_with_missing_and_lock_group_overrides(
            open_paths(&paths).unwrap(),
            overrides
        )
        .is_err());
        assert!(Pool::open(open_paths(&paths).unwrap()).is_ok());
    }

    #[test]
    fn create_then_open_round_trip() {
        let dir = TempDir::new().unwrap();
        let pool = Pool::create(
            vec![
                sparse(&dir, "pd0"),
                sparse(&dir, "pd1"),
                sparse(&dir, "pd2"),
            ],
            PoolConfig::default(),
        )
        .unwrap();
        let pool_id = pool.id();
        assert_eq!(pool.pd_count(), 3);
        drop(pool);

        let paths = collect_paths(&dir, &["pd0", "pd1", "pd2"]);
        let pool2 = Pool::open(open_paths(&paths).unwrap()).unwrap();
        assert_eq!(pool2.id(), pool_id);
        assert_eq!(pool2.pd_count(), 3);
        let infos = pool2.list_pds();
        assert_eq!(infos.len(), 3);
        for (i, info) in infos.iter().enumerate() {
            assert_eq!(info.pd_seq_in_pool, i as u32);
        }
    }

    #[test]
    fn scheduled_backend_snapshot_is_per_pd_and_idle_until_io() {
        let dir = TempDir::new().unwrap();
        let pool = Pool::create(
            vec![sparse(&dir, "pd0"), sparse(&dir, "pd1")],
            PoolConfig::default(),
        )
        .unwrap();

        assert!(pool.io_scheduler_snapshot().is_none());

        let config = crate::io::SchedulerConfig::new(64)
            .with_min_active_blocks(crate::io::IoClass::Foreground, 16)
            .with_min_active_blocks(crate::io::IoClass::DrainData, 24)
            .with_min_active_blocks(crate::io::IoClass::DrainMeta, 16)
            .with_min_active_blocks(crate::io::IoClass::Maintenance, 8);
        pool.set_scheduled_io_backend(crate::io::IoBackendKind::Sync, config)
            .unwrap();

        let snapshot = pool.io_scheduler_snapshot().unwrap();
        assert_eq!(snapshot.pds.len(), 2);
        for pd in snapshot.pds {
            assert_eq!(pd.max_active_blocks, 64);
            assert_eq!(pd.total_queued_blocks, 0);
            assert_eq!(pd.total_active_blocks, 0);
            assert_eq!(pd.classes.len(), crate::io::IoClass::ALL.len());
            assert_eq!(pd.classes[0].configured_min_blocks, 16);
            assert_eq!(pd.classes[1].configured_min_blocks, 24);
            assert_eq!(pd.classes[2].configured_min_blocks, 16);
            assert_eq!(pd.classes[3].configured_min_blocks, 8);
        }

        pool.set_io_backend(crate::io::IoBackendKind::Sync);
        assert!(pool.io_scheduler_snapshot().is_none());
    }

    #[test]
    fn scheduled_uring_workers_wrap_admission_and_zero_workers_stay_inline() {
        let dir = TempDir::new().unwrap();
        let pool = Pool::create(
            vec![sparse(&dir, "pd0"), sparse(&dir, "pd1")],
            PoolConfig::default(),
        )
        .unwrap();
        let scheduler = crate::io::SchedulerConfig::new(64);

        pool.set_scheduled_io_backend_with_uring_pool_config(
            crate::io::IoBackendKind::Uring,
            scheduler.clone(),
            crate::io::UringPoolConfig::new(0, 0),
        )
        .unwrap();
        let inline = pool.pd(pool.list_pds()[0].pd_id).unwrap().backend();
        assert_eq!(inline.name(), "scheduled");

        pool.set_scheduled_io_backend_with_uring_pool_config(
            crate::io::IoBackendKind::Uring,
            scheduler,
            crate::io::UringPoolConfig::new(1, 1),
        )
        .unwrap();
        let outer = pool.pd(pool.list_pds()[0].pd_id).unwrap().backend();
        assert_eq!(outer.name(), "execution-pool");
        assert_eq!(pool.io_scheduler_snapshot().unwrap().pds.len(), 2);
        let execution = pool.io_execution_snapshot().unwrap();
        assert!(execution.enabled);
        assert_eq!(execution.foreground_workers, 1);
        assert_eq!(execution.background_workers, 1);
    }

    #[test]
    fn rejects_double_open_while_live() {
        let dir = TempDir::new().unwrap();
        let pool = Pool::create(
            vec![sparse(&dir, "pd0"), sparse(&dir, "pd1")],
            PoolConfig::default(),
        )
        .unwrap();

        // A second open of the same devices while the first pool is live must
        // be rejected by the exclusive flock rather than racing us on the
        // superblock COW pair.
        let paths = collect_paths(&dir, &["pd0", "pd1"]);
        let err = Pool::open(open_paths(&paths).unwrap())
            .err()
            .expect("expected second open to fail while pool is live");
        assert!(
            matches!(err, ChunkletError::PoolLocked { .. }),
            "got {err:?}"
        );

        // Even a single overlapping device is enough to reject the open.
        let one = collect_paths(&dir, &["pd1"]);
        let err = Pool::open_with_missing(open_paths(&one).unwrap())
            .err()
            .expect("expected degraded open to fail while pool is live");
        assert!(
            matches!(err, ChunkletError::PoolLocked { .. }),
            "got {err:?}"
        );

        // Dropping the live pool releases the kernel flocks; reopen succeeds.
        drop(pool);
        let pool2 = Pool::open(open_paths(&paths).unwrap()).unwrap();
        assert_eq!(pool2.pd_count(), 2);
    }

    /// udev holds a shared lock for a moment after every close of a disk.
    #[test]
    fn open_waits_for_a_short_foreign_lock() {
        use std::os::fd::AsRawFd;
        let dir = TempDir::new().unwrap();
        drop(Pool::create(vec![sparse(&dir, "pd0")], PoolConfig::default()).unwrap());
        let paths = collect_paths(&dir, &["pd0"]);
        let probe = std::fs::File::open(&paths[0]).unwrap();
        // SAFETY: `probe` is open.
        assert_eq!(unsafe { libc::flock(probe.as_raw_fd(), libc::LOCK_SH) }, 0);
        let udev = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            drop(probe);
        });
        let pool = Pool::open(open_paths(&paths).unwrap()).unwrap();
        assert_eq!(pool.pd_count(), 1);
        udev.join().unwrap();
    }

    #[test]
    fn admit_extends_pool() {
        let dir = TempDir::new().unwrap();
        let pool = Pool::create(
            vec![sparse(&dir, "pd0"), sparse(&dir, "pd1")],
            PoolConfig::default(),
        )
        .unwrap();
        assert_eq!(pool.pd_count(), 2);

        let new_id = pool
            .admit(sparse(&dir, "pd2"), PoolConfig::default())
            .unwrap();
        assert_eq!(pool.pd_count(), 3);
        assert!(pool.pd(new_id).is_some());

        for info in pool.list_pds() {
            let pd = pool.pd(info.pd_id).unwrap();
            let (body, _, gen) = pd.snapshot();
            assert_eq!(body.pool_pd_count, 3);
            assert_eq!(gen, 2, "one change, one generation");
        }

        drop(pool);
        let paths = collect_paths(&dir, &["pd0", "pd1", "pd2"]);
        let pool2 = Pool::open(open_paths(&paths).unwrap()).unwrap();
        assert_eq!(pool2.pd_count(), 3);
    }

    #[test]
    fn probe_and_mark_pd_failed_flow() {
        let dir = TempDir::new().unwrap();
        let pool = Pool::create(
            vec![sparse(&dir, "pd0"), sparse(&dir, "pd1")],
            PoolConfig::default(),
        )
        .unwrap();
        let ids: Vec<PdId> = pool.list_pds().iter().map(|i| i.pd_id).collect();

        // Healthy PDs answer the liveness probe; an unknown id is None.
        assert_eq!(pool.probe_pd_liveness(ids[0]), Some(true));
        assert_eq!(pool.probe_pd_liveness(ids[1]), Some(true));
        assert_eq!(pool.probe_pd_liveness(PdId::new_v4()), None);

        // Mark pd0 failed: in-memory health flips and the surviving pd1's
        // manifest carries the FAILED flag for pd0.
        pool.mark_pd_failed(ids[0]).unwrap();
        assert_eq!(pool.pd_health(ids[0]), Some(PdHealth::Failed));
        assert_eq!(pool.failed_pds(), vec![ids[0]]);
        let pd1 = pool.pd(ids[1]).unwrap();
        let (body, _, _) = pd1.snapshot();
        let entry = body
            .pd_list
            .iter()
            .find(|e| e.pd_id == ids[0])
            .expect("pd0 in pd1's pd_list");
        assert!(entry.flags & crate::superblock::pool_pd_flags::FAILED != 0);
    }

    #[test]
    fn rejects_mixed_pool_ids() {
        let dir = TempDir::new().unwrap();
        let pool_a = Pool::create(
            vec![sparse(&dir, "a0"), sparse(&dir, "a1")],
            PoolConfig::default(),
        )
        .unwrap();
        let pool_b = Pool::create(
            vec![sparse(&dir, "b0"), sparse(&dir, "b1")],
            PoolConfig::default(),
        )
        .unwrap();
        drop((pool_a, pool_b));

        let paths = collect_paths(&dir, &["a0", "b0"]); // 50/50 split, no majority
        let err = Pool::open(open_paths(&paths).unwrap())
            .err()
            .expect("expected open to fail");
        assert!(matches!(err, ChunkletError::PoolMismatch(_)));
    }

    #[test]
    fn rejects_missing_pd_seq() {
        let dir = TempDir::new().unwrap();
        let pool = Pool::create(
            vec![
                sparse(&dir, "pd0"),
                sparse(&dir, "pd1"),
                sparse(&dir, "pd2"),
            ],
            PoolConfig::default(),
        )
        .unwrap();
        drop(pool);

        let paths = collect_paths(&dir, &["pd0", "pd2"]);
        let err = Pool::open(open_paths(&paths).unwrap())
            .err()
            .expect("expected open to fail");
        assert!(matches!(err, ChunkletError::PoolMismatch(_)));
    }

    /// Regression: `list_pds()` must not panic on a pool opened with a missing
    /// PD. The missing PD is a Failed tombstone in `pd_seq_to_id` but absent
    /// from `pds`; indexing `s.pds[id]` used to panic, killing the watchdog
    /// thread (which calls list_pds every sweep) on any degraded-open pool.
    #[test]
    fn list_pds_tolerates_missing_pd() {
        let dir = TempDir::new().unwrap();
        let pool = Pool::create(
            vec![
                sparse(&dir, "pd0"),
                sparse(&dir, "pd1"),
                sparse(&dir, "pd2"),
            ],
            PoolConfig::default(),
        )
        .unwrap();
        drop(pool);

        // Open with pd1 absent (quorum 2-of-3 holds).
        let paths = collect_paths(&dir, &["pd0", "pd2"]);
        let pool = Pool::open_with_missing(open_paths(&paths).unwrap()).unwrap();
        // Must NOT panic, and lists only the live PDs.
        let live = pool.list_pds();
        assert_eq!(live.len(), 2, "only the 2 present PDs are listed");
        assert_eq!(
            pool.failed_pds().len(),
            1,
            "the absent PD is a Failed tombstone"
        );
    }
}
