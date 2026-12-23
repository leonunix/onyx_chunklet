//! Pool: multi-PD container with cross-PD manifest consistency.
//!
//! # Concurrency
//!
//! - `manifest_lock: Mutex<()>` — held for the entire duration of any
//!   cross-PD commit (create, admit, future LD create / drop). Single writer
//!   serializes commits across PDs; per-PD `commit_manifest` then runs under
//!   it sequentially. Acquire **before** taking any PD locks.
//! - `state: RwLock<PoolState>` — read for normal queries (list_pds, find_pd),
//!   write only when adding / removing PDs from the in-memory map.
//!
//! # Invariants
//!
//! - All PDs in the pool share the same `pool_id` (simple-majority vote
//!   across opened PDs; mismatch returns `PoolMismatch`).
//! - `pd_seq_in_pool` is a stable, dense ordinal in `[0, pd_count)`. Phase 7
//!   may add `is_drained` etc; today a PD's seq never changes after admit.
//! - Every PD's `pd_list` describes the full set of PDs in the pool. They
//!   should be identical at rest. `Pool::open` REJECTS any drift in
//!   `pool_pd_count` or duplicate `pd_seq` with `PoolMismatch`;
//!   `Pool::open_with_missing` tolerates `< quorum` missing PDs and takes
//!   the highest-gen LD/CPG view as authoritative. Explicit Phase-7
//!   quorum repair is still TBD.

mod cpg;
mod disk;
mod drain;
mod fsck;
mod ld_ops;
mod rebalance;
mod rebuild;
mod reintegrate;
mod scrub;

pub use cpg::{CpgDescriptor, CpgList, CpgSpec};
pub use disk::{AutoRecoverReport, LdRecoverReport, PdSpareRebalance, SpareRebalanceReport};
pub use drain::DrainReport;
pub use fsck::FsckReport;
pub use ld_ops::{set_unlocked_healthy_reads, unlocked_healthy_reads_enabled, LdSpec};
pub use rebalance::{RebalanceOptions, RebalanceReport};
pub use rebuild::RebuildReport;
pub use reintegrate::ReintegrateReport;
pub use scrub::{ScrubMismatch, ScrubMismatchKind, ScrubReport};

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::{Mutex, RwLock};

use crossbeam_channel::{Receiver, Sender};

use crate::error::{ChunkletError, ChunkletResult};
use crate::io::RawDevice;
use crate::ld::degrade::SuspectMember;
use crate::ld::descriptor::LdList;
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
    /// Fast-isolation channel. An LD write that absorbs a member EIO via inline
    /// degrade (`crate::ld::degrade`) best-effort sends the failed member here;
    /// onyx's isolation reactor drains [`Pool::suspect_events`] and calls
    /// `mark_pd_failed` (which bumps the LD epoch so handles reopen degraded and
    /// a rebuild-to-spare starts). Unbounded so the write hot path never blocks;
    /// the receiver may have no consumer (e.g. standalone chunklet tests), in
    /// which case sends simply accumulate harmlessly.
    suspect_tx: Sender<SuspectMember>,
    suspect_rx: Receiver<SuspectMember>,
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
    pub pd_seq_to_id: BTreeMap<u32, PdId>,
    /// Authoritative PD list, missing and failed PDs included. Do not read it
    /// back from a PD: one that was away or failed can hold an older list, and
    /// `manifest_gen` counts per PD, so it does not tell which list is newer.
    pub pd_list: Vec<PoolPdEntry>,
    /// Health status keyed by PdId. Every PD declared in pool's pd_list has
    /// an entry. Set to `Healthy` if the PD is in `pds`, `Failed` otherwise.
    pub pd_health: BTreeMap<PdId, PdHealth>,
    /// PDs currently being drained (P7). Treated like Failed PDs by
    /// `Pool::rebuild_ld` / `Pool::drain_pd` so members get migrated off.
    pub draining: std::collections::BTreeSet<PdId>,
    /// Authoritative LD list, mirrored on every PD's manifest.
    pub ld_list: LdList,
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
    pub targets_by_set: Vec<Option<SetRebuild>>,
    /// Set true if any shadow write failed (shadow PD died mid-rebuild). Worker
    /// + foreground stop write-forwarding; Phase C aborts the descriptor swap.
    pub aborted: AtomicBool,
}

pub(crate) struct SetRebuild {
    /// Count of set-stripes fully backfilled: stripes `[0, cursor)` are done in
    /// the shadow and kept current by foreground write-forward. Monotone, only
    /// advanced by the worker under the shared stripe lock.
    pub cursor: AtomicU64,
    pub shadows: Vec<ShadowTarget>,
}

pub(crate) struct ShadowTarget {
    /// Member position within the set (`0..set_size`).
    pub pos_in_set: usize,
    pub pd: Arc<PhysicalDisk>,
    pub chunklet_index: u32,
    /// `Some((src_pd, src_idx))` for a data-rebalance move: Phase B backfills by
    /// COPYING the healthy source chunklet instead of reconstructing from the
    /// set. `None` for a rebuild (source member is gone → reconstruct). The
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
    /// Sender end of the pool's fast-isolation channel, handed to each inner LD
    /// via `attach_shared` so an inline-degraded write can report the failed
    /// member without touching any pool lock on the hot path.
    pub suspect_tx: Sender<SuspectMember>,
    epoch: AtomicU64,
    dropped: AtomicBool,
}

impl LdRuntime {
    /// `lock_group_shift` groups consecutive keys onto one bucket in BOTH lock
    /// tables — see [`StripeLockTable`] for why, and [`build_ld_runtime`] for how
    /// it is chosen. Both tables must use the same shift: they are keyed in
    /// different spaces but a batch pays each one's footprint, and the whole point
    /// is to bound that footprint.
    pub fn new(suspect_tx: Sender<SuspectMember>, lock_group_shift: u32) -> Self {
        Self {
            io_lock: RwLock::new(()),
            range_locks: StripeLockTable::with_group_shift(lock_group_shift),
            stripe_locks: Arc::new(StripeLockTable::with_group_shift(lock_group_shift)),
            unlocked_reads: AtomicBool::new(false),
            rebuild: new_rebuild_cell(),
            suspect_tx,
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
    suspect_tx: &Sender<SuspectMember>,
    overrides: &LockGroupOverrides,
) -> BTreeMap<LdId, Arc<LdRuntime>> {
    ld_list
        .lds
        .iter()
        .map(|desc| {
            let shift = lock_group_shift_for_ld(desc.id, desc.raid_level, overrides);
            (desc.id, Arc::new(LdRuntime::new(suspect_tx.clone(), shift)))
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

        let (suspect_tx, suspect_rx) = crossbeam_channel::unbounded();
        Ok(Arc::new(Self {
            pool_id,
            state: RwLock::new(PoolState {
                pd_health: pds.keys().map(|id| (*id, PdHealth::Healthy)).collect(),
                pds,
                pd_seq_to_id,
                pd_list,
                draining: std::collections::BTreeSet::new(),
                ld_list: LdList::default(),
                ld_runtime: BTreeMap::new(),
                cpg_list: cpg::CpgList::default(),
                last_reconciliation_count: 0,
                last_fsck_reclaimed: 0,
            }),
            manifest_lock: Mutex::new(()),
            suspect_tx,
            suspect_rx,
            // A fresh pool has no LDs yet; `create_ld` takes the per-level
            // default. The overrides ride the OPEN that follows.
            lock_group_overrides: LockGroupOverrides::new(),
        }))
    }

    /// Open an existing pool from a list of devices.
    ///
    /// Cross-checks: all PDs share the same `pool_id`; `pd_seq` values are
    /// dense & unique. Quorum repair (e.g., one PD lagging behind) is a
    /// Phase 7 task — for now we enforce strict consistency and reject the
    /// open if it fails.
    pub fn open(devices: Vec<RawDevice>) -> ChunkletResult<Arc<Self>> {
        Self::open_with_lock_group_overrides(devices, LockGroupOverrides::new())
    }

    /// [`Pool::open`] with per-LD lock-group-shift overrides. See
    /// [`LockGroupOverrides`] for why this is an open-time parameter and not a
    /// setter.
    pub fn open_with_lock_group_overrides(
        devices: Vec<RawDevice>,
        lock_group_overrides: LockGroupOverrides,
    ) -> ChunkletResult<Arc<Self>> {
        validate_lock_group_overrides(&lock_group_overrides)?;
        if devices.is_empty() {
            return Err(ChunkletError::Config("open: no devices".into()));
        }
        // Claim the devices before reading their superblocks, so a second
        // opener (or a still-running engine) is rejected instead of ending up
        // with a duplicate in-memory pool that races on the on-disk manifest.
        lock_devices_exclusive(&devices)?;

        let mut opened: Vec<Arc<PhysicalDisk>> = Vec::with_capacity(devices.len());
        for raw in devices {
            opened.push(PhysicalDisk::open(raw)?);
        }

        let pool_id = majority_pool_id(&opened)?;
        let mut pds = BTreeMap::new();
        let mut seqs = BTreeSet::new();
        let mut pd_seq_to_id = BTreeMap::new();
        let mut declared_count: Option<u32> = None;
        // Pick the LD/CPG view from the PD with the highest manifest_gen.
        let mut best_view: Option<(u64, Vec<u8>, Vec<u8>)> = None;
        let mut best_pd_list: Option<(u64, Vec<PoolPdEntry>)> = None;

        for pd in opened {
            if pd.pool_id() != pool_id {
                return Err(ChunkletError::PoolMismatch(format!(
                    "PD {} declares pool {}, expected {}",
                    pd.pd_id(),
                    pd.pool_id(),
                    pool_id
                )));
            }
            let info = pd.info();
            let (body, _, gen) = pd.snapshot();
            match declared_count {
                None => {
                    declared_count = Some(body.pool_pd_count);
                }
                Some(c) if c != body.pool_pd_count => {
                    return Err(ChunkletError::PoolMismatch(format!(
                        "PD {} reports pool_pd_count={}, expected {}",
                        info.pd_id, body.pool_pd_count, c
                    )));
                }
                _ => {}
            }
            if !seqs.insert(info.pd_seq_in_pool) {
                return Err(ChunkletError::PoolMismatch(format!(
                    "duplicate pd_seq {} on PD {}",
                    info.pd_seq_in_pool, info.pd_id
                )));
            }
            match &best_view {
                Some((best_gen, _, _)) if *best_gen >= gen => {}
                _ => {
                    best_view = Some((gen, body.ld_list_bytes.clone(), body.cpg_list_bytes.clone()))
                }
            }
            match &best_pd_list {
                Some((best_gen, _)) if *best_gen >= gen => {}
                _ => best_pd_list = Some((gen, body.pd_list.clone())),
            }
            pd_seq_to_id.insert(info.pd_seq_in_pool, info.pd_id);
            pds.insert(info.pd_id, pd);
        }

        let actual_count = pds.len() as u32;
        if let Some(declared) = declared_count {
            if declared != actual_count {
                return Err(ChunkletError::PoolMismatch(format!(
                    "pool_pd_count={} but {} PDs opened",
                    declared, actual_count
                )));
            }
        }
        let declared_pd_list = best_pd_list.map(|(_, list)| list).unwrap_or_default();
        let pd_flags: BTreeMap<PdId, u32> = declared_pd_list
            .iter()
            .map(|entry| (entry.pd_id, entry.flags))
            .collect();
        for i in 0..actual_count {
            if !pd_seq_to_id.contains_key(&i) {
                return Err(ChunkletError::PoolMismatch(format!(
                    "missing pd_seq {} (pool has {} PDs)",
                    i, actual_count
                )));
            }
        }

        let (ld_list, cpg_list) = match best_view {
            Some((_, ld_bytes, cpg_bytes)) => (
                LdList::decode(&ld_bytes)?,
                cpg::CpgList::decode(&cpg_bytes)?,
            ),
            None => (LdList::default(), cpg::CpgList::default()),
        };

        let reconciled = forward_reconcile_bitmaps(&ld_list, &pds)?;
        reclaim_orphan_migrating(&ld_list, &pds)?;
        // Pool::open is strict (declared == actual ⇒ no missing PD): the
        // in-memory ld_list is authoritative, so reverse-reconcile is SAFE here
        // (never in open_with_missing — see fsck.rs authority note). Reclaims
        // Used-but-unreferenced orphans (rebuilt-away members left on a returned
        // disk, drop_ld half-commits).
        let fsck_reclaimed: usize = fsck::reverse_reconcile_bitmaps(&ld_list, &pds)?
            .values()
            .map(|&n| n as usize)
            .sum();

        let (suspect_tx, suspect_rx) = crossbeam_channel::unbounded();
        Ok(Arc::new(Self {
            pool_id,
            state: RwLock::new(PoolState {
                pd_health: pds
                    .keys()
                    .map(|id| {
                        let health = if pd_flags
                            .get(id)
                            .map(|flags| flags & crate::superblock::pool_pd_flags::FAILED != 0)
                            .unwrap_or(false)
                        {
                            PdHealth::Failed
                        } else {
                            PdHealth::Healthy
                        };
                        (*id, health)
                    })
                    .collect(),
                pds,
                pd_seq_to_id,
                pd_list: declared_pd_list,
                draining: std::collections::BTreeSet::new(),
                ld_runtime: build_ld_runtime(&ld_list, &suspect_tx, &lock_group_overrides),
                ld_list,
                cpg_list,
                last_reconciliation_count: reconciled,
                last_fsck_reclaimed: fsck_reclaimed,
            }),
            manifest_lock: Mutex::new(()),
            suspect_tx,
            suspect_rx,
            lock_group_overrides,
        }))
    }

    /// Open an existing pool but tolerate missing PDs.
    ///
    /// Useful for degraded operation: pass in only the live device paths;
    /// the pool will reconstruct the view via the manifests on those PDs
    /// and mark the absent PDs as `Failed`. Reads to LD members on Failed
    /// PDs are routed through the LD's reconstruct path (Mirror copies,
    /// Raid5/6 parity); writes to those positions error until
    /// `Pool::rebuild_ld` swaps the member onto a spare.
    ///
    /// At least one device must be provided. The pool_id is taken from the
    /// majority of opened PDs; if the opened set is too small to form a
    /// majority of the declared pool_pd_count, this returns
    /// `PoolMismatch` (no quorum).
    pub fn open_with_missing(devices: Vec<RawDevice>) -> ChunkletResult<Arc<Self>> {
        Self::open_with_missing_and_lock_group_overrides(devices, LockGroupOverrides::new())
    }

    /// [`Pool::open_with_missing`] with per-LD lock-group-shift overrides. See
    /// [`LockGroupOverrides`].
    pub fn open_with_missing_and_lock_group_overrides(
        devices: Vec<RawDevice>,
        lock_group_overrides: LockGroupOverrides,
    ) -> ChunkletResult<Arc<Self>> {
        validate_lock_group_overrides(&lock_group_overrides)?;
        if devices.is_empty() {
            return Err(ChunkletError::Config(
                "open_with_missing: no devices".into(),
            ));
        }
        // Same cross-process guard as `open`: degraded opens still take
        // exclusive ownership of the PDs they can reach.
        lock_devices_exclusive(&devices)?;

        let mut opened: Vec<Arc<PhysicalDisk>> = Vec::with_capacity(devices.len());
        for raw in devices {
            opened.push(PhysicalDisk::open(raw)?);
        }

        let pool_id = majority_pool_id(&opened)?;
        let mut pds = BTreeMap::new();
        let mut declared_count: Option<u32> = None;
        let mut declared_pd_list: Option<Vec<PoolPdEntry>> = None;
        let mut declared_pd_list_gen: u64 = 0;
        let mut best_view: Option<(u64, Vec<u8>, Vec<u8>)> = None;
        let mut best_view_gen: u64 = 0;

        for pd in opened {
            if pd.pool_id() != pool_id {
                return Err(ChunkletError::PoolMismatch(format!(
                    "PD {} declares pool {}, expected {}",
                    pd.pd_id(),
                    pd.pool_id(),
                    pool_id
                )));
            }
            let info = pd.info();
            let (body, _, gen) = pd.snapshot();
            match declared_count {
                None => {
                    declared_count = Some(body.pool_pd_count);
                }
                Some(c) if c != body.pool_pd_count => {
                    return Err(ChunkletError::PoolMismatch(format!(
                        "PD {} reports pool_pd_count={}, expected {}",
                        info.pd_id, body.pool_pd_count, c
                    )));
                }
                _ => {}
            }
            if best_view.is_none() || gen > best_view_gen {
                best_view = Some((gen, body.ld_list_bytes.clone(), body.cpg_list_bytes.clone()));
                best_view_gen = gen;
            }
            if declared_pd_list.is_none() || gen > declared_pd_list_gen {
                declared_pd_list = Some(body.pd_list.clone());
                declared_pd_list_gen = gen;
            }
            pds.insert(info.pd_id, pd);
        }

        let declared_count = declared_count.expect("at least one PD opened");
        let declared_pd_list = declared_pd_list.expect("at least one PD opened");

        // Quorum for pool_id: opened set must be at least majority of declared.
        let need_quorum = (declared_count as usize) / 2 + 1;
        if pds.len() < need_quorum {
            return Err(ChunkletError::PoolMismatch(format!(
                "open_with_missing: opened {} of {} PDs, need {} for quorum",
                pds.len(),
                declared_count,
                need_quorum
            )));
        }

        let mut pd_seq_to_id = BTreeMap::new();
        let mut pd_health = BTreeMap::new();
        // Walk the declared pd_list. Live PDs go to Healthy unless the
        // manifest says they were administratively failed; missing entries
        // are Failed.
        for entry in &declared_pd_list {
            pd_seq_to_id.insert(entry.pd_seq, entry.pd_id);
            if !pds.contains_key(&entry.pd_id)
                || entry.flags & crate::superblock::pool_pd_flags::FAILED != 0
            {
                pd_health.insert(entry.pd_id, PdHealth::Failed);
            } else {
                pd_health.insert(entry.pd_id, PdHealth::Healthy);
            }
        }

        let (ld_list, cpg_list) = match best_view {
            Some((_, ld_bytes, cpg_bytes)) => (
                LdList::decode(&ld_bytes)?,
                cpg::CpgList::decode(&cpg_bytes)?,
            ),
            None => (LdList::default(), cpg::CpgList::default()),
        };

        let reconciled = forward_reconcile_bitmaps(&ld_list, &pds)?;
        reclaim_orphan_migrating(&ld_list, &pds)?;
        // NO reverse-reconcile here: open_with_missing may run with a missing
        // PD, so the in-memory ld_list is not guaranteed authoritative and a
        // Used-but-locally-unreferenced chunklet could still be referenced by an
        // absent higher-gen descriptor. Freeing it would be data loss.
        let fsck_reclaimed: usize = 0;

        let (suspect_tx, suspect_rx) = crossbeam_channel::unbounded();
        Ok(Arc::new(Self {
            pool_id,
            state: RwLock::new(PoolState {
                pds,
                pd_seq_to_id,
                pd_list: declared_pd_list,
                pd_health,
                draining: std::collections::BTreeSet::new(),
                ld_runtime: build_ld_runtime(&ld_list, &suspect_tx, &lock_group_overrides),
                ld_list,
                cpg_list,
                last_reconciliation_count: reconciled,
                last_fsck_reclaimed: fsck_reclaimed,
            }),
            manifest_lock: Mutex::new(()),
            suspect_tx,
            suspect_rx,
            lock_group_overrides,
        }))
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

    /// Public read accessor for PD health. Phase 5 only ever returns
    /// `Healthy` or `Failed` — the latter only set by `open_with_missing`.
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

    /// Add a new blank PD to the pool. Initializes the PD with the current
    /// pool view, then bumps every existing PD's manifest to include the new
    /// entry. Works on a degraded pool: missing and failed PDs keep their entry,
    /// and the new PD takes a seq none of them uses.
    pub fn admit(&self, raw: RawDevice, cfg: PoolConfig) -> ChunkletResult<PdId> {
        let _commit = self.manifest_lock.lock();
        // A newly admitted PD becomes a live pool member — lock it too so no
        // other process can grab the same device out from under us.
        lock_devices_exclusive(std::slice::from_ref(&raw))?;

        let new_pd_id = PdId::new_v4();
        let (mut new_pd_list, failed) = {
            let s = self.state.read();
            (s.pd_list.clone(), s.failed_pds())
        };
        let new_pd_seq = new_pd_list
            .iter()
            .map(|e| e.pd_seq + 1)
            .max()
            .unwrap_or(0);
        new_pd_list.push(PoolPdEntry {
            pd_id: new_pd_id,
            pd_seq: new_pd_seq,
            flags: 0,
        });

        let (current_ld_bytes, current_cpg_bytes) = {
            let s = self.state.read();
            (s.ld_list.encode()?, s.cpg_list.encode()?)
        };

        let new_pd = PhysicalDisk::init(
            raw,
            self.pool_id,
            new_pd_id,
            new_pd_seq,
            new_pd_list.len() as u32,
            new_pd_list.clone(),
            cfg.spare_pct,
            current_ld_bytes,
            current_cpg_bytes,
        )?;
        // Inherit the backend from any existing PD so the new member
        // matches the rest of the pool's IO discipline.
        if let Some(existing_pd) = self.state.read().pds.values().next() {
            new_pd.set_backend(existing_pd.backend());
        }

        self.commit_pd_list(&new_pd_list, &failed)?;

        let mut s = self.state.write();
        s.pds.insert(new_pd_id, new_pd);
        s.set_pd_list(new_pd_list);
        s.pd_health.insert(new_pd_id, PdHealth::Healthy);
        Ok(new_pd_id)
    }

    /// Write `list` (with the count and the PD's own seq that follow from it) to
    /// every attached PD in it. The caller holds `manifest_lock` and publishes
    /// the list in `PoolState` afterwards.
    ///
    /// On the PDs in `best_effort` — the failed ones, which may be dead disks
    /// still attached — an error is only logged: giving up there would leave the
    /// healthy PDs with two different lists, and no open accepts two PD counts.
    pub(crate) fn commit_pd_list(
        &self,
        list: &[PoolPdEntry],
        best_effort: &BTreeSet<PdId>,
    ) -> ChunkletResult<()> {
        let pds = self.state.read().pds.clone();
        for (pd_id, pd) in &pds {
            let Some(entry) = list.iter().find(|e| e.pd_id == *pd_id) else {
                continue;
            };
            let res = pd.commit_manifest(|body, _bitmap| {
                body.pd_list = list.to_vec();
                body.pool_pd_count = list.len() as u32;
                body.pd_seq_in_pool = entry.pd_seq;
                Ok(())
            });
            if let Err(e) = res {
                if !best_effort.contains(pd_id) {
                    return Err(e);
                }
                tracing::warn!(
                    "pd_list commit to failed PD {} did not land ({}); the healthy PDs carry it",
                    pd_id,
                    e
                );
            }
        }
        Ok(())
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

    pub fn pd_by_seq(&self, seq: u32) -> Option<Arc<PhysicalDisk>> {
        let s = self.state.read();
        s.pd_seq_to_id
            .get(&seq)
            .and_then(|id| s.pds.get(id))
            .cloned()
    }

    /// Number of bitmap entries forward-reconciliation fixed during the last
    /// `Pool::open` / `Pool::open_with_missing` call. 0 on a clean open;
    /// non-zero indicates a prior cross-PD `commit_manifest` loop didn't
    /// fully land. Mainly for tests + diagnostics.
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
                .filter(|desc| {
                    desc.members
                        .iter()
                        .any(|m| m.pd == pd_id && m.chunklet_index == chunklet_index)
                })
                .filter_map(|desc| {
                    s.ld_runtime
                        .get(&desc.id)
                        .cloned()
                        .map(|runtime| (desc.id, runtime))
                })
                .collect::<Vec<_>>();
            affected.sort_by_key(|(ld_id, _)| *ld_id);
            (pd, affected)
        };
        let _io_guards = affected
            .iter()
            .map(|(_, runtime)| runtime.io_lock.write())
            .collect::<Vec<_>>();
        pd.commit_manifest(move |_body, bitmap| {
            bitmap.set(chunklet_index, crate::types::ChunkletState::Bad)
        })?;
        for (_, runtime) in &affected {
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
        if is_drained {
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

/// Simple-majority vote for pool_id across the opened PDs. Threshold is
/// `floor(N/2) + 1` of the SET WE OPENED (not of the declared pool size —
/// that quorum is enforced separately by `Pool::open_with_missing` against
/// `body.pool_pd_count`). For `Pool::open` the opened set must equal the
/// declared count anyway, so the two checks coincide.
///
/// Returns `PoolMismatch` if no pool_id reaches the threshold (e.g.
/// devices from two different pools accidentally mixed).
fn majority_pool_id(pds: &[Arc<PhysicalDisk>]) -> ChunkletResult<PoolId> {
    let mut counts: BTreeMap<PoolId, usize> = BTreeMap::new();
    for pd in pds {
        *counts.entry(pd.pool_id()).or_insert(0) += 1;
    }
    let need = pds.len() / 2 + 1;
    counts
        .into_iter()
        .find(|(_, count)| *count >= need)
        .map(|(id, _)| id)
        .ok_or_else(|| ChunkletError::PoolMismatch("no pool_id majority".into()))
}

/// Forward bitmap reconciliation: walk every loaded LD descriptor and ensure
/// the chunklet referenced by each member is marked `Used` on its owning PD.
///
/// Cross-PD `commit_manifest` loops in `create_ld` / `commit_rebuild` /
/// `drop_ld` / etc. are not atomic. If best-view at open time picks a higher-
/// gen PD that records a new descriptor while a sibling PD lagged behind on
/// its bitmap update, the result is "descriptor says chunklet X is mine"
/// but bitmap says Free. Untouched, the allocator could later hand X out
/// to a different LD → double-allocation.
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
                None => continue, // member's PD missing — Phase-7 quorum repair territory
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
/// `forward_reconcile_bitmaps` in both `Pool::open` and `open_with_missing`.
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
            if info.pd_seq_in_pool < 2 {
                assert_eq!(gen, 2);
            } else {
                assert_eq!(gen, 1);
            }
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
