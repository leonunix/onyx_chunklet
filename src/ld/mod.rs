//! Logical disk layer.
//!
//! An `LogicalDisk` is a linear virtual block device built from one or more
//! chunklets. Each variant (Plain, Mirror, Raid5, Raid6) implements the trait
//! with its own encoding / striping / parity logic but exposes the same
//! `read_at` / `write_at` shape to upstream callers.
//!
//! # Concurrency
//!
//! Each LD is wrapped in `RwLock<LdState>`:
//! - `read_at` / `write_at` take `read()` so multiple stripes / chunklet IOs
//!   can run in parallel.
//! - `rebuild` / `drop` (Phase 5+) take `write()` to ensure no in-flight IO
//!   races with member-set mutations.

pub mod degrade;
pub mod descriptor;
pub mod gf256;
pub mod mirror;
pub mod parity;
pub mod plain;
pub mod raid0;
pub mod raid5;
pub mod raid6;

pub use descriptor::{LdDescriptor, LdList};
pub use mirror::LdMirror;
pub use plain::LdPlain;
pub use raid0::LdRaid0;
pub use raid5::LdRaid5;
pub use raid6::LdRaid6;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::error::{ChunkletError, ChunkletResult};
use crate::pd::PhysicalDisk;
use crate::types::{LdId, BLOCK_SIZE};

/// Hashed stripe locks shared by foreground IO, rebuild, and checkpoint page
/// writes. A 4 MiB batch contains 1024 distinct 4 KiB stripes; with the old
/// 1024-bucket table that batch locked every bucket and serialized all otherwise
/// disjoint callers. 64K keeps collision probability low for bounded batches
/// while adding only a few MiB across the live LD/runtime lock tables.
const STRIPE_LOCK_BUCKETS: usize = 64 * 1024;
// `StripeLockTable::bucket` derives its shift from `trailing_zeros`.
const _: () = assert!(STRIPE_LOCK_BUCKETS.is_power_of_two());

// `StripWrite` and the cross-PD batched-write submission helper live in
// `src/io/backend.rs` now (selectable between SyncBackend and
// UringBackend per Pool). Re-export so existing `use crate::ld::{...,
// StripWrite}` import sites keep working.
pub(crate) use crate::io::backend::{
    submit_strip_reads as parallel_strip_reads, submit_strip_writes_detailed, StripRead, StripWrite,
};

pub fn healthy_pd_map(
    pds: &std::collections::BTreeMap<crate::types::PdId, Arc<PhysicalDisk>>,
) -> std::collections::BTreeMap<crate::types::PdId, crate::pool::PdHealth> {
    pds.keys()
        .map(|pd| (*pd, crate::pool::PdHealth::Healthy))
        .collect()
}

/// Minimal per-member reconstruct surface the online-rebuild Phase B backfill
/// needs, so it can drive Mirror / Raid5 / Raid6 through one generic loop
/// (`Box<dyn ReconstructEngine>`). Each redundant LD already has these inherent
/// methods; the impls just delegate.
pub(crate) trait ReconstructEngine: Send + Sync {
    fn strip_bytes(&self) -> u64;
    fn stripes_per_chunklet(&self) -> u64;
    fn reconstruct_member_strip(
        &self,
        failed_member_idx: usize,
        in_chunklet_off: u64,
        out: &mut [u8],
    ) -> ChunkletResult<()>;
}

/// Outcome of [`LogicalDisk::try_read_many_healthy`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HealthyRead {
    /// Every byte was read straight from its strip; nothing needed parity.
    Done,
    /// Some segment would need a reconstruct (open-failed member, or a runtime
    /// read fault). The buffers may be partially filled; read them again on
    /// the locked path.
    NeedsLock,
    /// This LD has no healthy-only read path.
    Unsupported,
}

/// Public interface every LD implementation exposes.
pub trait LogicalDisk: Send + Sync {
    fn id(&self) -> LdId;

    /// Total user-addressable bytes on this LD (excludes per-chunklet headers,
    /// parity overhead, etc.).
    fn capacity_bytes(&self) -> u64;

    /// Block size for reads/writes; always 4 KiB for now.
    fn block_size(&self) -> usize;

    /// RAID strip size (bytes). Upstream packers should align writes to
    /// multiples of `strip_size` to hit the full-stripe fast path.
    /// For `LdPlain` this is the PD block size — there is no parity penalty.
    fn strip_size(&self) -> usize;

    /// Read exactly `buf.len()` bytes from `offset`. `offset` and `buf.len()`
    /// must be `block_size()`-aligned.
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> ChunkletResult<()>;

    /// Read multiple independent aligned buffers. Default fallback is a
    /// simple loop; LDs/backends with real batching can override it.
    fn read_many_at(&self, ops: &mut [(u64, &mut [u8])]) -> ChunkletResult<()> {
        for (offset, buf) in ops {
            self.read_at(*offset, buf)?;
        }
        Ok(())
    }

    /// Read `ops` like [`Self::read_many_at`], but ONLY from the strips that
    /// hold the bytes: no segment may be rebuilt from parity. Bails with
    /// [`HealthyRead::NeedsLock`] instead of reconstructing, and leaves `ops`
    /// usable for a second read.
    ///
    /// This is what lets a read skip the pool's outer range lock: on a parity
    /// LD the read side of that lock exists only so a reconstruct sees a
    /// consistent stripe, and a read that reconstructs nothing touches no byte
    /// any other caller's write touches unless the caller itself reads bytes it
    /// is concurrently writing. Default: [`HealthyRead::Unsupported`].
    fn try_read_many_healthy(&self, _ops: &mut [(u64, &mut [u8])]) -> ChunkletResult<HealthyRead> {
        Ok(HealthyRead::Unsupported)
    }

    /// Write exactly `buf.len()` bytes at `offset`. Same alignment rules.
    fn write_at(&self, offset: u64, buf: &[u8]) -> ChunkletResult<()>;

    /// Write multiple independent aligned buffers. Default fallback is a
    /// simple loop; mirror/striped LDs can override to fan out one backend
    /// batch across many user writes.
    fn write_many_at(&self, ops: &[(u64, &[u8])]) -> ChunkletResult<()> {
        for (offset, buf) in ops {
            self.write_at(*offset, buf)?;
        }
        Ok(())
    }

    /// Make every prior `write_at` / `write_many_at` durable.
    ///
    /// `write_at` issues O_DIRECT `pwrite`s to the member PDs. `flush` is the
    /// persistence barrier used by upstream durability gates (onyx's LV2
    /// ack-after-durable, metadb checkpoint sync). Implementations fan
    /// `PhysicalDisk::sync()` out across the LD's distinct member PDs. A PD
    /// explicitly reported by Linux as `write through` needs no additional
    /// cache command because write completion is already durable; unknown and
    /// write-back devices retain the explicit sync. Degraded (absent) members
    /// are skipped, their data being reconstructed on read.
    fn flush(&self) -> ChunkletResult<()>;
}

/// Fan `PhysicalDisk::sync()` out across the distinct member PDs of an LD.
///
/// Multiple chunklets of one LD can live on the same PD, so each PD is synced
/// at most once per call. `None` members (failed PD / scrub-quarantined
/// chunklet) are skipped — a redundant LD reconstructs them on read, and a
/// non-redundant LD would already have errored on the write that preceded
/// this flush. Shared by every `LogicalDisk::flush` implementation.
pub(crate) fn flush_members(members: &[Option<Arc<PhysicalDisk>>]) -> ChunkletResult<()> {
    let mut seen: Vec<crate::types::PdId> = Vec::new();
    let mut pds = Vec::new();
    for pd in members.iter().flatten() {
        let id = pd.pd_id();
        if seen.contains(&id) {
            continue;
        }
        seen.push(id);
        pds.push(pd.clone());
    }
    crate::io::backend::submit_pd_flushes(&pds)
}

pub(crate) struct StripeLockTable {
    buckets: Vec<RwLock<()>>,
    /// Keys are grouped by `key >> group_shift` before hashing, so a run of
    /// contiguous keys takes ONE bucket instead of one each. `0` = no grouping
    /// (one bucket per key, the historical mapping).
    ///
    /// This exists because a batch holds every one of its buckets for the WHOLE
    /// call, so two concurrent batches of N keys are disjoint only with
    /// probability `exp(-N^2/STRIPE_LOCK_BUCKETS)` — and ANY single overlap
    /// serializes both calls end to end. Box-measured 2026-08-14 on nvme-box:
    /// onyx's LV3 flusher hands in 272 stripes per call (1632 block keys to the
    /// outer range table), so `write_keys` took ~272 of 65536 buckets, P(disjoint)
    /// fell to 32 %, and the `lock` phase went 0.045 -> 5.669 ms/call (126x) for
    /// only a 4x key increase. `chunklet-perf` at 67 stripes/call sits at 93 %
    /// disjoint and scales to 24 concurrent callers — that gap WAS the gap between
    /// chunklet's own numbers and onyx's LV3 drain.
    ///
    /// Grouping is always SAFE: mapping more keys onto one bucket can only add
    /// exclusion, never remove it. What it trades away is false sharing between
    /// neighbouring keys, which is why it is opt-in per LD
    /// ([`crate::pool::build_ld_runtime`]) — a sequential-append log like onyx's
    /// LV2 ring writes adjacent keys from independent callers and must stay
    /// ungrouped, or grouping would serialize the ack path.
    group_shift: u32,
    /// `group + 1` of the batch that last took each bucket EXCLUSIVELY (`0` =
    /// never). Read only when a batch finds its bucket held, to tell the two
    /// causes of a batch-vs-batch wait apart: the holder is in the SAME group
    /// (neighbouring keys — grouping granularity, or a true overlap) or in a
    /// DIFFERENT one that merely hashed to the same bucket (aliasing). They want
    /// opposite fixes: finer groups vs more buckets.
    owner_group: Vec<AtomicU64>,
    contention: LockContention,
}

/// Why a batched exclusive acquisition had to wait. See [`LockContentionStats`].
#[derive(Default)]
struct LockContention {
    write_calls: AtomicU64,
    write_buckets: AtomicU64,
    same_group: AtomicU64,
    same_group_ns: AtomicU64,
    alias: AtomicU64,
    alias_ns: AtomicU64,
    reader: AtomicU64,
    reader_ns: AtomicU64,
}

/// Cumulative contention of one lock table's batched exclusive acquisitions
/// (`write_keys` / `write_key_range`). Difference two snapshots.
///
/// Each contended bucket is classified once, at the moment its `try_write`
/// fails, by who holds it: a writer whose recorded group equals ours
/// (`same_group`), a writer in another group (`alias`), or no writer — readers,
/// or a holder that released between the probe and the classification
/// (`reader`). The classification reads the holder's group without
/// synchronizing with it, so it is a census, not a proof; the `_ns` fields are
/// the wait for that bucket alone, so a batch that queues on several buckets
/// splits its wait across them.
#[derive(Clone, Copy, Debug, Default)]
pub struct LockContentionStats {
    pub write_calls: u64,
    /// Buckets those calls took after dedup — the footprint.
    pub write_buckets: u64,
    pub same_group: u64,
    pub same_group_ns: u64,
    pub alias: u64,
    pub alias_ns: u64,
    pub reader: u64,
    pub reader_ns: u64,
}

impl LockContention {
    fn snapshot(&self) -> LockContentionStats {
        let g = |c: &AtomicU64| c.load(Ordering::Relaxed);
        LockContentionStats {
            write_calls: g(&self.write_calls),
            write_buckets: g(&self.write_buckets),
            same_group: g(&self.same_group),
            same_group_ns: g(&self.same_group_ns),
            alias: g(&self.alias),
            alias_ns: g(&self.alias_ns),
            reader: g(&self.reader),
            reader_ns: g(&self.reader_ns),
        }
    }
}

impl StripeLockTable {
    /// One bucket per key — the historical mapping. Used by every LD's own
    /// fallback table and by callers with no batching.
    pub(crate) fn new() -> Self {
        Self::with_group_shift(0)
    }

    pub(crate) fn with_group_shift(group_shift: u32) -> Self {
        Self {
            buckets: (0..STRIPE_LOCK_BUCKETS).map(|_| RwLock::new(())).collect(),
            group_shift,
            owner_group: (0..STRIPE_LOCK_BUCKETS)
                .map(|_| AtomicU64::new(0))
                .collect(),
            contention: LockContention::default(),
        }
    }

    pub(crate) fn contention_stats(&self) -> LockContentionStats {
        self.contention.snapshot()
    }

    /// Exclusive acquisition of `(bucket, group)` pairs, ascending by bucket and
    /// deduplicated — the shared body of every batched write acquisition, so
    /// they all keep one global order AND one contention census.
    fn write_buckets(&self, mut buckets: Vec<(usize, u64)>) -> Vec<RwLockWriteGuard<'_, ()>> {
        buckets.sort_unstable();
        buckets.dedup_by_key(|(bucket, _)| *bucket);
        let c = &self.contention;
        c.write_calls.fetch_add(1, Ordering::Relaxed);
        c.write_buckets
            .fetch_add(buckets.len() as u64, Ordering::Relaxed);
        buckets
            .into_iter()
            .map(|(bucket, group)| {
                let lock = &self.buckets[bucket];
                let guard = match lock.try_write() {
                    Some(guard) => guard,
                    None => {
                        let (count, ns) = if !lock.is_locked_exclusive() {
                            (&c.reader, &c.reader_ns)
                        } else if self.owner_group[bucket].load(Ordering::Relaxed)
                            == group.wrapping_add(1)
                        {
                            (&c.same_group, &c.same_group_ns)
                        } else {
                            (&c.alias, &c.alias_ns)
                        };
                        // Counted before the wait, so the census is visible
                        // while the holder still holds.
                        count.fetch_add(1, Ordering::Relaxed);
                        let started = std::time::Instant::now();
                        let guard = lock.write();
                        ns.fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
                        guard
                    }
                };
                self.owner_group[bucket].store(group.wrapping_add(1), Ordering::Relaxed);
                guard
            })
            .collect()
    }

    /// Key -> bucket. Grouping happens BEFORE the mix so a contiguous run
    /// collapses to one bucket while groups stay well distributed; the mix also
    /// keeps distinct RAID sets apart in the `(set_idx << 32) | stripe` key space.
    ///
    /// ⚠ Every acquisition helper must route through here. A caller that mapped
    /// the same key to a different bucket than another caller would exclude on
    /// different buckets, i.e. not exclude at all.
    fn bucket(&self, key: u64) -> usize {
        let group = key >> self.group_shift;
        // Fibonacci hashing — the HIGH bits of the product, not the low ones.
        // Taking the low bits is blind to low-order zeros in the input, and
        // grouping manufactures exactly those: `LdRaid6::stripe_key` is
        // `(set_idx << 32) | stripe`, so `>> 10` leaves 22 zero low bits, the
        // multiply contributes nothing to the low 16, and EVERY set's stripe 0
        // hashed to bucket 0. The old ungrouped mapping only escaped that by
        // XOR-ing in `key >> 32`, which happened to be the set index.
        // Pinned by `grouping_keeps_raid_sets_apart`.
        let mixed = group.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        (mixed >> (u64::BITS - STRIPE_LOCK_BUCKETS.trailing_zeros())) as usize
    }

    /// The shift this table was built with. Read by `Pool::lock_group_shift_of`
    /// so a caller (and a test) can confirm which policy a live LD actually got,
    /// rather than which one it asked for.
    pub(crate) fn group_shift(&self) -> u32 {
        self.group_shift
    }

    pub(crate) fn write_key(&self, key: u64) -> RwLockWriteGuard<'_, ()> {
        self.buckets[self.bucket(key)].write()
    }

    pub(crate) fn read_key_range(&self, first: u64, last: u64) -> Vec<RwLockReadGuard<'_, ()>> {
        let mut buckets: Vec<usize> = (first..=last).map(|key| self.bucket(key)).collect();
        buckets.sort_unstable();
        buckets.dedup();
        buckets
            .into_iter()
            .map(|bucket| self.buckets[bucket].read())
            .collect()
    }

    pub(crate) fn write_key_range(&self, first: u64, last: u64) -> Vec<RwLockWriteGuard<'_, ()>> {
        self.write_buckets(
            (first..=last)
                .map(|key| (self.bucket(key), key >> self.group_shift))
                .collect(),
        )
    }

    pub(crate) fn write_keys(&self, keys: &[u64]) -> Vec<RwLockWriteGuard<'_, ()>> {
        self.write_buckets(
            keys.iter()
                .map(|&key| (self.bucket(key), key >> self.group_shift))
                .collect(),
        )
    }

    /// Read-lock the union of `keys`' buckets in ONE globally-sorted batch.
    /// Mirrors `write_keys`' acquisition order exactly (same `lock_bucket`
    /// mapping, `sort_unstable` + `dedup`) so a multi-range reader and a
    /// concurrent multi-range writer always take overlapping buckets in the
    /// same order. Acquiring per-range instead (one `read_key_range` per op,
    /// each sorted only within itself) lets a reader grab buckets in a
    /// different global order than `write_keys` → AB-BA deadlock.
    pub(crate) fn read_keys(&self, keys: &[u64]) -> Vec<RwLockReadGuard<'_, ()>> {
        let mut buckets: Vec<usize> = keys.iter().copied().map(|key| self.bucket(key)).collect();
        buckets.sort_unstable();
        buckets.dedup();
        buckets
            .into_iter()
            .map(|bucket| self.buckets[bucket].read())
            .collect()
    }

    /// How many buckets a batch of `keys` would take. Lets a test assert the
    /// footprint directly, which is the property the grouping exists to bound.
    #[cfg(test)]
    pub(crate) fn footprint(&self, keys: &[u64]) -> usize {
        let mut buckets: Vec<usize> = keys.iter().copied().map(|key| self.bucket(key)).collect();
        buckets.sort_unstable();
        buckets.dedup();
        buckets.len()
    }
}

/// Group 2^10 consecutive keys per bucket for LDs that receive large batched
/// writes (RAID5/RAID6 — onyx's LV3). One group spans far more than one
/// allocator run (onyx box: `blocks_per_run` 38.6 blocks ≈ 6.4 stripes), so each
/// run collapses to a single bucket and a 272-stripe call drops from ~272 buckets
/// to ~42 — P(disjoint) 32 % -> 97 %. It stays well below one allocator region
/// (76800 blocks), so two writers served from different regions still land in
/// different groups and gain no false sharing.
pub(crate) const STRIPE_LOCK_GROUP_SHIFT_BATCHED: u32 = 10;

/// Convert the descriptor's strip-size encoding into bytes.
///
/// `0` preserves the historical default of one 4 KiB block. Non-zero strip
/// sizes must also be block-aligned and fit in a u64 shift. This keeps invalid
/// admin input from turning into tiny stripes or shift overflows inside RAID
/// mapping code.
pub(crate) fn compute_strip_bytes(strip_size_log2: u8) -> ChunkletResult<u64> {
    if strip_size_log2 == 0 {
        return Ok(BLOCK_SIZE);
    }
    if !(12..63).contains(&strip_size_log2) {
        return Err(ChunkletError::Invariant(format!(
            "strip_size_log2 must be 0 or in 12..63, got {}",
            strip_size_log2
        )));
    }
    let strip = 1u64.checked_shl(strip_size_log2 as u32).ok_or_else(|| {
        ChunkletError::Invariant(format!("invalid strip_size_log2 {}", strip_size_log2))
    })?;
    if strip % BLOCK_SIZE != 0 {
        return Err(ChunkletError::Invariant(format!(
            "strip size {} is not block-aligned to {}",
            strip, BLOCK_SIZE
        )));
    }
    Ok(strip)
}

/// Look up the `Arc<PhysicalDisk>` for each member listed in a descriptor,
/// returning a vector aligned with `desc.members`. A `None` entry means the
/// member is unavailable — either the owning PD is missing (Failed) or the
/// chunklet's bitmap state on its PD is `Bad` (quarantined by scrub).
/// LDs with redundancy (Mirror / Raid5 / Raid6) tolerate `None` entries via
/// reconstruct paths; LDs without redundancy (Plain / Raid0) return an error
/// on first IO.
pub(crate) fn resolve_members(
    pds: &std::collections::BTreeMap<crate::types::PdId, Arc<PhysicalDisk>>,
    pd_health: &std::collections::BTreeMap<crate::types::PdId, crate::pool::PdHealth>,
    desc: &LdDescriptor,
) -> ChunkletResult<Vec<Option<Arc<PhysicalDisk>>>> {
    let mut out = Vec::with_capacity(desc.members.len());
    for m in &desc.members {
        if pd_health.get(&m.pd) == Some(&crate::pool::PdHealth::Failed) {
            out.push(None);
            continue;
        }
        match pds.get(&m.pd) {
            None => out.push(None),
            Some(pd) => {
                let (_, bitmap, _) = pd.snapshot();
                let bad = bitmap
                    .get(m.chunklet_index)
                    .map(|s| s == crate::types::ChunkletState::Bad)
                    .unwrap_or(false);
                if bad {
                    out.push(None);
                } else {
                    out.push(Some(pd.clone()));
                }
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod stripe_lock_tests {
    use super::*;
    use std::collections::HashSet;

    /// The UNGROUPED table (mirror/plain — onyx's LV2 ring and metadb window)
    /// must keep spreading adjacent keys, because a ring log's concurrent
    /// appenders write neighbouring keys and must not land on one bucket.
    #[test]
    fn ungrouped_table_does_not_alias_adjacent_keys() {
        let table = StripeLockTable::new();
        let occupied: HashSet<usize> = (0..1024).map(|key| table.bucket(key)).collect();
        assert_eq!(occupied.len(), 1024, "adjacent stripes should not alias");
        assert!(
            occupied.len() * 64 <= STRIPE_LOCK_BUCKETS,
            "a 4 MiB key window must leave room for disjoint writers"
        );
    }

    /// Every input bit must reach the bucket index. The mapping is a pure runtime
    /// hash (nothing on disk depends on it), so it is free to change — but a
    /// variant that ignores some bits silently collapses independent keys onto one
    /// bucket, which is how `grouping_keeps_raid_sets_apart` first failed.
    #[test]
    fn every_key_bit_can_change_the_bucket() {
        for shift in [0, STRIPE_LOCK_GROUP_SHIFT_BATCHED] {
            let table = StripeLockTable::with_group_shift(shift);
            for bit in shift..u64::BITS {
                let base = table.bucket(0);
                let flipped = table.bucket(1u64 << bit);
                assert_ne!(
                    base, flipped,
                    "shift {shift}: bit {bit} does not reach the bucket index"
                );
            }
        }
    }

    /// The property the grouping exists for: a batch's footprint tracks how many
    /// RUNS it touches, not how many keys. This is what makes two concurrent
    /// batched writes likely to be disjoint.
    #[test]
    fn grouped_footprint_tracks_runs_not_keys() {
        let table = StripeLockTable::with_group_shift(STRIPE_LOCK_GROUP_SHIFT_BATCHED);
        let ungrouped = StripeLockTable::new();

        // The onyx box shape: ~42 scattered runs of ~39 consecutive keys each,
        // spread over one allocator region (76800 blocks).
        let runs = 42u64;
        let run_len = 39u64;
        let mut keys = Vec::new();
        for run in 0..runs {
            let base = run * (76_800 / runs);
            keys.extend(base..base + run_len);
        }
        assert_eq!(keys.len() as u64, runs * run_len);

        let grouped_footprint = table.footprint(&keys);
        assert_eq!(
            ungrouped.footprint(&keys),
            keys.len(),
            "ungrouped must take one bucket per key"
        );
        assert!(
            grouped_footprint <= runs as usize * 2,
            "grouped footprint {grouped_footprint} must track the {runs} runs, not the \
             {} keys (a run may straddle one group boundary, hence 2x)",
            keys.len()
        );
    }

    #[test]
    fn a_run_shorter_than_a_group_takes_one_bucket() {
        let table = StripeLockTable::with_group_shift(STRIPE_LOCK_GROUP_SHIFT_BATCHED);
        let group = 1u64 << STRIPE_LOCK_GROUP_SHIFT_BATCHED;
        // Anchored at a group boundary so it cannot straddle.
        let keys: Vec<u64> = (group..group + 64).collect();
        assert_eq!(table.footprint(&keys), 1);
    }

    /// `LdRaid6::stripe_key` is `(set_idx << 32) | stripe_index`. Grouping shifts
    /// that key right, so it must not merge two RAID sets onto one bucket — sets
    /// are independent redundancy groups and must stay independently lockable.
    #[test]
    fn grouping_keeps_raid_sets_apart() {
        let table = StripeLockTable::with_group_shift(STRIPE_LOCK_GROUP_SHIFT_BATCHED);
        let key = |set_idx: u64, stripe: u64| (set_idx << 32) | stripe;
        let mut seen = HashSet::new();
        for set_idx in 0..8u64 {
            assert!(
                seen.insert(table.bucket(key(set_idx, 0))),
                "set {set_idx} aliased another set's stripe 0"
            );
        }
    }

    /// The LV2 shape, which is why a mirror LD may be given a grouped table via
    /// `pool::LockGroupOverrides`: one write lane per buffer shard, each shard a
    /// disjoint 768 MiB slice, ~512 contiguous 4 KiB keys per call. Grouping must
    /// collapse the call to ~1 bucket while keeping the shards apart — otherwise
    /// bounding the footprint would just move the contention.
    #[test]
    fn grouping_bounds_a_mirror_batch_without_aliasing_shards() {
        let table = StripeLockTable::with_group_shift(STRIPE_LOCK_GROUP_SHIFT_BATCHED);
        // `LdMirror::stripe_key` is `((row * row_size + set) << 32) | strip`, so
        // one shard's run lives in one set's low 32 bits.
        let key = |set: u64, strip: u64| (set << 32) | strip;
        let shard_stride = 768 * 1024 * 1024 / 4096; // 768 MiB of 4 KiB strips
        let mut all_buckets = HashSet::new();
        for shard in 0..16u64 {
            let base = shard * shard_stride;
            let keys: Vec<u64> = (base..base + 512).map(|s| key(0, s)).collect();
            let footprint = table.footprint(&keys);
            assert!(
                footprint <= 2,
                "shard {shard}: 512 contiguous keys took {footprint} buckets (a run may \
                 straddle one group boundary, hence 2)"
            );
            for k in &keys {
                all_buckets.insert(table.bucket(*k));
            }
        }
        assert!(
            all_buckets.len() >= 16,
            "16 shards 768 MiB apart collapsed onto {} buckets — grouping would \
             manufacture contention between independent write lanes",
            all_buckets.len()
        );
    }

    /// Pins the DEFAULT policy: only the parity levels group by RAID level. A
    /// mirror LD that wants grouping gets it per-id
    /// (`pool::LockGroupOverrides`), never by regressing this.
    #[test]
    fn only_parity_levels_group_their_lock_keys() {
        use crate::RaidLevel;
        for level in [RaidLevel::Raid5, RaidLevel::Raid6] {
            assert_eq!(
                crate::pool::lock_group_shift_for(level),
                STRIPE_LOCK_GROUP_SHIFT_BATCHED,
                "{level:?} takes large batched writes and must group"
            );
        }
        for level in [RaidLevel::Plain, RaidLevel::Mirror, RaidLevel::Raid0] {
            assert_eq!(
                crate::pool::lock_group_shift_for(level),
                0,
                "{level:?} carries sequential-append traffic and must not group"
            );
        }
    }

    /// Spin until `probe` says the waiter has been classified, then release the
    /// holder. Classification is counted BEFORE the wait, so this cannot hang on
    /// a waiter that is already parked.
    fn hold_until(table: &StripeLockTable, probe: impl Fn(&LockContentionStats) -> bool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !probe(&table.contention_stats()) {
            assert!(
                std::time::Instant::now() < deadline,
                "waiter never classified"
            );
            std::thread::yield_now();
        }
    }

    /// A batch waiting on a writer of the SAME group (neighbouring keys under
    /// grouping) is counted as `same_group`, not as aliasing.
    #[test]
    fn contention_census_same_group() {
        let table = StripeLockTable::with_group_shift(STRIPE_LOCK_GROUP_SHIFT_BATCHED);
        std::thread::scope(|scope| {
            let held = table.write_keys(&[0]);
            let waiter = scope.spawn(|| drop(table.write_keys(&[1])));
            hold_until(&table, |s| s.same_group == 1);
            drop(held);
            waiter.join().unwrap();
        });
        let s = table.contention_stats();
        assert_eq!((s.same_group, s.alias, s.reader), (1, 0, 0));
        assert_eq!((s.write_calls, s.write_buckets), (2, 2));
    }

    /// Two keys of DIFFERENT groups that hash to one bucket: the wait is aliasing.
    #[test]
    fn contention_census_alias() {
        let table = StripeLockTable::with_group_shift(STRIPE_LOCK_GROUP_SHIFT_BATCHED);
        let unit = 1u64 << STRIPE_LOCK_GROUP_SHIFT_BATCHED;
        let target = table.bucket(0);
        let other = (1..)
            .map(|group| group * unit)
            .find(|&key| table.bucket(key) == target)
            .expect("64K buckets: some other group aliases bucket 0");
        std::thread::scope(|scope| {
            let held = table.write_keys(&[0]);
            let waiter = scope.spawn(|| drop(table.write_keys(&[other])));
            hold_until(&table, |s| s.alias == 1);
            drop(held);
            waiter.join().unwrap();
        });
        let s = table.contention_stats();
        assert_eq!((s.same_group, s.alias, s.reader), (0, 1, 0));
    }

    /// A batch waiting on READERS is neither: there is no writer group to compare.
    #[test]
    fn contention_census_reader() {
        let table = StripeLockTable::with_group_shift(STRIPE_LOCK_GROUP_SHIFT_BATCHED);
        std::thread::scope(|scope| {
            let held = table.read_keys(&[0]);
            let waiter = scope.spawn(|| drop(table.write_keys(&[0])));
            hold_until(&table, |s| s.reader == 1);
            drop(held);
            waiter.join().unwrap();
        });
        let s = table.contention_stats();
        assert_eq!((s.same_group, s.alias, s.reader), (0, 0, 1));
    }

    /// Uncontended batches count calls and footprint and nothing else.
    #[test]
    fn contention_census_uncontended() {
        let table = StripeLockTable::with_group_shift(0);
        drop(table.write_keys(&[1, 2, 3, 2]));
        drop(table.write_key_range(10, 13));
        let s = table.contention_stats();
        assert_eq!((s.write_calls, s.write_buckets), (2, 7));
        assert_eq!(s.same_group + s.alias + s.reader, 0);
        assert_eq!(s.same_group_ns + s.alias_ns + s.reader_ns, 0);
    }
}
