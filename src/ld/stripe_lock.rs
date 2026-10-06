//! Per-LD key lock tables: the outer range table every runtime IO takes and the
//! inner stripe table the RAID write paths and rebuild share
//! ([`crate::pool::LdRuntime`]).
//!
//! Two implementations behind one API. HASHED (default): keys map to a fixed
//! array of `RwLock`s, optionally grouped by `key >> group_shift` — O(1) per key,
//! but two callers exclude each other whenever they share a bucket, which grows
//! with footprint (aliasing) and with grouping (neighbours). EXACT
//! ([`super::exact_lock`]): callers exclude each other only when their keys
//! overlap. A table switches between them only while quiesced (no holder in
//! either), which the owning LD guarantees by holding its `io_lock` for write:
//! every acquisition happens under `io_lock.read()`.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use parking_lot::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use super::exact_lock::{ranges_from_keys, ExactGuard, ExactLocks};

/// Hashed stripe locks shared by foreground IO, rebuild, and checkpoint page
/// writes. A 4 MiB batch contains 1024 distinct 4 KiB stripes; with the old
/// 1024-bucket table that batch locked every bucket and serialized all otherwise
/// disjoint callers. 64K keeps collision probability low for bounded batches
/// while adding only a few MiB across the live LD/runtime lock tables.
const STRIPE_LOCK_BUCKETS: usize = 64 * 1024;
// `StripeLockTable::bucket` derives its shift from `trailing_zeros`.
const _: () = assert!(STRIPE_LOCK_BUCKETS.is_power_of_two());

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
    /// Use [`Self::exact`] instead of the buckets. Flipped only while quiesced
    /// ([`Self::set_exact`]).
    exact_mode: AtomicBool,
    exact: ExactLocks,
}

/// Held keys of one acquisition, from whichever implementation served it.
/// Released on drop.
#[must_use = "the keys are released when this is dropped"]
#[allow(dead_code)] // the payloads are held only for their Drop
pub(crate) enum KeyGuards<'a> {
    Write(Vec<RwLockWriteGuard<'a, ()>>),
    Read(Vec<RwLockReadGuard<'a, ()>>),
    Exact(ExactGuard<'a>),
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
    exact_waits: AtomicU64,
    exact_wait_ns: AtomicU64,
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
    /// Exact mode: batched exclusive acquisitions that waited (every one on a
    /// TRUE overlap, or FIFO behind one), and their whole wait.
    pub exact_waits: u64,
    pub exact_wait_ns: u64,
    /// Whether the table is in exact mode right now.
    pub exact_mode: bool,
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
            exact_waits: g(&self.exact_waits),
            exact_wait_ns: g(&self.exact_wait_ns),
            exact_mode: false,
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
            exact_mode: AtomicBool::new(false),
            exact: ExactLocks::default(),
        }
    }

    pub(crate) fn contention_stats(&self) -> LockContentionStats {
        LockContentionStats {
            exact_mode: self.is_exact(),
            ..self.contention.snapshot()
        }
    }

    pub(crate) fn is_exact(&self) -> bool {
        self.exact_mode.load(Ordering::Acquire)
    }

    /// Switch implementation. ⚠ The caller must have quiesced the table: a
    /// holder in the old implementation is invisible to an acquirer in the new
    /// one. The LD runtime does it by holding `io_lock` for write. Panics in
    /// debug builds if an exact holder is still present.
    pub(crate) fn set_exact(&self, exact: bool) {
        debug_assert_eq!(
            self.exact.len(),
            0,
            "exact-lock holder across a mode switch"
        );
        self.exact_mode.store(exact, Ordering::Release);
    }

    /// Exact-mode acquisition of `keys`, counted in the census when it waited.
    fn exact_acquire(&self, keys: impl IntoIterator<Item = u64>, write: bool) -> KeyGuards<'_> {
        let started = std::time::Instant::now();
        let (guard, waited) = self.exact.acquire(ranges_from_keys(keys), write);
        let c = &self.contention;
        if write {
            c.write_calls.fetch_add(1, Ordering::Relaxed);
        }
        if waited && write {
            c.exact_waits.fetch_add(1, Ordering::Relaxed);
            c.exact_wait_ns
                .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
        }
        KeyGuards::Exact(guard)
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

    pub(crate) fn write_key(&self, key: u64) -> KeyGuards<'_> {
        if self.is_exact() {
            return self.exact_acquire([key], true);
        }
        KeyGuards::Write(vec![self.buckets[self.bucket(key)].write()])
    }

    pub(crate) fn read_key_range(&self, first: u64, last: u64) -> KeyGuards<'_> {
        if self.is_exact() {
            return self.exact_acquire(first..=last, false);
        }
        let mut buckets: Vec<usize> = (first..=last).map(|key| self.bucket(key)).collect();
        buckets.sort_unstable();
        buckets.dedup();
        KeyGuards::Read(
            buckets
                .into_iter()
                .map(|bucket| self.buckets[bucket].read())
                .collect(),
        )
    }

    pub(crate) fn write_key_range(&self, first: u64, last: u64) -> KeyGuards<'_> {
        if self.is_exact() {
            return self.exact_acquire(first..=last, true);
        }
        KeyGuards::Write(
            self.write_buckets(
                (first..=last)
                    .map(|key| (self.bucket(key), key >> self.group_shift))
                    .collect(),
            ),
        )
    }

    pub(crate) fn write_keys(&self, keys: &[u64]) -> KeyGuards<'_> {
        if self.is_exact() {
            return self.exact_acquire(keys.iter().copied(), true);
        }
        KeyGuards::Write(
            self.write_buckets(
                keys.iter()
                    .map(|&key| (self.bucket(key), key >> self.group_shift))
                    .collect(),
            ),
        )
    }

    /// Read-lock the union of `keys`' buckets in ONE globally-sorted batch.
    /// Mirrors `write_keys`' acquisition order exactly (same `lock_bucket`
    /// mapping, `sort_unstable` + `dedup`) so a multi-range reader and a
    /// concurrent multi-range writer always take overlapping buckets in the
    /// same order. Acquiring per-range instead (one `read_key_range` per op,
    /// each sorted only within itself) lets a reader grab buckets in a
    /// different global order than `write_keys` → AB-BA deadlock.
    pub(crate) fn read_keys(&self, keys: &[u64]) -> KeyGuards<'_> {
        if self.is_exact() {
            return self.exact_acquire(keys.iter().copied(), false);
        }
        let mut buckets: Vec<usize> = keys.iter().copied().map(|key| self.bucket(key)).collect();
        buckets.sort_unstable();
        buckets.dedup();
        KeyGuards::Read(
            buckets
                .into_iter()
                .map(|bucket| self.buckets[bucket].read())
                .collect(),
        )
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
