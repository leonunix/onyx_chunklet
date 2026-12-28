//! LD lifecycle ops on `Pool`: create / open / drop / list.
//!
//! Lives in its own file because `pool/mod.rs` is bounded at ~400 lines for
//! readability; this module gathers the cross-PD LD-allocation work and
//! manifest commits in one place.
//!
//! All mutating ops take `pool.manifest_lock` exclusively — concurrent
//! `create_ld` / `drop_ld` / `admit` are serialized.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

use crate::allocator::PdFreeView;
use crate::chunklet::ChunkletHeader;
use crate::error::{ChunkletError, ChunkletResult};
use crate::ld::descriptor::LdDescriptor;
use crate::ld::{
    compute_strip_bytes, HealthyRead, LdMirror, LdPlain, LdRaid0, LdRaid5, LdRaid6, LogicalDisk,
};
use crate::pool::view::BitmapEdits;
use crate::pool::{CheckedRead, LdRuntime, Pool, Settled};
use crate::types::{
    ChunkletState, HaDomain, LdId, LdMember, LdRole, PdId, RaidLevel, CHUNKLET_HEADER_BYTES,
    CHUNKLET_SIZE,
};
use crate::write_path as wp;

/// Process-wide switch: reads on an LD with a healthy-only read path
/// ([`LogicalDisk::try_read_many_healthy`]) skip the outer range lock and fall
/// back to it only when a segment needs a reconstruct. RAID6 follows this
/// switch, mirrors are opted in one by one ([`Pool::set_unlocked_reads`]).
///
/// ⚠ Off by default because it drops a guarantee the locked path gives: a read
/// overlapping a concurrent write to the SAME bytes may see a mix of old and
/// new. Turn it on only for an embedder that never reads bytes it is
/// concurrently writing (onyx's LV3: it reads committed PBAs only, and the
/// allocator never hands a live PBA to a writer). What it buys: the range lock
/// is keyed per strip and grouped (`lock_group_shift`), so on a fragmented
/// LD a read of a LIVE block blocks behind a batch write of the free blocks
/// around it for the whole batch.
static UNLOCKED_HEALTHY_READS: AtomicBool = AtomicBool::new(false);

pub fn set_unlocked_healthy_reads(enabled: bool) {
    UNLOCKED_HEALTHY_READS.store(enabled, Ordering::Relaxed);
}

pub fn unlocked_healthy_reads_enabled() -> bool {
    UNLOCKED_HEALTHY_READS.load(Ordering::Relaxed)
}

struct RuntimeLogicalDisk {
    inner: Arc<dyn LogicalDisk>,
    runtime: Arc<LdRuntime>,
    pool: Weak<Pool>,
    opened_epoch: u64,
}

impl RuntimeLogicalDisk {
    fn new(inner: Arc<dyn LogicalDisk>, runtime: Arc<LdRuntime>, pool: Weak<Pool>) -> Self {
        let opened_epoch = runtime.snapshot_epoch();
        Self {
            inner,
            runtime,
            pool,
            opened_epoch,
        }
    }

    /// Have it on disk which PDs miss writes, see [`Pool::record_missed_writes`].
    /// A write does this first, for the PDs it is going to leave out, and in
    /// [`Self::finish_write`]. The caller holds no guard of the LD.
    fn record_missed_writes(&self) -> ChunkletResult<()> {
        match self.runtime.faults.unrecorded.is_empty() {
            true => Ok(()),
            false => self.pool()?.record_missed_writes(),
        }
    }

    /// A write is done only when it is on disk who missed it. That can also be the
    /// case after one that failed.
    fn finish_write(&self, result: ChunkletResult<()>) -> ChunkletResult<()> {
        let mut recorded = self.record_missed_writes();
        if !self.runtime.faults.unrecorded_members.is_empty() {
            let members = self.pool()?.record_missed_members(self.id(), &self.runtime);
            recorded = recorded.and(members);
        }
        if recorded.is_ok() && !self.runtime.faults.recheck.is_empty() {
            self.pool()?.settle_rechecks(self.id(), &self.runtime.faults);
        }
        result.and(recorded)
    }

    fn pool(&self) -> ChunkletResult<Arc<Pool>> {
        self.pool.upgrade().ok_or_else(|| {
            ChunkletError::Invariant(format!("LD {}: the pool is closed", self.id()))
        })
    }

    fn report_lost_caches(&self) {
        let Some(pool) = self.pool.upgrade() else {
            return;
        };
        let members = pool.find_ld(self.id()).map_or(Vec::new(), |desc| desc.members);
        let pds: BTreeSet<PdId> = members.iter().map(|m| m.pd).collect();
        let lost = |pd_id: &PdId| pool.pd(*pd_id).is_some_and(|pd| pd.check_cache().is_err());
        pool.report_lost_caches(pds.into_iter().filter(lost));
    }

    /// The healthy-only read, when the switch is on. `true` = `ops` are read
    /// and the caller is done; `false` = take the locked path. Runs under the
    /// caller's `io_lock` read guard like every other IO.
    fn try_read_unlocked(&self, ops: &mut [(u64, &mut [u8])]) -> ChunkletResult<bool> {
        let allowed = if self.inner.unlocked_reads_opt_in() {
            self.runtime.unlocked_reads.load(Ordering::Relaxed)
        } else {
            unlocked_healthy_reads_enabled()
        };
        if !allowed {
            return Ok(false);
        }
        self.runtime.check_open(self.id(), self.opened_epoch)?;
        match self.inner.try_read_many_healthy(ops)? {
            HealthyRead::Done => {
                wp::add(&wp::RT_READ_UNLOCKED, 1);
                Ok(true)
            }
            HealthyRead::NeedsLock => {
                wp::add(&wp::RT_READ_UNLOCKED_FALLBACKS, 1);
                Ok(false)
            }
            HealthyRead::Unsupported => Ok(false),
        }
    }

    fn range_keys(&self, offset: u64, len: usize) -> (u64, u64) {
        let unit = std::cmp::max(self.strip_size() as u64, self.block_size() as u64);
        let end = offset.saturating_add(len as u64).saturating_sub(1);
        (offset / unit, end / unit)
    }
}

impl LogicalDisk for RuntimeLogicalDisk {
    fn id(&self) -> LdId {
        self.inner.id()
    }

    fn capacity_bytes(&self) -> u64 {
        self.inner.capacity_bytes()
    }

    fn block_size(&self) -> usize {
        self.inner.block_size()
    }

    fn strip_size(&self) -> usize {
        self.inner.strip_size()
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> ChunkletResult<()> {
        self.runtime.check_open(self.id(), self.opened_epoch)?;
        let _lifecycle = self.runtime.io_lock.read();
        wp::add(&wp::RT_READ_CALLS, 1);
        if self.try_read_unlocked(&mut [(offset, &mut *buf)])? {
            return Ok(());
        }
        let (first, last) = self.range_keys(offset, buf.len());
        let range_started = std::time::Instant::now();
        let _range = self.runtime.range_locks.read_key_range(first, last);
        wp::record_since(&wp::RT_READ_RANGE_LOCK_NS, range_started);
        self.runtime.check_open(self.id(), self.opened_epoch)?;
        self.inner.read_at(offset, buf)
    }

    fn read_many_at(&self, ops: &mut [(u64, &mut [u8])]) -> ChunkletResult<()> {
        self.runtime.check_open(self.id(), self.opened_epoch)?;
        let _lifecycle = self.runtime.io_lock.read();
        wp::add(&wp::RT_READ_CALLS, 1);
        if self.try_read_unlocked(ops)? {
            return Ok(());
        }
        // Collect every key across all ops and acquire the read locks in ONE
        // globally-sorted batch, exactly mirroring `write_many_at`'s
        // `write_keys`. Acquiring per-op (each `read_key_range` sorted only
        // within its own range) takes overlapping buckets in a different order
        // than a concurrent `write_keys`, which deadlocks AB-BA.
        let mut keys = Vec::new();
        for (offset, buf) in ops.iter() {
            let (first, last) = self.range_keys(*offset, buf.len());
            keys.extend(first..=last);
        }
        let range_started = std::time::Instant::now();
        let _range = self.runtime.range_locks.read_keys(&keys);
        wp::record_since(&wp::RT_READ_RANGE_LOCK_NS, range_started);
        self.runtime.check_open(self.id(), self.opened_epoch)?;
        self.inner.read_many_at(ops)
    }

    fn copies(&self) -> usize {
        self.inner.copies()
    }

    fn read_copy(&self, copy: usize, offset: u64, buf: &mut [u8]) -> ChunkletResult<()> {
        self.runtime.check_open(self.id(), self.opened_epoch)?;
        let _lifecycle = self.runtime.io_lock.read();
        let (first, last) = self.range_keys(offset, buf.len());
        let _range = self.runtime.range_locks.read_key_range(first, last);
        self.runtime.check_open(self.id(), self.opened_epoch)?;
        self.inner.read_copy(copy, offset, buf)
    }

    fn read_checked(
        &self,
        offset: u64,
        buf: &mut [u8],
        is_good: &dyn Fn(&[u8]) -> bool,
    ) -> ChunkletResult<CheckedRead> {
        self.runtime.check_open(self.id(), self.opened_epoch)?;
        self.pool()?.read_checked(self.id(), &self.runtime, offset, buf, is_good)
    }

    fn settle_copies(
        &self,
        offset: u64,
        len: usize,
        choose: &mut dyn FnMut(&[&[u8]]) -> Option<usize>,
    ) -> ChunkletResult<Option<Settled>> {
        self.runtime.check_open(self.id(), self.opened_epoch)?;
        self.pool()?.settle_copies(self.id(), &self.runtime, offset, len, choose)
    }

    fn write_at(&self, offset: u64, buf: &[u8]) -> ChunkletResult<()> {
        self.record_missed_writes()?;
        self.runtime.check_open(self.id(), self.opened_epoch)?;
        let result = {
            let _lifecycle = self.runtime.io_lock.read();
            let (first, last) = self.range_keys(offset, buf.len());
            let _range = self.runtime.range_locks.write_key_range(first, last);
            self.runtime.check_open(self.id(), self.opened_epoch)?;
            self.inner.write_at(offset, buf)
        };
        self.finish_write(result)
    }

    fn write_many_at(&self, ops: &[(u64, &[u8])]) -> ChunkletResult<()> {
        self.record_missed_writes()?;
        let total_started = std::time::Instant::now();
        self.runtime.check_open(self.id(), self.opened_epoch)?;
        let lifecycle_started = std::time::Instant::now();
        let lifecycle = self.runtime.io_lock.read();
        let lifecycle_wait = lifecycle_started.elapsed();
        let keys_started = std::time::Instant::now();
        let mut keys = Vec::new();
        for (offset, buf) in ops {
            let (first, last) = self.range_keys(*offset, buf.len());
            keys.extend(first..=last);
        }
        let key_build = keys_started.elapsed();
        let range_started = std::time::Instant::now();
        let range_guards = self.runtime.range_locks.write_keys(&keys);
        let range_wait = range_started.elapsed();
        self.runtime.check_open(self.id(), self.opened_epoch)?;
        let inner_started = std::time::Instant::now();
        let result = self.inner.write_many_at(ops);
        let inner_elapsed = inner_started.elapsed();
        drop(range_guards);
        drop(lifecycle);
        let total_elapsed = total_started.elapsed();
        // Counters, not just the warn below: this wrapper was 44 % of the LV3
        // call on the box and no snapshot could see it.
        wp::add(&wp::RT_WRITE_MANY_CALLS, 1);
        wp::add(&wp::RT_WRITE_MANY_KEYS, keys.len() as u64);
        wp::add(&wp::RT_LIFECYCLE_NS, lifecycle_wait.as_nanos() as u64);
        wp::add(&wp::RT_KEY_BUILD_NS, key_build.as_nanos() as u64);
        wp::add(&wp::RT_RANGE_LOCK_NS, range_wait.as_nanos() as u64);
        wp::add(&wp::RT_INNER_NS, inner_elapsed.as_nanos() as u64);
        wp::add(&wp::RT_TOTAL_NS, total_elapsed.as_nanos() as u64);
        if total_elapsed >= std::time::Duration::from_millis(5) {
            tracing::warn!(
                ld = %self.id(),
                ops = ops.len(),
                bytes = ops.iter().map(|(_, buf)| buf.len()).sum::<usize>(),
                lifecycle_wait_us = lifecycle_wait.as_micros() as u64,
                key_build_us = key_build.as_micros() as u64,
                range_wait_us = range_wait.as_micros() as u64,
                inner_us = inner_elapsed.as_micros() as u64,
                total_us = total_elapsed.as_micros() as u64,
                "slow runtime LD write_many"
            );
        }
        self.finish_write(result)
    }

    fn flush(&self) -> ChunkletResult<()> {
        // A persistence barrier, not an addressed IO: take the lifecycle read
        // lock so a concurrent rebuild/drop can't swap the member set mid-sync,
        // but no range lock — flush touches every member PD, not a stripe range.
        self.runtime.check_open(self.id(), self.opened_epoch)?;
        let _lifecycle = self.runtime.io_lock.read();
        self.runtime.check_open(self.id(), self.opened_epoch)?;
        self.inner.flush().inspect_err(|_| self.report_lost_caches())
    }
}

/// Caller-supplied LD-creation spec.
#[derive(Clone, Debug)]
pub struct LdSpec {
    pub raid_level: RaidLevel,
    pub set_size: u8,
    pub row_size: u16,
    pub num_rows: u16,
    pub strip_size_log2: u8,
    pub ha_domain: HaDomain,
}

impl LdSpec {
    /// Linear concat of `chunklet_count` chunklets (no redundancy).
    pub fn plain(chunklet_count: u16) -> Self {
        Self {
            raid_level: RaidLevel::Plain,
            set_size: 1,
            row_size: 1,
            num_rows: chunklet_count,
            strip_size_log2: 0,
            ha_domain: HaDomain::Pd,
        }
    }

    /// Mirror spec. `copies` = mirror factor (e.g. 2 for RAID-1, 3 for triple-
    /// mirror). `row_size` controls striping width across mirror sets — set to
    /// 1 for plain RAID-1, > 1 for RAID-10. `num_rows` extends capacity by
    /// chaining additional rows.
    ///
    /// `strip_size_log2 = 0` defaults the strip to one block (4 KiB).
    pub fn mirror(copies: u8, row_size: u16, num_rows: u16, strip_size_log2: u8) -> Self {
        Self {
            raid_level: RaidLevel::Mirror,
            set_size: copies,
            row_size,
            num_rows,
            strip_size_log2,
            ha_domain: HaDomain::Pd,
        }
    }

    /// RAID-5 spec. `data_per_set` = K (data chunklets per set; total set
    /// size will be K + 1). `row_size` and `num_rows` control how many
    /// independent RAID-5 sets are striped together / chained.
    ///
    /// `strip_size_log2 = 0` defaults the strip to one block (4 KiB).
    pub fn raid5(data_per_set: u8, row_size: u16, num_rows: u16, strip_size_log2: u8) -> Self {
        Self {
            raid_level: RaidLevel::Raid5,
            set_size: data_per_set + 1,
            row_size,
            num_rows,
            strip_size_log2,
            ha_domain: HaDomain::Pd,
        }
    }

    /// RAID-0 spec. `stripe_width` = K chunklets striped per row; `num_rows`
    /// chains additional rows for capacity. No redundancy. Strip default =
    /// one 4 KiB block when `strip_size_log2 = 0`.
    pub fn raid0(stripe_width: u16, num_rows: u16, strip_size_log2: u8) -> Self {
        Self {
            raid_level: RaidLevel::Raid0,
            set_size: 1,
            row_size: stripe_width,
            num_rows,
            strip_size_log2,
            ha_domain: HaDomain::Pd,
        }
    }

    /// RAID-6 spec. `data_per_set` = K (data chunklets per set; total set
    /// size = K + 2). Same row / num_rows / strip semantics as `raid5`.
    pub fn raid6(data_per_set: u8, row_size: u16, num_rows: u16, strip_size_log2: u8) -> Self {
        Self {
            raid_level: RaidLevel::Raid6,
            set_size: data_per_set + 2,
            row_size,
            num_rows,
            strip_size_log2,
            ha_domain: HaDomain::Pd,
        }
    }

    /// An LD like this that has no rows yet.
    pub(super) fn without_rows(&self, id: LdId) -> LdDescriptor {
        LdDescriptor {
            id,
            raid_level: self.raid_level,
            set_size: self.set_size,
            row_size: self.row_size,
            num_rows: 0,
            strip_size_log2: self.strip_size_log2,
            ha_domain: self.ha_domain,
            members: Vec::new(),
        }
    }
}

impl Pool {
    pub fn list_lds(&self) -> Vec<LdDescriptor> {
        self.state.read().ld_list.lds.clone()
    }

    pub fn find_ld(&self, id: LdId) -> Option<LdDescriptor> {
        self.state.read().ld_list.find(id).cloned()
    }

    /// Plan + create a new LD. Supports Plain (P1), Mirror (P2), Raid5 +
    /// Raid0 (P3), Raid6 (P4). Spec validation is per-level; allocator
    /// failures (e.g. set_size > distinct PDs) bubble up unchanged.
    ///
    /// On success the new LD is durably persisted on every PD's manifest. Fails with
    /// [`ChunkletError::NoRoom`] if a disk that fails could not be replaced any more, see
    /// [`Pool::set_keep_recovery_room`]. So does [`Pool::extend_ld`].
    pub fn create_ld(&self, spec: LdSpec) -> ChunkletResult<LdId> {
        match spec.raid_level {
            RaidLevel::Plain => {
                if spec.set_size != 1 {
                    return Err(ChunkletError::Invariant(format!(
                        "Plain LD must have set_size=1, got {}",
                        spec.set_size
                    )));
                }
            }
            RaidLevel::Mirror => {
                if spec.set_size < 2 {
                    return Err(ChunkletError::Invariant(format!(
                        "Mirror LD requires set_size >= 2, got {}",
                        spec.set_size
                    )));
                }
                if spec.row_size == 0 || spec.num_rows == 0 {
                    return Err(ChunkletError::Invariant(
                        "Mirror LD requires row_size >= 1 and num_rows >= 1".into(),
                    ));
                }
            }
            RaidLevel::Raid5 => {
                if spec.set_size < 3 {
                    return Err(ChunkletError::Invariant(format!(
                        "Raid5 LD requires set_size >= 3 (>= 2+1), got {}",
                        spec.set_size
                    )));
                }
                if spec.row_size == 0 || spec.num_rows == 0 {
                    return Err(ChunkletError::Invariant(
                        "Raid5 LD requires row_size >= 1 and num_rows >= 1".into(),
                    ));
                }
            }
            RaidLevel::Raid0 => {
                if spec.set_size != 1 {
                    return Err(ChunkletError::Invariant(format!(
                        "Raid0 LD requires set_size=1, got {}",
                        spec.set_size
                    )));
                }
                if spec.row_size < 2 {
                    return Err(ChunkletError::Invariant(format!(
                        "Raid0 LD requires row_size >= 2 (use Plain for unstriped), got {}",
                        spec.row_size
                    )));
                }
                if spec.num_rows == 0 {
                    return Err(ChunkletError::Invariant(
                        "Raid0 LD requires num_rows >= 1".into(),
                    ));
                }
            }
            RaidLevel::Raid6 => {
                if spec.set_size < 4 {
                    return Err(ChunkletError::Invariant(format!(
                        "Raid6 LD requires set_size >= 4 (>= 2+2), got {}",
                        spec.set_size
                    )));
                }
                if spec.row_size == 0 || spec.num_rows == 0 {
                    return Err(ChunkletError::Invariant(
                        "Raid6 LD requires row_size >= 1 and num_rows >= 1".into(),
                    ));
                }
            }
        }
        if !matches!(spec.raid_level, RaidLevel::Plain) {
            let strip_bytes = compute_strip_bytes(spec.strip_size_log2)?;
            let chunklet_user = CHUNKLET_SIZE - CHUNKLET_HEADER_BYTES;
            if strip_bytes > chunklet_user {
                return Err(ChunkletError::Invariant(format!(
                    "strip_bytes {} > chunklet_user_size {}",
                    strip_bytes, chunklet_user
                )));
            }
        }

        let new_id = LdId::new_v4();
        loop {
            let commit = self.manifest_lock.lock();
            let desc = self.plan_rows(&spec.without_rows(new_id), spec.num_rows)?;
            let not_zero = self.not_zero(&desc.members);
            if not_zero.is_empty() {
                self.commit_new_ld(desc)?;
                return Ok(new_id);
            }
            drop(commit);
            self.zero(not_zero)?;
        }
    }

    /// Open an LD by id and return a handle implementing `LogicalDisk`.
    pub fn open_ld(&self, id: LdId) -> ChunkletResult<Arc<dyn LogicalDisk>> {
        let s = self.state.read();
        let desc = s
            .ld_list
            .find(id)
            .cloned()
            .ok_or_else(|| ChunkletError::Invariant(format!("LD {} not found", id)))?;
        let runtime = s
            .ld_runtime
            .get(&id)
            .cloned()
            .ok_or_else(|| ChunkletError::Invariant(format!("LD {} runtime not found", id)))?;
        let inner: Arc<dyn LogicalDisk> = match desc.raid_level {
            RaidLevel::Plain => {
                let plain = LdPlain::open_with_health(desc, &s.pds, &s.pd_health)?;
                Arc::new(plain)
            }
            RaidLevel::Mirror => {
                let mut mirror = LdMirror::open_with_health(desc, &s.pds, &s.pd_health)?;
                mirror.attach_shared(
                    runtime.stripe_locks.clone(),
                    runtime.rebuild.clone(),
                    runtime.faults.clone(),
                );
                Arc::new(mirror)
            }
            RaidLevel::Raid5 => {
                let mut raid5 = LdRaid5::open_with_health(desc, &s.pds, &s.pd_health)?;
                raid5.attach_shared(
                    runtime.stripe_locks.clone(),
                    runtime.rebuild.clone(),
                    runtime.faults.clone(),
                );
                Arc::new(raid5)
            }
            RaidLevel::Raid0 => {
                let raid0 = LdRaid0::open_with_health(desc, &s.pds, &s.pd_health)?;
                Arc::new(raid0)
            }
            RaidLevel::Raid6 => {
                let mut raid6 = LdRaid6::open_with_health(desc, &s.pds, &s.pd_health)?;
                // Share the runtime's stripe-lock table + rebuild cell so an
                // online rebuild's shadow backfill serializes with this handle's
                // writes and foreground writes can write-forward below the cursor;
                // plus the pool's reporter for inline-degraded writes.
                raid6.attach_shared(
                    runtime.stripe_locks.clone(),
                    runtime.rebuild.clone(),
                    runtime.faults.clone(),
                );
                Arc::new(raid6)
            }
        };
        Ok(Arc::new(RuntimeLogicalDisk::new(
            inner,
            runtime,
            self.me.clone(),
        )))
    }

    /// Drop an LD: free all its chunklets and remove from the pool's LD list.
    pub fn drop_ld(&self, id: LdId) -> ChunkletResult<()> {
        let _commit = self.manifest_lock.lock();
        let runtime = self
            .state
            .read()
            .ld_runtime
            .get(&id)
            .cloned()
            .ok_or_else(|| ChunkletError::Invariant(format!("LD {} runtime not found", id)))?;
        let _io = runtime.io_lock.write();
        let mut view = self.current_view()?;
        let removed = {
            let mut next = self.state.read().ld_list.clone();
            let removed = next
                .remove(id)
                .ok_or_else(|| ChunkletError::Invariant(format!("LD {} not found", id)))?;
            view.ld_list = next.encode()?;
            removed
        };
        let mut freed = BitmapEdits::new();
        for m in &removed.members {
            freed
                .entry(m.pd)
                .or_default()
                .push((m.chunklet_index, ChunkletState::Free));
        }
        self.commit_view(&view, &freed, None)?;
        runtime.mark_dropped();
        let mut s = self.state.write();
        s.ld_list.remove(id);
        s.ld_runtime.remove(&id);
        drop(s);
        self.faults.intents.forget(id);
        Ok(())
    }

    /// Append `additional_rows` rows of capacity to an existing LD.
    ///
    /// Cheap for every RAID level because the descriptor stores members
    /// row-major and each row's parity (R5/R6) depends only on data within
    /// that row's sets — appending rows leaves existing rows' data and
    /// parity untouched.
    ///
    /// Returns the new total capacity in bytes. `additional_rows = 0` is a
    /// no-op that returns the current capacity.
    ///
    /// Extend is additive and does not bump `LdRuntime` epoch: handles
    /// opened before the extend stay valid at their old capacity. Callers
    /// that want to address the new range must call `Pool::open_ld` to
    /// get a fresh handle.
    pub fn extend_ld(&self, id: LdId, additional_rows: u16) -> ChunkletResult<u64> {
        loop {
            // Lock order matches `drop_ld`: manifest_lock first, then the LD's
            // io_lock. We take `read` on io_lock so concurrent user IO can run,
            // but blocks against rebuild/scrub/drop/drain (which take `write`).
            // Rebuild bumps existing members' `generation`, and we must not
            // regress those between cloning and re-encoding the descriptor.
            let commit = self.manifest_lock.lock();
            let (runtime, existing) = {
                let s = self.state.read();
                let runtime = s.ld_runtime.get(&id).cloned().ok_or_else(|| {
                    ChunkletError::Invariant(format!("LD {} runtime not found", id))
                })?;
                let existing = s
                    .ld_list
                    .find(id)
                    .cloned()
                    .ok_or_else(|| ChunkletError::Invariant(format!("LD {} not found", id)))?;
                (runtime, existing)
            };
            let io = runtime.io_lock.read();

            if additional_rows == 0 {
                return existing.capacity_bytes();
            }

            let new_desc = self.plan_rows(&existing, additional_rows)?;
            let new = &new_desc.members[existing.members.len()..];
            let not_zero = self.not_zero(new);
            if !not_zero.is_empty() {
                drop(io);
                drop(commit);
                self.zero(not_zero)?;
                continue;
            }

            // Only freshly-allocated members get header writes + bitmap flips.
            // Touching old members would clobber their rebuild `generation`.
            self.commit_allocation(&new_desc, new)?;

            let new_capacity = new_desc.capacity_bytes()?;
            self.state.write().ld_list.upsert(new_desc);
            return Ok(new_capacity);
        }
    }

    pub(crate) fn snapshot_free_views(&self) -> ChunkletResult<Vec<PdFreeView>> {
        let s = self.state.read();
        let pds = s
            .pds
            .iter()
            .filter(|(pd_id, _)| s.pd_health.get(pd_id) != Some(&crate::pool::PdHealth::Failed))
            // Its drain has looked already which LDs are on it.
            .filter(|(pd_id, _)| !s.draining.contains(pd_id))
            .map(|(pd_id, pd)| (*pd_id, pd.clone()))
            .collect();
        drop(s);
        let map = crate::pool::collect_free_indices_per_pd(&pds, /* include_spare */ false)?;
        Ok(map
            .into_iter()
            .map(|(pd, free_indices)| {
                let numa_node = pds.get(&pd).and_then(|pd| pd.numa_node());
                PdFreeView {
                    pd,
                    numa_node,
                    free_indices,
                }
            })
            .collect())
    }

    fn commit_new_ld(&self, desc: LdDescriptor) -> ChunkletResult<()> {
        self.commit_allocation(&desc, &desc.members)?;
        let mut s = self.state.write();
        s.ld_list.upsert(desc.clone());
        s.ld_runtime.insert(
            desc.id,
            Arc::new(LdRuntime::new(
                self.faults.clone(),
                // Same policy the open path applied to the pre-existing LDs, so
                // an LD created mid-life is not locked differently from the same
                // LD after the next reopen.
                super::lock_group_shift_for_ld(
                    desc.id,
                    desc.raid_level,
                    &self.lock_group_overrides,
                ),
            )),
        );
        Ok(())
    }

    /// Persist `desc` with the freshly allocated members `new`: their chunklet
    /// headers, then in one change of the pool's lists the descriptor and the
    /// `Used` marks. The caller publishes it in memory.
    fn commit_allocation(&self, desc: &LdDescriptor, new: &[LdMember]) -> ChunkletResult<()> {
        let mut view = self.current_view()?;
        let pds = {
            let s = self.state.read();
            let mut next = s.ld_list.clone();
            next.upsert(desc.clone());
            view.ld_list = next.encode()?;
            s.pds.clone()
        };
        let mut used = BitmapEdits::new();
        for m in new {
            let header = ChunkletHeader {
                owner_ld: desc.id,
                chunklet_index: m.chunklet_index,
                role: m.role,
                // Fresh allocation: descriptor stamps generation=0 for every
                // member, so the chunklet header matches.
                generation: 0,
            };
            pds[&m.pd].write_chunklet_header(m.chunklet_index, &header.encode())?;
            used.entry(m.pd)
                .or_default()
                .push((m.chunklet_index, ChunkletState::Used));
        }
        for pd_id in used.keys() {
            pds[pd_id].sync()?;
        }
        self.commit_view(&view, &used, None)
    }
}

pub(super) fn role_pattern_for(raid_level: RaidLevel, set_size: u8) -> Vec<LdRole> {
    match raid_level {
        RaidLevel::Plain | RaidLevel::Mirror | RaidLevel::Raid0 => {
            vec![LdRole::Data; set_size as usize]
        }
        RaidLevel::Raid5 => {
            let mut v = vec![LdRole::Data; (set_size - 1) as usize];
            v.push(LdRole::ParityP);
            v
        }
        RaidLevel::Raid6 => {
            let mut v = vec![LdRole::Data; (set_size - 2) as usize];
            v.push(LdRole::ParityP);
            v.push(LdRole::ParityQ);
            v
        }
    }
}
