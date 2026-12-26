//! `LdMirror` — N-way mirror, optionally striped (RAID-1 / RAID-10).
//!
//! # Layout
//!
//! - `set_size = N` mirror copies per set. All N members hold identical data.
//! - `row_size = K` sets striped together within one row.
//! - `num_rows = R` rows of K sets, concatenated.
//! - `strip_size = 1 << strip_size_log2` bytes (0 ⇒ default to one block).
//!
//! Logical capacity = `K * R * chunklet_user_size`.
//! Total chunklets   = `N * K * R`.
//!
//! Members in the descriptor are stored row-major / set-major / copy-major:
//! `members[((row * K) + set) * N + copy]`.
//!
//! # Address mapping
//!
//! For an LD offset `O`:
//! ```text
//! row_n             = O / (K * chunklet_user_size)
//! in_row            = O % (K * chunklet_user_size)
//! global_strip      = in_row / strip_bytes
//! in_strip_off      = in_row % strip_bytes
//! set_in_row        = global_strip % K
//! strip_in_chunklet = global_strip / K
//! in_chunklet_off   = strip_in_chunklet * strip_bytes + in_strip_off
//! ```
//!
//! For the resolved (row_n, set_in_row), all N copies hold the data.
//!
//! # IO
//!
//! - `read_at`: walk the IO range, split at strip boundaries; for each
//!   call and set pick one of N copies (round-robin via an atomic counter
//!   per set) and read.
//! - `write_at`: walk the IO range, split at strip boundaries; for each
//!   segment fan out a parallel write to every live copy via
//!   `parallel_strip_writes` (so K copies hit K disks simultaneously).
//!   `parallel_strip_writes` returns the first error; on partial-failure
//!   the LD is **torn** (some copies new, others old / partial) until the
//!   admin re-runs the IO or scrub repairs divergence. 3+ way mirrors
//!   self-heal via `Pool::scrub_ld` (majority vote); 2-way mirrors require
//!   `Pool::mark_chunklet_bad` to identify the bad copy explicitly.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;


use crate::error::{ChunkletError, ChunkletResult};
use crate::io::AlignedBuf;
use crate::ld::degrade::{
    is_runtime_read_fault, FaultReporter, SuspectMember,
};
use crate::ld::descriptor::LdDescriptor;
use crate::ld::{
    compute_strip_bytes, parallel_strip_reads, resolve_members, submit_strip_writes_detailed,
    HealthyRead, LogicalDisk, ReconstructEngine, StripRead, StripWrite, StripeLockTable,
};
use crate::pd::PhysicalDisk;
use crate::pool::{new_rebuild_cell, PdHealth, RebuildCell};
use crate::types::{LdId, PdId, RaidLevel, BLOCK_SIZE, CHUNKLET_HEADER_BYTES, CHUNKLET_SIZE};

const CHUNKLET_USER_BYTES: u64 = CHUNKLET_SIZE - CHUNKLET_HEADER_BYTES;
const MAX_LOGICAL_COALESCE_BYTES: usize = 4 * 1024 * 1024;

pub struct LdMirror {
    desc: LdDescriptor,
    members: Vec<Option<Arc<PhysicalDisk>>>,
    capacity: u64,
    strip_bytes: u64,
    /// Per-set round-robin cursor for read-side copy selection. One
    /// counter per (row, set) so concurrent readers spreading across
    /// different sets don't all converge on the same copy of one set.
    /// Indexed as `row * row_size + set_in_row`.
    read_cursors: Vec<AtomicUsize>,
    /// Per-stripe serialization, SHARED with the online-rebuild worker via
    /// `attach_shared` (default: private). Overlapping mirror writes must not
    /// leave copies with different write orders; unrelated stripes proceed.
    stripe_locks: Arc<StripeLockTable>,
    /// Online-rebuild plan cell (shared via `attach_shared`; default empty).
    rebuild: RebuildCell,
    /// Where an IO that rode through on another copy reports the failed member
    /// (shared via `attach_shared`; the default tells nobody).
    faults: FaultReporter,
}

impl LdMirror {
    pub fn open(
        desc: LdDescriptor,
        pds: &BTreeMap<PdId, Arc<PhysicalDisk>>,
    ) -> ChunkletResult<Self> {
        let pd_health = crate::ld::healthy_pd_map(pds);
        Self::open_with_health(desc, pds, &pd_health)
    }

    pub(crate) fn open_with_health(
        desc: LdDescriptor,
        pds: &BTreeMap<PdId, Arc<PhysicalDisk>>,
        pd_health: &BTreeMap<PdId, PdHealth>,
    ) -> ChunkletResult<Self> {
        if desc.raid_level != RaidLevel::Mirror {
            return Err(ChunkletError::Invariant(format!(
                "LdMirror::open with raid_level={:?}",
                desc.raid_level
            )));
        }
        if desc.set_size < 2 {
            return Err(ChunkletError::Invariant(format!(
                "Mirror set_size must be >= 2, got {}",
                desc.set_size
            )));
        }
        let expected =
            (desc.set_size as usize) * (desc.row_size as usize) * (desc.num_rows as usize);
        if desc.members.len() != expected {
            return Err(ChunkletError::Invariant(format!(
                "Mirror member count {} != set_size*row_size*num_rows ({})",
                desc.members.len(),
                expected
            )));
        }

        let strip_bytes = compute_strip_bytes(desc.strip_size_log2)?;
        if strip_bytes > CHUNKLET_USER_BYTES {
            return Err(ChunkletError::Invariant(format!(
                "strip_bytes {} > chunklet_user_size {}",
                strip_bytes, CHUNKLET_USER_BYTES
            )));
        }
        let usable_per_chunklet = (CHUNKLET_USER_BYTES / strip_bytes) * strip_bytes;
        let members = resolve_members(pds, pd_health, &desc)?;
        let capacity = (desc.row_size as u64) * (desc.num_rows as u64) * usable_per_chunklet;
        let n_sets = (desc.row_size as usize) * (desc.num_rows as usize);
        let read_cursors = (0..n_sets).map(|_| AtomicUsize::new(0)).collect();
        Ok(Self {
            desc,
            members,
            capacity,
            strip_bytes,
            read_cursors,
            stripe_locks: Arc::new(StripeLockTable::new()),
            rebuild: new_rebuild_cell(),
            faults: FaultReporter::default(),
        })
    }

    pub fn descriptor(&self) -> &LdDescriptor {
        &self.desc
    }

    /// Install the shared stripe-lock table + rebuild cell (see `LdRaid6`) and
    /// the pool's fast-isolation sender so an inline-degraded write can report a
    /// failed member without touching a pool lock on the hot path.
    pub(crate) fn attach_shared(
        &mut self,
        stripe_locks: Arc<StripeLockTable>,
        rebuild: RebuildCell,
        faults: FaultReporter,
    ) {
        self.stripe_locks = stripe_locks;
        self.rebuild = rebuild;
        self.faults = faults;
    }

    /// Mirror the just-written segments to the online-rebuild shadow copies for
    /// each rebuilding set, below that set's cursor, while the stripe locks are
    /// still held. A mirror shadow is just another identical copy, so the value
    /// is the same `buf` slice — no parity math. Shadow-write failure keeps the
    /// set from being committed but does NOT fail the foreground write.
    fn write_forward(&self, ops: &[(u64, &[u8])]) {
        let guard = self.rebuild.read();
        let Some(progress) = guard.as_ref() else {
            return;
        };
        let row_size = self.desc.row_size as usize;
        let mut writes = Vec::new();
        let mut contexts = Vec::new();
        for (offset, buf) in ops {
            let _ = self.for_each_segment(*offset, buf.len(), |row, set, off_in_c, range| {
                let set_idx = row * row_size + set;
                if let Some(sr) = progress.filling(set_idx) {
                    if sr.takes_writes_to(off_in_c / self.strip_bytes) {
                        for shadow in &sr.shadows {
                            writes.push(StripWrite {
                                pd: shadow.pd.clone(),
                                chunklet_index: shadow.chunklet_index,
                                in_chunklet_off: off_in_c,
                                data: &buf[range.clone()],
                            });
                            contexts.push((set_idx, sr, shadow));
                        }
                    }
                }
                Ok(())
            });
        }
        let results = submit_strip_writes_detailed(&writes);
        for ((set_idx, sr, shadow), result) in contexts.into_iter().zip(results) {
            if let Err(e) = result {
                sr.forward_failed(set_idx, shadow, &e);
            }
        }
    }

    fn ensure_aligned(&self, offset: u64, len: usize) -> ChunkletResult<()> {
        let bs = self.block_size() as u64;
        if offset % bs != 0 || (len as u64) % bs != 0 {
            return Err(ChunkletError::Invariant(format!(
                "Mirror IO not block-aligned: offset={} len={} block_size={}",
                offset, len, bs
            )));
        }
        let end = offset
            .checked_add(len as u64)
            .ok_or_else(|| ChunkletError::Invariant("Mirror IO offset overflow".into()))?;
        if end > self.capacity {
            return Err(ChunkletError::Invariant(format!(
                "Mirror IO out of range: offset={} len={} capacity={}",
                offset, len, self.capacity
            )));
        }
        Ok(())
    }

    /// Walk the IO range and call `op` for each (row, set, in_chunklet_off,
    /// segment range in caller's buffer). Each segment is contained within a
    /// single (row, set, strip), so the call below maps to exactly one
    /// chunklet-relative IO per copy.
    fn for_each_segment<F>(&self, offset: u64, total_len: usize, mut op: F) -> ChunkletResult<()>
    where
        F: FnMut(
            usize, /* row */
            usize, /* set */
            u64,   /* in_chunklet_off */
            std::ops::Range<usize>,
        ) -> ChunkletResult<()>,
    {
        let usable_per_chunklet = (CHUNKLET_USER_BYTES / self.strip_bytes) * self.strip_bytes;
        let row_bytes = (self.desc.row_size as u64) * usable_per_chunklet;
        let strip_bytes = self.strip_bytes;
        let row_size = self.desc.row_size as u64;

        let mut remaining = total_len;
        let mut cursor = offset;
        let mut buf_start = 0usize;
        while remaining > 0 {
            let row_n = (cursor / row_bytes) as usize;
            let in_row = cursor % row_bytes;
            let global_strip = in_row / strip_bytes;
            let in_strip_off = in_row % strip_bytes;
            let set_in_row = (global_strip % row_size) as usize;
            let strip_in_chunklet = global_strip / row_size;
            let in_chunklet_off = strip_in_chunklet * strip_bytes + in_strip_off;

            // Bytes left in current strip within the LD address space.
            let strip_remain = strip_bytes - in_strip_off;
            let take = std::cmp::min(remaining as u64, strip_remain) as usize;

            op(
                row_n,
                set_in_row,
                in_chunklet_off,
                buf_start..buf_start + take,
            )?;
            buf_start += take;
            cursor += take as u64;
            remaining -= take;
        }
        Ok(())
    }

    fn member_indices_for(&self, row: usize, set: usize) -> std::ops::Range<usize> {
        let n = self.desc.set_size as usize;
        let k = self.desc.row_size as usize;
        let base = (row * k + set) * n;
        base..base + n
    }

    fn stripe_key(&self, row: usize, set: usize, in_chunklet_off: u64) -> u64 {
        let row_size = self.desc.row_size as u64;
        let strip_in_chunklet = in_chunklet_off / self.strip_bytes;
        ((row as u64 * row_size + set as u64) << 32) | strip_in_chunklet
    }

    pub fn strip_bytes(&self) -> u64 {
        self.strip_bytes
    }

    pub fn stripes_per_chunklet(&self) -> u64 {
        CHUNKLET_USER_BYTES / self.strip_bytes
    }

    /// Read the strip at `in_chunklet_off` for `failed_member_idx`'s position
    /// from a live sibling copy in the same set. Used by rebuild.
    pub fn reconstruct_member_strip(
        &self,
        failed_member_idx: usize,
        in_chunklet_off: u64,
        out: &mut [u8],
    ) -> ChunkletResult<()> {
        let n = self.desc.set_size as usize;
        let set_base = (failed_member_idx / n) * n;
        let mut unread = None;
        for i in 0..n {
            let m = set_base + i;
            if m == failed_member_idx {
                continue;
            }
            let chunklet_idx = self.desc.members[m].chunklet_index;
            let copy = self.members[m].as_ref();
            if let Some(pd) = copy.filter(|pd| pd.is_up_to_date(chunklet_idx)) {
                match pd.read_chunklet_user(chunklet_idx, in_chunklet_off, out) {
                    Err(e) if is_runtime_read_fault(&e) => {
                        self.faults.report(vec![SuspectMember {
                            pd_id: pd.pd_id(),
                            chunklet_index: chunklet_idx,
                        }]);
                        unread = Some(e)
                    }
                    res => return res,
                }
            }
        }
        Err(unread.unwrap_or_else(|| {
            ChunkletError::Invariant(format!(
                "Mirror set base={} has no live sibling for failed member {}",
                set_base, failed_member_idx
            ))
        }))
    }

    /// Round-robin pick a live copy for the (row, set) segment using that
    /// set's cursor, then walk the ring skipping missing/Failed copies.
    /// Errors only when every copy in the set is dead. Mirror "reconstruction"
    /// is just reading a surviving sibling — no parity math.
    fn pick_read_copy(
        &self,
        row: usize,
        set: usize,
    ) -> ChunkletResult<(Arc<PhysicalDisk>, u32, usize)> {
        let row_size = self.desc.row_size as usize;
        let copies = self.member_indices_for(row, set);
        let n = copies.end - copies.start;
        let start = self.read_cursors[row * row_size + set].fetch_add(1, Ordering::Relaxed) % n;
        for off in 0..n {
            let m = copies.start + (start + off) % n;
            if let Some(pd) = self.members[m].as_ref() {
                return Ok((pd.clone(), self.desc.members[m].chunklet_index, m));
            }
        }
        Err(ChunkletError::Invariant(format!(
            "Mirror set (row={}, set={}) has no live copy",
            row, set
        )))
    }

    /// Expand a batch of variable-length writes into one `StripWrite` per
    /// (strip segment × live copy), plus the per-segment stripe keys. Each
    /// write fans to EVERY live copy of its stripe; a segment with no live copy
    /// is a hard error. The flat write list + key list feed a single
    /// `parallel_strip_writes` under one `write_keys` acquisition (see
    /// `write_many_at`), so the whole coalesced batch is one cross-PD submit
    /// instead of one submit per 4 KiB strip.
    /// Expand a batch into one `StripWrite` per (segment × live copy), plus the
    /// per-segment stripe keys, the per-op redundancy-group index (`group_of`,
    /// one compact group per stripe segment), and the set each group is in. The
    /// last two feed [`Self::absorb`].
    #[allow(clippy::type_complexity)]
    fn collect_strip_writes<'a>(
        &self,
        ops: &[(u64, &'a [u8])],
    ) -> ChunkletResult<(Vec<StripWrite<'a>>, Vec<u64>, Vec<u32>, Vec<u32>)> {
        let mut writes: Vec<StripWrite<'a>> =
            Vec::with_capacity(ops.len() * self.desc.set_size as usize);
        let mut stripe_keys: Vec<u64> = Vec::new();
        let mut group_of: Vec<u32> = Vec::new();
        let mut sets: Vec<u32> = Vec::new();
        for (offset, buf) in ops {
            self.for_each_segment(*offset, buf.len(), |row, set, off_in_c, range| {
                let group = sets.len() as u32;
                stripe_keys.push(self.stripe_key(row, set, off_in_c));
                let before = writes.len();
                for member_idx in self.member_indices_for(row, set) {
                    if let Some(pd) = self.members[member_idx].as_ref() {
                        writes.push(StripWrite {
                            pd: pd.clone(),
                            chunklet_index: self.desc.members[member_idx].chunklet_index,
                            in_chunklet_off: off_in_c,
                            data: &buf[range.clone()],
                        });
                        group_of.push(group);
                    }
                }
                if writes.len() == before {
                    return Err(ChunkletError::Invariant(format!(
                        "Mirror set (row={}, set={}) write: no live copy",
                        row, set
                    )));
                }
                sets.push((row * self.desc.row_size as usize + set) as u32);
                Ok(())
            })?;
        }
        Ok((writes, stripe_keys, group_of, sets))
    }

    /// Let member EIOs ride through on the surviving copies instead of failing the
    /// write. The last two arguments are from [`Self::collect_strip_writes`].
    fn absorb(
        &self,
        ops: &[StripWrite<'_>],
        results: &[ChunkletResult<()>],
        group_of: &[u32],
        sets: &[u32],
    ) -> ChunkletResult<()> {
        let set_of = |group| sets[group as usize] as usize;
        self.faults
            .absorb(&self.desc, &self.members, ops, results, group_of, set_of)
    }

    /// Carve `buf` into one `StripRead` per strip segment, appended to `out`.
    /// A single `&mut [u8]` can't be re-sliced by `range` inside the
    /// `for_each_segment` closure while a moving split cursor also walks it, so
    /// we collect the layout first (immutable) then peel disjoint `&mut`
    /// sub-slices with `split_at_mut`. The copy for each segment is chosen here,
    /// so the later `parallel_strip_reads` is one batched submit.
    ///
    /// One call reads all its segments of a set from the same copy: they are
    /// adjacent on that disk, so the backend turns them into one long read.
    /// Taking turns between the copies segment by segment would leave a gap
    /// after each strip and cost one read per strip. The turn goes to the next
    /// copy with the next call.
    fn carve_reads<'b>(
        &self,
        offset: u64,
        buf: &'b mut [u8],
        out: &mut Vec<StripRead<'b>>,
        ctxs: &mut Vec<(usize, usize, usize)>,
    ) -> ChunkletResult<()> {
        let mut layout: Vec<(u64, Arc<PhysicalDisk>, u32, usize, usize, usize, usize)> = Vec::new();
        // The copy last picked for each set, and the row it belongs to.
        let mut picked: Vec<Option<(Arc<PhysicalDisk>, u32, usize)>> = Vec::new();
        let mut picked_row = usize::MAX;
        let several = buf.len() as u64 > self.strip_bytes;
        self.for_each_segment(offset, buf.len(), |row, set, off_in_c, range| {
            let (pd, chunklet_index, chosen) = if several {
                if picked_row != row {
                    picked.clear();
                    picked.resize(self.desc.row_size as usize, None);
                    picked_row = row;
                }
                match &picked[set] {
                    Some(copy) => copy.clone(),
                    None => picked[set].insert(self.pick_read_copy(row, set)?).clone(),
                }
            } else {
                self.pick_read_copy(row, set)?
            };
            layout.push((
                off_in_c,
                pd,
                chunklet_index,
                range.end - range.start,
                row,
                set,
                chosen,
            ));
            Ok(())
        })?;
        let mut rest: &mut [u8] = buf;
        for (in_chunklet_off, pd, chunklet_index, seg_len, row, set, chosen) in layout {
            let (head, tail) = rest.split_at_mut(seg_len);
            rest = tail;
            out.push(StripRead {
                pd,
                chunklet_index,
                in_chunklet_off,
                data: head,
            });
            // Parallel to `out`: the (row, set) each StripRead belongs to plus the
            // member index the fast path chose, so the reconstruct-on-EIO fallback
            // re-reads that (likely-faulting) copy first — guaranteeing the fault
            // is recorded as a suspect — then walks the surviving siblings.
            ctxs.push((row, set, chosen));
        }
        debug_assert!(rest.is_empty(), "segment lengths must sum to buf.len()");
        Ok(())
    }

    /// Fallback for the fast batched read when a member returns a runtime read
    /// fault (dead-but-not-yet-isolated). Re-reads each segment from any live
    /// copy, skipping copies that fault (recording each as a [`SuspectMember`]),
    /// so a single-member fault is transparent on the READ side — no reliance on
    /// an upper-layer journal. Suspects are reported on BOTH the Ok and Err
    /// paths so an over-budget read still triggers isolation of the dead members.
    /// Errors only when every live copy of some segment faults.
    fn reconstruct_reads(
        &self,
        reads: &mut [StripRead<'_>],
        ctxs: &[(usize, usize, usize)],
    ) -> ChunkletResult<()> {
        debug_assert_eq!(reads.len(), ctxs.len());
        let mut suspects: Vec<SuspectMember> = Vec::new();
        let mut result = Ok(());
        for (r, &(row, set, chosen)) in reads.iter_mut().zip(ctxs) {
            if let Err(e) = self.read_segment_reconstruct(
                row,
                set,
                chosen,
                r.in_chunklet_off,
                r.data,
                &mut suspects,
            ) {
                result = Err(e);
                break;
            }
        }
        self.faults.report(suspects);
        result
    }

    /// Read one (row, set) segment for the reconstruct fallback. Tries the
    /// fast-path `chosen` copy FIRST — if it faults (the reason we fell back),
    /// that copy is recorded as a suspect and we walk the surviving siblings.
    /// Any copy that returns a runtime read fault is skipped + recorded; a
    /// structural error (Crc / Invariant / …) surfaces immediately (never
    /// reconstructed over — that could mask corruption). Errors when no live
    /// copy can serve the segment (every copy faulted / absent).
    fn read_segment_reconstruct(
        &self,
        row: usize,
        set: usize,
        chosen: usize,
        in_chunklet_off: u64,
        out: &mut [u8],
        suspects: &mut Vec<SuspectMember>,
    ) -> ChunkletResult<()> {
        let copies = self.member_indices_for(row, set);
        let mut last_err: Option<ChunkletError> = None;
        // Order: the fast-path copy first, then the rest of the set ring.
        let order = std::iter::once(chosen).chain(copies.clone().filter(|&m| m != chosen));
        for m in order {
            let Some(pd) = self.members[m].as_ref() else {
                continue;
            };
            let chunklet_idx = self.desc.members[m].chunklet_index;
            match pd.read_chunklet_user(chunklet_idx, in_chunklet_off, out) {
                Ok(()) => return Ok(()),
                Err(e) if is_runtime_read_fault(&e) => {
                    let pd_id = pd.pd_id();
                    if !suspects.iter().any(|s| s.pd_id == pd_id) {
                        suspects.push(SuspectMember {
                            pd_id,
                            chunklet_index: chunklet_idx,
                        });
                    }
                    last_err = Some(e);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        Err(last_err.unwrap_or_else(|| {
            ChunkletError::Invariant(format!(
                "Mirror set (row={}, set={}) has no live copy for reconstruct-read",
                row, set
            ))
        }))
    }
}

impl ReconstructEngine for LdMirror {
    fn strip_bytes(&self) -> u64 {
        self.strip_bytes
    }
    fn stripes_per_chunklet(&self) -> u64 {
        LdMirror::stripes_per_chunklet(self)
    }
    fn reconstruct_member_strip(
        &self,
        failed_member_idx: usize,
        in_chunklet_off: u64,
        out: &mut [u8],
    ) -> ChunkletResult<()> {
        LdMirror::reconstruct_member_strip(self, failed_member_idx, in_chunklet_off, out)
    }
}

impl LogicalDisk for LdMirror {
    fn id(&self) -> LdId {
        self.desc.id
    }

    fn capacity_bytes(&self) -> u64 {
        self.capacity
    }

    fn block_size(&self) -> usize {
        BLOCK_SIZE as usize
    }

    fn strip_size(&self) -> usize {
        self.strip_bytes as usize
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> ChunkletResult<()> {
        self.ensure_aligned(offset, buf.len())?;
        let mut reads: Vec<StripRead> = Vec::new();
        let mut ctxs: Vec<(usize, usize, usize)> = Vec::new();
        self.carve_reads(offset, buf, &mut reads, &mut ctxs)?;
        // Fast path: one batched submit picking a single copy per segment. On a
        // runtime member fault (dead-but-not-yet-isolated copy) fall back to a
        // per-segment reconstruct that reads a surviving sibling — transparent
        // to the caller, no upper-layer replay needed.
        match parallel_strip_reads(&mut reads) {
            Ok(()) => Ok(()),
            Err(e) if is_runtime_read_fault(&e) => self.reconstruct_reads(&mut reads, &ctxs),
            Err(e) => Err(e),
        }
    }

    fn read_many_at(&self, ops: &mut [(u64, &mut [u8])]) -> ChunkletResult<()> {
        for (offset, buf) in ops.iter() {
            self.ensure_aligned(*offset, buf.len())?;
        }
        // Carve every op's buffer into its strip segments and collect all
        // StripReads across all ops into one batch. `mem::take` lifts each
        // `&mut [u8]` out of `ops` at its original lifetime so the reads can
        // outlive the per-op iteration and submit together.
        let mut reads: Vec<StripRead> = Vec::with_capacity(ops.len());
        let mut ctxs: Vec<(usize, usize, usize)> = Vec::new();
        for (offset, buf_ref) in ops.iter_mut() {
            let buf: &mut [u8] = std::mem::take(buf_ref);
            self.carve_reads(*offset, buf, &mut reads, &mut ctxs)?;
        }
        match parallel_strip_reads(&mut reads) {
            Ok(()) => Ok(()),
            Err(e) if is_runtime_read_fault(&e) => self.reconstruct_reads(&mut reads, &ctxs),
            Err(e) => Err(e),
        }
    }

    /// One live copy per segment. A copy that faults sends the caller to the
    /// locked path, which reads the sibling and reports the suspect.
    fn try_read_many_healthy(&self, ops: &mut [(u64, &mut [u8])]) -> ChunkletResult<HealthyRead> {
        for (offset, buf) in ops.iter() {
            self.ensure_aligned(*offset, buf.len())?;
        }
        let mut reads: Vec<StripRead> = Vec::with_capacity(ops.len());
        let mut ctxs: Vec<(usize, usize, usize)> = Vec::with_capacity(ops.len());
        // Reborrows, so that `ops` can be read again after a bail.
        for (offset, buf) in ops.iter_mut() {
            self.carve_reads(*offset, buf, &mut reads, &mut ctxs)?;
        }
        match parallel_strip_reads(&mut reads) {
            Ok(()) => Ok(HealthyRead::Done),
            Err(e) if is_runtime_read_fault(&e) => Ok(HealthyRead::NeedsLock),
            Err(e) => Err(e),
        }
    }

    fn unlocked_reads_opt_in(&self) -> bool {
        true
    }

    fn copies(&self) -> usize {
        self.desc.set_size as usize
    }

    fn read_copy(&self, copy: usize, offset: u64, buf: &mut [u8]) -> ChunkletResult<()> {
        self.ensure_aligned(offset, buf.len())?;
        let mut layout = Vec::new();
        self.for_each_segment(offset, buf.len(), |row, set, off_in_c, range| {
            let members = self.member_indices_for(row, set);
            let mut from_copy = members.clone().cycle().skip(copy).take(members.len());
            let member = from_copy.find(|member| self.members[*member].is_some());
            let Some(member) = member else {
                return Err(ChunkletError::Invariant(format!(
                    "Mirror set (row={row}, set={set}) has no live copy"
                )));
            };
            let pd = self.members[member].clone().expect("found above");
            let chunklet_index = self.desc.members[member].chunklet_index;
            layout.push((pd, chunklet_index, off_in_c, range.len()));
            Ok(())
        })?;
        let mut rest = buf;
        let mut reads = Vec::with_capacity(layout.len());
        for (pd, chunklet_index, in_chunklet_off, len) in layout {
            let (data, tail) = rest.split_at_mut(len);
            rest = tail;
            reads.push(StripRead { pd, chunklet_index, in_chunklet_off, data });
        }
        parallel_strip_reads(&mut reads)
    }

    fn write_at(&self, offset: u64, buf: &[u8]) -> ChunkletResult<()> {
        self.ensure_aligned(offset, buf.len())?;
        // A single contiguous op walks distinct strips, so its segments never
        // collide — collect them all, take every stripe lock once, and fan the
        // whole write to every live copy in one cross-PD submit.
        let (writes, stripe_keys, group_of, sets) =
            self.collect_strip_writes(&[(offset, buf)])?;
        let _guards = self.stripe_locks.write_keys(&stripe_keys);
        // Per-op results (not first-error): a single mirror leg's runtime EIO is
        // absorbed as long as ≥1 copy of each segment survived. Failed members
        // are reported for fast isolation + rebuild.
        let results = submit_strip_writes_detailed(&writes);
        let outcome = self.absorb(&writes, &results, &group_of, &sets);
        self.write_forward(&[(offset, buf)]);
        outcome
    }

    fn write_many_at(&self, ops: &[(u64, &[u8])]) -> ChunkletResult<()> {
        let total_started = std::time::Instant::now();
        for (offset, buf) in ops {
            self.ensure_aligned(*offset, buf.len())?;
        }
        // Mirror writes do not perform parity read-modify-write. Disjoint byte
        // ranges within one large strip are therefore safe in the same batch
        // and can be coalesced into one physical write. Only genuinely
        // overlapping caller ranges need the ordered fallback.
        if has_overlapping_ranges(ops) {
            return self.write_many_fallback(ops);
        }

        struct LogicalWrite<'a> {
            offset: u64,
            borrowed: &'a [u8],
            buffer: Option<AlignedBuf>,
        }

        let total_bytes: usize = ops.iter().map(|(_, data)| data.len()).sum();
        let coalesce_started = std::time::Instant::now();
        let mut logical_writes = Vec::new();
        if total_bytes <= MAX_LOGICAL_COALESCE_BYTES {
            for group in adjacent_write_groups(ops) {
                let first = group[0];
                if group.len() == 1 {
                    logical_writes.push(LogicalWrite {
                        offset: ops[first].0,
                        borrowed: ops[first].1,
                        buffer: None,
                    });
                    continue;
                }
                let bytes: usize = group.iter().map(|&idx| ops[idx].1.len()).sum();
                // `uninit`, not `new`: the loop below overwrites `[0, bytes)`
                // byte for byte (the group is adjacent, so concatenating its
                // payloads in order exactly covers the span this write is
                // issued at), and `uninit` still zeroes the block round-up tail
                // so nothing uninitialised can reach the device. `new`'s
                // zero-fill was pure waste and DOUBLED the memory traffic of
                // every merged group — the exact reason `uninit` exists, which
                // only the RAID6 batched path had been converted to use.
                //
                // Box 2026-08-26, LV2's RAID10 LD under RWMIX=0 QD256: the
                // `coalesce` phase of the >=5 ms mirror-write tail was 1534 us
                // mean / 9207 us p99 = 17.2% of the call, moving a mean 898 KiB
                // at an effective 3.4 GB/s — about a third of what a plain copy
                // should manage, which is what a zero-fill plus first-touch
                // faults on a fresh allocation costs.
                let mut buffer = AlignedBuf::uninit(bytes)?;
                let mut cursor = 0;
                for &idx in &group {
                    let data = ops[idx].1;
                    buffer.as_mut_slice()[cursor..cursor + data.len()].copy_from_slice(data);
                    cursor += data.len();
                }
                logical_writes.push(LogicalWrite {
                    offset: ops[first].0,
                    borrowed: &[],
                    buffer: Some(buffer),
                });
            }
        }
        let coalesced_ops: Vec<(u64, &[u8])> = logical_writes
            .iter()
            .map(|write| {
                (
                    write.offset,
                    write
                        .buffer
                        .as_ref()
                        .map(AlignedBuf::as_slice)
                        .unwrap_or(write.borrowed),
                )
            })
            .collect();
        let effective_ops = if coalesced_ops.is_empty() {
            ops
        } else {
            coalesced_ops.as_slice()
        };
        let coalesce_elapsed = coalesce_started.elapsed();

        // One StripWrite per (segment × live copy) across the whole batch, so
        // a coalesced multi-strip flush span becomes ONE cross-PD submit
        // instead of one submit per 4 KiB page.
        let plan_started = std::time::Instant::now();
        let (writes, stripe_keys, group_of, sets) = self.collect_strip_writes(effective_ops)?;
        let plan_elapsed = plan_started.elapsed();
        let stripe_started = std::time::Instant::now();
        let stripe_guards = self.stripe_locks.write_keys(&stripe_keys);
        let stripe_wait = stripe_started.elapsed();
        let submit_started = std::time::Instant::now();
        let results = submit_strip_writes_detailed(&writes);
        let submit_elapsed = submit_started.elapsed();
        let absorb_started = std::time::Instant::now();
        let outcome = self.absorb(&writes, &results, &group_of, &sets);
        let absorb_elapsed = absorb_started.elapsed();
        // Also after an error: it is about some of the segments, and the others are
        // written.
        self.write_forward(ops);
        drop(stripe_guards);
        let total_elapsed = total_started.elapsed();
        if total_elapsed >= std::time::Duration::from_millis(5) {
            tracing::warn!(
                ld = %self.id(),
                ops = ops.len(),
                effective_ops = effective_ops.len(),
                strip_writes = writes.len(),
                bytes = total_bytes,
                coalesce_us = coalesce_elapsed.as_micros() as u64,
                plan_us = plan_elapsed.as_micros() as u64,
                stripe_wait_us = stripe_wait.as_micros() as u64,
                submit_us = submit_elapsed.as_micros() as u64,
                absorb_us = absorb_elapsed.as_micros() as u64,
                total_us = total_elapsed.as_micros() as u64,
                "slow mirror write_many"
            );
        }
        outcome
    }

    fn flush(&self) -> ChunkletResult<()> {
        crate::ld::flush_members(&self.members)
    }
}

impl LdMirror {
    fn write_many_fallback(&self, ops: &[(u64, &[u8])]) -> ChunkletResult<()> {
        for (offset, buf) in ops {
            self.write_at(*offset, buf)?;
        }
        Ok(())
    }
}

fn has_overlapping_ranges(ops: &[(u64, &[u8])]) -> bool {
    let mut ranges: Vec<(u64, u64)> = ops
        .iter()
        .map(|(offset, data)| (*offset, offset.saturating_add(data.len() as u64)))
        .collect();
    ranges.sort_unstable_by_key(|&(start, _)| start);
    let mut furthest_end = 0;
    for (idx, (start, end)) in ranges.into_iter().enumerate() {
        if idx != 0 && start < furthest_end {
            return true;
        }
        furthest_end = furthest_end.max(end);
    }
    false
}

fn adjacent_write_groups(ops: &[(u64, &[u8])]) -> Vec<Vec<usize>> {
    let mut indices: Vec<usize> = (0..ops.len()).collect();
    indices.sort_unstable_by_key(|&idx| ops[idx].0);
    let mut groups: Vec<Vec<usize>> = Vec::new();
    for idx in indices {
        let adjacent = groups
            .last()
            .and_then(|group| group.last())
            .is_some_and(|&last| ops[last].0 + ops[last].1.len() as u64 == ops[idx].0);
        if adjacent {
            groups.last_mut().expect("group exists").push(idx);
        } else {
            groups.push(vec![idx]);
        }
    }
    groups
}

#[cfg(test)]
mod write_many_overlap_tests {
    use super::has_overlapping_ranges;

    #[test]
    fn adjacent_pages_inside_one_large_strip_do_not_overlap() {
        let page = [0u8; 4096];
        assert!(!has_overlapping_ranges(&[(0, &page), (4096, &page)]));
    }

    #[test]
    fn duplicate_or_partial_ranges_still_require_ordered_fallback() {
        let page = [0u8; 4096];
        let two_pages = [0u8; 8192];
        assert!(has_overlapping_ranges(&[(0, &page), (0, &page)]));
        assert!(has_overlapping_ranges(&[(0, &two_pages), (4096, &page)]));
    }

    #[test]
    fn adjacent_pages_form_one_logical_write_group() {
        let page = [0u8; 4096];
        assert_eq!(
            super::adjacent_write_groups(&[(4096, &page), (0, &page)]),
            vec![vec![1, 0]]
        );
    }
}
