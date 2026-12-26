//! RAID6 batched multi-op writer (the flusher hot path) + its planner types.
//! Split out of the parent module for the file-size limit.
use super::*;
use crate::io::backend::{
    submit_strip_writes_dispatched, DispatchedCompletion, DispatchedWrite, WriteDispatch,
    WriteDispatchStatus,
};
use crate::io::AlignedBuf;
use crate::write_path as wp;
use std::time::Instant;

/// Which write path a batched segment takes. A set that lost members, or whose
/// members move, is written in the same batch, as `Full` or `Rw`.
#[derive(Clone, Copy)]
enum Kind6 {
    Full,
    Pdw,
    Rw,
    /// Both parities are gone, and nothing else is.
    DataOnly,
}

/// One planned stripe segment of a batched `write_many_at`. Owns the scratch
/// buffers that span the read → compute → write phases so the whole batch
/// issues ONE `parallel_strip_reads` + ONE `parallel_strip_writes` instead of a
/// serial submit pair per segment. That per-segment serialization was the
/// flusher→RAID6 de-batching that turned µs disk IO into ~200 ms wall-clock:
/// onyx hands one deep-QD batch to `write_many_at`, and the trait-default
/// `for op { write_at(op) }` loop unrolled it into N serial read→compute→write
/// RMW chains, so the disk queue never went deep.
struct Seg6<'a> {
    set_idx: usize,
    strip_base: u64,
    data_per_set: usize,
    kind: Kind6,
    /// (data_pos, in_strip_off, new_data) per modified position, stripe order.
    mods: Vec<(usize, u64, &'a [u8])>,
    /// New P / Q strip. Full/Rw compute it from scratch; Pdw reads the old
    /// value here then applies the delta in place.
    ///
    /// Block-aligned, NOT `Vec<u8>`: these are the only strips in a batched
    /// write that chunklet allocates itself (data payloads belong to the
    /// caller), and O_DIRECT needs every iovec base block aligned. With
    /// `Vec<u8>`'s alignment of 1 the uring backend sank every merged group
    /// carrying a parity strip into `bounce_parts` — 21 ms of memcpy per
    /// 8-stripe call on nvme-box — and bounced each parity READ individually
    /// through a zeroed scratch buffer plus a copy back.
    p: AlignedBuf,
    q: AlignedBuf,
    /// Pdw only: old data per modified position. Allocated block-aligned for
    /// the read path; only `[..mod_len]` is ever used, since `AlignedBuf`
    /// rounds its allocation up and a mod can be sub-block.
    old_data: Vec<AlignedBuf>,
    /// Rw only: K full new-data strips, parity recomputed from them.
    new_strips: Vec<AlignedBuf>,
    /// Rw only: the lost members of the set, if the old data of one of them is
    /// needed. All other data strips are read then, and the parity to compute it.
    lost: Vec<usize>,
}

/// Whether `mods`, which do not overlap, leave nothing of the old strip at `pos`.
fn is_overwritten(mods: &[(usize, u64, &[u8])], pos: usize, strip: usize) -> bool {
    let new = mods.iter().filter(|(p, _, _)| *p == pos);
    new.map(|(_, _, data)| data.len()).sum::<usize>() == strip
}

impl Seg6<'_> {
    /// What the write changes: position in the set, offset in the strip, new data.
    fn strips(&self) -> impl Iterator<Item = (usize, u64, &[u8])> {
        let k = self.data_per_set;
        let parity = [(k, 0, self.p.as_slice()), (k + 1, 0, self.q.as_slice())];
        self.mods.iter().copied().chain(parity)
    }
}

impl LdRaid6 {
    /// Batched multi-op writer — the flusher's hot path. Groups every op's
    /// stripe segments BY physical stripe (merging segments that collide on one
    /// stripe instead of bailing), then collapses the whole batch into a single
    /// cross-PD read submit + a single write submit under one stripe-lock
    /// acquisition. Merging turns the flusher's dense sub-stripe units into
    /// zero-RMW full-stripe writes and eliminates the old duplicate-stripe
    /// serial fallback. Bails the whole batch to the serial `write_at` loop for
    /// a byte-overlapping stripe (two ops writing the same bytes —
    /// last-writer-wins for safety), for a stripe whose parity is not reliable, for a
    /// read that failed, and for a set that lost too many members.
    ///
    /// Not for a set that is degraded or rebuilt: after a disk failed that is most
    /// batches, and one op at a time they took 40 ms each (up to 200 ms), with
    /// the range locks held that the reads of the lost data wait for.
    pub(super) fn write_many_batched(&self, ops: &[(u64, &[u8])]) -> ChunkletResult<()> {
        for (offset, buf) in ops {
            self.ensure_aligned(*offset, buf.len())?;
        }
        let strip = self.strip_bytes as usize;
        let k = self.data_per_set;
        // Phase attribution (see `crate::write_path`): the caller only sees this
        // call's wall clock, which cannot tell stripe-lock queueing from P/Q
        // compute from the submit waves.
        let call_started = Instant::now();
        wp::add(&wp::R6_BATCH_CALLS, 1);
        wp::add(&wp::R6_BATCH_OPS, ops.len() as u64);

        // Phase 0: decompose every op into per-position mods, GROUPED by
        // physical stripe. Two segments landing on one stripe (dense-PBA
        // packing, ~13% of flusher batches) are MERGED into a single stripe
        // write instead of bailing the whole batch to serial: their disjoint
        // sub-ranges combine, and a stripe that ends up fully covered is
        // promoted to a zero-RMW full-stripe write (the dense sub-stripe units
        // the flusher emits become full stripes at 4 KiB strip). BTreeMap keyed
        // by stripe_key keeps segment/lock order deterministic.
        struct RawStripe<'a> {
            set_idx: usize,
            strip_base: u64,
            mods: Vec<(usize, u64, &'a [u8])>,
        }
        let mut by_stripe: std::collections::BTreeMap<u64, RawStripe> =
            std::collections::BTreeMap::new();
        for (offset, buf) in ops {
            let mut remaining = buf.len();
            let mut cursor = *offset;
            let mut buf_start = 0usize;
            while remaining > 0 {
                let addr = self.locate(cursor);
                let stripe_remain = self.full_stripe_bytes
                    - (addr.data_pos as u64 * self.strip_bytes + addr.in_strip_off);
                let take = std::cmp::min(remaining as u64, stripe_remain) as usize;
                let seg_buf = &buf[buf_start..buf_start + take];

                let strip_base = addr.in_chunklet_off - addr.in_strip_off;
                let key = self.stripe_key(addr.set_idx, strip_base);
                let entry = by_stripe.entry(key).or_insert_with(|| RawStripe {
                    set_idx: addr.set_idx,
                    strip_base,
                    mods: Vec::new(),
                });
                // Split this segment into per-position mods (same walk as
                // `write_one_stripe_segment`) and append to the stripe's list.
                let mut consumed = 0usize;
                let mut cur_pos = addr.data_pos;
                let mut cur_off = addr.in_strip_off;
                while consumed < seg_buf.len() {
                    let strip_remain = self.strip_bytes - cur_off;
                    let t = std::cmp::min((seg_buf.len() - consumed) as u64, strip_remain) as usize;
                    entry
                        .mods
                        .push((cur_pos, cur_off, &seg_buf[consumed..consumed + t]));
                    consumed += t;
                    cur_pos += 1;
                    cur_off = 0;
                }

                buf_start += take;
                cursor += take as u64;
                remaining -= take;
            }
        }

        // Phase 0b: one merged Seg6 per stripe. Verify the stripe's mods are
        // byte-disjoint (distinct sub-PBAs guarantee this; an overlap would mean
        // two ops writing the same bytes — bail to serial last-writer-wins for
        // safety). Promote a fully-covered stripe to Full (zero RMW); otherwise
        // classify PDW/RW on the merged mods with the same read-cost heuristic
        // as the serial path. Never promote a partially-covered stripe to Full
        // (that would clobber the unmodified positions — chunklet invariant).
        let mut segs: Vec<Seg6> = Vec::with_capacity(by_stripe.len());
        let mut stripe_keys: Vec<u64> = Vec::with_capacity(by_stripe.len());
        for (key, raw) in by_stripe {
            let mut spans: Vec<(u64, u64)> = raw
                .mods
                .iter()
                .map(|(p, off, nd)| {
                    let s = *p as u64 * self.strip_bytes + off;
                    (s, s + nd.len() as u64)
                })
                .collect();
            spans.sort_unstable_by_key(|(s, _)| *s);
            let mut lost = self.lost_members(raw.set_idx);
            if spans.windows(2).any(|w| w[0].1 > w[1].0) || lost.len() > 2 {
                wp::add(&wp::R6_BATCH_SERIAL_BAILS, 1);
                for (offset, buf) in ops {
                    self.write_at(*offset, buf)?;
                }
                wp::record_since(&wp::R6_TOTAL_NS, call_started);
                return Ok(());
            }

            // Clean full stripe: exactly one full-strip mod per data position.
            let mut clean_full = raw.mods.len() == k;
            if clean_full {
                let mut seen = vec![false; k];
                for (p, off, nd) in &raw.mods {
                    if *off != 0 || nd.len() != strip || *p >= k || seen[*p] {
                        clean_full = false;
                        break;
                    }
                    seen[*p] = true;
                }
            }
            let being_rebuilt = self.set_being_rebuilt(raw.set_idx);
            let kind = if clean_full {
                Kind6::Full
            } else if self.parity_p_failed(raw.set_idx)
                && self.parity_q_failed(raw.set_idx)
                && !being_rebuilt
            {
                Kind6::DataOnly
            } else if !lost.is_empty() || being_rebuilt {
                // As in `write_one_stripe_segment`: does not need the old parity.
                Kind6::Rw
            } else {
                // Same PDW-vs-RW read-cost heuristic as `write_one_stripe_segment`,
                // evaluated on the merged mods.
                let modified_full = raw
                    .mods
                    .iter()
                    .filter(|(_p, off, nd)| *off == 0 && nd.len() as u64 == self.strip_bytes)
                    .count();
                let modified_partial = raw.mods.len() - modified_full;
                let pdw_reads = raw.mods.len() + 2;
                let rw_reads = k - modified_full.min(k) + modified_partial;
                if rw_reads < pdw_reads {
                    Kind6::Rw
                } else {
                    Kind6::Pdw
                }
            };
            // `uninit` throughout: every one of these buffers is fully written
            // before it is read (P/Q by `encode_pq`, or read back off the
            // members in Phase 1), so the zero-fill only bought first-touch
            // page faults. A read that fails takes the whole batch to the
            // serial path or to an error, so no uninitialised byte can reach a
            // device.
            let old_data = match kind {
                Kind6::Pdw => raw
                    .mods
                    .iter()
                    .map(|(_p, _o, nd)| AlignedBuf::uninit(nd.len()))
                    .collect::<ChunkletResult<Vec<_>>>()?,
                _ => Vec::new(),
            };
            let new_strips = match kind {
                Kind6::Rw => (0..k)
                    .map(|_| AlignedBuf::uninit(strip))
                    .collect::<ChunkletResult<Vec<_>>>()?,
                _ => Vec::new(),
            };
            if lost.iter().all(|pos| *pos >= k || is_overwritten(&raw.mods, *pos, strip)) {
                lost.clear();
            }
            stripe_keys.push(key);
            segs.push(Seg6 {
                set_idx: raw.set_idx,
                strip_base: raw.strip_base,
                data_per_set: k,
                kind,
                mods: raw.mods,
                p: AlignedBuf::uninit(strip)?,
                q: AlignedBuf::uninit(strip)?,
                old_data,
                new_strips,
                lost,
            });
        }

        wp::add(&wp::R6_BATCH_STRIPES, segs.len() as u64);
        let planned_at = wp::record_since(&wp::R6_PLAN_NS, call_started);

        // Hold every touched stripe lock across read+compute+write, acquired in
        // one globally-sorted batch (matches `write_key`'s bucket order).
        let guards = self.stripe_locks.write_keys(&stripe_keys);
        let locked_at = wp::record_since(&wp::R6_LOCK_NS, planned_at);
        if self.faults.is_any_torn(&stripe_keys) {
            // The serial path knows how to write those. It takes the locks itself.
            wp::add(&wp::R6_BATCH_SERIAL_BAILS, 1);
            drop(guards);
            for (offset, buf) in ops {
                self.write_at(*offset, buf)?;
            }
            wp::record_since(&wp::R6_TOTAL_NS, call_started);
            return Ok(());
        }

        // Phase 1: one batched read submit for every segment's RMW reads.
        let mut reads: Vec<StripRead> = Vec::new();
        for seg in segs.iter_mut() {
            self.r6_collect_reads(seg, &mut reads);
        }
        let read_result = parallel_strip_reads(&mut reads);
        drop(reads);
        let read_at = wp::record_since(&wp::R6_READ_NS, locked_at);
        if let Err(e) = read_result {
            // A member faulted on a Phase-1 old-data/P/Q read (dead-but-not-yet-
            // isolated). We hold the batch's stripe write locks; re-entering
            // write_at here would re-lock the same buckets (self-deadlock). Drop
            // the guards, then replay serially — each stripe re-locks on its own
            // and write_one_stripe_segment handles the fault via PDW→RW. The
            // flusher's spans are disjoint, so dropping the batch guards loses no
            // cross-stripe consistency.
            if is_runtime_read_fault(&e) {
                wp::add(&wp::R6_BATCH_SERIAL_BAILS, 1);
                drop(guards);
                for (offset, buf) in ops {
                    self.write_at(*offset, buf)?;
                }
                wp::record_since(&wp::R6_TOTAL_NS, call_started);
                return Ok(());
            }
            return Err(e);
        }

        for seg in segs.iter_mut() {
            self.r6_fill_in_lost(seg)?;
        }

        let intent_started = Instant::now();
        let intent = self.faults.begin_write(&self.desc, &self.members, &stripe_keys)?;
        // It has a counter of its own, so it is not part of the phase that begins here.
        let read_at = read_at + intent_started.elapsed();

        // Phases 2+3. Each segment is its own redundancy group.
        let results = if self.pipeline_eligible(&segs) {
            // Interleaved: compute one segment's P/Q, hand its strips to the
            // backend, and only then compute the next. The two-phase form below
            // leaves every member idle for the whole compute leg.
            self.r6_pipelined_submit(&mut segs, read_at)
        } else {
            for seg in segs.iter_mut() {
                self.r6_compute(seg);
            }
            let computed_at = wp::record_since(&wp::R6_COMPUTE_NS, read_at);
            let mut writes: Vec<StripWrite> = Vec::new();
            for seg in segs.iter() {
                self.r6_collect_writes(seg, &mut writes);
            }
            let results = submit_strip_writes_detailed(&writes);
            wp::record_since(&wp::R6_WRITE_NS, computed_at);
            results
        };

        // Before looking at the results: if one stripe failed, the new members still
        // have to stay in step with the others.
        self.r6_write_forward(&segs);

        // Absorption only looks at ops that failed or went to an out-of-date PD,
        // so rebuild the op list lazily: the all-Ok path is the overwhelming
        // majority and would otherwise pay `ops` Arc clones for nothing. Rebuilding is exact
        // because `r6_collect_writes` is the same producer the submit used, in
        // the same segment order.
        if results.iter().any(|result| result.is_err())
            || segs.iter().any(|seg| self.has_out_of_date_member(seg.set_idx))
        {
            let mut writes: Vec<StripWrite> = Vec::new();
            let mut group_of: Vec<u32> = Vec::new();
            for (gi, seg) in segs.iter().enumerate() {
                self.r6_collect_writes(seg, &mut writes);
                // Tag every op this seg just appended with the seg's group index.
                group_of.resize(writes.len(), gi as u32);
            }
            let result = self.absorb(&writes, &results, &group_of, |g| segs[g as usize].set_idx);
            self.faults.note_parity(&stripe_keys, intent, result)?;
        } else {
            self.faults.note_parity(&stripe_keys, intent, Ok(()))?;
        }
        let total = wp::record_since(&wp::R6_TOTAL_NS, call_started);
        wp::record_max(
            &wp::R6_TOTAL_NS_MAX,
            total.saturating_duration_since(call_started).as_nanos() as u64,
        );
        Ok(())
    }

    /// The positions in the set whose member has no good data.
    fn lost_members(&self, set_idx: usize) -> Vec<usize> {
        let n = self.desc.set_size as usize;
        (0..n).filter(|pos| !self.has_data(set_idx * n + pos)).collect()
    }

    fn has_out_of_date_member(&self, set_idx: usize) -> bool {
        let n = self.desc.set_size as usize;
        let mut set = self.members.iter().zip(&self.desc.members).skip(set_idx * n).take(n);
        set.any(|(pd, m)| pd.as_ref().is_some_and(|pd| !pd.is_up_to_date(m.chunklet_index)))
    }

    /// Whether this batch may take the pipelined writer. Requires the knob and a
    /// geometry whose per-segment op count fits one dispatch hand-off; a single
    /// segment must be admissible in one go or the backend's slot table could
    /// refuse it and the dispatch would stall.
    fn pipeline_eligible(&self, segs: &[Seg6<'_>]) -> bool {
        let window = super::pipeline_window_stripes();
        window > 0
            && segs.len() > 1
            && self.data_per_set + 2 <= MAX_PIPELINE_SEGMENT_OPS
            && !self.members.iter().any(|member| member.is_none())
    }

    /// Compute + submit interleaved. Returns per-op results in the same order
    /// the two-phase arm would have produced them, so the caller's absorption
    /// and group mapping are identical.
    fn r6_pipelined_submit(
        &self,
        segs: &mut [Seg6<'_>],
        read_at: Instant,
    ) -> Vec<ChunkletResult<()>> {
        let total_ops: usize = segs.iter().map(|seg| seg.mods.len() + 2).sum();
        let window_ops = super::pipeline_window_stripes()
            .saturating_mul(self.data_per_set + 2)
            .max(self.data_per_set + 2);
        // Any member serves as the backend handle: every PD in one LD belongs to
        // one pool and shares one backend Arc. `pipeline_eligible` already
        // established that none is missing.
        let pd = self.members[0]
            .as_ref()
            .expect("pipeline requires every member present")
            .clone();
        let results = {
            let mut pipeline = Raid6Pipeline {
                ld: self,
                remaining: segs,
                in_flight: 0,
                window_ops,
                next_index: 0,
                compute_ns: 0,
            };
            let results = submit_strip_writes_dispatched(&pd, total_ops, &mut pipeline);
            // The compute legs happened INSIDE the submit, so report them as an
            // overlapping sub-interval rather than pretending they are disjoint.
            wp::add(&wp::R6_COMPUTE_NS, pipeline.compute_ns);
            results
        };
        let done_at = wp::record_since(&wp::R6_WRITE_NS, read_at);
        wp::add(
            &wp::R6_PIPELINE_NS,
            done_at.saturating_duration_since(read_at).as_nanos() as u64,
        );
        results
    }

    /// Append `seg`'s RMW reads (into its owned scratch) to the shared batch.
    fn r6_collect_reads<'s>(&self, seg: &'s mut Seg6<'_>, reads: &mut Vec<StripRead<'s>>) {
        let set_idx = seg.set_idx;
        let strip_base = seg.strip_base;
        let strip = self.strip_bytes as usize;
        match seg.kind {
            Kind6::Full | Kind6::DataOnly => {}
            Kind6::Pdw => {
                let Seg6 {
                    mods,
                    old_data,
                    p,
                    q,
                    ..
                } = &mut *seg;
                for ((pos, off, nd), old) in mods.iter().zip(old_data.iter_mut()) {
                    let m = self.member_idx_data(set_idx, *pos);
                    let pd = self.members[m].as_ref().expect("healthy PDW data PD");
                    let len = nd.len();
                    reads.push(StripRead {
                        pd: pd.clone(),
                        chunklet_index: self.desc.members[m].chunklet_index,
                        in_chunklet_off: strip_base + off,
                        // Slice to the mod's length, not the buffer's: `uninit`
                        // rounds up to a block for a sub-block mod.
                        data: &mut old.as_mut_slice()[..len],
                    });
                }
                let pm = self.member_idx_p(set_idx);
                let pdp = self.members[pm].as_ref().expect("healthy PDW P");
                reads.push(StripRead {
                    pd: pdp.clone(),
                    chunklet_index: self.desc.members[pm].chunklet_index,
                    in_chunklet_off: strip_base,
                    data: p.as_mut_slice(),
                });
                let qm = self.member_idx_q(set_idx);
                let pdq = self.members[qm].as_ref().expect("healthy PDW Q");
                reads.push(StripRead {
                    pd: pdq.clone(),
                    chunklet_index: self.desc.members[qm].chunklet_index,
                    in_chunklet_off: strip_base,
                    data: q.as_mut_slice(),
                });
            }
            Kind6::Rw => {
                let Seg6 {
                    mods,
                    new_strips,
                    p,
                    q,
                    lost,
                    ..
                } = &mut *seg;
                let parity = self.parity_to_recover(lost);
                let [p, q] = [p, q].map(|strip| std::slice::from_mut(strip));
                let strips = new_strips.iter_mut().chain(p).chain(q);
                for (pos, strip_buf) in strips.enumerate() {
                    // Fully-modified positions are filled from new data in the
                    // compute phase; every other position reads its base strip.
                    // Computing what a lost member held takes all the others.
                    let is_read = if pos >= self.data_per_set {
                        parity.contains(&pos)
                    } else if lost.is_empty() {
                        !is_overwritten(mods, pos, strip)
                    } else {
                        !lost.contains(&pos)
                    };
                    if !is_read {
                        continue;
                    }
                    let m = self.member_idx_data(set_idx, pos);
                    let pd = self.members[m].as_ref().expect("RW reads members that have data");
                    reads.push(StripRead {
                        pd: pd.clone(),
                        chunklet_index: self.desc.members[m].chunklet_index,
                        in_chunklet_off: strip_base,
                        data: strip_buf.as_mut_slice(),
                    });
                }
            }
        }
    }

    /// Compute what the lost members held, where the new parity depends on it.
    fn r6_fill_in_lost(&self, seg: &mut Seg6<'_>) -> ChunkletResult<()> {
        let Seg6 { new_strips, p, q, lost, .. } = seg;
        if lost.is_empty() {
            return Ok(());
        }
        self.fill_in_lost_data(seg.set_idx, lost, new_strips, [p, q])
    }

    /// Recompute the segment's P/Q from the read-phase results.
    fn r6_compute(&self, seg: &mut Seg6<'_>) {
        match seg.kind {
            Kind6::DataOnly => {}
            Kind6::Full => {
                // One pass over the data with P/Q held in vector registers.
                // `encode_pq` writes rather than accumulates, so the strips are
                // deliberately NOT pre-zeroed here.
                let data: Vec<(&[u8], u8)> = seg
                    .mods
                    .iter()
                    .map(|&(pos, _off, nd)| (nd, gf256::g_pow(pos)))
                    .collect();
                parity::encode_pq(seg.p.as_mut_slice(), seg.q.as_mut_slice(), &data);
            }
            Kind6::Pdw => {
                // `seg.p` / `seg.q` already hold the OLD syndromes read from
                // disk, and each position touches a disjoint byte range, so the
                // delta folds straight into them. That drops the two full-strip
                // delta buffers, the `d` scratch, and the two closing full-strip
                // XOR passes the delta buffers required — `d = new ^ old` now
                // never reaches memory at all.
                let Seg6 {
                    mods,
                    old_data,
                    p,
                    q,
                    ..
                } = &mut *seg;
                for ((pos, off, nd), old) in mods.iter().zip(old_data.iter()) {
                    let off = *off as usize;
                    let len = nd.len();
                    parity::accumulate_delta_pq(
                        &mut p.as_mut_slice()[off..off + len],
                        &mut q.as_mut_slice()[off..off + len],
                        nd,
                        &old.as_slice()[..len],
                        gf256::g_pow(*pos),
                    );
                }
            }
            Kind6::Rw => {
                for &(pos, off, nd) in &seg.mods {
                    let off = off as usize;
                    seg.new_strips[pos].as_mut_slice()[off..off + nd.len()].copy_from_slice(nd);
                }
                let data: Vec<(&[u8], u8)> = seg
                    .new_strips
                    .iter()
                    .enumerate()
                    .map(|(i, s)| (s.as_slice(), gf256::g_pow(i)))
                    .collect();
                parity::encode_pq(seg.p.as_mut_slice(), seg.q.as_mut_slice(), &data);
            }
        }
    }

    /// Append `seg`'s data + P + Q writes to the shared batch, except those of members
    /// that are gone. Data payloads borrow the caller's buffers; P/Q borrow the
    /// segment's computed scratch.
    fn r6_collect_writes<'s>(&self, seg: &'s Seg6<'s>, writes: &mut Vec<StripWrite<'s>>) {
        for (pos, off, data) in seg.strips() {
            let m = self.member_idx_data(seg.set_idx, pos);
            let Some(pd) = &self.members[m] else { continue };
            writes.push(StripWrite {
                pd: pd.clone(),
                chunklet_index: self.desc.members[m].chunklet_index,
                in_chunklet_off: seg.strip_base + off,
                data,
            });
        }
    }

    /// [`Self::write_forward`] for a batch, in one submit: a new member that has its
    /// copy of the stripe already gets what the old one gets, or would get.
    fn r6_write_forward(&self, segs: &[Seg6<'_>]) {
        let guard = self.rebuild.read();
        let Some(progress) = guard.as_ref() else {
            return;
        };
        let mut writes: Vec<StripWrite> = Vec::new();
        let mut shadows = Vec::new();
        for seg in segs {
            let Some(set) = progress.filling(seg.set_idx) else { continue };
            if !set.takes_writes_to(seg.strip_base / self.strip_bytes) {
                continue;
            }
            for (pos, off, data) in seg.strips() {
                for shadow in set.shadows.iter().filter(|shadow| shadow.pos_in_set == pos) {
                    writes.push(StripWrite {
                        pd: shadow.pd.clone(),
                        chunklet_index: shadow.chunklet_index,
                        in_chunklet_off: seg.strip_base + off,
                        data,
                    });
                    shadows.push((set, seg.set_idx, shadow));
                }
            }
        }
        if writes.is_empty() {
            return;
        }
        for (result, (set, set_idx, shadow)) in submit_strip_writes_detailed(&writes)
            .iter()
            .zip(shadows)
        {
            if let Err(e) = result {
                set.forward_failed(set_idx, shadow, e);
            }
        }
    }
}

/// Ops one segment may contribute in a single dispatch hand-off. The backend's
/// streaming submit tracks in-flight writes in a fixed slot table, so a segment
/// that could not be admitted whole would stall the pipeline; this keeps the
/// eligibility check honest for absurd geometries instead of discovering it at
/// runtime.
const MAX_PIPELINE_SEGMENT_OPS: usize = 64;

/// Pull-based producer for the pipelined RAID6 writer.
///
/// The backend asks for work whenever it has ring room, so this is where the P/Q
/// compute for the NEXT segment happens — while the previous segment's strips
/// are still in flight. Throttling is `Pending`: without it the backend would
/// drain the whole plan into its slot table in one `fill_ready` loop, which is
/// just the two-phase writer again with extra steps.
///
/// `remaining` is a `&mut` slice consumed head-first. Handing out
/// `StripWrite<'a>` borrowed from a segment while still holding `&mut` to the
/// segments AFTER it is what `split_at_mut` is for: the head is reborrowed as
/// shared for `'a` and the tail stays mutable. No `unsafe`, and the borrow
/// checker enforces that a segment is never mutated once its strips are in
/// flight.
struct Raid6Pipeline<'a, 'd> {
    ld: &'a LdRaid6,
    remaining: &'a mut [Seg6<'d>],
    /// Ops handed out whose completion has not been reported back.
    in_flight: usize,
    /// Cap on `in_flight`. The whole point of the struct.
    window_ops: usize,
    /// Next `DispatchedWrite::index`. Assigned in the same order the two-phase
    /// arm builds its flat batch, which is what makes the results comparable.
    next_index: usize,
    /// Compute time spent inside the submit, for the overlapping sub-measure.
    compute_ns: u64,
}

impl<'a, 'd> Raid6Pipeline<'a, 'd> {
    /// Compute the head segment's syndromes and hand out its strips.
    fn produce(&mut self, max_ops: usize) -> WriteDispatchStatus<'a> {
        if self.remaining.is_empty() {
            return WriteDispatchStatus::Complete;
        }
        if self.remaining[0].mods.len() + 2 > max_ops {
            // Cannot admit a whole segment right now. Never happens under
            // `pipeline_eligible` (a segment is at most
            // `MAX_PIPELINE_SEGMENT_OPS` and the backend's table is far larger),
            // but returning Pending keeps it a stall rather than a contract
            // violation.
            return WriteDispatchStatus::Pending;
        }
        let taken = std::mem::take(&mut self.remaining);
        let (head, tail) = taken.split_at_mut(1);
        self.remaining = tail;

        let started = Instant::now();
        self.ld.r6_compute(&mut head[0]);
        self.compute_ns = self
            .compute_ns
            .saturating_add(started.elapsed().as_nanos().min(u64::MAX as u128) as u64);

        // Move the `&mut` into a shared reborrow so the strips can be lent for
        // the whole `'a`, then the segment is frozen for as long as its ops are
        // in flight.
        let head: &'a [Seg6<'d>] = head;
        let mut writes: Vec<StripWrite<'a>> = Vec::with_capacity(head[0].mods.len() + 2);
        self.ld.r6_collect_writes(&head[0], &mut writes);
        let admitted: Vec<DispatchedWrite<'a>> = writes
            .into_iter()
            .map(|write| {
                let index = self.next_index;
                self.next_index += 1;
                DispatchedWrite { index, write }
            })
            .collect();
        self.in_flight += admitted.len();
        WriteDispatchStatus::Ready(admitted)
    }
}

impl<'a, 'd> WriteDispatch<'a> for Raid6Pipeline<'a, 'd> {
    fn poll_ready(&mut self, max_ops: usize) -> WriteDispatchStatus<'a> {
        if self.in_flight >= self.window_ops {
            return WriteDispatchStatus::Pending;
        }
        self.produce(max_ops)
    }

    fn wait_ready(&mut self, max_ops: usize) -> WriteDispatchStatus<'a> {
        // Only called when the backend owns nothing, so the window cannot be the
        // thing to wait for — ignoring it here is what guarantees progress.
        self.produce(max_ops)
    }

    fn writes_completed(&mut self, completions: &[DispatchedCompletion], _service_ns: u64) {
        self.in_flight = self.in_flight.saturating_sub(completions.len());
    }
}
