//! RAID6 reconstruct primitives (Anvin P/Q): degraded reads + rebuild.
//! Split out of the parent module to keep it under the file-size limit;
//! these are `impl LdRaid6` methods and see the parent's private items.
use super::*;
use crate::io::AlignedBuf;

/// Hands the strips at the given positions of a set, one after the other, to the
/// function: from the members, or from memory if they have been read already.
type Strips<'a> =
    &'a dyn Fn(&[usize], &mut dyn FnMut(usize, &[u8])) -> ChunkletResult<()>;

impl LdRaid6 {
    /// Reconstruct a data range of a member that is gone, or faulted at RUNTIME
    /// while the LD still believes it healthy (dead-but-not-yet-isolated). See
    /// [`Self::recover`]. `out.len()` may cover any block-aligned range contained
    /// within one strip.
    pub(super) fn reconstruct_data_range(
        &self,
        set_idx: usize,
        data_pos: usize,
        in_chunklet_off: u64,
        out: &mut [u8],
    ) -> ChunkletResult<()> {
        self.recover(set_idx, data_pos, in_chunklet_off, out)
    }

    /// Compute a range of the member at `want` in the set from the others.
    ///
    /// Counts that position as lost in addition to the members that are gone or out of
    /// date. If another one does not read here, it counts as lost too, as long as that
    /// is within R6's budget of 2: after a disk failed, the second parity is there for
    /// exactly that. Errors (never returns wrong data) when it is exceeded. Parity is
    /// byte-wise, so every survivor is read at the same `in_chunklet_off`.
    fn recover(
        &self,
        set_idx: usize,
        want: usize,
        in_chunklet_off: u64,
        out: &mut [u8],
    ) -> ChunkletResult<()> {
        let n = self.desc.set_size as usize;
        let has_data = |pos: usize| self.has_data(set_idx * n + pos);
        let mut lost: Vec<usize> = (0..n).filter(|pos| *pos == want || !has_data(*pos)).collect();
        loop {
            let fault = match self.recover_without(set_idx, want, &lost, in_chunklet_off, out) {
                Err(e) if is_runtime_read_fault(&e) => e,
                res => return res,
            };
            let mut unread = Vec::new();
            for pos in (0..n).filter(|pos| !lost.contains(pos)) {
                let read = |pos| {
                    self.read_members(set_idx, &[pos], in_chunklet_off, out.len(), &mut |_, _| ())
                };
                if read(pos).is_err() {
                    unread.push(pos);
                }
            }
            if unread.is_empty() {
                // It reads now.
                return self.recover_without(set_idx, want, &lost, in_chunklet_off, out);
            }
            if lost.len() + unread.len() > 2 {
                let strip = self.strip_bytes as usize;
                if out.len() <= strip {
                    return Err(fault);
                }
                // The bad sectors of two members can be in different stripes.
                return out.chunks_mut(strip).enumerate().try_for_each(|(i, out)| {
                    self.recover(set_idx, want, in_chunklet_off + (i * strip) as u64, out)
                });
            }
            let suspects = unread.iter().map(|pos| {
                let m = &self.desc.members[set_idx * n + pos];
                SuspectMember {
                    pd_id: m.pd,
                    chunklet_index: m.chunklet_index,
                }
            });
            self.faults.report(suspects.collect());
            tracing::warn!(
                "RAID6 LD {} set {}: member {} does not read at {:#x}, going on with the other \
                 parity: {}",
                self.desc.id,
                set_idx,
                unread[0],
                in_chunklet_off,
                fault
            );
            lost.append(&mut unread);
        }
    }

    /// [`Self::recover`] without the members at `lost`, which `want` is one of.
    fn recover_without(
        &self,
        set_idx: usize,
        want: usize,
        lost: &[usize],
        in_chunklet_off: u64,
        out: &mut [u8],
    ) -> ChunkletResult<()> {
        let len = out.len();
        self.recover_from(set_idx, want, lost, out, &|positions, use_it| {
            self.read_members(set_idx, positions, in_chunklet_off, len, use_it)
        })
    }

    /// [`Self::recover_without`], with the other strips from `strips`. Never asks for a
    /// parity that it does not need, see [`Self::parity_to_recover`].
    fn recover_from(
        &self,
        set_idx: usize,
        want: usize,
        lost: &[usize],
        out: &mut [u8],
        strips: Strips<'_>,
    ) -> ChunkletResult<()> {
        let (p, q) = (self.data_per_set, self.data_per_set + 1);
        let mut lost_data: Vec<usize> = lost.iter().copied().filter(|pos| *pos < p).collect();
        lost_data.sort();
        match (&lost_data[..], lost.contains(&p), lost.contains(&q)) {
            _ if lost.len() > 2 => Err(ChunkletError::Invariant(format!(
                "Raid6 set {}: members {:?} are lost, which exceeds budget 2",
                set_idx, lost
            ))),
            (_, _, _) if want >= p => {
                out.fill(0);
                self.for_each_data(set_idx, lost, out.len(), strips, |pos, data| {
                    let factor = if want == p { 1 } else { gf256::g_pow(pos) };
                    gf256::mul_xor_into(out, data, factor)
                })
            }
            ([x, y], _, _) => {
                let (dx, dy) = self.two_data_from(*x, *y, out.len(), strips)?;
                out.copy_from_slice(if want == *x { &dx } else { &dy });
                Ok(())
            }
            (_, false, _) => self.one_data_from(want, out, strips),
            _ => self.one_data_via_q_from(want, out, strips),
        }
    }

    /// Hand every data strip of the stripe to `use_it`, with those at `lost`
    /// reconstructed.
    fn for_each_data(
        &self,
        set_idx: usize,
        lost: &[usize],
        len: usize,
        strips: Strips<'_>,
        mut use_it: impl FnMut(usize, &[u8]),
    ) -> ChunkletResult<()> {
        strips(&self.survivors(lost, &[]), &mut use_it)?;
        for &pos in lost.iter().filter(|pos| **pos < self.data_per_set) {
            let mut data = vec![0u8; len];
            self.recover_from(set_idx, pos, lost, &mut data, strips)?;
            use_it(pos, &data);
        }
        Ok(())
    }

    /// The parity strips that [`Self::fill_in_lost_data`] needs, as positions.
    pub(super) fn parity_to_recover(&self, lost: &[usize]) -> Vec<usize> {
        let (p, q) = (self.data_per_set, self.data_per_set + 1);
        match lost.iter().filter(|pos| **pos < p).count() {
            0 => vec![],
            1 if lost.contains(&p) => vec![q],
            1 => vec![p],
            _ => vec![p, q],
        }
    }

    /// Compute the data strips at `lost` into `data`, from the others in it and from
    /// those of [`Self::parity_to_recover`] in `parity` (P, Q).
    pub(super) fn fill_in_lost_data(
        &self,
        set_idx: usize,
        lost: &[usize],
        data: &mut [AlignedBuf],
        parity: [&AlignedBuf; 2],
    ) -> ChunkletResult<()> {
        let len = self.strip_bytes as usize;
        for &want in lost.iter().filter(|pos| **pos < self.data_per_set) {
            let mut out = AlignedBuf::uninit(len)?;
            self.recover_from(set_idx, want, lost, out.as_mut_slice(), &|positions, use_it| {
                for &pos in positions {
                    let strip = data.get(pos).unwrap_or_else(|| parity[pos - data.len()]);
                    use_it(pos, strip.as_slice());
                }
                Ok(())
            })?;
            data[want] = out;
        }
        Ok(())
    }

    /// Read the same range of the members at `positions` in the set, all at once, and
    /// hand each to `use_it` with its position.
    fn read_members(
        &self,
        set_idx: usize,
        positions: &[usize],
        in_chunklet_off: u64,
        len: usize,
        use_it: &mut dyn FnMut(usize, &[u8]),
    ) -> ChunkletResult<()> {
        let base = set_idx * self.desc.set_size as usize;
        let chunklets = positions
            .iter()
            .map(|pos| {
                let m = base + pos;
                Ok((self.member_pd(m)?, self.desc.members[m].chunklet_index))
            })
            .collect::<ChunkletResult<Vec<_>>>()?;
        crate::ld::read_same_range(&chunklets, in_chunklet_off, len, |strips| {
            positions.iter().zip(strips).for_each(|(pos, strip)| use_it(*pos, strip))
        })
    }

    /// The positions of the data strips that are not in `missing`, and `parity`.
    fn survivors(&self, missing: &[usize], parity: &[usize]) -> Vec<usize> {
        let data = (0..self.data_per_set).filter(|pos| !missing.contains(pos));
        data.chain(parity.iter().copied()).collect()
    }

    pub fn stripes_per_chunklet(&self) -> u64 {
        CHUNKLET_USER_BYTES / self.strip_bytes
    }

    pub fn strip_bytes(&self) -> u64 {
        self.strip_bytes
    }

    pub fn data_per_set(&self) -> usize {
        self.data_per_set
    }

    /// [`Self::recover`] for a rebuild. The member itself can still be there, on a PD
    /// that is drained.
    pub fn reconstruct_member_strip(
        &self,
        member_idx: usize,
        in_chunklet_off: u64,
        out: &mut [u8],
    ) -> ChunkletResult<()> {
        let n = self.desc.set_size as usize;
        let set_idx = member_idx / n;
        let pos = member_idx % n;
        self.recover(set_idx, pos, in_chunklet_off, out)
    }

    /// Reconstruct one missing data position via P (XOR of surviving data
    /// strips with P). Identical to RAID-5's reconstruct.
    pub fn reconstruct_one_data(
        &self,
        set_idx: usize,
        missing_data_pos: usize,
        in_chunklet_off: u64,
        out: &mut [u8],
    ) -> ChunkletResult<()> {
        if missing_data_pos >= self.data_per_set {
            return Err(ChunkletError::Invariant(format!(
                "missing_data_pos {} >= data_per_set {}",
                missing_data_pos, self.data_per_set
            )));
        }
        let len = out.len();
        self.one_data_from(missing_data_pos, out, &|positions, use_it| {
            self.read_members(set_idx, positions, in_chunklet_off, len, use_it)
        })
    }

    fn one_data_from(&self, x: usize, out: &mut [u8], strips: Strips<'_>) -> ChunkletResult<()> {
        out.fill(0);
        strips(&self.survivors(&[x], &[self.data_per_set]), &mut |_, strip| {
            gf256::xor_into(out, strip)
        })
    }

    /// Reconstruct one missing data position via Q (used when P is the
    /// missing parity).
    ///
    /// `Q = Σ g^i · D_i` ⇒  `g^x · D_x = Q ⊕ Σ_{i≠x} g^i · D_i`
    /// ⇒  `D_x = g^(-x) · (Q ⊕ Σ_{i≠x} g^i · D_i)`
    fn one_data_via_q_from(
        &self,
        x: usize,
        out: &mut [u8],
        strips: Strips<'_>,
    ) -> ChunkletResult<()> {
        // Q ⊕ Σ g^i · D_i = g^x · D_x, times g^(-x).
        let g_neg_x = gf256::inv(gf256::g_pow(x));
        out.fill(0);
        strips(&self.survivors(&[x], &[self.data_per_set + 1]), &mut |pos, strip| {
            let g_i = if pos < self.data_per_set { gf256::g_pow(pos) } else { 1 };
            gf256::mul_xor_into(out, strip, gf256::mul(g_i, g_neg_x))
        })
    }

    /// Reconstruct two missing data positions x < y via the PQ system.
    /// Outputs `(D_x, D_y)`.
    pub fn reconstruct_two_data(
        &self,
        set_idx: usize,
        x: usize,
        y: usize,
        in_chunklet_off: u64,
        strip_len: usize,
    ) -> ChunkletResult<(Vec<u8>, Vec<u8>)> {
        if !(x < y && y < self.data_per_set) {
            return Err(ChunkletError::Invariant(format!(
                "two-failure positions invalid: x={} y={} K={}",
                x, y, self.data_per_set
            )));
        }
        self.two_data_from(x, y, strip_len, &|positions, use_it| {
            self.read_members(set_idx, positions, in_chunklet_off, strip_len, use_it)
        })
    }

    fn two_data_from(
        &self,
        x: usize,
        y: usize,
        strip_len: usize,
        strips: Strips<'_>,
    ) -> ChunkletResult<(Vec<u8>, Vec<u8>)> {
        // Compute Pd = ⊕ surviving D_i ⊕ P,  Qd = ⊕ g^i·surviving D_i ⊕ Q.
        let mut pd = vec![0u8; strip_len];
        let mut qd = vec![0u8; strip_len];
        let (p, q) = (self.data_per_set, self.data_per_set + 1);
        strips(&self.survivors(&[x, y], &[p, q]), &mut |pos, strip| {
            if pos != q {
                gf256::xor_into(&mut pd, strip);
            }
            if pos != p {
                let g_i = if pos == q { 1 } else { gf256::g_pow(pos) };
                gf256::mul_xor_into(&mut qd, strip, g_i);
            }
        })?;

        // Solve:
        //   Pd = D_x ⊕ D_y
        //   Qd = g^x · D_x ⊕ g^y · D_y
        // ⇒ D_x = (g^(-y) · Qd ⊕ g^(x-y) · Pd) · 1 / (g^(x-y) ⊕ 1)  -- nope, let me redo
        //
        // From Pd: D_y = D_x ⊕ Pd
        // Substitute into Qd:
        //   Qd = g^x · D_x ⊕ g^y · (D_x ⊕ Pd)
        //      = (g^x ⊕ g^y) · D_x ⊕ g^y · Pd
        // ⇒ D_x = (Qd ⊕ g^y · Pd) · 1 / (g^x ⊕ g^y)
        let gx = gf256::g_pow(x);
        let gy = gf256::g_pow(y);
        let denom = gx ^ gy;
        let denom_inv = gf256::inv(denom);

        let mut dx = vec![0u8; strip_len];
        gf256::mul_xor_into(&mut dx, &qd, denom_inv);
        gf256::mul_xor_into(&mut dx, &pd, gf256::mul(gy, denom_inv));
        let mut dy = pd; // re-use
                         // dy currently = Pd; we want dy = D_x ⊕ Pd. So XOR dx into dy.
        gf256::xor_into(&mut dy, &dx);

        Ok((dx, dy))
    }
}
