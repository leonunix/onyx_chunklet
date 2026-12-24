//! RAID6 reconstruct primitives (Anvin P/Q): degraded reads + rebuild.
//! Split out of the parent module to keep it under the file-size limit;
//! these are `impl LdRaid6` methods and see the parent's private items.
use super::*;

impl LdRaid6 {
    /// Encode P from all K data strips at `in_chunklet_off`, reconstructing those that
    /// are lost.
    pub fn encode_p_strip(
        &self,
        set_idx: usize,
        in_chunklet_off: u64,
        out: &mut [u8],
    ) -> ChunkletResult<()> {
        out.fill(0);
        let mut tmp = vec![0u8; out.len()];
        for pos in 0..self.data_per_set {
            self.read_or_reconstruct(set_idx, pos, in_chunklet_off, &mut tmp)?;
            gf256::xor_into(out, &tmp);
        }
        Ok(())
    }

    /// [`Self::encode_p_strip`] for Q.
    pub fn encode_q_strip(
        &self,
        set_idx: usize,
        in_chunklet_off: u64,
        out: &mut [u8],
    ) -> ChunkletResult<()> {
        out.fill(0);
        let mut tmp = vec![0u8; out.len()];
        for pos in 0..self.data_per_set {
            self.read_or_reconstruct(set_idx, pos, in_chunklet_off, &mut tmp)?;
            gf256::mul_xor_into(out, &tmp, gf256::g_pow(pos));
        }
        Ok(())
    }

    fn read_or_reconstruct(
        &self,
        set_idx: usize,
        data_pos: usize,
        in_chunklet_off: u64,
        out: &mut [u8],
    ) -> ChunkletResult<()> {
        if self.has_data(self.member_idx_data(set_idx, data_pos)) {
            self.read_data_strip(set_idx, data_pos, in_chunklet_off, out)
        } else {
            self.reconstruct_data_range(set_idx, data_pos, in_chunklet_off, out)
        }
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

    /// Generic per-member rebuild helper: dispatches to the right reconstruct
    /// path based on member role + what else of the set is lost. The member itself
    /// can still be there, on a PD that is drained.
    pub fn reconstruct_member_strip(
        &self,
        member_idx: usize,
        in_chunklet_off: u64,
        out: &mut [u8],
    ) -> ChunkletResult<()> {
        let n = self.desc.set_size as usize;
        let set_idx = member_idx / n;
        let pos = member_idx % n;
        if pos == self.data_per_set {
            self.encode_p_strip(set_idx, in_chunklet_off, out)
        } else if pos == self.data_per_set + 1 {
            self.encode_q_strip(set_idx, in_chunklet_off, out)
        } else {
            self.reconstruct_data_range(set_idx, pos, in_chunklet_off, out)
        }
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
        self.read_p(set_idx, in_chunklet_off, out)?;
        let mut tmp = vec![0u8; out.len()];
        for pos in 0..self.data_per_set {
            if pos == missing_data_pos {
                continue;
            }
            self.read_data_strip(set_idx, pos, in_chunklet_off, &mut tmp)?;
            gf256::xor_into(out, &tmp);
        }
        Ok(())
    }

    /// Reconstruct one missing data position via Q (used when P is the
    /// missing parity).
    ///
    /// `Q = Σ g^i · D_i` ⇒  `g^x · D_x = Q ⊕ Σ_{i≠x} g^i · D_i`
    /// ⇒  `D_x = g^(-x) · (Q ⊕ Σ_{i≠x} g^i · D_i)`
    pub fn reconstruct_one_data_via_q(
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
        self.read_q(set_idx, in_chunklet_off, out)?;
        let mut tmp = vec![0u8; out.len()];
        for pos in 0..self.data_per_set {
            if pos == missing_data_pos {
                continue;
            }
            self.read_data_strip(set_idx, pos, in_chunklet_off, &mut tmp)?;
            gf256::mul_xor_into(out, &tmp, gf256::g_pow(pos));
        }
        // out now = g^x · D_x; multiply by g^(-x) = inv(g^x).
        let g_neg_x = gf256::inv(gf256::g_pow(missing_data_pos));
        for byte in out.iter_mut() {
            *byte = gf256::mul(*byte, g_neg_x);
        }
        Ok(())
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
        // Compute Pd = ⊕ surviving D_i ⊕ P,  Qd = ⊕ g^i·surviving D_i ⊕ Q.
        let mut pd = vec![0u8; strip_len];
        let mut qd = vec![0u8; strip_len];
        let mut tmp = vec![0u8; strip_len];

        self.read_p(set_idx, in_chunklet_off, &mut pd)?;
        self.read_q(set_idx, in_chunklet_off, &mut qd)?;
        for i in 0..self.data_per_set {
            if i == x || i == y {
                continue;
            }
            self.read_data_strip(set_idx, i, in_chunklet_off, &mut tmp)?;
            gf256::xor_into(&mut pd, &tmp);
            gf256::mul_xor_into(&mut qd, &tmp, gf256::g_pow(i));
        }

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
        for i in 0..strip_len {
            let qbyte = qd[i] ^ gf256::mul(gy, pd[i]);
            dx[i] = gf256::mul(qbyte, denom_inv);
        }
        let mut dy = pd; // re-use
                         // dy currently = Pd; we want dy = D_x ⊕ Pd. So XOR dx into dy.
        gf256::xor_into(&mut dy, &dx);

        Ok((dx, dy))
    }
}
