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
mod exact_lock;
pub(crate) mod intent;
pub mod gf256;
pub mod mirror;
pub mod parity;
pub mod plain;
pub mod raid0;
pub mod raid5;
pub mod raid6;
pub(crate) mod solve;
mod stripe_lock;

pub use descriptor::{LdDescriptor, LdList};
pub use mirror::LdMirror;
pub use plain::LdPlain;
pub use raid0::LdRaid0;
pub use raid5::LdRaid5;
pub use raid6::LdRaid6;
pub use stripe_lock::LockContentionStats;
pub(crate) use stripe_lock::{StripeLockTable, STRIPE_LOCK_GROUP_SHIFT_BATCHED};

use std::sync::Arc;

use crate::error::{ChunkletError, ChunkletResult};
use crate::io::AlignedBuf;
use crate::pd::PhysicalDisk;
use crate::pool::{CheckedRead, Settled};
use crate::types::{LdId, BLOCK_SIZE};

// `StripWrite` and the cross-PD batched-write submission helper live in
// `src/io/backend.rs` now (selectable between SyncBackend and
// UringBackend per Pool). Re-export so existing `use crate::ld::{...,
// StripWrite}` import sites keep working.
pub(crate) use crate::io::backend::{
    submit_strip_reads as parallel_strip_reads, submit_strip_writes_detailed, StripRead, StripWrite,
};

thread_local! {
    static SURVIVORS: std::cell::RefCell<Option<AlignedBuf>> =
        const { std::cell::RefCell::new(None) };
}

/// Larger buffers are not kept for the next call.
const KEPT_SURVIVOR_BYTES: usize = 4 << 20;

/// Read the same range of several chunklets, all at the same time, and hand them to
/// `use_them` in that order. What a lost strip is computed from.
pub(crate) fn read_same_range<T>(
    chunklets: &[(&Arc<PhysicalDisk>, u32)],
    in_chunklet_off: u64,
    len: usize,
    use_them: impl FnOnce(std::slice::ChunksExact<'_, u8>) -> T,
) -> ChunkletResult<T> {
    let need = chunklets.len() * len;
    if need == 0 {
        return Ok(use_them([].chunks_exact(1)));
    }
    let kept = SURVIVORS.take().filter(|buf| buf.len() >= need);
    let mut buf = match kept {
        Some(buf) => buf,
        None => AlignedBuf::new(need)?,
    };
    let bytes = &mut buf.as_mut_slice()[..need];
    let mut reads: Vec<StripRead> = chunklets
        .iter()
        .zip(bytes.chunks_exact_mut(len))
        .map(|(&(pd, chunklet_index), data)| StripRead {
            pd: pd.clone(),
            chunklet_index,
            in_chunklet_off,
            data,
        })
        .collect();
    let result = parallel_strip_reads(&mut reads);
    drop(reads);
    let result = result.map(|()| use_them(buf.as_slice()[..need].chunks_exact(len)));
    if buf.len() <= KEPT_SURVIVOR_BYTES {
        SURVIVORS.set(Some(buf));
    }
    result
}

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

    /// How many copies of its data the LD keeps, each of which [`Self::read_copy`]
    /// can read. 1 = nothing but [`Self::read_at`] to read with.
    fn copies(&self) -> usize {
        1
    }

    /// [`Self::read_at`] from the given copy. For a caller with checksums of its own that
    /// found wrong bytes: this LD has none and cannot tell which copy is right. What is on
    /// a disk that is out of use comes from another copy, so that two missing disks do not
    /// leave holes in all of them. A read error of a disk in use is returned as it is.
    fn read_copy(&self, _copy: usize, offset: u64, buf: &mut [u8]) -> ChunkletResult<()> {
        self.read_at(offset, buf)
    }

    /// [`Self::read_at`] for a caller with a checksum, that has found wrong bytes there: read
    /// again until `is_good`, with what the parity or the other copies say of the strips that
    /// may be wrong. What is found that way is written back, so the next read is right. At most
    /// 1 MiB. `is_good` is called while writes to these stripes wait, up to some thousand times.
    fn read_checked(
        &self,
        offset: u64,
        buf: &mut [u8],
        is_good: &dyn Fn(&[u8]) -> bool,
    ) -> ChunkletResult<CheckedRead> {
        self.read_at(offset, buf)?;
        Ok(if is_good(buf) { CheckedRead::Good } else { CheckedRead::Damaged })
    }

    /// Show `choose` every copy of the range, and make the others like the one that it picks.
    /// `None` if it picks none, or the LD keeps no copies: then nothing has changed. Copies on
    /// disks that are out of use are not shown. At most 1 MiB. Writes to the range wait.
    fn settle_copies(
        &self,
        _offset: u64,
        _len: usize,
        _choose: &mut dyn FnMut(&[&[u8]]) -> Option<usize>,
    ) -> ChunkletResult<Option<Settled>> {
        Ok(None)
    }

    /// Whether this LD's healthy reads skip the range lock only after
    /// [`crate::Pool::set_unlocked_reads`] named it, instead of with the
    /// process-wide switch. Mirrors: one pool can hold several with different
    /// callers (onyx: the LV2 ring and the metadb page window), and only the
    /// embedder knows which of them never reads bytes it is writing.
    fn unlocked_reads_opt_in(&self) -> bool {
        false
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
                let bad = pd
                    .chunklet_state(m.chunklet_index)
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
