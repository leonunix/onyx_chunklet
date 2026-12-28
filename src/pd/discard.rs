//! Telling the disk which chunklets nobody has data in.
//!
//! A flash disk keeps whatever was once written, and moves it around to make room for
//! what is written next. The less of itself it knows to be unused, the more it moves: ten
//! disks that had been full once wrote every byte of the user two to three times, at a
//! quarter of their speed (2026-12-25). A chunklet that is freed is therefore discarded, and
//! so is what is free inside of an LD ([`crate::Pool::discard_in_ld`]).
//!
//! What was discarded is known in memory only. After an open the disk is asked instead: a
//! chunklet that an LD had begins with a header, and that is the last thing to be
//! discarded. A disk that does not read as zeros then is told once more.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use parking_lot::Mutex;

use super::PhysicalDisk;
use crate::bitmap::Bitmap;
use crate::error::{ChunkletError, ChunkletResult};
use crate::io::discard::{discard_many, ToDiscard};
use crate::io::AlignedBuf;
use crate::types::{ChunkletState, BLOCK_SIZE, CHUNKLET_SIZE, PD_RESERVED_BYTES};

/// A disk does nothing else meanwhile: 0.3 ms for this much, 4 ms for a chunklet.
pub(crate) const DISCARD_BYTES: u64 = 64 << 20;
/// How much [`PhysicalDisk::try_discard`] writes and discards again.
const TRIED_BYTES: usize = 256 << 10;
/// What it discards of that first. The shortest pieces of an LD are like this.
const TRIED_PIECE: Range<usize> = 4 << 10..20 << 10;

#[derive(Default)]
pub(super) struct Discarded(Mutex<State>);

#[derive(Default)]
struct State {
    /// How much is still to be discarded of the chunklets that were not in use since that
    /// began. It goes from the end to the start.
    left: BTreeMap<u32, u64>,
    /// The same for what is not certain to read as zeros. A chunklet that nobody has written
    /// since the pool was opened is not in here, whatever [`PhysicalDisk::is_blank`] says of
    /// it: that looks at a few blocks only.
    not_zero: BTreeMap<u32, u64>,
    /// Whether what was discarded reads as zeros, once that was tried.
    gives_zeros: Option<bool>,
    /// Why the disk is not told any more.
    refused: Option<String>,
}

fn is_unused(bitmap: &Bitmap, chunklet_index: u32) -> bool {
    matches!(bitmap.get(chunklet_index), Ok(ChunkletState::Free | ChunkletState::Spare))
}

fn is_zero(bytes: &[u8]) -> bool {
    bytes.iter().all(|byte| *byte == 0)
}

impl Discarded {
    pub(super) fn drop_used(&self, now: &Bitmap) {
        let mut state = self.0.lock();
        state.left.retain(|idx, _| is_unused(now, *idx));
        state.not_zero.retain(|idx, _| is_unused(now, *idx));
    }
}

impl State {
    fn gives_zeros(&self) -> bool {
        self.gives_zeros == Some(true) && self.refused.is_none()
    }

    fn not_zero(&self, chunklet_index: u32) -> u64 {
        self.not_zero.get(&chunklet_index).copied().unwrap_or(CHUNKLET_SIZE)
    }
}

impl PhysicalDisk {
    /// The chunklets that nobody has data in.
    pub(crate) fn unused_chunklets(&self) -> Vec<u32> {
        let bitmap = &self.state.read().bitmap;
        (0..bitmap.len()).filter(|idx| is_unused(bitmap, *idx)).collect()
    }

    /// Those of them that the disk was not told of yet.
    pub(crate) fn to_discard(&self) -> Vec<u32> {
        let mut unused = self.unused_chunklets();
        let state = self.discarded.0.lock();
        unused.retain(|idx| state.refused.is_none() && state.left.get(idx) != Some(&0));
        unused
    }

    /// Discard the next [`DISCARD_BYTES`] of the chunklet if it is one of
    /// [`Self::to_discard`]. Returns how much was discarded and how much is left. A disk that
    /// fails this is not asked again. The caller holds `manifest_lock`, so nobody takes the
    /// chunklet meanwhile.
    pub(crate) fn discard_next(&self, chunklet_index: u32) -> ChunkletResult<(u64, u64)> {
        if !is_unused(&self.state.read().bitmap, chunklet_index) {
            return Ok((0, 0));
        }
        let left = {
            let state = self.discarded.0.lock();
            if state.refused.is_some() {
                return Ok((0, 0));
            }
            state.left.get(&chunklet_index).copied()
        };
        // Without the lock: `Pool::metrics` takes it, and the disk may hang.
        let start = PD_RESERVED_BYTES + chunklet_index as u64 * CHUNKLET_SIZE;
        let left = left.unwrap_or_else(|| if self.is_blank(start) { 0 } else { CHUNKLET_SIZE });
        let n = left.min(DISCARD_BYTES);
        let done = match n {
            0 => Ok(()),
            _ => self.raw.discard(start + left - n, n),
        };
        let mut state = self.discarded.0.lock();
        if let Err(e) = done {
            state.refused = Some(e.to_string());
            return Err(e);
        }
        state.left.insert(chunklet_index, left - n);
        if n > 0 && !state.gives_zeros() {
            // Also where it was made zero before.
            state.not_zero.remove(&chunklet_index);
        } else if n > 0 && state.not_zero(chunklet_index) == left {
            state.not_zero.insert(chunklet_index, left - n);
        }
        Ok((n, left - n))
    }

    /// How much of the chunklet may read as something else than zeros.
    pub(crate) fn not_zero(&self, chunklet_index: u32) -> u64 {
        self.discarded.0.lock().not_zero(chunklet_index)
    }

    /// Make the next [`DISCARD_BYTES`] of the chunklet zeros, and return how much is left.
    /// For a chunklet that nobody has data in; the caller holds `manifest_lock`.
    pub(crate) fn zero_next(&self, chunklet_index: u32) -> ChunkletResult<u64> {
        let (left, discards) = {
            let state = self.discarded.0.lock();
            (state.not_zero(chunklet_index), state.gives_zeros())
        };
        let n = left.min(DISCARD_BYTES);
        if n == 0 {
            return Ok(0);
        }
        let at = PD_RESERVED_BYTES + chunklet_index as u64 * CHUNKLET_SIZE + left - n;
        if !(discards && self.raw.discard(at, n).is_ok() && self.reads_zero(at, n)?) {
            self.raw.write_zeros(at, n)?;
        }
        self.discarded.0.lock().not_zero.insert(chunklet_index, left - n);
        Ok(left - n)
    }

    /// Whether a disk did what it was told: it is allowed to forget about a discard. That was one
    /// command, so the ends tell.
    fn reads_zero(&self, at: u64, len: u64) -> ChunkletResult<bool> {
        let mut block = AlignedBuf::new(BLOCK_SIZE as usize)?;
        for at in [at, at + len - BLOCK_SIZE] {
            self.raw.read_at(block.as_mut_slice(), at)?;
            if !is_zero(block.as_slice()) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Find out whether what is discarded reads as zeros, in a chunklet that nobody has data
    /// in. A disk may leave there what it was, or nothing certain. The caller holds
    /// `manifest_lock`.
    pub(crate) fn try_discard(&self, chunklet_index: u32) -> ChunkletResult<()> {
        let at = PD_RESERVED_BYTES + (chunklet_index as u64 + 1) * CHUNKLET_SIZE;
        let at = at - TRIED_BYTES as u64;
        self.discarded.0.lock().not_zero.remove(&chunklet_index);
        let mut buf = AlignedBuf::new(TRIED_BYTES)?;
        buf.as_mut_slice().fill(0xa5);
        self.raw.write_at(buf.as_slice(), at)?;
        let mut gives_zeros = true;
        let mut try_range = |range: Range<usize>| {
            self.raw.discard(at + range.start as u64, range.len() as u64)?;
            self.raw.read_at(buf.as_mut_slice(), at)?;
            let bytes = buf.as_slice();
            gives_zeros &= is_zero(&bytes[range.clone()]);
            let is_kept = |rest: &[u8]| rest.iter().all(|byte| *byte == 0xa5);
            if is_kept(&bytes[..range.start]) && is_kept(&bytes[range.end..]) {
                return Ok(());
            }
            Err(ChunkletError::Device {
                path: self.raw.path().to_path_buf(),
                reason: format!("a discard of {range:?} changed what is next to it"),
            })
        };
        let done = try_range(TRIED_PIECE).and_then(|()| try_range(0..TRIED_BYTES));
        let mut state = self.discarded.0.lock();
        match &done {
            Ok(()) => state.gives_zeros = Some(gives_zeros),
            Err(e) => state.refused = Some(e.to_string()),
        }
        done
    }

    /// Whether [`Self::try_discard`] is still to be done.
    pub(crate) fn is_untried(&self) -> bool {
        let state = self.discarded.0.lock();
        state.gives_zeros.is_none() && state.refused.is_none()
    }

    /// Whether the disk takes discards, and reads as zeros after them.
    pub(crate) fn gives_zeros(&self) -> bool {
        self.discarded.0.lock().gives_zeros()
    }

    /// Discard parts of chunklets that an LD has: chunklet, offset in its user region, and
    /// length. All disks at the same time; the result is the first error of any. A disk
    /// that has one is not asked again.
    pub(crate) fn discard_parts(
        disks: &[(Arc<PhysicalDisk>, Vec<(u32, u64, u64)>)],
    ) -> ChunkletResult<()> {
        let mut work = Vec::with_capacity(disks.len());
        for (pd, parts) in disks {
            let at = |(idx, offset, len): &(u32, u64, u64)| {
                Ok((pd.chunklet_user_abs_offset(*idx, *offset, *len)?, *len))
            };
            let ranges = parts.iter().map(at).collect::<ChunkletResult<_>>()?;
            work.push(ToDiscard { disk: &pd.raw, ranges });
        }
        let mut first_error = Ok(());
        for ((pd, _), result) in disks.iter().zip(discard_many(&work)) {
            if let Err(e) = &result {
                pd.discarded.0.lock().refused = Some(e.to_string());
            }
            first_error = first_error.and(result);
        }
        first_error
    }

    /// Whether the chunklet at `start` was discarded and not used since. The header shows
    /// that; the others are for what was on the disk before it came to the pool.
    fn is_blank(&self, start: u64) -> bool {
        let Ok(mut block) = AlignedBuf::new(BLOCK_SIZE as usize) else {
            return false;
        };
        (start..start + CHUNKLET_SIZE).step_by(DISCARD_BYTES as usize).all(|offset| {
            let read = self.raw.read_at(block.as_mut_slice(), offset);
            read.is_ok() && is_zero(block.as_slice())
        })
    }

    /// How many chunklets the disk knows to be unused, and why it is not told of all else.
    pub(crate) fn discarded(&self) -> (u32, Option<String>) {
        let has_unused = !self.unused_chunklets().is_empty();
        let state = self.discarded.0.lock();
        let done = state.left.values().filter(|left| **left == 0).count();
        let problem = match (&state.refused, state.gives_zeros) {
            (Some(error), _) => error,
            (_, Some(false)) => "only unused chunklets, for it does not read as zeros after one",
            (_, None) if !has_unused => "no unused chunklet to try one in, so not inside of LDs",
            _ => return (done as u32, None),
        };
        (done as u32, Some(problem.into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::RawDevice;
    use crate::types::{PdId, PoolId};

    /// Made zero by writing, as the disk leaves anything there after a discard. Which it gets
    /// later on, being unused.
    #[test]
    fn a_discard_can_end_that_a_chunklet_is_zero() {
        for gives_zeros in [false, true] {
            let dir = tempfile::TempDir::new().unwrap();
            let raw = RawDevice::open_or_create(&dir.path().join("pd"), 4 << 30).unwrap();
            let ids = (PoolId::new_v4(), PdId::new_v4());
            let pd = PhysicalDisk::init(raw, ids.0, ids.1, 0, 1, vec![], 0, vec![], vec![]).unwrap();
            let idx = pd.unused_chunklets()[0];
            pd.discarded.0.lock().gives_zeros = Some(gives_zeros);
            pd.raw.write_at(&[9; 4096], PD_RESERVED_BYTES + idx as u64 * CHUNKLET_SIZE).unwrap();
            assert_eq!(pd.not_zero(idx), CHUNKLET_SIZE);
            while pd.zero_next(idx).unwrap() > 0 {}
            assert_eq!(pd.not_zero(idx), 0);
            // The header is what shows that it was used.
            pd.raw.write_at(&[9; 4096], PD_RESERVED_BYTES + idx as u64 * CHUNKLET_SIZE).unwrap();
            assert!(pd.discard_next(idx).unwrap().0 > 0);
            assert_eq!(pd.not_zero(idx) == 0, gives_zeros);
        }
    }
}
