//! What a PD in use is known to have missed, and whether it can be relied on.
//!
//! In memory only. `pool::view` puts on disk what has to outlive the process.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::Mutex;

use super::PhysicalDisk;
use crate::bitmap::Bitmap;
use crate::error::{ChunkletError, ChunkletResult};
use crate::types::ChunkletState;

/// See [`PhysicalDisk::set_out_of_date`]. Read by every strip IO, so not on a
/// cache line with `state`, whose lock they all write.
#[derive(Default)]
#[repr(align(64))]
pub(super) struct OutOfDate {
    /// Whether one of the others is set.
    any: AtomicBool,
    all: AtomicBool,
    chunklets: Mutex<BTreeSet<u32>>,
}

impl OutOfDate {
    fn update(&self, all: Option<bool>, change: impl FnOnce(&mut BTreeSet<u32>)) {
        let mut chunklets = self.chunklets.lock();
        change(&mut chunklets);
        let all = all.unwrap_or_else(|| self.all.load(Ordering::Relaxed));
        self.all.store(all, Ordering::Release);
        self.any.store(all || !chunklets.is_empty(), Ordering::Release);
    }

    /// A chunklet that nobody has data in cannot miss any.
    pub(super) fn drop_freed(&self, now: &Bitmap) {
        if self.any.load(Ordering::Acquire) {
            self.update(None, |chunklets| {
                chunklets.retain(|idx| {
                    matches!(now.get(*idx), Ok(ChunkletState::Used | ChunkletState::Bad))
                })
            });
        }
    }
}

impl PhysicalDisk {
    /// Whether this PD missed a write that others of its set took. Its strips are
    /// old from then on, though the disk may well answer again: reads fail like on
    /// a dead one, and a write to it counts for nothing (`FaultReporter::absorb`).
    ///
    /// Set under the stripe lock of that write, so whoever takes the lock next, or
    /// starts after the write was acknowledged, sees it.
    pub(crate) fn set_out_of_date(&self, yes: bool) {
        self.out_of_date.update(Some(yes), |_| ());
    }

    pub(crate) fn is_out_of_date(&self) -> bool {
        self.out_of_date.all.load(Ordering::Acquire)
    }

    /// [`Self::set_out_of_date`] for one chunklet, on a PD whose other ones are
    /// needed. Ends when the chunklet is freed.
    pub(crate) fn set_chunklet_out_of_date(&self, chunklet_index: u32, yes: bool) {
        self.set_unreliable();
        self.out_of_date.update(None, |chunklets| {
            if yes {
                chunklets.insert(chunklet_index);
            } else {
                chunklets.remove(&chunklet_index);
            }
        });
    }

    /// Whether the chunklet has everything that was written to it.
    pub(crate) fn is_up_to_date(&self, chunklet_index: u32) -> bool {
        let state = &self.out_of_date;
        !state.any.load(Ordering::Acquire)
            || !(self.is_out_of_date() || state.chunklets.lock().contains(&chunklet_index))
    }

    /// [`Self::is_up_to_date`], and not marked bad. Waits for a commit that is under
    /// way on this PD.
    pub(crate) fn has_good_data(&self, chunklet_index: u32) -> bool {
        self.is_up_to_date(chunklet_index)
            && !matches!(self.chunklet_state(chunklet_index), Ok(ChunkletState::Bad))
    }

    /// This PD failed a write, but may have to stay in use. A rebuild puts data on it
    /// only if there is no other place. Until the pool is opened again.
    pub(crate) fn set_unreliable(&self) {
        self.unreliable.store(true, Ordering::Relaxed);
    }

    pub(crate) fn is_unreliable(&self) -> bool {
        self.unreliable.load(Ordering::Relaxed)
    }

    pub(crate) fn check_readable(&self, chunklet_index: u32) -> ChunkletResult<()> {
        if !self.is_up_to_date(chunklet_index) {
            return Err(ChunkletError::Device {
                path: self.raw.path().to_path_buf(),
                reason: "missed a write, its data is out of date".into(),
            });
        }
        Ok(())
    }
}
