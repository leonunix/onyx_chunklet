//! Per-thread reuse of the read path's short-lived `Vec`s.
//!
//! A healthy batched read (`try_read_many_healthy` → `submit_read_chunk` →
//! the CQ drain) used to build ~10 `Vec`s per call on the caller's thread:
//! the carved strips, their reconstruct contexts, the SQE targets / pointers /
//! entries / bounce slots, the per-wave CQE harvest and the result slots. On
//! onyx's ublk io workers that was ~28 % of the allocator samples (nvme-box
//! 2026-10-14, ledger `as0`), a third of it `realloc` of carve `Vec`s grown by
//! `push`.
//!
//! With the switch on, each of those `Vec`s lives in a `thread_local!` `Cell`
//! between calls: taken at the start, cleared and put back at the end, so a
//! stored `Vec` is always empty — no borrow, pointer or bounce buffer outlives
//! the call that pushed it. A `Vec` whose element borrows from one call
//! (`StripRead<'b>`) rests as its `'static` instance and is retyped with
//! [`recycle_vec`]. Off = a fresh `Vec` per call, the shape from before.
//!
//! Concurrency: thread-local only; the switch is a relaxed flag read once per
//! call, so it may be flipped at any moment.

use std::sync::atomic::{AtomicBool, Ordering};

/// Default on. nvme-box 2026-10-14 (onyx QD256 randrw 70/30 4k-32k, onyx's
/// `read-scratch` on in both arms): same-engine perf bracket (`csb1`, B1 A1 B2
/// A2): io-worker allocator CPU 0.48 / 0.45 → 0.28 / 0.27 (−0.19 CPU, −41 %),
/// 7.1 / 6.8 → 4.3 / 4.1 µs per IO; chunklet's own symbols unchanged.
/// One-process A/B (`cs1`, 6 × 180 s), each off segment against its
/// neighbouring on segments: MiB/s −0.8 / −1.3 / −3.9 %, read latency +7.7 /
/// +7.8 / +2.6 %, write latency +4.9 / +5.0 / +2.0 % off (inside spread, all in
/// the read queue wait).
static SUBMIT_SCRATCH: AtomicBool = AtomicBool::new(true);

pub fn set_submit_scratch(enabled: bool) {
    SUBMIT_SCRATCH.store(enabled, Ordering::Relaxed);
}

pub fn submit_scratch_enabled() -> bool {
    SUBMIT_SCRATCH.load(Ordering::Relaxed)
}

/// `v`'s allocation as an empty `Vec<U>`, for element types that differ only in
/// a lifetime.
pub(crate) fn recycle_vec<T, U>(mut v: Vec<T>) -> Vec<U> {
    const {
        assert!(
            std::mem::size_of::<T>() == std::mem::size_of::<U>()
                && std::mem::align_of::<T>() == std::mem::align_of::<U>()
        )
    };
    v.clear();
    let mut v = std::mem::ManuallyDrop::new(v);
    // SAFETY: `v` is empty, so no `T` is ever read as a `U`, and `T` and `U`
    // share size and alignment, so the allocation's layout (`capacity * size`,
    // `align`) is the same under either type and `Vec<U>` frees it correctly.
    unsafe { Vec::from_raw_parts(v.as_mut_ptr().cast::<U>(), 0, v.capacity()) }
}

#[cfg(test)]
pub(crate) static SWITCH_TEST_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recycle_vec_keeps_capacity_across_lifetimes() {
        let mut stored: Vec<&'static mut [u8]> = Vec::with_capacity(8);
        let cap = stored.capacity();
        {
            let mut buf = vec![0u8; 16];
            let mut pieces: Vec<&mut [u8]> = recycle_vec(std::mem::take(&mut stored));
            let (a, b) = buf.split_at_mut(8);
            pieces.push(a);
            pieces.push(b);
            pieces[0][0] = 9;
            stored = recycle_vec(pieces);
            assert_eq!(buf[0], 9);
        }
        assert!(stored.is_empty());
        assert_eq!(stored.capacity(), cap);
    }
}
