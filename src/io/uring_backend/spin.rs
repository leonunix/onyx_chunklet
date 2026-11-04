//! Spin on the CQ before sleeping in `io_uring_enter` (`batch`'s wave waits).
//!
//! A sleeping submitter is woken by the NVMe completion's task_work and then
//! queues for a CPU. On a busy embedder that queue, not the device, is the
//! wave's cost: onyx pure write 2026-10-19 (`/root/perfrun/corelad1`) measured
//! 720-810 µs per LV3 wave and 350 µs per LV2 wave against 36-74 µs device
//! write latency, at 38 waves per LV3 call. The rings are set up without
//! COOP/DEFER_TASKRUN, so a completion's task_work arrives as TWA_SIGNAL: it
//! interrupts a thread spinning in user space and posts the CQE on the way back
//! to user mode, which is what lets a user-space spin see it.
//!
//! Process-wide and per [`IoClass`], like the other submit knobs: the submit
//! path runs on thread-local rings with no backend handle in scope. Read once
//! per wait, so a flip applies to the next wave.

use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::time::{Duration, Instant};

use io_uring::IoUring;

use crate::io::scheduler::IoClass;
use crate::write_path as wp;

/// Spin budget per wait when nothing else is set: a little above the device
/// write latency measured on the box, so a typical wave lands inside it.
pub const DEFAULT_SPIN_WAIT_US: u64 = 100;
/// Upper clamp on the budget; past this the spin costs more CPU than the wake
/// it avoids.
pub const MAX_SPIN_WAIT_US: u64 = 5_000;
/// Every class's bit, for "spin everywhere".
pub const SPIN_WAIT_ALL_CLASSES: u8 = (1u8 << IoClass::ALL.len()) - 1;

/// One bit per class (`1 << class as u8`); `0` (the default) keeps the
/// long-shipped sleep-at-once wait on every class.
static SPIN_WAIT_CLASSES: AtomicU8 = AtomicU8::new(0);
static SPIN_WAIT_NS: AtomicU64 = AtomicU64::new(DEFAULT_SPIN_WAIT_US * 1_000);
/// Clock reads are ~20 ns; checking the CQ is a couple of loads. Read the clock
/// once per this many CQ polls.
const POLLS_PER_CLOCK_READ: u32 = 32;

/// Which classes spin before sleeping (bit `1 << class as u8`). Unknown bits
/// are dropped.
pub fn set_spin_wait_classes(mask: u8) {
    SPIN_WAIT_CLASSES.store(known_classes(mask), Ordering::Relaxed);
}

fn known_classes(mask: u8) -> u8 {
    mask & SPIN_WAIT_ALL_CLASSES
}

pub fn spin_wait_classes() -> u8 {
    SPIN_WAIT_CLASSES.load(Ordering::Relaxed)
}

/// Set the budget, clamped to `1..=MAX_SPIN_WAIT_US`; `0` restores
/// [`DEFAULT_SPIN_WAIT_US`]. Returns the effective value.
pub fn set_spin_wait_us(us: u64) -> u64 {
    let us = if us == 0 {
        DEFAULT_SPIN_WAIT_US
    } else {
        us.min(MAX_SPIN_WAIT_US)
    };
    SPIN_WAIT_NS.store(us * 1_000, Ordering::Relaxed);
    us
}

pub fn spin_wait_us() -> u64 {
    SPIN_WAIT_NS.load(Ordering::Relaxed) / 1_000
}

fn budget(slot: usize) -> Option<Duration> {
    let classes = SPIN_WAIT_CLASSES.load(Ordering::Relaxed);
    (slot < IoClass::ALL.len() && classes & (1u8 << slot) != 0)
        .then(|| Duration::from_nanos(SPIN_WAIT_NS.load(Ordering::Relaxed)))
}

/// `ring.submit_and_wait(want)` for the class in `slot`, counting every
/// `io_uring_enter` it makes in `SUBMIT_ENTERS`. When the class spins, anything
/// still in the SQ is submitted first and the CQ is polled for up to the budget;
/// only a miss sleeps. `want` keeps its kernel meaning — events in the CQ, not
/// new ones — and every caller drains the whole CQ after each wait, so the CQ
/// holds only this wait's arrivals.
pub(super) fn submit_and_wait(
    ring: &mut IoUring,
    want: usize,
    slot: usize,
) -> std::io::Result<()> {
    let Some(budget) = budget(slot) else {
        wp::add(&wp::SUBMIT_ENTERS[slot], 1);
        ring.submit_and_wait(want)?;
        return Ok(());
    };
    if !ring.submission().is_empty() {
        wp::add(&wp::SUBMIT_ENTERS[slot], 1);
        ring.submit()?;
    }
    let start = Instant::now();
    let mut polls = 0u32;
    loop {
        if ring.completion().len() >= want {
            wp::add(&wp::SUBMIT_SPIN_HITS[slot], 1);
            wp::record_since(&wp::SUBMIT_SPIN_NS[slot], start);
            return Ok(());
        }
        std::hint::spin_loop();
        polls = polls.wrapping_add(1);
        if polls.is_multiple_of(POLLS_PER_CLOCK_READ) && start.elapsed() >= budget {
            break;
        }
    }
    wp::add(&wp::SUBMIT_SPIN_MISSES[slot], 1);
    wp::record_since(&wp::SUBMIT_SPIN_NS[slot], start);
    wp::add(&wp::SUBMIT_ENTERS[slot], 1);
    ring.submit_and_wait(want)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // The knob is process-global and other tests submit IO in parallel, so the
    // tests below only assert on values they set and restore nothing they did
    // not change.

    #[test]
    fn budget_clamps_and_zero_restores_the_default() {
        let before = spin_wait_us();
        assert_eq!(set_spin_wait_us(MAX_SPIN_WAIT_US + 1), MAX_SPIN_WAIT_US);
        assert_eq!(set_spin_wait_us(0), DEFAULT_SPIN_WAIT_US);
        assert_eq!(set_spin_wait_us(7), 7);
        assert_eq!(spin_wait_us(), 7);
        set_spin_wait_us(before);
    }

    #[test]
    fn class_mask_drops_unknown_bits() {
        assert_eq!(SPIN_WAIT_ALL_CLASSES.count_ones() as usize, IoClass::ALL.len());
        assert_eq!(known_classes(0xff), SPIN_WAIT_ALL_CLASSES);
        assert_eq!(known_classes(1 << IoClass::DrainData as u8), 1 << IoClass::DrainData as u8);
        assert!(budget(IoClass::ALL.len()).is_none(), "an out-of-range slot never spins");
    }

    #[test]
    fn spinning_wait_harvests_a_nop_without_losing_it() {
        let mut ring = IoUring::new(8).expect("io_uring");
        let slot = IoClass::Maintenance as usize;
        let before = (
            wp::SUBMIT_SPIN_HITS[slot].load(Ordering::Relaxed),
            wp::SUBMIT_SPIN_MISSES[slot].load(Ordering::Relaxed),
        );
        let classes = spin_wait_classes();
        set_spin_wait_classes(classes | (1 << slot));
        for _ in 0..16 {
            let nop = io_uring::opcode::Nop::new().build().user_data(7);
            // SAFETY: a NOP references no memory.
            unsafe { ring.submission().push(&nop).expect("SQ room") };
            submit_and_wait(&mut ring, 1, slot).expect("wait");
            let cqes: Vec<_> = ring.completion().map(|c| c.user_data()).collect();
            assert_eq!(cqes, vec![7], "exactly the one NOP, harvested once");
        }
        set_spin_wait_classes(classes);
        let after = (
            wp::SUBMIT_SPIN_HITS[slot].load(Ordering::Relaxed),
            wp::SUBMIT_SPIN_MISSES[slot].load(Ordering::Relaxed),
        );
        assert!(
            (after.0 - before.0) + (after.1 - before.1) >= 16,
            "every wait went through the spinning path"
        );
    }
}
