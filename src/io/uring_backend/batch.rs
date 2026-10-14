//! Safety-critical io_uring batch submission and completion collection.
//!
//! Once SQEs containing borrowed pointers are published, unwinding is not a
//! valid error path: the kernel may still dereference those pointers. This
//! module therefore retries interruptible waits, drains every CQE in the
//! batch, and fail-stops on a non-recoverable wait error.

use std::any::Any;
use std::cell::Cell;
use std::fmt;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};

use io_uring::{squeue, IoUring};

use super::coalesced_wait_enabled;
use crate::error::{ChunkletError, ChunkletResult};
use crate::io::scratch::submit_scratch_enabled;
use crate::write_path as wp;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct RawCompletion {
    user_data: u64,
    result: i32,
}

/// One in-range, first-seen completion from the current CQ drain. Invalid or
/// duplicate `user_data` is retained as a protocol error but never published
/// to an observer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct ValidatedCompletion {
    pub(super) index: usize,
    pub(super) result: i32,
}

#[derive(Debug)]
pub(super) struct BatchCompletions {
    pub(super) results: Vec<Option<i32>>,
    pub(super) protocol_error: Option<String>,
}

struct DrivenBatch {
    completions: BatchCompletions,
    observer_panic: Option<Box<dyn Any + Send>>,
}

impl fmt::Debug for DrivenBatch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DrivenBatch")
            .field("completions", &self.completions)
            .field("observer_panicked", &self.observer_panic.is_some())
            .finish()
    }
}

/// Publish an entire batch atomically. `push_multiple` guarantees that a
/// capacity failure leaves the SQ unchanged, so callers may safely return
/// while their borrowed buffers are still owned by the caller.
pub(super) fn push_batch(
    ring: &mut IoUring,
    entries: &[squeue::Entry],
    context: &str,
) -> ChunkletResult<()> {
    if entries.is_empty() {
        return Ok(());
    }

    assert_ring_clean(ring, context);
    let mut sq = ring.submission();
    let capacity = sq.capacity();
    let queued = sq.len();
    ensure_atomic_push_capacity(capacity, queued, entries.len(), context)?;
    // SAFETY: the caller retains every fd and referenced buffer until
    // `wait_and_drain` has collected this entire batch.
    unsafe {
        sq.push_multiple(entries).map_err(|error| {
            ChunkletError::Io(std::io::Error::other(format!(
                "{context} atomic SQ push failed despite reserved capacity: {error}"
            )))
        })?;
    }
    Ok(())
}

/// Publish `entries` incrementally, keeping at most `window` SQEs published but
/// unreaped, and return once every one has completed.
///
/// This is the same caller-visible contract as `push_batch` + [`wait_and_drain`]
/// -- it blocks until the whole batch is terminal, so every borrowed buffer is
/// still owned by the caller for exactly the call. The difference is purely
/// *when* SQEs reach the kernel: the barrier form hands the kernel one wave and
/// then waits for ALL of it, so the wait is the max of that wave's latencies and
/// every device that finishes early idles through the tail. Here a completion
/// immediately makes room for the next SQE, so submission overlaps completion
/// and a fast device keeps going. Measured 2.16x on nvme-box's ten drives
/// (`chunklet-submit-probe`: barrier 8.10 -> 8-stripe window 17.47 GB/s).
///
/// A `window` at or above `entries.len()` degenerates to one push followed by the
/// drain, i.e. the barrier's submission shape, so there is no cliff between the
/// two -- but the disabled value is `0`, which routes to `push_batch` +
/// [`wait_and_drain`] so that `coalesced_wait` (one `io_uring_enter` for a whole
/// wave) still applies. Windowing implies waking per completion, since the whole
/// point is to refill as soon as there is room.
///
/// Once the first slice is published, unwinding is not a valid error path (the
/// kernel may still dereference those pointers), so a top-up that cannot fit --
/// impossible, since the SQ is fully submitted at every top-up and `window` is
/// clamped to its capacity -- is a fail-stop, not an error return.
pub(super) fn push_and_drain_windowed(
    ring: &mut IoUring,
    entries: &[squeue::Entry],
    window: usize,
    context: &str,
    on_drain: &mut impl FnMut(&[ValidatedCompletion]),
) -> BatchCompletions {
    let expected = entries.len();
    debug_assert!(expected > 0 && window > 0);
    assert_ring_clean(ring, context);
    let slot = wp::class_slot();
    let mut pushed = 0usize;

    let driven = drive_completions_into(
        expected,
        |remaining, harvest| {
            // `remaining` counts SQEs of this batch not yet completed, so
            // `expected - remaining` is what has completed and the difference
            // from `pushed` is what the kernel currently owns.
            let completed = expected - remaining;
            let inflight = pushed - completed;
            if inflight < window && pushed < expected {
                let room = (window - inflight).min(expected - pushed);
                let capacity = {
                    let sq = ring.submission();
                    sq.capacity() - sq.len()
                };
                let take = room.min(capacity);
                if take == 0 {
                    // `window <= capacity` and the SQ is empty after every
                    // submit, so this cannot happen; treat it as a lost
                    // invariant rather than spinning.
                    fatal_protocol(
                        context,
                        &format!(
                            "windowed push stalled with {inflight} in flight, \
                             {} unpushed and no SQ room",
                            expected - pushed
                        ),
                    );
                }
                // SAFETY: identical to `push_batch` -- the caller retains every
                // fd and referenced buffer until this function has collected the
                // whole batch, and capacity was checked immediately above so the
                // push cannot partially fail.
                unsafe {
                    if ring
                        .submission()
                        .push_multiple(&entries[pushed..pushed + take])
                        .is_err()
                    {
                        fatal_protocol(
                            context,
                            "windowed SQ push failed despite reserved capacity",
                        );
                    }
                }
                pushed += take;
                wp::add(&wp::SUBMIT_PUSHES[slot], 1);
            }
            // Wake on the first completion rather than the whole batch: the
            // point of a window is to refill as soon as there is room, and
            // `coalesced_wait`'s "one enter per wave" only makes sense when the
            // wave is a barrier. A wake still harvests the WHOLE CQ.
            wp::add(&wp::SUBMIT_ENTERS[slot], 1);
            ring.submit_and_wait(1)?;
            harvest.extend(ring.completion().map(|cqe| RawCompletion {
                user_data: cqe.user_data(),
                result: cqe.result(),
            }));
            Ok(())
        },
        on_drain,
    );

    match driven {
        Ok(driven) => {
            assert_ring_clean(ring, context);
            if let Some(error) = &driven.completions.protocol_error {
                fatal_protocol(context, error);
            }
            if let Some(payload) = driven.observer_panic {
                resume_unwind(payload);
            }
            driven.completions
        }
        Err(error) => fatal_wait(context, &error),
    }
}

/// Wait for and collect every completion belonging to the just-pushed batch.
/// A fatal `io_uring_enter` error is ambiguous: some SQEs may already be in
/// flight. Returning would release borrowed/bounce buffers and cause UAF, so
/// the only safe response is an explicit process fail-stop.
pub(super) fn wait_and_drain(
    ring: &mut IoUring,
    expected: usize,
    context: &str,
) -> BatchCompletions {
    // Nothing consumes partial progress on this path, so (when enabled) wait for
    // the WHOLE batch in one `io_uring_enter` instead of waking once per CQE.
    // Staggered NVMe completions otherwise cost one wake round-trip each, which
    // dominates a batch of hundreds of 4 KiB strip writes.
    wait_and_drain_with_mode(
        ring,
        expected,
        context,
        coalesced_wait_enabled(),
        &mut |_| {},
    )
}

/// Variant of [`wait_and_drain`] that publishes each CQ drain after validating
/// `user_data`. Observer panics are captured while borrowed buffers may still
/// be in flight, all remaining CQEs are harvested, and the panic resumes only
/// after the ring-clean invariant has been checked.
pub(super) fn wait_and_drain_observed(
    ring: &mut IoUring,
    expected: usize,
    context: &str,
    mut on_drain: impl FnMut(&[ValidatedCompletion]),
) -> BatchCompletions {
    // Observers exist to see arrivals as they land (streaming / scheduler
    // accounting), so this path keeps the per-wake drain regardless of the knob.
    wait_and_drain_with_mode(ring, expected, context, false, &mut on_drain)
}

/// Drain with an explicit wait mode. `coalesce = false` wakes once per CQE so a
/// caller that streams arrivals (scheduler credit, progress accounting) sees
/// them as they land; `true` waits for the whole batch in one `io_uring_enter`,
/// which is what a caller whose observer only accumulates should use.
pub(super) fn wait_and_drain_with_mode(
    ring: &mut IoUring,
    expected: usize,
    context: &str,
    coalesce: bool,
    on_drain: &mut impl FnMut(&[ValidatedCompletion]),
) -> BatchCompletions {
    // Hoisted out of the wait closure: one thread-local read per wave instead of
    // one per `io_uring_enter`, and the class cannot change mid-wave anyway.
    let slot = wp::class_slot();
    match drive_completions_into(
        expected,
        |remaining, harvest| {
            wp::add(&wp::SUBMIT_ENTERS[slot], 1);
            // `remaining` counts SQEs of THIS batch that have not completed yet,
            // so it never exceeds what is still in flight — waiting for all of
            // them cannot block forever. Batches are capped at `URING_DEPTH` and
            // the CQ is twice the SQ, so the harvest cannot overflow either.
            let want = if coalesce { remaining.max(1) } else { 1 };
            ring.submit_and_wait(want)?;
            harvest.extend(ring.completion().map(|cqe| RawCompletion {
                user_data: cqe.user_data(),
                result: cqe.result(),
            }));
            Ok(())
        },
        on_drain,
    ) {
        Ok(driven) => {
            assert_ring_clean(ring, context);
            if let Some(error) = &driven.completions.protocol_error {
                // A duplicate/out-of-range CQE means the raw completion count
                // can no longer prove that every SQE referencing a borrowed
                // buffer reached a terminal state. Returning here could free a
                // buffer that the kernel still owns, so preserve the same
                // fail-stop contract as an ambiguous wait failure.
                fatal_protocol(context, error);
            }
            if let Some(payload) = driven.observer_panic {
                resume_unwind(payload);
            }
            driven.completions
        }
        Err(error) => fatal_wait(context, &error),
    }
}

fn ensure_atomic_push_capacity(
    capacity: usize,
    queued: usize,
    requested: usize,
    context: &str,
) -> ChunkletResult<()> {
    let available = capacity.saturating_sub(queued);
    if requested > available {
        return Err(ChunkletError::Io(std::io::Error::other(format!(
            "{context} batch has {requested} SQEs but only {available}/{capacity} slots are free"
        ))));
    }
    Ok(())
}

pub(super) fn assert_ring_clean(ring: &mut IoUring, context: &str) {
    let pending_cqes = ring.completion().len();
    let pending_sqes = ring.submission().len();
    if pending_cqes != 0 || pending_sqes != 0 {
        fatal_protocol(
            context,
            &format!(
                "ring reused with {pending_sqes} pending SQEs and {pending_cqes} unharvested CQEs"
            ),
        );
    }
}

#[cfg(test)]
fn drive_completions(
    expected: usize,
    mut wait_once: impl FnMut() -> std::io::Result<Vec<RawCompletion>>,
) -> std::io::Result<BatchCompletions> {
    Ok(drive_completions_observed(expected, move |_| wait_once(), &mut |_| {})?.completions)
}

/// [`drive_completions_into`] for a `wait_once` that returns each wave's CQEs
/// as a fresh `Vec` (the tests' shape).
#[cfg(test)]
fn drive_completions_observed(
    expected: usize,
    mut wait_once: impl FnMut(usize) -> std::io::Result<Vec<RawCompletion>>,
    on_drain: &mut impl FnMut(&[ValidatedCompletion]),
) -> std::io::Result<DrivenBatch> {
    drive_completions_into(
        expected,
        move |remaining, harvest| {
            harvest.extend(wait_once(remaining)?);
            Ok(())
        },
        on_drain,
    )
}

thread_local! {
    /// The CQ drain's result slots, handed back by [`BatchCompletions::recycle`],
    /// and its per-wave CQE / validated lists (`io::scratch`). Empty at rest.
    static DRAIN_RESULTS: Cell<Vec<Option<i32>>> = const { Cell::new(Vec::new()) };
    static DRAIN_WAVE: Cell<(Vec<RawCompletion>, Vec<ValidatedCompletion>)> =
        const { Cell::new((Vec::new(), Vec::new())) };
}

impl BatchCompletions {
    /// Give `results` back to this thread's drain (`io::scratch`) once the
    /// caller is done with it. Dropping a `BatchCompletions` is also fine.
    pub(super) fn recycle(self) {
        if submit_scratch_enabled() {
            let mut results = self.results;
            results.clear();
            DRAIN_RESULTS.set(results);
        }
    }
}

/// `wait_once` receives the number of completions still outstanding for this
/// batch so a caller can wait for all of them in one syscall instead of one
/// wake per CQE, and appends what it harvested to the (empty) list it is given.
/// Harvesting more than requested is fine — the loop counts what actually
/// arrived.
fn drive_completions_into(
    expected: usize,
    mut wait_once: impl FnMut(usize, &mut Vec<RawCompletion>) -> std::io::Result<()>,
    on_drain: &mut impl FnMut(&[ValidatedCompletion]),
) -> std::io::Result<DrivenBatch> {
    let pooled = submit_scratch_enabled();
    let mut results = if pooled {
        DRAIN_RESULTS.take()
    } else {
        Vec::new()
    };
    results.clear();
    results.resize(expected, None);
    let (mut harvest, mut validated) = if pooled {
        DRAIN_WAVE.take()
    } else {
        Default::default()
    };
    let mut completed = 0usize;
    let mut protocol_errors = Vec::new();
    let mut observer_panic = None;

    while completed < expected {
        if !pooled {
            // Off: a fresh pair per wave, the shape from before `io::scratch`.
            harvest = Vec::new();
            validated = Vec::new();
        }
        harvest.clear();
        match wait_once(expected - completed, &mut harvest) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
        if harvest.is_empty() {
            return Err(std::io::Error::other(
                "io_uring wait reported success without a CQE",
            ));
        }

        validated.clear();
        validated.reserve(harvest.len());
        for completion in harvest.drain(..) {
            completed = completed.saturating_add(1);
            let Ok(index) = usize::try_from(completion.user_data) else {
                protocol_errors.push(format!(
                    "CQE user_data {} does not fit usize",
                    completion.user_data
                ));
                continue;
            };
            if index >= expected {
                protocol_errors.push(format!(
                    "CQE user_data {index} outside batch range 0..{expected}"
                ));
                continue;
            }
            if results[index].is_some() {
                protocol_errors.push(format!("duplicate CQE user_data {index}"));
                continue;
            }
            results[index] = Some(completion.result);
            validated.push(ValidatedCompletion {
                index,
                result: completion.result,
            });
        }
        if !validated.is_empty() && observer_panic.is_none() {
            if let Err(payload) = catch_unwind(AssertUnwindSafe(|| on_drain(&validated))) {
                observer_panic = Some(payload);
            }
        }
    }
    if pooled {
        validated.clear();
        DRAIN_WAVE.set((harvest, validated));
    }

    if completed != expected {
        protocol_errors.push(format!(
            "received {completed} CQEs for a batch of {expected}"
        ));
    }
    let missing: Vec<_> = results
        .iter()
        .enumerate()
        .filter_map(|(index, result)| result.is_none().then_some(index))
        .collect();
    if !missing.is_empty() {
        protocol_errors.push(format!("missing CQEs for indices {missing:?}"));
    }

    Ok(DrivenBatch {
        completions: BatchCompletions {
            results,
            protocol_error: (!protocol_errors.is_empty()).then(|| protocol_errors.join("; ")),
        },
        observer_panic,
    })
}

pub(super) fn fatal_wait(context: &str, error: &std::io::Error) -> ! {
    tracing::error!(%error, context, "fatal io_uring wait with possibly in-flight borrowed buffers");
    eprintln!(
        "fatal: {context}: io_uring wait failed with possibly in-flight borrowed buffers: {error}"
    );
    std::process::abort()
}

pub(super) fn fatal_protocol(context: &str, reason: &str) -> ! {
    tracing::error!(context, reason, "fatal dirty io_uring reuse");
    eprintln!("fatal: {context}: dirty io_uring reuse: {reason}");
    std::process::abort()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::collections::VecDeque;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    /// `drive_completions_into` twice on one thread with `io::scratch` ON, a
    /// growing then a shrinking batch: each run's `results` must be exact (the
    /// reused slot Vec is re-sized and re-cleared, never leaking the previous
    /// batch's `Some`s), and a `recycle()`d result Vec's capacity is reused. The
    /// switch is process-global, so this holds the shared lock and restores the
    /// value; correctness does not depend on the switch, only the capacity check.
    #[test]
    fn scratch_drain_reuses_result_slots_across_growing_and_shrinking_batches() {
        let _guard = crate::io::scratch::SWITCH_TEST_LOCK.lock();
        let previous = submit_scratch_enabled();
        crate::io::set_submit_scratch(true);

        let run = |expected: usize| {
            let mut next = 0usize;
            drive_completions_into(
                expected,
                |_, harvest| {
                    // Two CQEs per wave (or what is left), in reverse order.
                    let n = (expected - next).min(2);
                    for k in (0..n).rev() {
                        harvest.push(RawCompletion {
                            user_data: (next + k) as u64,
                            result: 4096 + (next + k) as i32,
                        });
                    }
                    next += n;
                    Ok(())
                },
                &mut |_| {},
            )
            .unwrap()
        };
        let check = |driven: &DrivenBatch, expected: usize| {
            assert_eq!(driven.completions.protocol_error, None);
            let want: Vec<Option<i32>> = (0..expected).map(|i| Some(4096 + i as i32)).collect();
            assert_eq!(driven.completions.results, want);
        };

        let first = run(9);
        check(&first, 9);
        let cap = first.completions.results.capacity();
        first.completions.recycle();
        let second = run(3);
        check(&second, 3);
        let reused = second.completions.results.capacity() >= cap;
        second.completions.recycle();
        let third = run(5);
        check(&third, 5);
        third.completions.recycle();
        crate::io::set_submit_scratch(previous);
        assert!(reused, "recycled result Vec capacity was not reused");
    }

    #[test]
    fn interrupted_wait_retries_and_partial_progress_is_collected() {
        let mut steps = VecDeque::from([
            Err(std::io::Error::from(std::io::ErrorKind::Interrupted)),
            Ok(vec![RawCompletion {
                user_data: 1,
                result: 4096,
            }]),
            Ok(vec![
                RawCompletion {
                    user_data: 0,
                    result: 4096,
                },
                RawCompletion {
                    user_data: 2,
                    result: -libc::EIO,
                },
            ]),
        ]);
        let mut calls = 0;
        let batch = drive_completions(3, || {
            calls += 1;
            steps.pop_front().expect("injected wait step")
        })
        .unwrap();

        assert_eq!(calls, 3);
        assert_eq!(
            batch.results,
            vec![Some(4096), Some(4096), Some(-libc::EIO)]
        );
        assert_eq!(batch.protocol_error, None);
    }

    #[test]
    fn multiple_cq_drains_publish_validated_results_in_arrival_waves() {
        let mut steps = VecDeque::from([
            Ok(vec![RawCompletion {
                user_data: 2,
                result: -libc::EIO,
            }]),
            Ok(vec![
                RawCompletion {
                    user_data: 0,
                    result: 4096,
                },
                RawCompletion {
                    user_data: 1,
                    result: 8192,
                },
            ]),
        ]);
        let mut waves = Vec::new();
        let driven = drive_completions_observed(
            3,
            |_| steps.pop_front().expect("injected wait step"),
            &mut |completions| waves.push(completions.to_vec()),
        )
        .unwrap();

        assert!(driven.observer_panic.is_none());
        assert_eq!(
            waves,
            vec![
                vec![ValidatedCompletion {
                    index: 2,
                    result: -libc::EIO,
                }],
                vec![
                    ValidatedCompletion {
                        index: 0,
                        result: 4096,
                    },
                    ValidatedCompletion {
                        index: 1,
                        result: 8192,
                    },
                ],
            ]
        );
    }

    #[test]
    fn duplicate_and_invalid_cqes_are_not_published_twice() {
        let mut steps = VecDeque::from([
            Ok(vec![RawCompletion {
                user_data: 0,
                result: 4096,
            }]),
            Ok(vec![
                RawCompletion {
                    user_data: 0,
                    result: -libc::EIO,
                },
                RawCompletion {
                    user_data: u64::MAX,
                    result: 4096,
                },
                RawCompletion {
                    user_data: 1,
                    result: 4096,
                },
            ]),
        ]);
        let mut published = Vec::new();
        let driven = drive_completions_observed(
            4,
            |_| steps.pop_front().expect("injected wait step"),
            &mut |completions| {
                published.extend(completions.iter().map(|completion| completion.index))
            },
        )
        .unwrap();

        assert_eq!(published, vec![0, 1]);
        assert_eq!(driven.completions.results[0], Some(4096));
        assert_eq!(driven.completions.results[1], Some(4096));
        let error = driven.completions.protocol_error.unwrap();
        assert!(error.contains("duplicate"));
        assert!(error.contains("user_data"));
        assert!(error.contains("missing CQEs"));
    }

    #[test]
    fn observer_panic_is_held_until_all_cqes_are_drained() {
        let waits = Cell::new(0usize);
        let callbacks = Cell::new(0usize);
        let unwind = catch_unwind(AssertUnwindSafe(|| {
            let driven = drive_completions_observed(
                2,
                |_| {
                    let index = waits.get();
                    waits.set(index + 1);
                    Ok(vec![RawCompletion {
                        user_data: index as u64,
                        result: 4096,
                    }])
                },
                &mut |_| {
                    callbacks.set(callbacks.get() + 1);
                    panic!("observer panic");
                },
            )
            .unwrap();
            assert_eq!(waits.get(), 2, "panic escaped before the final CQE");
            resume_unwind(driven.observer_panic.expect("observer panic retained"));
        }));

        assert!(unwind.is_err());
        assert_eq!(waits.get(), 2);
        assert_eq!(
            callbacks.get(),
            1,
            "observer must stay disabled after panic"
        );
    }

    #[test]
    fn protocol_error_is_retained_alongside_observer_panic() {
        let mut steps = VecDeque::from([
            Ok(vec![RawCompletion {
                user_data: 0,
                result: 4096,
            }]),
            Ok(vec![RawCompletion {
                user_data: 0,
                result: 4096,
            }]),
        ]);
        let driven = drive_completions_observed(
            2,
            |_| steps.pop_front().expect("injected wait step"),
            &mut |_| panic!("observer panic"),
        )
        .unwrap();

        assert!(driven.observer_panic.is_some());
        let error = driven.completions.protocol_error.unwrap();
        assert!(error.contains("duplicate"));
        assert!(error.contains("missing CQEs"));
    }

    #[test]
    fn bad_user_data_is_bounded_and_all_completions_are_drained() {
        let mut calls = 0;
        let batch = drive_completions(2, || {
            calls += 1;
            Ok(vec![
                RawCompletion {
                    user_data: u64::MAX,
                    result: 4096,
                },
                RawCompletion {
                    user_data: 0,
                    result: 4096,
                },
            ])
        })
        .unwrap();

        assert_eq!(calls, 1);
        assert_eq!(batch.results, vec![Some(4096), None]);
        let error = batch.protocol_error.unwrap();
        assert!(error.contains("user_data"));
        assert!(error.contains("missing CQEs"));
    }

    #[test]
    fn atomic_capacity_check_prevents_partial_sq_push() {
        assert!(ensure_atomic_push_capacity(64, 0, 64, "test").is_ok());
        let error = ensure_atomic_push_capacity(64, 1, 64, "test").unwrap_err();
        assert!(error.to_string().contains("only 63/64 slots are free"));
    }

    #[test]
    fn non_interrupted_wait_error_is_reported_for_fail_stop_policy() {
        let error =
            drive_completions(1, || Err(std::io::Error::from_raw_os_error(libc::EIO))).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EIO));
    }
}
