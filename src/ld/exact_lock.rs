//! Exact range locks: exclusion only between callers whose keys really overlap.
//!
//! [`super::StripeLockTable`]'s hashed buckets exclude every pair of callers
//! that share a BUCKET. That is cheap and fine for small footprints, but a
//! batch holds all of its buckets for the whole call, so with large footprints
//! the table manufactures conflicts two ways: hash aliasing (different keys, one
//! bucket) and grouping (`key >> group_shift` puts neighbouring keys of two
//! callers into one bucket). Box 2026-10-05, onyx LV3 on an aged pool: ~62 of
//! 101 ms per batch write waited in the outer range table, every wait a
//! same-group one — the batches' blocks were neighbours, not the same blocks.
//!
//! This table keeps one entry per caller — its keys merged into sorted,
//! disjoint, inclusive ranges — and grants a caller once no EARLIER entry
//! (granted or still waiting) overlaps it with a writer on either side. Earlier
//! = lower ticket, so conflicting callers are served FIFO and none starves;
//! non-conflicting callers pass waiting ones freely.
//!
//! Deadlock freedom rests on the same discipline as the hashed table: a caller
//! takes all of a table's keys in ONE acquisition, and the two tables of an LD
//! are always taken outer (range) before inner (stripe). A granted entry never
//! waits on this table again, so every wait edge points at a granted entry or
//! an earlier ticket.

use parking_lot::{Condvar, Mutex};

/// Inclusive key ranges, sorted ascending and pairwise disjoint (and not
/// adjacent: adjacent ranges are merged).
pub(crate) type Ranges = Vec<(u64, u64)>;

/// Merge arbitrary keys into [`Ranges`].
pub(crate) fn ranges_from_keys(keys: impl IntoIterator<Item = u64>) -> Ranges {
    let mut keys: Vec<u64> = keys.into_iter().collect();
    keys.sort_unstable();
    keys.dedup();
    let mut out: Ranges = Vec::new();
    for key in keys {
        match out.last_mut() {
            Some((_, hi)) if hi.checked_add(1) == Some(key) => *hi = key,
            _ => out.push((key, key)),
        }
    }
    out
}

/// Whether two [`Ranges`] share any key (two-pointer walk).
pub(crate) fn overlaps(a: &[(u64, u64)], b: &[(u64, u64)]) -> bool {
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        let (alo, ahi) = a[i];
        let (blo, bhi) = b[j];
        if alo <= bhi && blo <= ahi {
            return true;
        }
        if ahi < bhi {
            i += 1;
        } else {
            j += 1;
        }
    }
    false
}

struct Entry {
    ticket: u64,
    write: bool,
    ranges: Ranges,
}

#[derive(Default)]
struct State {
    next_ticket: u64,
    /// Ascending by ticket: granted entries and waiting ones, interleaved.
    entries: Vec<Entry>,
    waiters: usize,
}

#[derive(Default)]
pub(crate) struct ExactLocks {
    state: Mutex<State>,
    cv: Condvar,
}

/// Held keys of one [`ExactLocks`] acquisition; released on drop.
pub(crate) struct ExactGuard<'a> {
    locks: &'a ExactLocks,
    ticket: u64,
}

impl Drop for ExactGuard<'_> {
    fn drop(&mut self) {
        let mut st = self.locks.state.lock();
        if let Ok(pos) = st.entries.binary_search_by_key(&self.ticket, |e| e.ticket) {
            st.entries.remove(pos);
        }
        if st.waiters > 0 {
            self.locks.cv.notify_all();
        }
    }
}

impl ExactLocks {
    /// Acquire `ranges` shared (`write = false`) or exclusive. Returns the
    /// guard and whether the caller had to wait.
    pub(crate) fn acquire(&self, ranges: Ranges, write: bool) -> (ExactGuard<'_>, bool) {
        let mut st = self.state.lock();
        let ticket = st.next_ticket;
        st.next_ticket += 1;
        st.entries.push(Entry {
            ticket,
            write,
            ranges,
        });
        let mut waited = false;
        loop {
            // Our entry is the one with our ticket; everything before it is
            // earlier. Later entries were granted only if they cleared us.
            let pos = st
                .entries
                .binary_search_by_key(&ticket, |e| e.ticket)
                .expect("an entry is only removed by its own guard");
            let me = &st.entries[pos];
            let blocked = st.entries[..pos]
                .iter()
                .any(|e| (e.write || me.write) && overlaps(&e.ranges, &me.ranges));
            if !blocked {
                return (
                    ExactGuard {
                        locks: self,
                        ticket,
                    },
                    waited,
                );
            }
            waited = true;
            st.waiters += 1;
            self.cv.wait(&mut st);
            st.waiters -= 1;
        }
    }

    /// Entries currently present (granted or waiting). For a quiesce check.
    pub(crate) fn len(&self) -> usize {
        self.state.lock().entries.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[test]
    fn ranges_merge_sort_and_dedup() {
        assert_eq!(
            ranges_from_keys([5, 1, 2, 3, 3, 9, 10, 7]),
            vec![(1, 3), (5, 5), (7, 7), (9, 10)]
        );
        assert_eq!(ranges_from_keys([]), Vec::<(u64, u64)>::new());
        assert_eq!(
            ranges_from_keys([u64::MAX, u64::MAX - 1]),
            vec![(u64::MAX - 1, u64::MAX)]
        );
    }

    #[test]
    fn overlap_is_exact() {
        let a = ranges_from_keys([1, 2, 3, 10]);
        assert!(
            !overlaps(&a, &ranges_from_keys([4, 5, 9, 11])),
            "neighbours are not overlap"
        );
        assert!(overlaps(&a, &ranges_from_keys([0, 3])));
        assert!(overlaps(&a, &ranges_from_keys([10])));
        assert!(!overlaps(&a, &[]));
    }

    /// Spin until `n` callers are parked on the table.
    fn wait_for_waiters(locks: &ExactLocks, n: usize) {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while locks.state.lock().waiters < n {
            assert!(std::time::Instant::now() < deadline, "waiter never parked");
            std::thread::yield_now();
        }
    }

    #[test]
    fn neighbours_do_not_wait_but_overlaps_do() {
        let locks = ExactLocks::default();
        let (held, waited) = locks.acquire(ranges_from_keys([10, 11]), true);
        assert!(!waited);
        let (n, waited) = locks.acquire(ranges_from_keys([9, 12]), true);
        assert!(!waited, "adjacent keys must not exclude");
        drop(n);
        std::thread::scope(|scope| {
            let waiter = scope.spawn(|| locks.acquire(ranges_from_keys([11]), true).1);
            wait_for_waiters(&locks, 1);
            drop(held);
            assert!(waiter.join().unwrap(), "an overlapping writer must wait");
        });
        assert_eq!(locks.len(), 0);
    }

    #[test]
    fn readers_share_and_exclude_writers() {
        let locks = ExactLocks::default();
        let (r1, _) = locks.acquire(ranges_from_keys([1, 2]), false);
        let (r2, waited) = locks.acquire(ranges_from_keys([2, 3]), false);
        assert!(!waited, "readers share");
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| locks.acquire(ranges_from_keys([2]), true).1);
            wait_for_waiters(&locks, 1);
            drop(r1);
            // Still parked: r2 overlaps too.
            std::thread::sleep(Duration::from_millis(20));
            assert!(!writer.is_finished());
            drop(r2);
            assert!(writer.join().unwrap());
        });
    }

    /// A waiting writer is not overtaken by a later conflicting caller, but a
    /// later DISJOINT caller passes it.
    #[test]
    fn conflicting_callers_are_fifo_disjoint_ones_pass() {
        let locks = ExactLocks::default();
        let order = AtomicUsize::new(0);
        let (held, _) = locks.acquire(ranges_from_keys([5]), true);
        std::thread::scope(|scope| {
            let first = scope.spawn(|| {
                let (g, _) = locks.acquire(ranges_from_keys([5, 6]), true);
                let at = order.fetch_add(1, Ordering::SeqCst);
                drop(g);
                at
            });
            wait_for_waiters(&locks, 1);
            let second = scope.spawn(|| {
                let (g, _) = locks.acquire(ranges_from_keys([6]), true);
                let at = order.fetch_add(1, Ordering::SeqCst);
                drop(g);
                at
            });
            wait_for_waiters(&locks, 2);
            // Disjoint from everyone: granted at once despite two waiters.
            let (free, waited) = locks.acquire(ranges_from_keys([100]), true);
            assert!(!waited);
            drop(free);
            drop(held);
            assert_eq!(
                first.join().unwrap(),
                0,
                "the earlier conflicting caller goes first"
            );
            assert_eq!(second.join().unwrap(), 1);
        });
        assert_eq!(locks.len(), 0);
    }
}
