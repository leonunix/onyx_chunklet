//! How much of the disks' time the copies of background work may take.
//!
//! A worker of a rebuild or a rebalance asks before each of its batches how many of them
//! may run. With no user IO that is all of them. Next to user IO it depends on the
//! [`RecoveryPriority`], and is never zero: a rebuild that waits for a quiet moment may
//! wait until the next disk fails.
//!
//! The latency of the user IO is not looked at. A full buffer or a disk that dies makes it
//! rise too, and work that gives way to that never catches up.

use std::collections::VecDeque;
use std::fmt;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::error::{ChunkletError, ChunkletResult};
use crate::pool::Pool;
use crate::types::{RaidLevel, CHUNKLET_SIZE};

/// Threads of one rebuild or rebalance.
pub(super) const MAX_WORKERS: usize = 32;

/// How often the workers look at the user IO.
const SAMPLE_INTERVAL: Duration = Duration::from_millis(100);
/// Fewer user requests per second than this do not hold the background work back.
const BUSY_IOPS: u64 = 50;
/// The user IO counts as busy for so long after it was. Writers that wait for a commit do
/// not make it look idle.
const BUSY_HOLD: Duration = Duration::from_secs(3);
/// The speed that [`Pool::recovery_status`] tells is over this time.
const SPEED_WINDOW: Duration = Duration::from_secs(10);

/// What a rebuild leaves to the user IO.
///
/// On ten NVMe disks (RAID6 6+2, 6 TB on each; 2026-12-24), next to a load that saturates
/// the engine: `Low` restores 0.2 GiB/s, a disk in 9 hours, and the load loses a fifth of
/// its throughput. `Medium` restores 1.3 GiB/s, 1.3 hours, a third. `High` restores
/// 2.6 GiB/s, 40 minutes, two thirds.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[repr(u8)]
pub enum RecoveryPriority {
    Low,
    #[default]
    Medium,
    High,
}

impl RecoveryPriority {
    const ALL: [Self; 3] = [Self::Low, Self::Medium, Self::High];

    /// Workers of a rebuild next to user IO.
    fn workers(self) -> usize {
        match self {
            Self::Low => 1,
            Self::Medium => 8,
            Self::High => MAX_WORKERS,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
        }
    }
}

impl fmt::Display for RecoveryPriority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for RecoveryPriority {
    type Err = ChunkletError;

    fn from_str(s: &str) -> ChunkletResult<Self> {
        let named = Self::ALL.into_iter().find(|p| p.as_str() == s);
        named.ok_or_else(|| {
            ChunkletError::Config(format!("recovery priority '{s}' is not low, medium or high"))
        })
    }
}

/// Why members of an LD move.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoveryWork {
    /// They are lost, or on a disk that is drained.
    Rebuild,
    /// Their disk is fuller than others. Never more than one worker next to user IO.
    Rebalance,
}

impl RecoveryWork {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rebuild => "rebuild",
            Self::Rebalance => "rebalance",
        }
    }
}

/// See [`Pool::recovery_status`].
#[derive(Clone, Copy, Debug)]
pub struct RecoveryStatus {
    pub priority: RecoveryPriority,
    /// What runs. `None` with `bytes_left` is a rebuild that waits or that failed.
    pub work: Option<RecoveryWork>,
    /// Whether there is user IO that it makes room for.
    pub busy: bool,
    pub bytes_per_sec: u64,
    /// Of the lost members, or of a rebalance that runs.
    pub bytes_left: u64,
}

pub(super) struct Pace {
    priority: AtomicU8,
    /// How many user requests there were so far.
    user_ios: OnceLock<Box<dyn Fn() -> u64 + Send + Sync>>,
    busy: AtomicBool,
    copied_bytes: AtomicU64,
    seen: Mutex<Seen>,
    #[cfg(test)]
    pub max_workers: std::sync::atomic::AtomicUsize,
    /// Each set as soon as it is filled.
    #[cfg(test)]
    pub commit_at_once: AtomicBool,
}

#[derive(Default)]
struct Seen {
    /// When, and the count of the user requests.
    last: Option<(Instant, u64)>,
    busy_until: Option<Instant>,
    /// `copied_bytes` at some moments of the last [`SPEED_WINDOW`].
    copied: VecDeque<(Instant, u64)>,
}

impl Pace {
    pub fn new() -> Self {
        Self {
            priority: AtomicU8::new(RecoveryPriority::default() as u8),
            user_ios: OnceLock::new(),
            busy: AtomicBool::new(false),
            copied_bytes: AtomicU64::new(0),
            seen: Mutex::new(Seen::default()),
            #[cfg(test)]
            max_workers: MAX_WORKERS.into(),
            #[cfg(test)]
            commit_at_once: AtomicBool::new(false),
        }
    }

    fn priority(&self) -> RecoveryPriority {
        RecoveryPriority::ALL[self.priority.load(Ordering::Relaxed) as usize]
    }

    /// How many workers may run now. `urgent` is work on data that one more failed disk
    /// would destroy.
    pub fn workers(&self, work: RecoveryWork, urgent: bool) -> usize {
        self.look(Instant::now());
        #[cfg(test)]
        if self.max_workers.load(Ordering::Relaxed) < MAX_WORKERS {
            return self.max_workers.load(Ordering::Relaxed);
        }
        match work {
            _ if urgent || !self.busy.load(Ordering::Relaxed) => MAX_WORKERS,
            RecoveryWork::Rebuild => self.priority().workers(),
            RecoveryWork::Rebalance => 1,
        }
    }

    pub fn copied(&self, bytes: u64) {
        self.copied_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    fn look(&self, now: Instant) {
        // One of the workers is enough.
        let Some(mut seen) = self.seen.try_lock() else { return };
        let since = seen.last.map(|(at, _)| now.saturating_duration_since(at));
        if since.is_some_and(|since| since < SAMPLE_INTERVAL) {
            return;
        }
        let ios = self.user_ios.get().map_or(0, |count| count());
        let was_busy = match (since, seen.last) {
            (Some(since), Some((_, before))) if since < 10 * SAMPLE_INTERVAL => {
                let iops = ios.saturating_sub(before) as f64 / since.as_secs_f64();
                (iops >= BUSY_IOPS as f64).then_some(BUSY_HOLD)
            }
            // Nobody looked for a while. The next look tells.
            _ => self.user_ios.get().map(|_| 2 * SAMPLE_INTERVAL),
        };
        seen.last = Some((now, ios));
        if let Some(hold) = was_busy {
            seen.busy_until = seen.busy_until.max(Some(now + hold));
        }
        self.busy.store(seen.busy_until.is_some_and(|until| now < until), Ordering::Relaxed);
        seen.forget(now);
        seen.copied.push_back((now, self.copied_bytes.load(Ordering::Relaxed)));
    }

    fn bytes_per_sec(&self, now: Instant) -> u64 {
        let mut seen = self.seen.lock();
        seen.forget(now);
        let Some(&(at, before)) = seen.copied.front() else { return 0 };
        let copied = self.copied_bytes.load(Ordering::Relaxed) - before;
        let secs = now.saturating_duration_since(at).as_secs_f64();
        (copied as f64 / secs.max(SAMPLE_INTERVAL.as_secs_f64())) as u64
    }
}

impl Seen {
    fn forget(&mut self, now: Instant) {
        let old = |at: Instant| now.saturating_duration_since(at) > SPEED_WINDOW;
        while self.copied.front().is_some_and(|(at, _)| old(*at)) {
            self.copied.pop_front();
        }
    }
}

impl Pool {
    /// Also takes effect on a rebuild that runs.
    pub fn set_recovery_priority(&self, priority: RecoveryPriority) {
        self.pace.priority.store(priority as u8, Ordering::Relaxed);
    }

    pub fn recovery_priority(&self) -> RecoveryPriority {
        self.pace.priority()
    }

    /// Give background work a way to see the user IO: `count` returns how many requests of
    /// users there were so far. Without it all of it runs at full speed. Only the first
    /// call counts.
    pub fn set_user_io_count(&self, count: impl Fn() -> u64 + Send + Sync + 'static) {
        let _ = self.pace.user_ios.set(Box::new(count));
    }

    /// What rebuilds and rebalances do now.
    pub fn recovery_status(&self) -> RecoveryStatus {
        let (lds, runtimes) = {
            let s = self.state.read();
            (s.ld_list.lds.clone(), s.ld_runtime.clone())
        };
        let mut work = None;
        let mut bytes_left = 0;
        for ld in &lds {
            let running = runtimes.get(&ld.id).and_then(|runtime| runtime.rebuild.read().clone());
            if let Some(progress) = running {
                // Of the two, the one that is worth more attention.
                if work != Some(RecoveryWork::Rebuild) {
                    work = Some(progress.work);
                }
                bytes_left += progress.bytes_left.load(Ordering::Relaxed);
            } else if !matches!(ld.raid_level, RaidLevel::Plain | RaidLevel::Raid0) {
                let lost = ld.members.iter().filter(|m| self.is_lost(m)).count();
                bytes_left += lost as u64 * CHUNKLET_SIZE;
            }
        }
        RecoveryStatus {
            priority: self.recovery_priority(),
            work,
            busy: work.is_some() && self.pace.busy.load(Ordering::Relaxed),
            bytes_per_sec: work.map_or(0, |_| self.pace.bytes_per_sec(Instant::now())),
            bytes_left,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    const SECOND: Duration = Duration::from_secs(1);

    struct Load {
        pace: Pace,
        ios: Arc<AtomicU64>,
        now: Instant,
    }

    impl Load {
        fn new() -> Self {
            let (pace, ios) = (Pace::new(), Arc::new(AtomicU64::new(7)));
            let count = ios.clone();
            let _ = pace.user_ios.set(Box::new(move || count.load(Ordering::Relaxed)));
            let now = Instant::now();
            Self { pace, ios, now }
        }

        /// Look for `time` as the workers do, next to `iops` user requests per second.
        /// Returns for how much of it they had to give way.
        fn run(&mut self, time: Duration, iops: u64) -> Duration {
            let step = Duration::from_millis(20);
            let mut busy = Duration::ZERO;
            let mut ios = 0.0;
            for _ in 0..time.as_millis() / step.as_millis() {
                self.now += step;
                ios += iops as f64 * step.as_secs_f64();
                self.ios.fetch_add(ios as u64, Ordering::Relaxed);
                ios = ios.fract();
                self.pace.look(self.now);
                if self.pace.busy.load(Ordering::Relaxed) {
                    busy += step;
                }
            }
            busy
        }
    }

    #[test]
    fn user_io_slows_a_rebuild_down_until_it_is_over() {
        let mut load = Load::new();
        assert_eq!(load.run(10 * SECOND, 1000), 10 * SECOND, "from the first moment on");
        let after = load.run(10 * SECOND, 0);
        assert!(after >= BUSY_HOLD - SECOND / 5 && after < BUSY_HOLD + SECOND / 5, "{after:?}");
        // Requests come in bursts when the writers wait for each other.
        load.run(SECOND, 1000);
        assert_eq!(load.run(2 * SECOND, 0), 2 * SECOND);
        assert_eq!(load.run(SECOND, 1000), SECOND);
    }

    #[test]
    fn a_few_requests_or_a_long_break_are_no_load() {
        let mut load = Load::new();
        assert!(load.run(10 * SECOND, 20) < SECOND);
        // All of that came while nothing was rebuilt.
        load.ios.fetch_add(1 << 40, Ordering::Relaxed);
        load.now += 1000 * SECOND;
        assert!(load.run(10 * SECOND, 0) < SECOND);
    }

    #[test]
    fn how_many_workers_run() {
        let load = Load::new();
        let workers = |work, urgent| load.pace.workers(work, urgent);
        let rebuild = RecoveryWork::Rebuild;
        assert_eq!(load.pace.priority(), RecoveryPriority::Medium);
        for (priority, n) in RecoveryPriority::ALL.into_iter().zip([1, 8, MAX_WORKERS]) {
            load.pace.priority.store(priority as u8, Ordering::Relaxed);
            assert_eq!(workers(rebuild, false), n);
            assert_eq!(workers(rebuild, true), MAX_WORKERS);
            assert_eq!(workers(RecoveryWork::Rebalance, false), 1);
        }
        // Nobody told it how to see the user IO.
        let blind = Pace::new();
        assert_eq!(blind.workers(RecoveryWork::Rebalance, false), MAX_WORKERS);
    }

    #[test]
    fn speed_is_that_of_the_last_seconds() {
        let mut load = Load::new();
        for _ in 0..30 {
            load.pace.copied(1000);
            load.run(SECOND, 0);
        }
        assert!((900..=1100).contains(&load.pace.bytes_per_sec(load.now)));
        assert_eq!(load.pace.bytes_per_sec(load.now + 2 * SPEED_WINDOW), 0);
    }

    #[test]
    fn priorities_have_names() {
        for priority in RecoveryPriority::ALL {
            assert_eq!(priority.to_string().parse::<RecoveryPriority>().unwrap(), priority);
        }
        assert!("fast".parse::<RecoveryPriority>().is_err());
    }
}
