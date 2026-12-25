//! Phase B and C of moving members of an LD ([`super::migrate`]): fill the new ones and
//! swap them in.
//!
//! Several threads each fill the new members of one set at a time. Before every batch they
//! ask how many of them may go on ([`super::pace`]). A batch takes `io_lock.read()` and the
//! stripe locks that foreground writes take, and gives them back at its end. The thread that
//! called the rebuild commits the sets that are done.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::error::{ChunkletError, ChunkletResult};
use crate::io::backend::{submit_strip_writes, StripWrite};
use crate::io::{with_io_class, AlignedBuf, IoClass};
use crate::ld::descriptor::LdDescriptor;
use crate::ld::{LdMirror, LdRaid5, LdRaid6, ReconstructEngine};
use crate::pd::PhysicalDisk;
use crate::pool::migrate::Before;
use crate::pool::pace::{RecoveryWork, MAX_WORKERS};
use crate::pool::view::BitmapEdits;
use crate::pool::{LdRuntime, PdHealth, Pool, RebuildProgress, SetRebuild, ShadowTarget};
use crate::types::{ChunkletState, LdMember, PdId, RaidLevel};

/// How many contiguous strips a single stripe-lock acquisition covers: one range
/// read per survivor and one range write per new member.
///
/// Small on purpose. A foreground write to one of these stripes waits for the batch,
/// so this bounds the latency a rebuild can add to it. Speed comes from more workers.
const BATCH_BYTES: u64 = 256 * 1024;

/// Failed reads of the drained members of a set after which the rest of them is
/// reconstructed. On a dying disk each one can take its whole timeout.
const MAX_FAILED_COPIES: u32 = 8;

/// Sets that are done wait up to this long to be committed together. A commit stops
/// all IO of the LD while every PD writes its lists, and a crash loses only the work
/// that is not committed yet.
const COMMIT_INTERVAL: Duration = Duration::from_secs(10);

const SPOILED: &str = "new members missed a write, or were filled from a bad chunklet, or their \
                       disk is drained";

const STOPPED: &str = "it was stopped";

/// How soon a worker that had to make room asks again.
const TURN_INTERVAL: Duration = Duration::from_millis(20);

/// A rebuild or a rebalance that is planned and installed in `runtime`.
pub(super) struct Backfill<'a> {
    pool: &'a Pool,
    runtime: &'a LdRuntime,
    /// The LD when the rebuild began.
    desc: &'a LdDescriptor,
    /// The PDs that were healthy then.
    pds: &'a BTreeMap<PdId, Arc<PhysicalDisk>>,
    progress: &'a RebuildProgress,
    engine: Box<dyn ReconstructEngine>,
    /// A bit for each worker that is not done.
    workers: AtomicU32,
}

/// Why a set was not filled.
enum Unfilled {
    /// Something that it needs does not read, or it was spoiled. Other sets can still be
    /// filled.
    Skip(ChunkletError),
    /// The plan is no good any more.
    Stop(ChunkletError),
}

impl<'a> Backfill<'a> {
    pub fn new(
        pool: &'a Pool,
        runtime: &'a LdRuntime,
        before: &'a Before,
        progress: &'a RebuildProgress,
    ) -> ChunkletResult<Self> {
        let Before { desc, pds, .. } = before;
        let healthy: BTreeMap<PdId, PdHealth> =
            pds.keys().map(|pd_id| (*pd_id, PdHealth::Healthy)).collect();
        // A member that does not read here is a suspect too: a disk that hangs would hold
        // up every batch until it is isolated.
        macro_rules! open {
            ($ld:ty) => {{
                let mut ld = <$ld>::open_with_health(desc.clone(), pds, &healthy)?;
                let (locks, cell) = (runtime.stripe_locks.clone(), runtime.rebuild.clone());
                ld.attach_shared(locks, cell, runtime.faults.clone());
                Box::new(ld)
            }};
        }
        let engine: Box<dyn ReconstructEngine> = match desc.raid_level {
            RaidLevel::Mirror => open!(LdMirror),
            RaidLevel::Raid5 => open!(LdRaid5),
            RaidLevel::Raid6 => open!(LdRaid6),
            other => {
                return Err(ChunkletError::Unsupported(format!(
                    "no online move of members of a {other:?} LD (no redundancy)"
                )))
            }
        };
        let shadows = progress.targets_by_set.iter().flatten().map(|sr| sr.shadows.len() as u64);
        let bytes = engine.stripes_per_chunklet() * engine.strip_bytes();
        progress.bytes_left.store(shadows.sum::<u64>() * bytes, Ordering::Relaxed);
        Ok(Self {
            pool,
            runtime,
            desc,
            pds,
            progress,
            engine,
            workers: AtomicU32::new(0),
        })
    }

    /// Fill and commit all of it; `new_desc` is the LD with the new members. On an error
    /// the caller takes the plan down, and `set_committed` tells it which sets already
    /// run on their new members.
    ///
    /// An error does not cost the sets that were filled before it. Their new members may
    /// be the only good copy by now, if the disk that they were read from is what failed.
    ///
    /// Committing as it goes lets `migrating_chunklets` fall over the hours that this
    /// can take, and a crash keeps what is committed.
    pub fn run(&self, new_desc: &LdDescriptor, set_committed: &mut [bool]) -> ChunkletResult<()> {
        // The members that were healthy at the start, and the new ones.
        let live = self.live(self.desc.members.iter().chain(&new_desc.members));
        let todo = work_order(&self.progress.targets_by_set);
        let next = AtomicUsize::new(0);

        std::thread::scope(|scope| {
            let (tx, rx) = mpsc::channel::<ChunkletResult<usize>>();
            for worker in 0..MAX_WORKERS.min(todo.len()) {
                self.workers.fetch_or(1 << worker, Ordering::Relaxed);
                let tx = tx.clone();
                let (live, todo, next) = (&live, &todo, &next);
                let spawned = std::thread::Builder::new()
                    .name(format!("ck-rebuild-w{worker}"))
                    .spawn_scoped(scope, move || self.work(worker, live, todo, next, &tx));
                // The others do its share.
                if let Err(e) = spawned {
                    self.workers.fetch_and(!(1 << worker), Ordering::Relaxed);
                    if worker == 0 {
                        return Err(e.into());
                    }
                    break;
                }
            }
            drop(tx);

            let mut done = Vec::new();
            let mut commit_at = Instant::now() + self.commit_interval();
            let mut result = Ok(());
            let mut commit = |done: &mut Vec<usize>| {
                let res = self.commit_sets(new_desc, done, set_committed);
                if res.is_err() {
                    self.progress.stop.store(true, Ordering::Relaxed);
                }
                res
            };
            loop {
                match rx.recv_timeout(commit_at.saturating_duration_since(Instant::now())) {
                    Ok(Ok(set_idx)) => done.push(set_idx),
                    Ok(Err(e)) => result = result.and(Err(e)),
                    Err(RecvTimeoutError::Timeout) => {}
                    // All workers ended.
                    Err(RecvTimeoutError::Disconnected) => break,
                }
                if Instant::now() >= commit_at {
                    result = result.and(commit(&mut done));
                    commit_at = Instant::now() + self.commit_interval();
                }
            }
            let last = commit(&mut done);
            // One that was stopped may have left sets that no worker came to.
            result.and(last).and_then(|()| match todo.iter().all(|(i, _)| set_committed[*i]) {
                true => Ok(()),
                false => Err(self.broken(&STOPPED)),
            })
        })
    }

    fn commit_interval(&self) -> Duration {
        #[cfg(test)]
        if self.pool.pace.commit_at_once.load(Ordering::Relaxed) {
            return Duration::ZERO;
        }
        COMMIT_INTERVAL
    }

    fn live<'m>(&self, members: impl IntoIterator<Item = &'m LdMember>) -> BTreeSet<PdId> {
        let pds = members.into_iter().map(|m| m.pd);
        pds.filter(|pd_id| self.pds.contains_key(pd_id)).collect()
    }

    /// Fill sets until there is none left or the rebuild stops.
    fn work(
        &self,
        worker: usize,
        live: &BTreeSet<PdId>,
        todo: &[(usize, &SetRebuild)],
        next: &AtomicUsize,
        filled: &mpsc::Sender<ChunkletResult<usize>>,
    ) {
        let bufs = batch_buf(&*self.engine).and_then(|a| Ok((a, batch_buf(&*self.engine)?)));
        let (mut buf, mut there) = match bufs {
            Ok(bufs) => bufs,
            Err(e) => {
                self.progress.stop.store(true, Ordering::Relaxed);
                self.workers.fetch_and(!(1 << worker), Ordering::Relaxed);
                return drop(filled.send(Err(e)));
            }
        };
        // The first sets are those in most need. None of them waits with a worker that waits.
        let up_next = || todo.get(next.load(Ordering::Relaxed));
        while let Some((_, sr)) = up_next() {
            self.wait_for_turn(worker, self.is_urgent(sr), || up_next().is_none());
            if self.progress.stop.load(Ordering::Relaxed) {
                break;
            }
            let Some(&(set_idx, sr)) = todo.get(next.fetch_add(1, Ordering::Relaxed)) else {
                break;
            };
            // A panic must not leave the LD with a rebuild that never ends.
            let bufs = (buf.as_mut_slice(), there.as_mut_slice());
            let fill = || self.fill_set(worker, live, set_idx, sr, bufs);
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(fill));
            let res = match res.unwrap_or_else(|_| Err(Unfilled::Stop(self.broken(&"panic")))) {
                Ok(()) => Ok(set_idx),
                Err(Unfilled::Skip(e)) => {
                    tracing::error!(
                        "{} of LD {}: the members of set {} stay as they are: {}",
                        self.progress.work.as_str(),
                        self.desc.id,
                        set_idx,
                        e
                    );
                    Err(e)
                }
                Err(Unfilled::Stop(e)) => {
                    self.progress.stop.store(true, Ordering::Relaxed);
                    Err(e)
                }
            };
            // The receiver outlives the workers.
            let _ = filled.send(res);
        }
        self.workers.fetch_and(!(1 << worker), Ordering::Relaxed);
    }

    /// Whether one more failed disk would destroy the set.
    fn is_urgent(&self, sr: &SetRebuild) -> bool {
        sr.lost() > 0 && sr.lost() >= self.desc.raid_level.tolerance(self.desc.set_size.into())
    }

    /// Wait until `worker` may go on, or `never_mind`, or all have to stop. Those with a
    /// lower number go first, so that a set that one of them has begun is not left half done.
    fn wait_for_turn(&self, worker: usize, urgent: bool, never_mind: impl Fn() -> bool) {
        let first = |n: usize| {
            let before = self.workers.load(Ordering::Relaxed) & ((1 << worker) - 1);
            (before.count_ones() as usize) < n
        };
        while !first(self.pool.pace.workers(self.progress.work, urgent))
            && !self.progress.stop.load(Ordering::Relaxed)
            && !never_mind()
        {
            std::thread::sleep(TURN_INTERVAL);
        }
    }

    fn broken(&self, why: &dyn std::fmt::Display) -> ChunkletError {
        let work = self.progress.work.as_str();
        ChunkletError::Invariant(format!("{work} of LD {} aborted: {why}", self.desc.id))
    }

    /// Fill the new members of one set, `buf` at a time. Stops if a PD of `live` misses a
    /// write or fails. `there` is as large as `buf`.
    fn fill_set(
        &self,
        worker: usize,
        live: &BTreeSet<PdId>,
        set_idx: usize,
        sr: &SetRebuild,
        (buf, there): (&mut [u8], &mut [u8]),
    ) -> Result<(), Unfilled> {
        let stop = |why: &dyn std::fmt::Display| Err(Unfilled::Stop(self.broken(why)));
        let strip_bytes = self.engine.strip_bytes();
        let stripes = self.engine.stripes_per_chunklet();
        let batch = buf.len() as u64 / strip_bytes;
        let urgent = self.is_urgent(sr);
        let mut failed_copies = 0;
        let mut s = 0u64;
        while s < stripes {
            self.wait_for_turn(worker, urgent, || false);
            let n = batch.min(stripes - s);
            let base_off = s * strip_bytes;
            let buf = &mut buf[..(n * strip_bytes) as usize];
            let there = &mut there[..buf.len()];
            let _io = self.runtime.io_lock.read();
            // Hold the SAME stripe locks foreground writes take, in the same
            // globally-sorted order, across reconstruct + shadow write +
            // cursor advance.
            let keys: Vec<u64> = (s..s + n).map(|st| ((set_idx as u64) << 32) | st).collect();
            let _guards = self.runtime.stripe_locks.write_keys(&keys);
            if self.progress.stop.load(Ordering::Relaxed) {
                return stop(&STOPPED);
            }
            if sr.failed.load(Ordering::Relaxed) {
                return Err(Unfilled::Skip(self.broken(&SPOILED)));
            }
            // The engine reads the members that were healthy at the start.
            // One that missed a write since would put its old strips into
            // the new members, and a new one would be no gain.
            if let Some(pd_id) = self.pool.out_of_date_pd(live) {
                return stop(&format_args!("PD {pd_id} failed meanwhile"));
            }
            let mut fill = |shadow: &ShadowTarget| {
                let midx = set_idx * self.desc.set_size as usize + shadow.pos_in_set;
                // A good member is copied: after a crash or a write that failed,
                // the parity of the stripe may not fit it. Its disk can still be
                // one that is drained because it does not read any more.
                let source = shadow.copy_source.as_ref();
                let source = source.filter(|_| failed_copies < MAX_FAILED_COPIES);
                let copied = source
                    .is_some_and(|(pd, idx)| pd.read_chunklet_user(*idx, base_off, buf).is_ok());
                if !copied {
                    failed_copies += source.is_some() as u32;
                    self.engine
                        .reconstruct_member_strip(midx, base_off, buf)
                        .map_err(Unfilled::Skip)?;
                }
                // What was never written in the LD stays unused on the disk too, which has
                // discarded the chunklet (`super::discard`). NVMe disks go on reading as what
                // they read as once, until the next write.
                let is_there = is_zero(buf)
                    && shadow.pd.read_chunklet_user(shadow.chunklet_index, base_off, there).is_ok()
                    && is_zero(there);
                if is_there {
                    return Ok(());
                }
                let write = StripWrite {
                    pd: shadow.pd.clone(),
                    chunklet_index: shadow.chunklet_index,
                    in_chunklet_off: base_off,
                    data: &*buf,
                };
                submit_strip_writes(vec![write]).or_else(|e| {
                    shadow.pd.set_unreliable();
                    let pos = shadow.pos_in_set;
                    stop(&format_args!(
                        "write of the new member (set {set_idx} pos {pos}) failed: {e}"
                    ))
                })
            };
            with_io_class(IoClass::Maintenance, || sr.shadows.iter().try_for_each(&mut fill))?;
            sr.cursor.store(s + n, Ordering::Release);
            let filled = sr.shadows.len() as u64 * n * strip_bytes;
            self.progress.bytes_left.fetch_sub(filled, Ordering::Relaxed);
            self.pool.pace.copied(filled);
            s += n;
        }
        Ok(())
    }

    /// Phase C for the sets `done`: make their new members the members, and free the
    /// old ones. Takes those out of `done` that are committed or never can be, and
    /// returns an error if there are any of the latter.
    fn commit_sets(
        &self,
        new_desc: &LdDescriptor,
        done: &mut Vec<usize>,
        set_committed: &mut [bool],
    ) -> ChunkletResult<()> {
        if done.is_empty() {
            return Ok(());
        }
        let targets = |set_idx: usize| {
            let sr = self.progress.targets_by_set[set_idx].as_ref();
            sr.expect("a set that was filled has targets")
        };
        // What the workers wrote. This can take long, so it is not left to the one below.
        let shadows = done.iter().flat_map(|set_idx| &targets(*set_idx).shadows);
        let written: BTreeMap<PdId, _> = shadows.map(|s| (s.pd.pd_id(), &s.pd)).collect();
        written.values().try_for_each(|pd| pd.sync())?;

        let _commit = self.pool.manifest_lock.lock();
        let _io = self.runtime.io_lock.write();
        // Only now can no foreground write fail to reach the shadows.
        let filled = done.len();
        // A lost member is better off on a PD that is drained than nowhere.
        let avoid = match self.progress.work {
            RecoveryWork::Rebuild => BTreeSet::new(),
            RecoveryWork::Rebalance => self.pool.state.read().draining.clone(),
        };
        done.retain(|&set_idx| {
            let sr = targets(set_idx);
            let new_pds: BTreeSet<PdId> = sr.shadows.iter().map(|s| s.pd.pd_id()).collect();
            !sr.failed.load(Ordering::Relaxed)
                && self.pool.out_of_date_pd(&new_pds).is_none()
                && new_pds.is_disjoint(&avoid)
        });
        let spoiled = filled - done.len();

        let mut edits = BitmapEdits::new();
        let mut moves = Vec::new();
        let mut new_pds: BTreeMap<PdId, &Arc<PhysicalDisk>> = BTreeMap::new();
        for &set_idx in done.iter() {
            for shadow in &targets(set_idx).shadows {
                let index = set_idx * self.desc.set_size as usize + shadow.pos_in_set;
                let (old, new) = (self.desc.members[index], new_desc.members[index]);
                moves.push((index, old, new));
                new_pds.insert(new.pd, &shadow.pd);
                let claims = edits.entry(new.pd).or_default();
                claims.push((new.chunklet_index, ChunkletState::Used));
                if self.pds.contains_key(&old.pd) {
                    let frees = edits.entry(old.pd).or_default();
                    frees.push((old.chunklet_index, ChunkletState::Free));
                }
            }
        }
        if !moves.is_empty() {
            // What the foreground wrote to them since.
            new_pds.values().try_for_each(|pd| pd.sync())?;
            let desc = self.pool.with_moved_members(self.desc.id, &moves)?;
            self.pool.commit_moved_members(&desc, &edits)?;
            self.runtime.bump();
            for set_idx in done.drain(..) {
                targets(set_idx).committed.store(true, Ordering::Relaxed);
                set_committed[set_idx] = true;
            }
        }
        if spoiled > 0 {
            return Err(self.broken(&format_args!("{SPOILED} ({spoiled} sets)")));
        }
        Ok(())
    }
}

/// Those that lost the most members first. Of those, the sets that go to the same PD
/// take turns with others: neighbours do (see `plan_tight`), and all workers would write
/// to one PD.
fn work_order(targets_by_set: &[Option<SetRebuild>]) -> Vec<(usize, &SetRebuild)> {
    let mut on_pd: BTreeMap<(usize, PdId), usize> = BTreeMap::new();
    let mut todo = Vec::new();
    for (set_idx, sr) in targets_by_set.iter().enumerate() {
        let Some(sr) = sr else { continue };
        let lost = sr.lost();
        let turn = on_pd.entry((lost, sr.shadows[0].pd.pd_id())).or_default();
        todo.push((std::cmp::Reverse(lost), *turn, set_idx, sr));
        *turn += 1;
    }
    todo.sort_by_key(|(lost, turn, set_idx, _)| (*lost, *turn, *set_idx));
    todo.into_iter().map(|(_, _, set_idx, sr)| (set_idx, sr)).collect()
}

fn is_zero(buf: &[u8]) -> bool {
    buf.chunks(4096).all(|page| page.iter().fold(0, |all, byte| all | byte) == 0)
}

fn batch_buf(engine: &dyn ReconstructEngine) -> ChunkletResult<AlignedBuf> {
    let strips = (BATCH_BYTES / engine.strip_bytes()).max(1);
    AlignedBuf::new((strips * engine.strip_bytes()) as usize)
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::MetadataExt;

    use super::*;
    use crate::io::{IoBackend, RawDevice, StripRead};
    use crate::pool::{LdSpec, PoolConfig, RebalanceOptions, ShadowTarget};
    use crate::types::LdId;
    use tempfile::TempDir;

    const LEN: usize = 256 << 10;

    struct TestPool {
        pool: Arc<Pool>,
        ld: LdId,
        set_bytes: u64,
        dir: TempDir,
    }

    /// Each set begins with bytes of its number plus one.
    fn make_pool(pds: usize, spec: LdSpec) -> TestPool {
        let dir = TempDir::new().unwrap();
        let config = PoolConfig {
            spare_pct: 0,
            ..Default::default()
        };
        let raw = |i| RawDevice::open_or_create(&dir.path().join(format!("pd{i}")), 6 << 30);
        let pool = Pool::create((0..pds).map(|i| raw(i).unwrap()).collect(), config).unwrap();
        pool.pace.max_workers.store(1, Ordering::Relaxed);
        let ld = pool.create_ld(spec).unwrap();
        let desc = pool.find_ld(ld).unwrap();
        let sets = desc.members.len() / desc.set_size as usize;
        let handle = pool.open_ld(ld).unwrap();
        let set_bytes = handle.capacity_bytes() / sets as u64;
        for set in 0..sets {
            handle.write_at(set as u64 * set_bytes, &[set as u8 + 1; LEN]).unwrap();
        }
        TestPool {
            pool,
            ld,
            set_bytes,
            dir,
        }
    }

    impl TestPool {
        fn set(&self, set: usize) -> Vec<PdId> {
            let desc = self.pool.find_ld(self.ld).unwrap();
            let n = desc.set_size as usize;
            desc.members[set * n..][..n].iter().map(|m| m.pd).collect()
        }

        fn assert_holds(&self, set: usize) {
            let mut got = vec![0; LEN];
            let ld = self.pool.open_ld(self.ld).unwrap();
            ld.read_at(set as u64 * self.set_bytes, &mut got).unwrap();
            assert!(got == [set as u8 + 1; LEN], "set {set} has other data");
        }

        /// The cursors of the sets that have new members.
        fn cursors(&self) -> BTreeMap<usize, u64> {
            let runtime = self.pool.state.read().ld_runtime[&self.ld].clone();
            let cell = runtime.rebuild.read();
            let sets = cell.iter().flat_map(|p| p.targets_by_set.iter().enumerate());
            sets.filter_map(|(i, sr)| Some((i, sr.as_ref()?.cursor.load(Ordering::Relaxed))))
                .collect()
        }
    }

    /// Run `long`, and `then` at the first moment that `when` holds for the cursors.
    fn during<T: Send>(
        t: &TestPool,
        long: impl FnOnce() -> T + Send,
        when: impl Fn(&BTreeMap<usize, u64>) -> bool,
        then: impl FnOnce(),
    ) -> T {
        std::thread::scope(|s| {
            let running = s.spawn(long);
            while !when(&t.cursors()) {
                assert!(!running.is_finished(), "that moment never came");
                std::thread::yield_now();
            }
            then();
            running.join().unwrap()
        })
    }

    /// Two sets that share a PD, and one that is only in the first of them.
    fn shared_pd(t: &TestPool) -> (PdId, PdId) {
        let (a, b) = (t.set(0), t.set(1));
        let shared = *a.iter().find(|pd| b.contains(pd)).expect("they share one");
        (shared, *a.iter().find(|pd| !b.contains(pd)).expect("not the same PDs"))
    }

    /// The new member of a mirror is complete and waits for its commit when the disk it
    /// was copied from fails: it is the only copy then.
    #[test]
    fn a_set_that_is_filled_outlives_the_disk_it_was_filled_from() {
        let t = make_pool(3, LdSpec::mirror(2, 1, 3, 0));
        let (gone, survivor) = shared_pd(&t);
        t.pool.mark_pd_failed(gone).unwrap();
        let err = during(
            &t,
            || t.pool.rebuild_ld(t.ld),
            |cursors| cursors.contains_key(&0) && cursors.get(&1) > Some(&0),
            || t.pool.mark_pd_failed(survivor).unwrap(),
        );
        assert!(err.unwrap_err().to_string().contains("failed meanwhile"));
        assert!(!t.set(0).contains(&gone), "the new member was thrown away");
        t.assert_holds(0);
        t.assert_holds(1);
    }

    struct CountWrites {
        inner: Arc<dyn IoBackend>,
        to: (PdId, u32),
        count: AtomicUsize,
    }

    impl IoBackend for CountWrites {
        fn name(&self) -> &'static str {
            "count-writes"
        }

        fn submit_reads(&self, ops: &mut [StripRead<'_>]) -> ChunkletResult<()> {
            self.inner.submit_reads(ops)
        }

        fn submit_writes_detailed(&self, ops: &[StripWrite<'_>]) -> Vec<ChunkletResult<()>> {
            let ours = ops.iter().filter(|op| (op.pd.pd_id(), op.chunklet_index) == self.to);
            self.count.fetch_add(ours.count(), Ordering::Relaxed);
            self.inner.submit_writes_detailed(ops)
        }
    }

    /// Once its new member is a member, a set is like any other, however long the rebuild
    /// of the others takes.
    #[test]
    fn a_set_that_is_committed_is_written_once() {
        let raid5 = LdSpec::raid5(2, 1, 3, 0);
        for spec in [LdSpec::mirror(3, 1, 3, 0), raid5, LdSpec::raid6(2, 1, 3, 0)] {
            let t = make_pool(spec.set_size as usize + 1, spec);
            t.pool.pace.commit_at_once.store(true, Ordering::Relaxed);
            let (gone, _) = shared_pd(&t);
            t.pool.mark_pd_failed(gone).unwrap();
            let block = [9u8; 4096];
            let is_first_done = |cursors: &BTreeMap<usize, u64>| {
                cursors.contains_key(&0) && !t.set(0).contains(&gone)
            };
            let write = || {
                let desc = t.pool.find_ld(t.ld).unwrap();
                let set = &desc.members[..desc.set_size as usize];
                let new = set.iter().find(|m| m.generation > 0).expect("the new member");
                let pds: Vec<_> = t.pool.state.read().pds.values().cloned().collect();
                let counting = Arc::new(CountWrites {
                    inner: pds[0].backend(),
                    to: (new.pd, new.chunklet_index),
                    count: AtomicUsize::new(0),
                });
                pds.iter().for_each(|pd| pd.set_backend(counting.clone()));
                let ld = t.pool.open_ld(t.ld).unwrap();
                // Whatever its role is, a stripe that is written completely has it.
                let stripe = block.repeat(desc.set_size as usize);
                ld.write_many_at(&[(LEN as u64, &stripe[..ld.strip_size().max(4096)])]).unwrap();
                assert_eq!(counting.count.load(Ordering::Relaxed), 1);
                assert!(!t.cursors().is_empty(), "the rebuild was over");
                pds.iter().for_each(|pd| pd.set_backend(counting.inner.clone()));
            };
            during(&t, || t.pool.rebuild_ld(t.ld), is_first_done, write).unwrap();
            (0..3).for_each(|set| t.assert_holds(set));
            let scrub = t.pool.scrub_ld(t.ld).unwrap();
            assert!(scrub.mismatches.is_empty(), "{:?}", scrub.mismatches);
        }
    }

    /// One bad disk area must not keep the redundancy from the rest of the LD.
    #[test]
    fn a_set_that_cannot_be_read_does_not_stop_the_others() {
        let t = make_pool(5, LdSpec::raid5(2, 1, 5, 0));
        let (gone, unreadable) = shared_pd(&t);
        t.pool.mark_pd_failed(gone).unwrap();
        t.pool.pd(unreadable).unwrap().set_read_faulting(true);
        let lost = |set: usize| t.set(set).contains(&gone);
        let (stuck, free): (Vec<usize>, Vec<usize>) =
            (0..5).filter(|s| lost(*s)).partition(|s| t.set(*s).contains(&unreadable));
        assert!(stuck.contains(&0) && free.contains(&1));

        t.pool.rebuild_ld(t.ld).unwrap_err();
        assert!(stuck.iter().all(|s| lost(*s)) && !free.iter().any(|s| lost(*s)));
        t.pool.pd(unreadable).unwrap().set_read_faulting(false);
        assert_eq!(t.pool.rebuild_ld(t.ld).unwrap().rebuilt_members, stuck.len());
        (0..5).for_each(|set| t.assert_holds(set));
    }

    /// The second parity is there for a disk that does not read while another is
    /// replaced, whatever the roles of the two are.
    #[test]
    fn a_raid6_is_rebuilt_past_a_member_that_does_not_read() {
        for (gone, unreadable) in [(0, 1), (1, 0), (0, 2), (0, 3), (2, 0), (2, 3), (3, 0), (3, 2)] {
            let t = make_pool(5, LdSpec::raid6(2, 1, 1, 0));
            let pds = t.set(0);
            t.pool.mark_pd_failed(pds[gone]).unwrap();
            t.pool.pd(pds[unreadable]).unwrap().set_read_faulting(true);
            assert_eq!(t.pool.rebuild_ld(t.ld).unwrap().rebuilt_members, 1);
            t.pool.pd(pds[unreadable]).unwrap().set_read_faulting(false);
            t.assert_holds(0);
            let scrub = t.pool.scrub_ld(t.ld).unwrap();
            assert!(scrub.mismatches.is_empty(), "{gone} {unreadable}: {:?}", scrub.mismatches);
        }
    }

    /// The parity can be needed to move a member, so no member of the set may miss
    /// writes meanwhile.
    #[test]
    fn a_move_ends_when_another_disk_of_its_set_fails() {
        let t = make_pool(4, LdSpec::raid5(3, 1, 2, 0));
        let raw = RawDevice::open_or_create(&t.dir.path().join("new"), 6 << 30).unwrap();
        t.pool.admit(raw, PoolConfig::default()).unwrap();
        let before = t.pool.find_ld(t.ld).unwrap();
        let opts = RebalanceOptions {
            target_skew_pct: 0.0,
            max_moves: 1,
        };
        let moving = |cursors: &BTreeMap<usize, u64>| cursors.values().any(|c| *c > 0);
        let other = || {
            let runtime = t.pool.state.read().ld_runtime[&t.ld].clone();
            let cell = runtime.rebuild.read();
            let sets = &cell.as_ref().unwrap().targets_by_set;
            let set = sets.iter().position(|sr| sr.is_some()).unwrap();
            let sr = sets[set].as_ref().unwrap();
            let source = sr.shadows[0].copy_source.as_ref().unwrap().0.pd_id();
            t.set(set).into_iter().find(|pd| *pd != source).unwrap()
        };
        let moved = during(&t, || t.pool.rebalance(opts), moving, || {
            let other = other();
            t.pool.mark_pd_failed(other).unwrap()
        });
        assert!(moved.map_or(true, |report| report.moves_committed == 0));
        assert_eq!(t.pool.find_ld(t.ld).unwrap(), before);
        assert_eq!(t.pool.metrics().unwrap().migrating_chunklets, 0);
        t.assert_holds(0);
        t.assert_holds(1);
    }

    /// Block 0 of set 0 goes bad without the disk noticing. A RAID6 set that lost another
    /// member can tell no more, but once someone says which one is bad it can do without it.
    #[test]
    fn what_was_computed_from_a_bad_member_is_not_used() {
        let t = make_pool(5, LdSpec::raid6(2, 1, 1, 0));
        let desc = t.pool.find_ld(t.ld).unwrap();
        let (lost, bad) = (desc.members[0], desc.members[1]);
        let bad_pd = t.pool.pd(bad.pd).unwrap();
        bad_pd.write_chunklet_user(bad.chunklet_index, 0, &[0xee; 4096]).unwrap();
        t.pool.mark_pd_failed(lost.pd).unwrap();
        let err = during(
            &t,
            || t.pool.rebuild_ld(t.ld),
            |cursors| cursors.get(&0) > Some(&0),
            || t.pool.mark_chunklet_bad(bad.pd, bad.chunklet_index).unwrap(),
        );
        assert!(err.unwrap_err().to_string().contains(SPOILED));
        assert_eq!(t.set(0)[0], lost.pd);
        assert_eq!(t.pool.rebuild_ld(t.ld).unwrap().rebuilt_members, 2);
        t.assert_holds(0);
        assert!(t.pool.scrub_ld(t.ld).unwrap().mismatches.is_empty());
    }

    /// Zeros are written only over something else. The disks of the pool are sparse files.
    #[test]
    fn zeros_that_are_there_are_not_written() {
        for spec in [LdSpec::mirror(2, 1, 1, 0), LdSpec::raid6(2, 1, 1, 0)] {
            let t = make_pool(5, spec);
            let stored = || -> u64 {
                let files = std::fs::read_dir(t.dir.path()).unwrap();
                files.map(|f| f.unwrap().metadata().unwrap().blocks() * 512).sum()
            };
            let lost = t.set(0)[0];
            // What an LD that is gone left behind.
            let old = 3 * BATCH_BYTES;
            for pd in t.pool.state.read().pds.values() {
                for idx in pd.to_discard() {
                    pd.write_chunklet_user(idx, old, &[0xee; 4096]).unwrap();
                }
            }
            let before = stored();
            t.pool.mark_pd_failed(lost).unwrap();
            assert_eq!(t.pool.rebuild_ld(t.ld).unwrap().rebuilt_members, 1);
            let grown = stored() - before;
            assert!(grown <= LEN as u64 + 2 * BATCH_BYTES, "it wrote {grown} bytes");
            t.assert_holds(0);
            assert!(t.pool.scrub_ld(t.ld).unwrap().mismatches.is_empty());
            let new = t.pool.find_ld(t.ld).unwrap().members[0];
            let mut got = vec![1; 4096];
            let pd = t.pool.pd(new.pd).unwrap();
            pd.read_chunklet_user(new.chunklet_index, old, &mut got).unwrap();
            assert!(is_zero(&got));
        }
    }

    /// A drained disk that misses a write after it was copied: the copy got that write.
    #[test]
    fn a_copy_outlives_the_disk_it_was_made_from() {
        let t = make_pool(4, LdSpec::mirror(2, 1, 1, 0));
        let (from, other) = (t.set(0)[0], t.set(0)[1]);
        let desc = t.pool.find_ld(t.ld).unwrap();
        let pds = BTreeMap::from([from, other].map(|id| (id, t.pool.pd(id).unwrap())));
        let ld = LdMirror::open(desc, &pds).unwrap();
        let runtime = t.pool.state.read().ld_runtime[&t.ld].clone();
        let fail_both = || {
            // Keeps the commit out.
            let _io = runtime.io_lock.read();
            while t.cursors()[&0] < ld.stripes_per_chunklet() {
                std::thread::yield_now();
            }
            pds[&from].set_out_of_date(true);
            pds[&other].set_read_faulting(true);
        };
        let begun = |cursors: &BTreeMap<usize, u64>| cursors.get(&0) > Some(&0);
        // The disk itself may or may not leave.
        let _ = during(&t, || t.pool.drain_pd(from), begun, fail_both);
        assert!(!t.set(0).contains(&from));
        t.assert_holds(0);
    }

    /// The disk that made the rebuild take the other parity may be about to die.
    #[test]
    fn a_member_that_does_not_read_in_a_rebuild_is_a_suspect() {
        let t = make_pool(5, LdSpec::raid6(2, 1, 1, 0));
        let pds = t.set(0);
        t.pool.mark_pd_failed(pds[0]).unwrap();
        t.pool.pd(pds[2]).unwrap().set_read_faulting(true);
        t.pool.rebuild_ld(t.ld).unwrap();
        let suspects = t.pool.suspect_events();
        assert!(suspects.try_iter().next().is_some_and(|s| s.pd_id == pds[2]));
    }

    #[test]
    fn the_sets_that_lost_most_are_first_and_target_disks_take_turns() {
        let t = make_pool(3, LdSpec::mirror(2, 1, 1, 0));
        let pds: Vec<_> = t.pool.state.read().pds.values().cloned().collect();
        let to = |pd: usize, lost: usize| {
            let shadow = |copied: bool| ShadowTarget {
                pos_in_set: 0,
                pd: pds[pd].clone(),
                chunklet_index: 0,
                copy_source: copied.then(|| (pds[2].clone(), 0)),
            };
            // One of them has a new place.
            Some(SetRebuild::new(vec![shadow(lost == 0)], lost))
        };
        let sets = [to(0, 1), to(0, 1), None, to(0, 1), to(1, 1), to(1, 1), to(1, 0), to(1, 2)];
        let order: Vec<usize> = work_order(&sets).iter().map(|(set_idx, _)| *set_idx).collect();
        assert_eq!(order, [7, 0, 4, 1, 5, 3, 6]);
    }
}
