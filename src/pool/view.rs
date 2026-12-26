//! The pool's lists (PDs, LDs, CPGs): one copy on every PD, changed on all of
//! them together.
//!
//! # Which copy counts
//!
//! A disk that was away returns with an old copy, a crash inside a change leaves
//! two versions behind, and a change can miss a disk that fails just then. So the
//! copies on a set of PDs can differ, and [`newest`] has to find the current one:
//!
//! - A change counts as made once it is on `n - n / 2` of the `n` listed PDs
//!   ([`write_quorum`]), and no pool opens with fewer than `n / 2 + 1` of them
//!   ([`read_quorum`]). Any PDs that open therefore include one that has it.
//! - Every change gets a generation above all those on the PDs, so the highest
//!   generation has the current lists. PDs that are away cannot be asked; the
//!   first change without them skips [`AWAY_STRIDE`] generations to pass them.
//!   Commits that touch one PD count on from the generation it has, and never
//!   happen on a PD that missed a change ([`PhysicalDisk::commit_manifest`]).
//! - Pools written before that rule counted per PD, and there the highest
//!   generation can be on the disk that was away. A copy that a read quorum
//!   agrees on wins over it: no later change can have been made.
//!
//! # Concurrency
//!
//! The caller of [`Pool::commit_view`] holds `manifest_lock`, and publishes the
//! change in `PoolState` only after it returned `Ok`. After an error the PDs are
//! back at the lists and bitmaps from before. A new disk gets the changed lists
//! first ([`Pool::commit_new_pd`]).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::bitmap::Bitmap;
use crate::error::{ChunkletError, ChunkletResult};
use crate::io::RawDevice;
use crate::ld::degrade::SuspectMember;
use crate::pd::PhysicalDisk;
use crate::pool::{LdRuntime, PdHealth, Pool};
use crate::superblock::{pool_pd_flags, PoolPdEntry, SuperblockBody};
use crate::types::{ChunkletState, LdId, LdMember, PdId};

/// More commits than one PD can have made while the others did not see them.
const AWAY_STRIDE: u64 = 1 << 32;

/// Flags of a PD whose data is known to be out of date.
pub(super) const RECORDED: u32 = pool_pd_flags::FAILED | pool_pd_flags::MISSED_WRITES;

/// Bitmap changes that go to their PD in the same commit as the lists.
pub(crate) type BitmapEdits = BTreeMap<PdId, Vec<(u32, ChunkletState)>>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PoolView {
    pub pd_list: Vec<PoolPdEntry>,
    pub ld_list: Vec<u8>,
    pub cpg_list: Vec<u8>,
}

/// PDs of a pool of `n` that must be there to open it.
pub(super) fn read_quorum(n: usize) -> usize {
    n / 2 + 1
}

/// PDs of a pool of `n` that a change must reach.
pub(super) fn write_quorum(n: usize) -> usize {
    n - n / 2
}

/// First generation above everything on PDs that are away, given the highest one
/// on those that are not.
pub(super) fn gen_past_away_pds(highest: u64) -> u64 {
    (highest / AWAY_STRIDE + 1) * AWAY_STRIDE
}

/// An empty list is nothing on the PDs of a new pool, and a zero count once it was
/// encoded.
fn content(list: &[u8]) -> &[u8] {
    if list == [0; 4] {
        &[]
    } else {
        list
    }
}

/// Whether the PD list does not say yet that this one is out of date.
fn is_news(pds: &BTreeSet<PdId>, e: &PoolPdEntry) -> bool {
    pds.contains(&e.pd_id) && e.flags & RECORDED != RECORDED
}

impl PoolView {
    fn of(body: &SuperblockBody) -> Self {
        Self {
            pd_list: body.pd_list.clone(),
            ld_list: body.ld_list_bytes.clone(),
            cpg_list: body.cpg_list_bytes.clone(),
        }
    }

    fn same_lists(&self, body: &SuperblockBody) -> bool {
        self.pd_list == body.pd_list
            && content(&self.ld_list) == content(&body.ld_list_bytes)
            && content(&self.cpg_list) == content(&body.cpg_list_bytes)
    }

    pub fn entry(&self, pd_id: PdId) -> Option<&PoolPdEntry> {
        self.pd_list.iter().find(|e| e.pd_id == pd_id)
    }

    pub fn is_failed(&self, pd_id: PdId) -> bool {
        self.entry(pd_id)
            .is_some_and(|e| e.flags & pool_pd_flags::FAILED != 0)
    }

    pub fn is_on(&self, pd: &PhysicalDisk) -> bool {
        let seq = self.entry(pd.pd_id()).map(|e| e.pd_seq);
        pd.with_body(|body| {
            seq == Some(body.pd_seq_in_pool)
                && body.pool_pd_count as usize == self.pd_list.len()
                && self.same_lists(body)
        })
    }

    /// Whether `next` is this view with a failed PD replaced by a new one. The new
    /// PD is the first to have such a view.
    fn is_before_replacement(&self, next: &PoolView) -> bool {
        let mut old_and_new = self.pd_list.iter().zip(&next.pd_list);
        let mut changed = old_and_new.by_ref().filter(|(old, new)| old != new);
        let replaced = changed.next().is_some_and(|(old, new)| {
            old.flags & pool_pd_flags::FAILED != 0
                && old.pd_seq == new.pd_seq
                && self.entry(new.pd_id).is_none()
        });
        replaced
            && changed.next().is_none()
            && self.pd_list.len() == next.pd_list.len()
            && content(&self.ld_list) == content(&next.ld_list)
            && content(&self.cpg_list) == content(&next.cpg_list)
    }

    fn stamp(&self, entry: &PoolPdEntry, body: &mut SuperblockBody) {
        body.pd_list = self.pd_list.clone();
        body.pool_pd_count = self.pd_list.len() as u32;
        body.pd_seq_in_pool = entry.pd_seq;
        body.ld_list_bytes = self.ld_list.clone();
        body.cpg_list_bytes = self.cpg_list.clone();
    }
}

/// The current lists of the pool that `opened` belong to (see the module docs).
/// `None` without PDs.
pub(super) fn newest(opened: &[Arc<PhysicalDisk>]) -> Option<PoolView> {
    struct Version {
        view: PoolView,
        gen: u64,
        copies: usize,
    }
    let mut versions: Vec<Version> = Vec::new();
    for pd in opened {
        let gen = pd.manifest_gen();
        pd.with_body(|body| {
            match versions.iter_mut().find(|v| v.view.same_lists(body)) {
                Some(v) => {
                    v.gen = v.gen.max(gen);
                    v.copies += 1;
                }
                None => versions.push(Version {
                    view: PoolView::of(body),
                    gen,
                    copies: 1,
                }),
            }
        });
    }
    let current = versions.iter().max_by_key(|v| {
        let agreed = v.copies >= read_quorum(v.view.pd_list.len());
        (agreed, v.gen, v.copies)
    })?;
    // A crash hit in the middle of `Pool::reintegrate_wipe`. The disk is wiped, and
    // only as the new PD it is of any use.
    let next = versions
        .iter()
        .find(|v| v.gen > current.gen && current.view.is_before_replacement(&v.view));
    Some(next.unwrap_or(current).view.clone())
}

/// What [`write_view`] did.
#[derive(Default)]
pub(super) struct Written {
    /// PDs that have the view, with the bitmap it replaced.
    landed: Vec<(Arc<PhysicalDisk>, Bitmap)>,
    /// PDs not marked failed that could not write it.
    missed: Vec<PdId>,
    /// Set if the view did not get where it must be.
    pub error: Option<ChunkletError>,
}

/// How many PDs `view` must reach to take the place of the lists of `pds_before`
/// PDs, when `new_pds` have it from the start.
fn copies_needed(pds_before: usize, view: &PoolView, new_pds: usize) -> usize {
    let pds = view.pd_list.len();
    // One more PD, unlike a replaced one, takes no old copy out of the way.
    let added = pds.saturating_sub(pds_before);
    let of_old = (write_quorum(pds_before) + added).saturating_sub(new_pds);
    let of_new = write_quorum(pds).saturating_sub(new_pds);
    of_old.max(of_new)
}

/// Write `view` at `gen` to the PDs it lists, `need` of which must take it.
///
/// A PD that cannot take it is passed over: it is failing, and stopping there
/// would leave the others with two versions. The exceptions are `must_land` and
/// a PD with `claims`, whose chunklets it would otherwise go on offering as free. A failed PD that already missed a change is not tried again,
/// each attempt can take a dead disk's whole timeout.
pub(super) fn write_view(
    pds: &BTreeMap<PdId, Arc<PhysicalDisk>>,
    view: &PoolView,
    gen: u64,
    claims: &BitmapEdits,
    must_land: Option<PdId>,
    need: usize,
) -> Written {
    let mut out = Written::default();
    for (pd_id, pd) in pds {
        let Some(entry) = view.entry(*pd_id) else {
            continue;
        };
        let claims = claims.get(pd_id).map(Vec::as_slice).unwrap_or(&[]);
        let failed = view.is_failed(*pd_id);
        let required = must_land == Some(*pd_id)
            || !claims.is_empty();
        if failed && pd.is_behind() && !required {
            continue;
        }
        let res = pd.commit_lists(gen, |body, bitmap| {
            view.stamp(entry, body);
            for (idx, state) in claims {
                bitmap.set(*idx, *state)?;
            }
            Ok(())
        });
        match res {
            Ok(old_bitmap) => out.landed.push((pd.clone(), old_bitmap)),
            // The change is bad, not the disk.
            Err(e) if !e.is_device_fault() => {
                out.error = Some(e);
                return out;
            }
            Err(e) => {
                tracing::warn!(
                    "PD {} did not take a change of the pool's lists: {}",
                    pd_id,
                    e
                );
                if !failed {
                    out.missed.push(*pd_id);
                }
                if required {
                    out.error = Some(e);
                    return out;
                }
            }
        }
    }
    if out.landed.len() < need {
        out.error = Some(ChunkletError::Invariant(format!(
            "a change of the pool's lists reached {} PDs, {} must have it",
            out.landed.len(),
            need
        )));
    }
    out
}

impl Pool {
    /// The published lists, encoded.
    pub(super) fn current_view(&self) -> ChunkletResult<PoolView> {
        let s = self.state.read();
        Ok(PoolView {
            pd_list: s.pd_list.clone(),
            ld_list: s.ld_list.encode()?,
            cpg_list: s.cpg_list.encode()?,
        })
    }

    /// Make `view` the pool's lists on disk, together with `edits`. All or
    /// nothing; see [`write_view`] for the PDs that may miss it.
    ///
    /// Chunklets are freed in a commit of their own, after the lists are on disk.
    /// Before that the lists that name them as members can count again, after a crash
    /// or because the change is taken back. The latter does not reach a PD that fails
    /// then, which would offer the member as free. And [`Pool::open`] would take one
    /// that is not `Bad` any more for a good one.
    pub(super) fn commit_view(
        &self,
        view: &PoolView,
        edits: &BitmapEdits,
        must_land: Option<PdId>,
    ) -> ChunkletResult<()> {
        self.commit_view_at(self.next_view_gen(), view, edits, must_land, 0)
    }

    /// Make the blank disk `raw` the PD that `view` lists as `pd_id`, and `view`
    /// the pool's lists. It gets them first: a PD must not be listed before its
    /// disk is one.
    pub(super) fn commit_new_pd(
        &self,
        raw: RawDevice,
        pd_id: PdId,
        view: &PoolView,
        spare_pct: u8,
    ) -> ChunkletResult<Arc<PhysicalDisk>> {
        let entry = view.entry(pd_id).ok_or_else(|| {
            ChunkletError::Invariant(format!("new PD {pd_id} is not in the PD list"))
        })?;
        let gen = self.next_view_gen();
        let pd = PhysicalDisk::init_at(
            gen,
            raw,
            self.pool_id,
            pd_id,
            entry.pd_seq,
            view.pd_list.len() as u32,
            view.pd_list.clone(),
            spare_pct,
            view.ld_list.clone(),
            view.cpg_list.clone(),
        )?;
        self.commit_view_at(gen, view, &BitmapEdits::new(), None, 1)?;
        Ok(pd)
    }

    /// The generation of the next change, or of an attempt at it. No other one
    /// gets the same: a change that failed can be on a disk nobody has open now.
    fn next_view_gen(&self) -> u64 {
        let s = self.state.read();
        let highest = s.pds.values().map(|pd| pd.highest_gen()).max().unwrap_or(0);
        // `manifest_lock` orders the callers.
        let gen = (highest + 1).max(self.min_view_gen.load(Ordering::Relaxed));
        self.min_view_gen.store(gen + 1, Ordering::Relaxed);
        gen
    }

    fn commit_view_at(
        &self,
        gen: u64,
        view: &PoolView,
        edits: &BitmapEdits,
        must_land: Option<PdId>,
        new_pds: usize,
    ) -> ChunkletResult<()> {
        let (pds, pds_before) = {
            let s = self.state.read();
            (s.pds.clone(), s.pd_list.len())
        };
        let need = copies_needed(pds_before, view, new_pds);
        let mut claims = edits.clone();
        let mut freed = BitmapEdits::new();
        for (pd_id, edits) in &mut claims {
            let is_free = |(_, state): &mut (u32, ChunkletState)| *state == ChunkletState::Free;
            freed.insert(*pd_id, edits.extract_if(.., is_free).collect());
        }
        let written = write_view(&pds, view, gen, &claims, must_land, need);
        self.suspect_failed_commits(&written);
        if let Some(err) = written.error {
            if pds.values().any(|pd| pd.highest_gen() >= gen) {
                self.take_back(&pds, written.landed);
            }
            return Err(err);
        }
        for (pd_id, edits) in freed.iter().filter(|(_, edits)| !edits.is_empty()) {
            let Some(pd) = pds.get(pd_id) else { continue };
            let free = pd.commit_manifest(|_, bitmap| {
                edits.iter().try_for_each(|(idx, state)| bitmap.set(*idx, *state))
            });
            if let Err(e) = free {
                tracing::warn!("PD {} keeps unused chunklets until the next open: {}", pd_id, e);
            }
        }
        Ok(())
    }

    /// [`PhysicalDisk::commit_manifest`] for a PD in use, which gets the lists first
    /// if it missed a change of them. The caller holds `manifest_lock`.
    pub(super) fn commit_on_pd(
        &self,
        pd: &PhysicalDisk,
        change: impl FnOnce(&mut SuperblockBody, &mut Bitmap) -> ChunkletResult<()>,
    ) -> ChunkletResult<u64> {
        if pd.is_behind() {
            // Whether it takes them now shows in the commit.
            let _ = self.commit_view(&self.current_view()?, &BitmapEdits::new(), None);
        }
        pd.commit_manifest(change)
    }

    /// Write the published lists again after a change of them failed half way.
    /// The next open would otherwise find the change and go on with it, while
    /// this process keeps working without it. It can also be on a PD that failed
    /// to write it, so all the others need the old lists at a higher generation.
    fn take_back(
        &self,
        pds: &BTreeMap<PdId, Arc<PhysicalDisk>>,
        landed: Vec<(Arc<PhysicalDisk>, Bitmap)>,
    ) {
        let gen = self.next_view_gen();
        let old = match self.current_view() {
            Ok(view) => view,
            Err(e) => return tracing::error!("cannot take back a failed change: {}", e),
        };
        let mut old_bitmaps: BTreeMap<PdId, Bitmap> = landed
            .into_iter()
            .map(|(pd, bitmap)| (pd.pd_id(), bitmap))
            .collect();
        for (pd_id, pd) in pds {
            let Some(entry) = old.entry(*pd_id) else {
                continue;
            };
            if old.is_failed(*pd_id) && pd.is_behind() {
                continue;
            }
            let old_bitmap = old_bitmaps.remove(pd_id);
            let res = pd.commit_lists(gen, |body, bitmap| {
                old.stamp(entry, body);
                if let Some(old) = old_bitmap {
                    *bitmap = old;
                }
                Ok(())
            });
            if let Err(e) = res {
                tracing::error!("PD {} may keep a change that failed: {}", pd_id, e);
            }
        }
    }

    /// Until they are out of use, no flush of their LDs succeeds.
    pub(crate) fn report_lost_caches(&self, pds: impl Iterator<Item = PdId>) {
        let suspect = |pd_id| SuspectMember { pd_id, chunklet_index: 0 };
        self.faults.report(pds.map(suspect).collect());
    }

    /// A PD that cannot write its manifest must be isolated like one that fails a
    /// data write.
    pub(super) fn suspect_failed_commits(&self, written: &Written) {
        let suspect = |pd_id: &PdId| SuspectMember {
            pd_id: *pd_id,
            chunklet_index: 0,
        };
        self.faults.report(written.missed.iter().map(suspect).collect());
    }

    /// Put on disk that the PDs in `faults.unrecorded` hold out-of-date data. One
    /// that is not marked failed yet stays in there: until its LDs are reopened
    /// without it, a dead PD fails every write.
    ///
    /// A write that skipped a member is acknowledged only after this. Otherwise
    /// the PD could be back at the next open as a healthy one, with the data from
    /// before the write. Takes `manifest_lock`; the caller holds no `io_lock`,
    /// since a rebuild waits for that with `manifest_lock` in hand.
    pub(super) fn record_missed_writes(&self) -> ChunkletResult<()> {
        let pds = self.faults.unrecorded.all();
        if self.is_news_to_the_disks(&pds) {
            let _commit = self.manifest_lock.lock();
            self.record_missed_writes_locked()?;
        }
        Ok(())
    }

    /// Whether one of these PDs would be back as a healthy one after a crash.
    pub(super) fn is_news_to_the_disks(&self, gone: &BTreeSet<PdId>) -> bool {
        self.state.read().pd_list.iter().any(|e| is_news(gone, e))
    }

    fn record_missed_writes_locked(&self) -> ChunkletResult<()> {
        // Not from before the lock: a PD in it can have been cleared since.
        let pds = self.faults.unrecorded.all();
        let mut view = self.current_view()?;
        let mut news = false;
        for entry in view.pd_list.iter_mut().filter(|e| is_news(&pds, e)) {
            entry.flags |= RECORDED;
            news = true;
            tracing::error!("PD {} misses writes; its data is out of date", entry.pd_id);
        }
        if news {
            self.commit_view(&view, &BitmapEdits::new(), None)?;
            self.state.write().set_pd_list(view.pd_list);
        }
        let failed = self.state.read().failed_pds();
        self.faults
            .unrecorded
            .update(|left| left.retain(|id| !(pds.contains(id) && failed.contains(id))));
        Ok(())
    }

    /// Put on disk which members of an LD missed a write, though their PDs stay in
    /// use: they are marked `Bad` there, as a scrub does, and a rebuild replaces
    /// them. The PD itself has to take that. With one that cannot, no write to the
    /// LD can be acknowledged; the old data would be back after a restart.
    pub(super) fn record_missed_members(
        &self,
        ld_id: LdId,
        runtime: &LdRuntime,
    ) -> ChunkletResult<()> {
        let unrecorded = &runtime.faults.unrecorded_members;
        if unrecorded.is_empty() {
            return Ok(());
        }
        let failed_before = runtime.failed_marks.load(Ordering::Acquire);
        let _commit = self.manifest_lock.lock();
        if runtime.failed_marks.load(Ordering::Acquire) != failed_before {
            // Each attempt on a disk that hangs takes its whole timeout. The one that
            // this write waited for answers for all of them.
            return Err(ChunkletError::Invariant(format!(
                "LD {ld_id}: a PD cannot note that it missed a write"
            )));
        }
        self.record_missed_writes_locked()?;
        for member in unrecorded.all() {
            let (pd_id, chunklet_index) = member;
            let pd = {
                let s = self.state.read();
                let is_it = |m: &LdMember| (m.pd, m.chunklet_index) == member;
                let desc = s.ld_list.lds.iter().find(|desc| desc.id == ld_id);
                let in_use = desc.is_some_and(|desc| desc.members.iter().any(is_it));
                let left_out = |e: &PoolPdEntry| e.pd_id == pd_id && e.flags & RECORDED == RECORDED;
                let recorded = s.pd_list.iter().any(left_out);
                s.pds.get(&pd_id).filter(|_| in_use && !recorded).cloned()
            };
            if let Some(pd) = pd {
                let mark = self.commit_on_pd(&pd, |_, bitmap| {
                    bitmap.set(chunklet_index, ChunkletState::Bad)
                });
                if let Err(e) = mark {
                    runtime.failed_marks.fetch_add(1, Ordering::Release);
                    self.faults.report(vec![SuspectMember {
                        pd_id,
                        chunklet_index,
                    }]);
                    return Err(e);
                }
                tracing::error!(
                    "PD {pd_id} missed a write and has the last good copy of other data: \
                     only its chunklet {chunklet_index} is out of use"
                );
                // The handles reopen without it.
                runtime.bump();
            }
            unrecorded.update(|members| members.remove(&member));
        }
        Ok(())
    }

    /// Whether every set that has all its data now still has it without `pd_id`,
    /// when the PDs in `gone` are already lost. LDs without redundancy don't
    /// count, they give up their data with any of their PDs.
    pub(crate) fn can_lose(&self, pd_id: PdId, gone: &BTreeSet<PdId>) -> bool {
        let s = self.state.read();
        let in_use = |(id, health): &(&PdId, &PdHealth)| {
            **health == PdHealth::Healthy && s.pds.contains_key(*id) && !gone.contains(*id)
        };
        let pds: BTreeSet<PdId> = s.pd_health.iter().filter(in_use).map(|(id, _)| *id).collect();
        let is_lost = |m: &&LdMember| {
            !pds.contains(&m.pd) || !s.pds[&m.pd].has_good_data(m.chunklet_index)
        };
        s.ld_list.lds.iter().chain(&s.next_ld).all(|desc| {
            let set_size = desc.set_size as usize;
            let tolerance = desc.raid_level.tolerance(set_size);
            let needs_it = |set: &[LdMember]| {
                let others = set.iter().filter(|m| m.pd != pd_id);
                set.iter().any(|m| m.pd == pd_id)
                    && others.filter(is_lost).count() == tolerance
            };
            tolerance == 0 || !desc.members.chunks(set_size).any(needs_it)
        })
    }

    /// The first of `pds` that missed writes, is marked failed, or is not in the pool any
    /// more. Its strips must not be the source of a rebuild or a move. The answer holds for
    /// the stripes the caller has locked.
    pub(super) fn out_of_date_pd(&self, pds: &BTreeSet<PdId>) -> Option<PdId> {
        let s = self.state.read();
        let flags: BTreeMap<PdId, u32> = s.pd_list.iter().map(|e| (e.pd_id, e.flags)).collect();
        let up_to_date = |pd_id: &PdId| {
            flags.get(pd_id).is_some_and(|flags| flags & pool_pd_flags::FAILED == 0)
                && !s.pds.get(pd_id).is_some_and(|pd| pd.is_out_of_date())
        };
        pds.iter().copied().find(|pd_id| !up_to_date(pd_id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pool::{open_paths, PoolConfig};
    use std::os::fd::AsRawFd;
    use std::path::PathBuf;
    use tempfile::TempDir;

    fn make_pool(dir: &TempDir, n: usize) -> (Arc<Pool>, Vec<PathBuf>) {
        let paths: Vec<PathBuf> = (0..n).map(|i| dir.path().join(format!("pd{i}"))).collect();
        let raws = paths
            .iter()
            .map(|p| RawDevice::open_or_create(p, 4 << 30).unwrap())
            .collect();
        (Pool::create(raws, PoolConfig::default()).unwrap(), paths)
    }

    fn reopen(paths: &[PathBuf]) -> Arc<Pool> {
        Pool::open(open_paths(paths).unwrap()).unwrap()
    }

    fn attached(pool: &Pool) -> Vec<Arc<PhysicalDisk>> {
        pool.state.read().pds.values().cloned().collect()
    }

    /// From now on every write to the disk fails.
    fn make_read_only(pd: &PhysicalDisk) {
        let read_only = std::fs::File::open(pd.path()).unwrap();
        // SAFETY: both descriptors are open, and `pd` owns the replaced one.
        assert!(unsafe { libc::dup2(read_only.as_raw_fd(), pd.raw_fd()) } >= 0);
    }

    fn used(pool: &Pool) -> u32 {
        let count = |pd: &Arc<PhysicalDisk>| pd.snapshot().1.count(ChunkletState::Used);
        attached(pool).iter().map(count).sum()
    }

    fn assert_agreed(pool: &Pool) {
        let view = pool.current_view().unwrap();
        for pd in attached(pool) {
            assert!(view.is_on(&pd), "PD {} has other lists", pd.pd_id());
        }
    }

    fn suspects(pool: &Pool) -> Vec<PdId> {
        pool.suspect_events().try_iter().map(|s| s.pd_id).collect()
    }

    /// Two copies on the first two PDs of the map, which a commit reaches first.
    fn mirror_on_first_two(pool: &Pool) -> (PoolView, BitmapEdits, LdId) {
        let pds = attached(pool);
        let member = |pd: &Arc<PhysicalDisk>| crate::types::LdMember {
            pd: pd.pd_id(),
            chunklet_index: 0,
            role: crate::types::LdRole::Data,
            generation: 0,
        };
        let desc = crate::ld::descriptor::LdDescriptor {
            id: LdId::new_v4(),
            raid_level: crate::RaidLevel::Mirror,
            set_size: 2,
            row_size: 1,
            num_rows: 1,
            strip_size_log2: 0,
            ha_domain: crate::types::HaDomain::Pd,
            members: pds[..2].iter().map(member).collect(),
        };
        let mut view = pool.current_view().unwrap();
        let mut list = pool.state.read().ld_list.clone();
        list.upsert(desc.clone());
        view.ld_list = list.encode().unwrap();
        let used = vec![(0, ChunkletState::Used)];
        let edits = desc.members.iter().map(|m| (m.pd, used.clone()));
        (view, edits.collect(), desc.id)
    }

    #[test]
    fn a_change_passes_over_a_dying_pd_and_reports_it() {
        let dir = TempDir::new().unwrap();
        // Half of the PDs can miss a change: the others are in any quorum.
        let (pool, paths) = make_pool(&dir, 4);
        let pds = attached(&pool);
        let (view, edits, ld) = mirror_on_first_two(&pool);
        pds[2..].iter().for_each(|pd| make_read_only(pd));
        let _commit = pool.manifest_lock.lock();
        pool.commit_view(&view, &edits, None).unwrap();
        let dying: Vec<PdId> = pds[2..].iter().map(|pd| pd.pd_id()).collect();
        assert_eq!(suspects(&pool), dying);
        // On top of the lists it missed, its own would count as the newest.
        pds[2].commit_manifest(|_, _| Ok(())).unwrap_err();
        drop(_commit);
        drop((pds, pool));

        let pool = reopen(&paths);
        assert!(pool.find_ld(ld).is_some());
        assert_agreed(&pool);
        assert_eq!(used(&pool), 2);
    }

    #[test]
    fn a_change_that_misses_too_many_pds_is_taken_back() {
        let dir = TempDir::new().unwrap();
        let (pool, paths) = make_pool(&dir, 5);
        let pds = attached(&pool);
        let (view, edits, _) = mirror_on_first_two(&pool);
        pds[2..].iter().for_each(|pd| make_read_only(pd));
        let _commit = pool.manifest_lock.lock();
        pool.commit_view(&view, &edits, None).unwrap_err();
        drop(_commit);
        let view = pool.current_view().unwrap();
        assert!(pds[..2].iter().all(|pd| view.is_on(pd)));
        assert_eq!(used(&pool), 0);
        drop((pds, pool));

        let pool = reopen(&paths);
        assert_eq!(pool.list_lds(), vec![]);
        assert_agreed(&pool);
        assert_eq!(used(&pool), 0);
    }

    /// The new lists can be on the disk that failed to take them.
    #[test]
    fn a_failed_change_ends_below_the_lists_it_did_not_replace() {
        let dir = TempDir::new().unwrap();
        let (pool, _paths) = make_pool(&dir, 4);
        let pds = attached(&pool);
        let (view, edits, _) = mirror_on_first_two(&pool);
        make_read_only(&pds[0]);
        let _commit = pool.manifest_lock.lock();
        pool.commit_view(&view, &edits, None).unwrap_err();
        // It stopped there, before it came to the others.
        let tried = 2;
        assert!(pds[0].highest_gen() >= tried);
        let view = pool.current_view().unwrap();
        for pd in &pds[1..] {
            assert!(pd.manifest_gen() > tried && view.is_on(pd));
        }
    }

    /// It can be on any disk, also on one that never became part of the pool.
    #[test]
    fn the_generation_of_a_failed_change_is_not_used_again() {
        let dir = TempDir::new().unwrap();
        let (pool, _paths) = make_pool(&dir, 4);
        for pd in &attached(&pool)[1..] {
            make_read_only(pd);
        }
        let new = dir.path().join("new");
        let raw = RawDevice::open_or_create(&new, 4 << 30).unwrap();
        pool.admit(raw, PoolConfig::default()).unwrap_err();
        let new = PhysicalDisk::open(RawDevice::open(&new).unwrap()).unwrap();
        let _commit = pool.manifest_lock.lock();
        assert!(pool.next_view_gen() > new.manifest_gen());
        let gen = pool.next_view_gen();
        assert!(pool.next_view_gen() > gen);
    }

    /// Any PDs that can open the pool must tell the new lists from the old ones.
    #[test]
    fn enough_copies_for_every_kind_of_change() {
        // Of the PDs with the old lists `before`, `gone` is wiped for a new one.
        let check = |before: usize, after: usize, new: usize, gone: usize| {
            let view = PoolView {
                pd_list: vec![
                    PoolPdEntry {
                        pd_id: PdId::new_v4(),
                        pd_seq: 0,
                        flags: 0,
                    };
                    after
                ],
                ld_list: vec![],
                cpg_list: vec![],
            };
            let need = copies_needed(before, &view, new);
            let what = format!("{before} -> {after} PDs, {new} new: {need}");
            assert!(before - gone - need < read_quorum(before), "{what}");
            let without = after - need - new;
            assert!(without < read_quorum(after), "{what}");
        };
        for n in 1..12 {
            check(n, n, 0, 0);
            check(n, n + 1, 1, 0);
            if n > 1 {
                check(n, n, 1, 1);
                check(n, n - 1, 0, 0);
            }
        }
    }

    #[test]
    fn only_a_replaced_failed_pd_is_a_replacement() {
        let entry = |pd_seq, flags| PoolPdEntry {
            pd_id: PdId::new_v4(),
            pd_seq,
            flags,
        };
        let old = PoolView {
            pd_list: vec![entry(0, 0), entry(1, RECORDED), entry(2, RECORDED)],
            ld_list: vec![1],
            cpg_list: vec![],
        };
        let with = |place: usize, new: PoolPdEntry| {
            let mut next = old.clone();
            next.pd_list[place] = new;
            next
        };
        let next = with(1, entry(1, 0));
        assert!(old.is_before_replacement(&next));
        assert!(!old.is_before_replacement(&old));
        assert!(!next.is_before_replacement(&old));
        assert!(!old.is_before_replacement(&with(0, entry(0, 0))), "healthy");
        assert!(!old.is_before_replacement(&with(1, entry(5, 0))), "seq");
        let mut both = next.clone();
        both.pd_list[2] = entry(2, 0);
        assert!(!old.is_before_replacement(&both), "two at once");
        let mut other = next;
        other.ld_list = vec![2];
        assert!(!old.is_before_replacement(&other), "with an LD change");
    }

    /// Otherwise the PD goes on offering chunklets that belong to an LD.
    #[test]
    fn a_change_must_reach_the_pds_it_takes_chunklets_from() {
        let dir = TempDir::new().unwrap();
        let (pool, _paths) = make_pool(&dir, 5);
        let pds = attached(&pool);
        let (view, edits, _) = mirror_on_first_two(&pool);
        make_read_only(&pds[1]);
        let _commit = pool.manifest_lock.lock();
        pool.commit_view(&view, &edits, None).unwrap_err();
        assert_eq!(suspects(&pool), vec![pds[1].pd_id()]);
        assert_eq!(used(&pool), 0);
        assert!(pool.current_view().unwrap().is_on(&pds[0]));
    }

    /// Blaming the disks for it would fail every one of them.
    #[test]
    fn a_change_that_no_pd_can_hold_is_refused() {
        let dir = TempDir::new().unwrap();
        let (pool, _paths) = make_pool(&dir, 3);
        let mut view = pool.current_view().unwrap();
        view.cpg_list = vec![1; 40 << 20];
        let _commit = pool.manifest_lock.lock();
        let none = BitmapEdits::new();
        pool.commit_view(&view, &none, None).unwrap_err();
        assert_eq!(suspects(&pool), vec![]);
        for pd in attached(&pool) {
            pd.commit_manifest(|_, _| Ok(())).unwrap();
        }
        let view = pool.current_view().unwrap();
        pool.commit_view(&view, &none, None).unwrap();
    }

    /// A crash inside a change: only some PDs have it, and nobody was told that it
    /// is made.
    #[test]
    fn half_a_change_is_made_or_dropped_as_a_whole() {
        for reached in 1..5 {
            let dir = TempDir::new().unwrap();
            let (pool, paths) = make_pool(&dir, 5);
            let (view, edits, ld) = mirror_on_first_two(&pool);
            let mut pds = pool.state.read().pds.clone();
            let last = attached(&pool)[reached - 1].pd_id();
            pds.retain(|id, _| *id <= last);
            write_view(&pds, &view, 2, &edits, None, 5);
            drop((pds, pool));

            for _ in 0..2 {
                let pool = reopen(&paths);
                let made = pool.find_ld(ld).is_some();
                assert_eq!(made, reached >= 3, "on {reached} PDs");
                assert_eq!(used(&pool), if made { 2 } else { 0 });
                assert_agreed(&pool);
            }
        }
    }
}
