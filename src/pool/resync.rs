//! Making the parity of RAID5/6 stripes fit their data again.
//!
//! After a crash that is for the stripes that were being written (`ld::intent`): what their
//! data strips hold is right, old or new, because nobody was told that the write is done. The
//! same goes for a write that failed on too many members (`FaultReporter::note_parity`).
//!
//! What can be done depends on the members that the set has.
//! - All data: the parity is computed from it.
//! - RAID6 with one data member lost, and both parities agree on what was on it: the stripe is
//!   good as it is.
//! - Anything else: nobody can tell whether the data of the lost members is computed right. The
//!   stripe stays in `torn`, and on record. If the disk comes back before anything is written
//!   without it, nothing is lost. If not, the rebuild computes from what there is, and then the
//!   parity is made to fit that, for the sake of the other data.
//!
//! In the first two cases too a lost member can come back with what it had, which may not fit.
//! So the stripe is looked at again once the set has all its members (`FaultReporter::recheck`).
//!
//! # Concurrency
//! Like a scrub: one batch at a time, under `io_lock.read()` and its stripe locks. A set that
//! new members are being filled for is left for later: its new parity would not get there.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use crate::error::ChunkletResult;
use crate::io::{with_io_class, AlignedBuf, IoClass};
use crate::ld::degrade::FaultReporter;
use crate::ld::descriptor::LdDescriptor;
use crate::ld::intent::{runs_of, Run};
use crate::ld::{compute_strip_bytes, gf256, parity};
use crate::pd::PhysicalDisk;
use crate::pool::view::RECORDED;
use crate::pool::{LdRuntime, PdHealth, Pool};
use crate::types::{LdId, PdId, RaidLevel, CHUNKLET_HEADER_BYTES, CHUNKLET_SIZE};

const BATCH_BYTES: u64 = 256 << 10;
const MAX_WORKERS: usize = 16;

/// Counts of stripes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResyncReport {
    pub checked: u64,
    /// Their parity did not fit the data. It does now.
    pub repaired: u64,
    /// Good, but to be looked at again once the lost members are back.
    pub recheck: u64,
    /// Data of a lost member may be computed wrong.
    pub unreliable: u64,
}

impl ResyncReport {
    fn add(&mut self, other: Self) {
        self.checked += other.checked;
        self.repaired += other.repaired;
        self.recheck += other.recheck;
        self.unreliable += other.unreliable;
    }
}

impl Pool {
    /// Look at the stripes that were being written when the pool was last in use.
    pub(super) fn recover_writes(&self) {
        let pds = self.pds_in_use();
        let mut by_ld: BTreeMap<LdId, Vec<Run>> = BTreeMap::new();
        let records = self.faults.intents.load(self.pool_id, &pds);
        for record in records {
            by_ld.entry(record.ld).or_default().extend(record.runs);
        }
        let mut total = ResyncReport::default();
        for (ld_id, runs) in by_ld {
            let runtime = self.state.read().ld_runtime.get(&ld_id).cloned();
            let desc = self.find_ld(ld_id).filter(has_parity);
            let (Some(runtime), Some(desc)) = (runtime, desc) else {
                self.faults.intents.forget(ld_id);
                continue;
            };
            let sets = desc.members.len() / desc.set_size as usize;
            let stripes = stripes_per_chunklet(&desc);
            let exists = |key: &u64| (key >> 32) < sets as u64 && (key & 0xFFFF_FFFF) < stripes;
            let found: BTreeSet<u64> = runs.iter().flat_map(Run::stripes).filter(exists).collect();
            runtime.faults.torn.update(|torn| torn.extend(found));
            let report = self.resync_ld(&desc, &runtime, true);
            self.settle_rechecks(ld_id, &runtime.faults);
            self.merge_records(ld_id);
            let ResyncReport { checked, repaired, recheck, unreliable } = report;
            if unreliable > 0 {
                tracing::error!(
                    "LD {ld_id}: of {checked} stripes in writes that a crash cut short, \
                     {unreliable} may give wrong data of the members that are missing now; \
                     {repaired} repaired, {recheck} good"
                );
            } else {
                tracing::info!(
                    "LD {ld_id}: {checked} stripes were being written when the pool was last in \
                     use; {repaired} had wrong parity, which is repaired"
                );
            }
            total.add(report);
        }
        self.faults.intents.loaded();
        *self.recovered_writes.lock() = total;
    }

    /// Put all that is left to look at of the LD in as few records as it takes, instead of
    /// those that are kept for it now.
    pub(crate) fn merge_records(&self, ld_id: LdId) {
        let Some(runtime) = self.state.read().ld_runtime.get(&ld_id).cloned() else {
            return;
        };
        let faults = &runtime.faults;
        // First these: a write adds its stripes before its record is kept.
        let old = faults.intents.kept_for(ld_id);
        let mut left = faults.torn.all();
        left.extend(faults.recheck.all());
        let left: Vec<u64> = left.into_iter().collect();
        let (Some(first), Some(desc)) = (left.first(), self.find_ld(ld_id)) else {
            return;
        };
        if !faults.intents.has_room(&left) {
            return;
        }
        let pds = self.pds_of_set(&desc, (first >> 32) as usize);
        match self.faults.intents.begin_merged(&desc, pds, &left) {
            Ok(new) => {
                new.finish(false);
                faults.intents.forget_these(&old);
            }
            Err(e) => tracing::warn!("LD {ld_id}: its write intents stay as they are: {e}"),
        }
    }

    /// Once it is on disk which members of an LD missed writes, none of them comes back as a
    /// good one. Then no stripe has to be looked at again for that.
    pub(super) fn settle_rechecks(&self, ld_id: LdId, faults: &FaultReporter) {
        if faults.recheck.is_empty() {
            return;
        }
        // A write that leaves out another one adds that first, and its stripes after that.
        faults.unrecorded.update(|gone| {
            if faults.unrecorded_members.is_empty() && !self.is_news_to_the_disks(gone) {
                faults.torn.update(|torn| {
                    faults.recheck.update(|recheck| recheck.clear());
                    faults.forget_records(ld_id, torn);
                });
            }
        });
    }

    pub(crate) fn pds_in_use(&self) -> Vec<Arc<PhysicalDisk>> {
        let s = self.state.read();
        let in_use = |(pd_id, pd): &(&PdId, &Arc<PhysicalDisk>)| {
            s.pd_health.get(*pd_id) == Some(&PdHealth::Healthy) && !pd.is_out_of_date()
        };
        s.pds.iter().filter(in_use).map(|(_, pd)| pd.clone()).collect()
    }

    /// All but those of which it is on disk that they missed writes: after a crash these are good
    /// ones, or can be made good.
    pub(crate) fn pds_that_can_be_back(&self) -> Vec<Arc<PhysicalDisk>> {
        let s = self.state.read();
        let is_out = |pd_id: &PdId| {
            s.pd_list.iter().any(|e| e.pd_id == *pd_id && e.flags & RECORDED == RECORDED)
        };
        s.pds.iter().filter(|(pd_id, _)| !is_out(pd_id)).map(|(_, pd)| pd.clone()).collect()
    }

    /// Those of the members of a set that have good data.
    pub(super) fn pds_of_set(&self, desc: &LdDescriptor, set_idx: usize) -> Vec<Arc<PhysicalDisk>> {
        let n = desc.set_size as usize;
        let set = desc.members.iter().skip(set_idx * n).take(n);
        set.filter(|m| !self.is_lost(m)).filter_map(|m| self.pd(m.pd)).collect()
    }

    /// Whether writes to RAID5/6 LDs first put down which stripes they are for, so that the open
    /// after a crash can make their parity good. On unless told otherwise.
    pub fn set_write_intents(&self, on: bool) {
        self.faults.intents.set_on(on);
    }

    /// The caller has no write under way and will not begin one before it lets go of the pool.
    /// The next open makes the parity fit of all stripes that were being written, as far as it
    /// is known. That is right after a crash. But where a disk gives back other data than was
    /// written, the parity is what that can be repaired from. So after this it leaves all stripes
    /// alone that were written.
    pub fn note_writes_done(&self) -> ChunkletResult<()> {
        self.faults.intents.note_idle()
    }

    pub fn write_intents_enabled(&self) -> bool {
        self.faults.intents.is_on()
    }

    /// What the open found, of writes that a crash cut short.
    pub fn recovered_writes(&self) -> ResyncReport {
        *self.recovered_writes.lock()
    }

    /// Stripes whose parity is not known to be right. Until they are written again or
    /// [`Pool::resync`] repairs them, data that is computed from it can be wrong.
    pub fn unreliable_stripes(&self) -> usize {
        self.runtimes().iter().map(|(_, runtime)| runtime.faults.torn.all().len()).sum()
    }

    /// Repair the stripes with parity that may be wrong, of the sets that have all their
    /// members. Costs nothing when there are none.
    pub fn resync(&self) -> ResyncReport {
        let mut total = ResyncReport::default();
        for (ld_id, runtime) in self.runtimes() {
            self.settle_rechecks(ld_id, &runtime.faults);
            if let Some(desc) = self.find_ld(ld_id) {
                total.add(self.resync_ld(&desc, &runtime, false));
            }
        }
        total
    }

    fn runtimes(&self) -> Vec<(LdId, Arc<LdRuntime>)> {
        let s = self.state.read();
        s.ld_runtime.iter().map(|(ld_id, runtime)| (*ld_id, runtime.clone())).collect()
    }

    /// `all`: also those of sets that lost members.
    pub(super) fn resync_ld(
        &self,
        desc: &LdDescriptor,
        runtime: &LdRuntime,
        all: bool,
    ) -> ResyncReport {
        let faults = &runtime.faults;
        if !has_parity(desc) || (faults.torn.is_empty() && faults.recheck.is_empty()) {
            return ResyncReport::default();
        }
        let mut todo = faults.torn.all();
        todo.extend(faults.recheck.all());
        let todo: Vec<u64> = todo.into_iter().collect();
        let at_once = (BATCH_BYTES >> strip_log2(desc)).max(1) as u32;
        let parts: Vec<Run> = runs_of(&todo).iter().flat_map(|run| cut(*run, at_once)).collect();
        let (next, failed) = (AtomicUsize::new(0), AtomicBool::new(false));
        let work = || {
            let mut sum = ResyncReport::default();
            let mut buf = None;
            while let Some(part) = parts.get(next.fetch_add(1, Ordering::Relaxed)) {
                match self.resync_part(desc.id, runtime, *part, all, &mut buf) {
                    Ok(report) => sum.add(report),
                    // These stripes stay as they are and on record. One such line is enough.
                    Err(e) if !failed.swap(true, Ordering::Relaxed) => {
                        tracing::warn!("LD {}: resync of {part:?} failed: {}", desc.id, e);
                    }
                    Err(_) => {}
                }
            }
            sum
        };
        let mut total = ResyncReport::default();
        std::thread::scope(|s| {
            let others: Vec<_> = (1..MAX_WORKERS.min(parts.len())).map(|_| s.spawn(work)).collect();
            total.add(work());
            others.into_iter().for_each(|w| total.add(w.join().expect("no panic in a resync")));
        });
        faults.torn.update(|torn| faults.forget_records(desc.id, torn));
        total
    }

    fn resync_part(
        &self,
        ld_id: LdId,
        runtime: &LdRuntime,
        part: Run,
        all: bool,
        buf: &mut Option<AlignedBuf>,
    ) -> ChunkletResult<ResyncReport> {
        let nothing = Ok(ResyncReport::default());
        let _io = runtime.io_lock.read();
        let Some(desc) = self.find_ld(ld_id) else {
            return nothing;
        };
        let set_idx = part.set_idx as usize;
        if runtime.rebuild.read().as_ref().is_some_and(|p| p.filling(set_idx).is_some()) {
            return nothing;
        }
        let keys: Vec<u64> = part.stripes().collect();
        let _stripes = runtime.stripe_locks.write_keys(&keys);
        let n = desc.set_size as usize;
        let set: Vec<_> = desc.members[set_idx * n..][..n]
            .iter()
            .map(|m| (m.chunklet_index, self.pd(m.pd).filter(|_| !self.is_lost(m))))
            .collect();
        if !all && set.iter().any(|(_, pd)| pd.is_none()) {
            return nothing;
        }
        let strip = compute_strip_bytes(desc.strip_size_log2)? as usize;
        let (off, len) = (part.first as u64 * strip as u64, part.count as usize * strip);
        if buf.as_ref().is_none_or(|buf| buf.len() < n * len) {
            *buf = Some(AlignedBuf::new(n * len)?);
        }
        let bytes = &mut buf.as_mut().expect("made above").as_mut_slice()[..n * len];
        for ((index, pd), strips) in set.iter().zip(bytes.chunks_exact_mut(len)) {
            if let Some(pd) = pd {
                pd.read_chunklet_user(*index, off, strips)?;
            }
        }
        let faults = &runtime.faults;
        let mut report = ResyncReport::default();
        let is_whole = set.iter().all(|(_, pd)| pd.is_some());
        let mut good = Vec::new();
        for (i, key) in keys.iter().enumerate() {
            // A write can have made it good since.
            if !faults.torn.has_any(&[*key]) && !faults.recheck.has_any(&[*key]) {
                continue;
            }
            let strips: Vec<Option<&[u8]>> = set
                .iter()
                .zip(bytes.chunks_exact(len))
                .map(|((_, pd), strips)| pd.is_some().then(|| &strips[i * strip..][..strip]))
                .collect();
            report.checked += 1;
            let Some(new) = parity_to_write(desc.raid_level, &strips)? else {
                report.unreliable += 1;
                continue;
            };
            if !new.is_empty() {
                // If it ends in the middle, nobody may derive a parity from this one.
                faults.torn.update(|torn| torn.insert(*key));
                report.repaired += 1;
            }
            for (pos, parity) in new {
                let (index, pd) = &set[pos];
                let pd = pd.as_ref().expect("only of those that are there");
                let at = off + (i * strip) as u64;
                let write = || pd.write_chunklet_user(*index, at, parity.as_slice());
                with_io_class(IoClass::Maintenance, write).inspect_err(|_| pd.set_unreliable())?;
            }
            good.push(*key);
        }
        if good.is_empty() {
            return Ok(report);
        }
        // What was read can be in the cache of a disk only, just like what was written. The
        // records may be gone from now on.
        set.iter().flat_map(|(_, pd)| pd).try_for_each(|pd| pd.sync())?;
        // They are always in one of the two, or the records could be forgotten meanwhile.
        faults.recheck.update(|recheck| {
            for key in &good {
                let _ = if is_whole { recheck.remove(key) } else { recheck.insert(*key) };
            }
        });
        report.recheck = if is_whole { 0 } else { good.len() as u64 };
        faults.torn.update(|torn| {
            for key in &good {
                torn.remove(key);
            }
        });
        Ok(report)
    }
}

pub(super) fn has_parity(desc: &LdDescriptor) -> bool {
    matches!(desc.raid_level, RaidLevel::Raid5 | RaidLevel::Raid6)
}

fn strip_log2(desc: &LdDescriptor) -> u32 {
    compute_strip_bytes(desc.strip_size_log2).map_or(12, u64::ilog2)
}

fn stripes_per_chunklet(desc: &LdDescriptor) -> u64 {
    (CHUNKLET_SIZE - CHUNKLET_HEADER_BYTES) >> strip_log2(desc)
}

fn cut(run: Run, at_once: u32) -> impl Iterator<Item = Run> {
    (0..run.count).step_by(at_once as usize).map(move |done| Run {
        first: run.first + done,
        count: at_once.min(run.count - done),
        ..run
    })
}

/// `strips` are those of a stripe, in the order of its members, `None` for one that is lost.
/// The parity strips that do not fit the data, as they should be, with their positions. `None`
/// if nobody can tell whether the lost data is computed right.
pub(super) fn parity_to_write(
    level: RaidLevel,
    strips: &[Option<&[u8]>],
) -> ChunkletResult<Option<Vec<(usize, AlignedBuf)>>> {
    let k = strips.len() - level.tolerance(strips.len());
    let len = strips.iter().flatten().next().map_or(0, |strip| strip.len());
    let (mut p, mut q) = (AlignedBuf::uninit(len)?, AlignedBuf::uninit(len)?);
    let there = strips[..k].iter().enumerate().filter_map(|(pos, strip)| Some((pos, (*strip)?)));
    let data: Vec<(&[u8], u8)> = there.map(|(pos, strip)| (strip, gf256::g_pow(pos))).collect();
    parity::encode_pq(p.as_mut_slice(), q.as_mut_slice(), &data);
    if data.len() == k {
        let new = [p, q].into_iter().enumerate().map(|(i, new)| (k + i, new));
        let differs = |(pos, new): &(usize, AlignedBuf)| {
            strips.get(*pos).copied().flatten().is_some_and(|there| there != new.as_slice())
        };
        return Ok(Some(new.filter(differs).collect()));
    }
    let (true, [Some(there_p), Some(there_q)]) = (data.len() + 1 == k, &strips[k..]) else {
        return Ok(None);
    };
    // What P says the lost strip is, and then what Q has to be.
    gf256::xor_into(p.as_mut_slice(), there_p);
    let lost = strips.iter().position(|strip| strip.is_none()).expect("one is");
    gf256::mul_xor_into(q.as_mut_slice(), p.as_slice(), gf256::g_pow(lost));
    Ok((q.as_slice() == *there_q).then(Vec::new))
}
