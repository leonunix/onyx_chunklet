//! Scrubs: reading everything, to find what a disk does not give back as it was written.
//!
//! That has to be found while the rest of the stripe is still there to repair it from, also in
//! data that nobody reads. Each stripe is read as a whole and compared.
//!
//! - What does not read, while all the rest of the stripe fits, is written again in place. If the
//!   disk does not give that back either, the chunklet is marked `Bad`, and
//!   [`Pool::rebuild_ld`] replaces it.
//! - Where the stripe does not fit nothing is written ([`ScrubMismatch::repaired`] is false), also
//!   if it looks as if one parity or one of three copies was wrong: that can be the only one that
//!   is right, see `ld::solve`. A caller with checksums can tell: it reads what it has in these
//!   stripes ([`LdDescriptor::data_in`]) with [`crate::ld::LogicalDisk::read_checked`], and once
//!   all of that is right it has the parity computed again ([`Pool::make_parity_fit`]).
//!
//! For Plain / Raid0, scrub is a no-op (no redundancy, nothing to compare).
//!
//! # Concurrency
//! Foreground IO, rebuilds and admin ops go on during a scrub. One batch at a time
//! is read under `io_lock.read()` and the stripe locks that writes take, like the
//! backfill of a rebuild. When the LD's members change in between, the scrub goes
//! on with the new ones. `manifest_lock` is taken only after each set, to persist its
//! `Bad` marks: a write that lost a member waits for that lock
//! (`Pool::record_missed_writes`), so it must not be held for a whole scrub.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

use crate::error::{ChunkletError, ChunkletResult};
use crate::ld::degrade::{is_runtime_read_fault, SuspectMember};
use crate::io::{with_io_class, AlignedBuf, IoClass};
use crate::ld::descriptor::LdDescriptor;
use crate::ld::solve::{judge, odd_parity, Verdict};
use crate::ld::{compute_strip_bytes, gf256, parallel_strip_reads, parity, StripRead};
use crate::pd::PhysicalDisk;
use crate::pool::checked::{put_strip, PATIENCE};
use crate::pool::{LdRuntime, PdHealth, Pool};
use crate::types::{
    ChunkletState, LdId, LdMember, PdId, RaidLevel, BLOCK_SIZE, CHUNKLET_HEADER_BYTES,
    CHUNKLET_SIZE,
};

/// What one stripe-lock acquisition covers; small for the reason given at
/// `rebuild::REBUILD_BATCH_BYTES`.
const SCRUB_BATCH_BYTES: u64 = 256 * 1024;
const CHUNKLET_USER_BYTES: u64 = CHUNKLET_SIZE - CHUNKLET_HEADER_BYTES;
const BLOCK: usize = BLOCK_SIZE as usize;

#[derive(Clone, Debug)]
pub struct ScrubReport {
    pub ld_id: LdId,
    pub batches_checked: u64,
    /// Stripes that follow each other with the same kind of error are one entry.
    pub mismatches: Vec<ScrubMismatch>,
    /// Blocks that were written again.
    pub repaired: u64,
    pub marked_bad: usize,
    /// Sets that were looked at, or skipped. Less than asked for if the caller ended it.
    pub sets_done: usize,
    /// Sets that scrub skipped because a redundancy member was missing
    /// (Failed PD or Bad chunklet). Without this counter, the scrub of a
    /// fully-degraded LD reads as "0 batches checked, 0 mismatches" — the
    /// operator can't tell whether the LD is healthy or just unscrubbable.
    pub sets_skipped_degraded: usize,
}

#[derive(Clone, Debug)]
pub struct ScrubMismatch {
    pub set_idx: usize,
    /// In the user region of the chunklets.
    pub batch_offset: u64,
    pub len: u64,
    pub kind: ScrubMismatchKind,
    /// It is right again. If not, the stripes are as they were.
    pub repaired: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScrubMismatchKind {
    /// Mirror copies disagree. `divergent_count` says how many copies don't
    /// match the most-frequent value at this offset.
    MirrorDivergence {
        divergent_count: usize,
        total_copies: usize,
    },
    /// RAID-5 parity didn't equal XOR of data. Either the parity or any data
    /// member may be wrong.
    Raid5ParityMismatch,
    /// RAID-6: P didn't match (Q did). It is wrong, or two of the others are.
    Raid6P,
    /// RAID-6: Q didn't match (P did).
    Raid6Q,
    /// RAID-6: both P and Q mismatched, so some data is wrong, or was.
    Raid6Both,
    /// Some members do not read there.
    IoError(String),
}

/// The LD as the scrub sees it, valid while `epoch` is current.
struct ScrubTarget {
    desc: LdDescriptor,
    pds: BTreeMap<PdId, Arc<PhysicalDisk>>,
    epoch: u64,
}

/// A member of the set under scrub: its place in the descriptor, and its PD unless
/// that is failed or missing or the chunklet is `Bad`.
type SetMember = (usize, LdMember, Option<Arc<PhysicalDisk>>);

impl ScrubTarget {
    fn set(&self, set_idx: usize) -> Vec<SetMember> {
        let n = self.desc.set_size as usize;
        let members = self.desc.members.iter().enumerate().skip(set_idx * n);
        members
            .take(n)
            .map(|(i, m)| {
                let pd = self.pds.get(&m.pd);
                (i, *m, pd.filter(|pd| pd.has_good_data(m.chunklet_index)).cloned())
            })
            .collect()
    }
}

/// What the scrub of one set found.
#[derive(Default)]
struct SetFindings {
    batches_checked: u64,
    mismatches: Vec<ScrubMismatch>,
    repaired: u64,
    skipped_degraded: bool,
    /// The caller does not want to go on.
    stopped: bool,
    /// Culprits, by their place in the descriptor.
    bad: BTreeMap<usize, LdMember>,
}

impl Pool {
    /// Run a scrub pass on the LD, as fast as it goes. Scrub does NOT rebuild — if
    /// it marked something `Bad`, the caller follows up with
    /// `Pool::rebuild_ld(ld_id)` to restore redundancy onto fresh chunklets.
    pub fn scrub_ld(&self, ld_id: LdId) -> ChunkletResult<ScrubReport> {
        self.scrub_sets(ld_id, 0..usize::MAX, &|_| true)
    }

    /// [`Pool::scrub_ld`] for some sets of the LD, those of `sets` that it has. After every
    /// piece `go_on` gets to know how many bytes were read from the disks. It can wait as long
    /// as it likes, nothing is locked, or end the scrub.
    pub fn scrub_sets(
        &self,
        ld_id: LdId,
        sets: Range<usize>,
        go_on: &dyn Fn(u64) -> bool,
    ) -> ChunkletResult<ScrubReport> {
        let runtime = self.runtime_of(ld_id)?;
        let mut target = self.scrub_target(ld_id, &runtime)?;
        let mut report = ScrubReport {
            ld_id,
            batches_checked: 0,
            mismatches: Vec::new(),
            repaired: 0,
            marked_bad: 0,
            sets_done: 0,
            sets_skipped_degraded: 0,
        };
        if matches!(
            target.desc.raid_level,
            RaidLevel::Plain | RaidLevel::Raid0
        ) {
            scrub_without_redundancy(&runtime, &target, &mut report);
            return Ok(report);
        }

        // Of those it is known that not the disks are to blame.
        self.resync_ld(&target.desc, &runtime, false);
        let all = (target.desc.row_size as usize) * (target.desc.num_rows as usize);
        for set_idx in sets.start..sets.end.min(all) {
            let found = self.scrub_set(&runtime, &mut target, set_idx, go_on)?;
            report.batches_checked += found.batches_checked;
            report.mismatches.extend(found.mismatches);
            report.repaired += found.repaired;
            report.sets_skipped_degraded += found.skipped_degraded as usize;
            report.marked_bad += self.commit_bad_marks(ld_id, &runtime, &found.bad)?;
            if found.stopped {
                break;
            }
            report.sets_done += 1;
        }
        Ok(report)
    }

    fn scrub_target(&self, ld_id: LdId, runtime: &LdRuntime) -> ChunkletResult<ScrubTarget> {
        // Members change under `io_lock.write()`, so they match the epoch.
        let _io = runtime.io_lock.read();
        let desc = self
            .find_ld(ld_id)
            .ok_or_else(|| ChunkletError::Invariant(format!("LD {} not found", ld_id)))?;
        let s = self.state.read();
        // A failed PD that is attached can still be read, but holds old data.
        let mut pds = s.pds.clone();
        pds.retain(|pd_id, _| s.pd_health.get(pd_id) != Some(&PdHealth::Failed));
        Ok(ScrubTarget {
            desc,
            pds,
            epoch: runtime.snapshot_epoch(),
        })
    }

    fn scrub_set(
        &self,
        runtime: &LdRuntime,
        target: &mut ScrubTarget,
        set_idx: usize,
        go_on: &dyn Fn(u64) -> bool,
    ) -> ChunkletResult<SetFindings> {
        let level = target.desc.raid_level;
        let strip = compute_strip_bytes(target.desc.strip_size_log2)?;
        // The rest of a chunklet, less than a strip, is not used.
        let end = CHUNKLET_USER_BYTES / strip * strip;
        let mut members = target.set(set_idx);
        let mut found = SetFindings::default();
        let mut off = 0;
        while off < end {
            let len = SCRUB_BATCH_BYTES.min(end - off);
            let io = runtime.io_lock.read();
            if runtime.snapshot_epoch() != target.epoch {
                drop(io);
                *target = self.scrub_target(target.desc.id, runtime)?;
                let now = target.set(set_idx);
                let same = |(a, b): (&SetMember, &SetMember)| {
                    a.1 == b.1 && a.2.is_some() == b.2.is_some()
                };
                if !members.iter().zip(&now).all(same) {
                    found = SetFindings::default();
                    off = 0;
                }
                members = now;
                continue;
            }
            let keys: Vec<u64> = (off / strip..(off + len).div_ceil(strip))
                .map(|stripe| ((set_idx as u64) << 32) | stripe)
                .collect();
            let stripes = runtime.stripe_locks.write_keys(&keys);
            let batch = Batch { runtime, level, set_idx, off, len: len as usize, strip };
            let read = batch.check(&members, &mut found)?;
            drop(stripes);
            drop(io);
            if read == 0 {
                break;
            }
            off += len;
            if !go_on(read) {
                found.stopped = off < end;
                break;
            }
        }
        Ok(found)
    }

    /// Mark those of `bad`, all of one set, that are still members of the LD and that
    /// the set can do without. It can have lost others since the scrub found an error,
    /// and a mark costs it one more: then the member with the error stays in use.
    fn commit_bad_marks(
        &self,
        ld_id: LdId,
        runtime: &LdRuntime,
        bad: &BTreeMap<usize, LdMember>,
    ) -> ChunkletResult<usize> {
        if bad.is_empty() {
            return Ok(0);
        }
        let _commit = self.manifest_lock.lock();
        let _io = runtime.io_lock.write();
        let Some(desc) = self.find_ld(ld_id) else {
            return Ok(0);
        };
        let set_size = desc.set_size as usize;
        let tolerance = desc.raid_level.tolerance(set_size);
        let mut marked = 0;
        for (place, member) in bad {
            if desc.members.get(*place) != Some(member) {
                continue;
            }
            let set = desc.members.chunks(set_size).nth(place / set_size);
            let set = set.expect("the member is in it");
            // Writers decide in here too which members to go on without.
            let left_out = runtime.faults.unrecorded.update(|gone| {
                let is_lost = |m: &&LdMember| gone.contains(&m.pd) || self.is_lost(m);
                let spare = set.iter().filter(is_lost).count() < tolerance;
                let pd = self.pd(member.pd).filter(|_| spare && !is_lost(&member));
                pd.inspect(|pd| pd.set_chunklet_out_of_date(member.chunklet_index, true))
            });
            let Some(pd) = left_out else {
                tracing::warn!(
                    "scrub of LD {ld_id}: {member:?} has wrong data, but its set lost others \
                     and needs it, or already does without it"
                );
                continue;
            };
            let mark = self.commit_on_pd(&pd, |_, bitmap| {
                bitmap.set(member.chunklet_index, ChunkletState::Bad)
            });
            if let Err(e) = mark {
                // It has missed nothing, `io_lock` kept the writes out. So the LD can go
                // on as before, which beats failing its writes for want of a mark.
                pd.set_chunklet_out_of_date(member.chunklet_index, false);
                self.faults.report(vec![SuspectMember {
                    pd_id: member.pd,
                    chunklet_index: member.chunklet_index,
                }]);
                return Err(e);
            }
            runtime.has_wrong_data(place / set_size);
            // The handles reopen without it.
            runtime.bump();
            marked += 1;
        }
        Ok(marked)
    }
}

/// No parity → no scrub. Just walk every member and read one batch to confirm the
/// chunklet is at least IO-readable; any IO error gets logged.
fn scrub_without_redundancy(runtime: &LdRuntime, target: &ScrubTarget, report: &mut ScrubReport) {
    let mut buf = vec![0u8; SCRUB_BATCH_BYTES as usize];
    for (i, m) in target.desc.members.iter().enumerate() {
        let _io = runtime.io_lock.read();
        if let Some(pd) = target.pds.get(&m.pd) {
            if let Err(e) = pd.read_chunklet_user(m.chunklet_index, 0, &mut buf) {
                report.mismatches.push(ScrubMismatch {
                    set_idx: i,
                    batch_offset: 0,
                    len: SCRUB_BATCH_BYTES,
                    kind: ScrubMismatchKind::IoError(e.to_string()),
                    repaired: false,
                });
            }
        }
        report.batches_checked += 1;
    }
}

/// A part of the stripes of a set. The caller holds their locks.
struct Batch<'a> {
    runtime: &'a LdRuntime,
    level: RaidLevel,
    set_idx: usize,
    off: u64,
    len: usize,
    strip: u64,
}

/// A member of the set that can be used: place in the descriptor, member, and PD.
type Usable<'a> = (usize, LdMember, &'a Arc<PhysicalDisk>);

impl Batch<'_> {
    /// Returns how many bytes were read, 0 if nothing can be said about this set: with a
    /// member that is lost there is nothing to compare, and a rebuild takes care of it. That is
    /// counted, so the report distinguishes "scrub clean" from "scrub couldn't run".
    fn check(&self, members: &[SetMember], found: &mut SetFindings) -> ChunkletResult<u64> {
        // It can have missed a write since the scrub looked who is there.
        let usable = |(i, m, pd): &'_ SetMember| {
            let is_good = pd.as_ref().is_some_and(|pd| pd.is_up_to_date(m.chunklet_index));
            is_good.then_some((*i, *m))
        };
        let there: Vec<(usize, LdMember)> = members.iter().filter_map(usable).collect();
        let is_enough = match self.level {
            RaidLevel::Mirror => there.len() >= 2,
            _ => there.len() == members.len(),
        };
        if !is_enough {
            found.skipped_degraded = true;
            return Ok(0);
        }
        let pd_of = |place: usize| members.iter().find(|(i, _, _)| *i == place)?.2.as_ref();
        let members: Vec<Usable> =
            there.into_iter().filter_map(|(i, m)| Some((i, m, pd_of(i)?))).collect();
        let mut strips = AlignedBuf::new(members.len() * self.len)?;
        let read = with_io_class(IoClass::Maintenance, || self.read(&members, &mut strips))?;
        let Some(unread) = read else {
            found.skipped_degraded = true;
            return Ok(0);
        };
        found.batches_checked += 1;
        let strips: Vec<&[u8]> = strips.as_slice().chunks_exact(self.len).collect();
        if unread.is_empty() && self.fits(&strips)? {
            return Ok((members.len() * self.len) as u64);
        }
        // By member, what is to be written again: place in the batch, and content.
        let mut fixes: Vec<Vec<(usize, Vec<u8>)>> = vec![Vec::new(); members.len()];
        let mut mismatches = Vec::new();
        for at in (0..self.len).step_by(BLOCK) {
            let stripe = (self.set_idx as u64) << 32 | (self.off + at as u64) / self.strip;
            // Known to be wrong, and to be repaired from the data.
            if self.runtime.faults.is_any_torn(&[stripe]) {
                continue;
            }
            let block = |(pos, strip): (usize, &&'_ [u8])| {
                (!unread.contains(&(pos, at))).then(|| strip[at..at + BLOCK].to_vec())
            };
            let blocks: Vec<Option<Vec<u8>>> = strips.iter().enumerate().map(block).collect();
            let blocks: Vec<Option<&[u8]>> = blocks.iter().map(|b| b.as_deref()).collect();
            let is_known = match judge(self.level, &blocks) {
                Verdict::Fits => continue,
                Verdict::Lost(changes) => {
                    changes.into_iter().for_each(|(pos, content)| fixes[pos].push((at, content)));
                    true
                }
                Verdict::Unclear => false,
            };
            mismatches.push((at, self.kind(&blocks), is_known));
        }
        let failed = self.repair(&members, fixes, found);
        for (at, kind, mut repaired) in mismatches {
            repaired &= !failed.contains(&at);
            self.note(at, kind, repaired, found);
        }
        Ok((members.len() * self.len) as u64)
    }

    /// Read the batch from all members. What does not read is returned as member and offset;
    /// `None` if a disk takes so long over it that the writes that wait here would notice.
    fn read(
        &self,
        members: &[Usable],
        strips: &mut AlignedBuf,
    ) -> ChunkletResult<Option<Vec<(usize, usize)>>> {
        let bytes = strips.as_mut_slice();
        let read = |((_, m, pd), data): (Usable, _)| StripRead {
            pd: Arc::clone(pd),
            chunklet_index: m.chunklet_index,
            in_chunklet_off: self.off,
            data,
        };
        let mut reads: Vec<StripRead> =
            members.iter().copied().zip(bytes.chunks_exact_mut(self.len)).map(read).collect();
        match parallel_strip_reads(&mut reads) {
            Ok(()) => return Ok(Some(Vec::new())),
            Err(e) if is_runtime_read_fault(&e) => {}
            Err(e) => return Err(e),
        }
        drop(reads);
        let mut unread = Vec::new();
        for (pos, ((_, m, pd), strip)) in
            members.iter().zip(bytes.chunks_exact_mut(self.len)).enumerate()
        {
            let begun = Instant::now();
            if pd.read_chunklet_user(m.chunklet_index, self.off, strip).is_ok() {
                continue;
            }
            for (i, block) in strip.chunks_exact_mut(BLOCK).enumerate() {
                if begun.elapsed() > PATIENCE {
                    tracing::warn!("scrub: {m:?} takes long to read at {:#x}, and fails", self.off);
                    self.report(m);
                    return Ok(None);
                }
                let at = i * BLOCK;
                if pd.read_chunklet_user(m.chunklet_index, self.off + at as u64, block).is_err() {
                    unread.push((pos, at));
                }
            }
        }
        // All of it from one disk: that one is gone, or about to be.
        let blocks = self.len / BLOCK;
        for (pos, (_, m, _)) in members.iter().enumerate() {
            if unread.iter().filter(|(at, _)| *at == pos).count() == blocks {
                self.report(m);
            }
        }
        Ok(Some(unread))
    }

    /// Have it looked at whether the disk still works.
    fn report(&self, m: &LdMember) {
        self.runtime.faults.report(vec![SuspectMember {
            pd_id: m.pd,
            chunklet_index: m.chunklet_index,
        }]);
    }

    fn fits(&self, strips: &[&[u8]]) -> ChunkletResult<bool> {
        if self.level == RaidLevel::Mirror {
            return Ok(strips[1..].iter().all(|copy| *copy == strips[0]));
        }
        let k = strips.len() - self.level.tolerance(strips.len());
        let (mut p, mut q) = (AlignedBuf::uninit(self.len)?, AlignedBuf::uninit(self.len)?);
        let data: Vec<_> =
            strips[..k].iter().enumerate().map(|(pos, s)| (*s, gf256::g_pow(pos))).collect();
        parity::encode_pq(p.as_mut_slice(), q.as_mut_slice(), &data);
        Ok(p.as_slice() == strips[k] && strips.get(k + 1).is_none_or(|s| *s == q.as_slice()))
    }

    fn kind(&self, blocks: &[Option<&[u8]>]) -> ScrubMismatchKind {
        let unread = blocks.iter().filter(|block| block.is_none()).count();
        match self.level {
            _ if unread > 0 => ScrubMismatchKind::IoError(format!("{unread} members do not read")),
            RaidLevel::Mirror => {
                let votes = |block| blocks.iter().filter(|other| **other == block).count();
                let most = blocks.iter().map(|block| votes(*block)).max().unwrap_or(0);
                ScrubMismatchKind::MirrorDivergence {
                    divergent_count: blocks.len() - most,
                    total_copies: blocks.len(),
                }
            }
            RaidLevel::Raid5 => ScrubMismatchKind::Raid5ParityMismatch,
            _ => match odd_parity(blocks) {
                Some(p) if p == blocks.len() - 2 => ScrubMismatchKind::Raid6P,
                Some(_) => ScrubMismatchKind::Raid6Q,
                None => ScrubMismatchKind::Raid6Both,
            },
        }
    }

    /// Write `fixes`, those that follow each other at once. Returns where one was not taken.
    fn repair(
        &self,
        members: &[Usable],
        fixes: Vec<Vec<(usize, Vec<u8>)>>,
        found: &mut SetFindings,
    ) -> Vec<usize> {
        let mut failed = Vec::new();
        for ((place, m, pd), fixes) in members.iter().zip(fixes) {
            let mut runs: Vec<(usize, Vec<u8>)> = Vec::new();
            for (at, content) in fixes {
                match runs.last_mut() {
                    Some((start, run)) if *start + run.len() == at => run.extend(content),
                    _ => runs.push((at, content)),
                }
            }
            for (at, run) in runs {
                // What was computed from the old content for a new member is wrong as well.
                self.runtime.has_wrong_data(self.set_idx);
                let off = self.off + at as u64;
                match put_strip(pd, m.chunklet_index, off, &run) {
                    Ok(true) => {
                        found.repaired += (run.len() / BLOCK) as u64;
                        continue;
                    }
                    Ok(false) => {
                        found.bad.insert(*place, *m);
                    }
                    Err(e) => {
                        tracing::warn!("scrub: {m:?} does not take a repair at {off:#x}: {e}");
                        self.report(m);
                    }
                }
                failed.extend((at..at + run.len()).step_by(BLOCK));
            }
        }
        failed
    }

    fn note(&self, at: usize, kind: ScrubMismatchKind, repaired: bool, found: &mut SetFindings) {
        let batch_offset = self.off + at as u64;
        if let Some(last) = found.mismatches.last_mut() {
            let follows = last.batch_offset + last.len == batch_offset;
            if follows && last.kind == kind && last.repaired == repaired {
                last.len += BLOCK_SIZE;
                return;
            }
        }
        found.mismatches.push(ScrubMismatch {
            set_idx: self.set_idx,
            batch_offset,
            len: BLOCK_SIZE,
            kind,
            repaired,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::RawDevice;
    use crate::pd::crash_point;
    use crate::pool::{LdSpec, PoolConfig};
    use tempfile::TempDir;

    /// A RAID6 LD with some data in it, and its Q member as something for a scrub to
    /// mark.
    fn ld_with_a_culprit(dir: &TempDir) -> (Arc<Pool>, LdId, BTreeMap<usize, LdMember>) {
        let raw = |i| RawDevice::open_or_create(&dir.path().join(format!("pd{i}")), 4 << 30);
        let raws = (0..6).map(|i| raw(i).unwrap()).collect();
        let pool = Pool::create(raws, PoolConfig::default()).unwrap();
        let id = pool.create_ld(LdSpec::raid6(3, 1, 1, 0)).unwrap();
        pool.open_ld(id).unwrap().write_at(0, &DATA).unwrap();
        let q = pool.find_ld(id).unwrap().members[4];
        (pool, id, BTreeMap::from([(4, q)]))
    }

    const DATA: [u8; 48 << 10] = [5; 48 << 10];

    /// A set can lose other members after the scrub found an error. Giving up a third
    /// one for that would lose all of its data.
    #[test]
    fn a_member_that_the_set_needs_by_now_is_not_marked() {
        for lost in 0..=2 {
            let dir = TempDir::new().unwrap();
            let (pool, id, bad) = ld_with_a_culprit(&dir);
            for m in &pool.find_ld(id).unwrap().members[..lost] {
                pool.mark_pd_failed(m.pd).unwrap();
            }
            let runtime = pool.state.read().ld_runtime[&id].clone();
            let marked = pool.commit_bad_marks(id, &runtime, &bad).unwrap();
            assert_eq!(marked, usize::from(lost < 2), "{lost} lost");
            assert_eq!(pool.is_lost(&bad[&4]), lost < 2);
            let mut got = vec![0; DATA.len()];
            pool.open_ld(id).unwrap().read_at(0, &mut got).unwrap();
            assert!(got == DATA, "{lost} lost");
        }
    }

    /// Without the mark the member stays in use, and counts like before.
    #[test]
    fn a_mark_that_its_disk_does_not_take_changes_nothing() {
        let dir = TempDir::new().unwrap();
        let (pool, id, bad) = ld_with_a_culprit(&dir);
        let runtime = pool.state.read().ld_runtime[&id].clone();
        let ld = pool.open_ld(id).unwrap();
        let mark = || pool.commit_bad_marks(id, &runtime, &bad);
        crash_point::failing_after(0, mark).unwrap_err();
        assert!(!pool.is_lost(&bad[&4]));
        let suspects: Vec<_> = pool.suspect_events().try_iter().map(|s| s.pd_id).collect();
        assert_eq!(suspects, [bad[&4].pd]);
        ld.write_at(0, &DATA).unwrap();
        assert_eq!(pool.commit_bad_marks(id, &runtime, &bad).unwrap(), 1);
        assert!(pool.is_lost(&bad[&4]));
    }
}
