//! Reads for callers that have a checksum of what they read.
//!
//! A disk can give back something else than what was written to it, without an error. The LD does
//! not notice: it has no checksums, and does not read more than what was asked for. The caller
//! does, and what it needs then is still there, in the parity or in another copy.
//! [`LogicalDisk::read_checked`] tries what the data could have been until the caller says that it
//! is right, and puts that on the disk again.
//!
//! That, and nothing else. In a stripe with one error all the rest is right as well, but the same
//! stripe can look like that with two of them, and then only the owner of the other one can tell.
//! So neither the other strips are touched, nor the parity, nor the part of the own blocks that
//! the checksum is not of. Once all owners have looked at theirs, the parity is made to fit
//! ([`Pool::make_parity_fit`]). A scrub finds where that is to be done, and
//! [`Pool::take_damaged_stripes`] tells where a read has found it.
//!
//! [`LogicalDisk::settle_copies`] is for the content of a mirror that has a checksum in itself.
//!
//! # Concurrency
//! Like a scrub: under `io_lock.read()` and the locks of the stripes, so that nobody writes to
//! them meanwhile.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::error::{ChunkletError, ChunkletResult};
use crate::io::{with_io_class, AlignedBuf, IoClass};
use crate::ld::degrade::{is_runtime_read_fault, SuspectMember};
use crate::ld::descriptor::{LdDescriptor, Place};
use crate::ld::solve::{choices, parity_for, Choice};
use crate::ld::{compute_strip_bytes, parallel_strip_reads, StripRead};
use crate::pd::PhysicalDisk;
use crate::pool::{LdRuntime, Pool};
use crate::types::{ChunkletId, LdId, LdMember, PdId, RaidLevel, BLOCK_SIZE};

const BLOCK: usize = BLOCK_SIZE as usize;
/// Of answers that are tried for one read. With a checksum of 32 bits this keeps the chance
/// that a wrong one is taken below one in a million.
const MAX_TRIES: usize = 4096;
/// Of what is given to the caller for that. Writes to the stripes wait.
const MAX_TRIED_BYTES: usize = 1 << 30;
const MAX_LEN: usize = 1 << 20;
/// Of stripes that are remembered for [`Pool::take_damaged_stripes`].
const MAX_DAMAGED: usize = 1 << 16;
/// A disk that has needed that long to say that it cannot read is not asked for more: the same.
pub(super) const PATIENCE: Duration = Duration::from_secs(1);

/// See [`crate::ld::LogicalDisk::read_checked`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckedRead {
    /// The disks have it right.
    Good,
    /// It was wrong on a disk, or did not read, and was computed from the others.
    Repaired {
        /// Blocks that were written again.
        blocks: usize,
        /// Blocks that did not take it.
        failed: usize,
    },
    /// Nothing that the LD can come up with is what the caller looks for. The buffer has what
    /// the disks say.
    Damaged,
}

/// See [`crate::ld::LogicalDisk::settle_copies`].
#[derive(Clone, Debug)]
pub struct Settled {
    pub data: Vec<u8>,
    /// Blocks of copies that were different, or did not read, and are like it now.
    pub rewritten: usize,
}

/// See [`Pool::make_parity_fit`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ParityFit {
    /// Blocks of parity that were wrong, or did not read, and are right now.
    pub blocks: usize,
    /// Stripes with something that is lost or does not read, or that is being replaced. They
    /// are as they were.
    pub skipped: usize,
}

/// What was written again, by [`Pool::put_right`].
#[derive(Default)]
struct Repair {
    blocks: usize,
    failed: usize,
    /// Disks that did not take it. They are not asked again: it can take long.
    given_up: BTreeSet<PdId>,
}

/// A block of a disk that belongs to a block of an LD: see [`Pool::places_on_disk`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiskPlace {
    /// Which member of its set it is. The data comes first, then P, then Q.
    pub pos: usize,
    /// It is the block itself, or a copy of it. The others are the rest of the stripe.
    pub is_it: bool,
    pub is_parity: bool,
    /// Where on the device. No path when the disk is not there.
    pub path: Option<PathBuf>,
    pub offset: u64,
}

/// One block of each member of a set, all at the same offset.
struct Row {
    set_idx: usize,
    in_chunklet_off: u64,
    members: Vec<(u32, Option<Arc<PhysicalDisk>>)>,
    strips: AlignedBuf,
    /// Which of them were read.
    has: Vec<bool>,
    /// The blocks of the caller: position in the set, and number.
    wanted: Vec<(usize, usize)>,
}

impl Row {
    fn strip(&self, pos: usize) -> Option<&[u8]> {
        self.has[pos].then(|| &self.strips.as_slice()[pos * BLOCK..][..BLOCK])
    }

    fn strips(&self) -> Vec<Option<&[u8]>> {
        (0..self.members.len()).map(|pos| self.strip(pos)).collect()
    }
}

impl Pool {
    /// See [`crate::ld::LogicalDisk::read_checked`].
    pub(super) fn read_checked(
        &self,
        ld_id: LdId,
        runtime: &LdRuntime,
        offset: u64,
        buf: &mut [u8],
        is_good: &dyn Fn(&[u8]) -> bool,
    ) -> ChunkletResult<CheckedRead> {
        let _io = runtime.io_lock.read();
        let desc = self.ld_for(ld_id, offset, buf.len())?;
        let places = places(&desc, offset, buf.len())?;
        let _stripes = runtime.stripe_locks.write_keys(&stripe_keys(&desc, &places)?);
        let rows = self.read_rows(&desc, &places)?;
        // What the disks say, as far as they do.
        let mut is_read = true;
        for row in &rows {
            for (pos, block) in &row.wanted {
                match row.strip(*pos) {
                    Some(strip) => buf[block * BLOCK..][..BLOCK].copy_from_slice(strip),
                    None => is_read = false,
                }
            }
        }
        // The caller may have read another copy than this one.
        let is_mirror = desc.raid_level == RaidLevel::Mirror;
        let are_same = |row: &Row| {
            let mut there = row.strips().into_iter().flatten();
            there.next().is_none_or(|first| there.all(|other| other == first))
        };
        if is_read && (!is_mirror || rows.iter().all(are_same)) && is_good(buf) {
            return Ok(CheckedRead::Good);
        }
        let wanted = |row: &Row| row.wanted.iter().map(|(pos, _)| *pos).collect::<Vec<_>>();
        let answers: Vec<Vec<Choice>> =
            rows.iter().map(|row| choices(desc.raid_level, &row.strips(), &wanted(row))).collect();
        if answers.iter().any(|answers| answers.is_empty()) {
            return if is_read { Ok(CheckedRead::Damaged) } else { Err(self.unreadable(&desc, &rows)) };
        }
        let mut now = buf.to_vec();
        let right = search(&answers, MAX_TRIES.min(MAX_TRIED_BYTES / buf.len()), |pick| {
            for ((row, answers), pick) in rows.iter().zip(&answers).zip(pick) {
                for ((_, block), content) in row.wanted.iter().zip(&answers[*pick].looks) {
                    now[block * BLOCK..][..BLOCK].copy_from_slice(content);
                }
            }
            is_good(&now)
        });
        if !right {
            return if is_read { Ok(CheckedRead::Damaged) } else { Err(self.unreadable(&desc, &rows)) };
        }
        buf.copy_from_slice(&now);
        // With only one answer the stripe fits.
        for (row, _) in rows.iter().zip(&answers).filter(|(_, answers)| answers.len() > 1) {
            let mut damaged = runtime.damaged.lock();
            if damaged.len() < MAX_DAMAGED {
                damaged.insert((row.set_idx, row.in_chunklet_off));
            }
        }
        let copies = if is_mirror { (0..desc.set_size as usize).map(Some).collect() } else { vec![None] };
        let mut repair = Repair::default();
        for copy in copies {
            // What does not read is not there to be kept.
            let mut there = now.clone();
            for row in &rows {
                for (pos, block) in &row.wanted {
                    if let Some(strip) = row.strip(copy.unwrap_or(*pos)) {
                        there[block * BLOCK..][..BLOCK].copy_from_slice(strip);
                    }
                }
            }
            let new = mend(&there, &now, is_good);
            for row in &rows {
                let change = |(pos, block): &(usize, usize)| {
                    let (pos, new) = (copy.unwrap_or(*pos), &new[block * BLOCK..][..BLOCK]);
                    (row.strip(pos) != Some(new)).then(|| (pos, new.to_vec()))
                };
                let changes: Vec<_> = row.wanted.iter().filter_map(change).collect();
                self.put_right(&desc, runtime, row, &changes, &mut repair);
            }
        }
        // With a disk that is gone there can be nothing to write.
        Ok(match repair {
            Repair { blocks: 0, failed: 0, .. } => CheckedRead::Good,
            Repair { blocks, failed, .. } => CheckedRead::Repaired { blocks, failed },
        })
    }

    /// The stripes, as the set and the offset of a block in its chunklets, in which
    /// [`crate::ld::LogicalDisk::read_checked`] has found damage and given back the right data
    /// since the last call. It repairs what the checksum was of. Something else may still be
    /// wrong there, and then one more disk that fails is too much. If there are very many this
    /// is not all of them.
    pub fn take_damaged_stripes(&self, ld_id: LdId) -> ChunkletResult<Vec<(usize, u64)>> {
        Ok(std::mem::take(&mut *self.runtime_of(ld_id)?.damaged.lock()).into_iter().collect())
    }

    /// See [`crate::ld::LogicalDisk::settle_copies`].
    pub(super) fn settle_copies(
        &self,
        ld_id: LdId,
        runtime: &LdRuntime,
        offset: u64,
        len: usize,
        choose: &mut dyn FnMut(&[&[u8]]) -> Option<usize>,
    ) -> ChunkletResult<Option<Settled>> {
        let _io = runtime.io_lock.read();
        let desc = self.ld_for(ld_id, offset, len)?;
        if desc.raid_level != RaidLevel::Mirror {
            return Ok(None);
        }
        let places = places(&desc, offset, len)?;
        let _stripes = runtime.stripe_locks.write_keys(&stripe_keys(&desc, &places)?);
        let rows = self.read_rows(&desc, &places)?;
        // Of each copy, the parts that are missing come from another one.
        let n = desc.set_size as usize;
        let from = |row: &Row, copy: usize| (0..n).map(|i| (copy + i) % n).find(|pos| row.has[*pos]);
        if rows.iter().any(|row| from(row, 0).is_none()) {
            return Err(self.unreadable(&desc, &rows));
        }
        // One that has nothing of its own is not a candidate.
        let own = |copy: &usize| rows.iter().any(|row| row.has[*copy]);
        let candidates: Vec<usize> = (0..n).filter(own).collect();
        let mut views = vec![vec![0u8; len]; candidates.len()];
        for (view, copy) in views.iter_mut().zip(&candidates) {
            for row in &rows {
                let content = row.strip(from(row, *copy).expect("checked above"));
                let at = row.wanted[0].1 * BLOCK;
                view[at..at + BLOCK].copy_from_slice(content.expect("it has that"));
            }
        }
        let slices: Vec<&[u8]> = views.iter().map(|view| &view[..]).collect();
        let Some(right) = choose(&slices) else {
            return Ok(None);
        };
        let data = views.swap_remove(right);
        let mut repair = Repair::default();
        for row in &rows {
            let content = &data[row.wanted[0].1 * BLOCK..][..BLOCK];
            let differs = |pos: &usize| row.strip(*pos) != Some(content);
            let changes: Vec<_> = (0..n).filter(differs).map(|pos| (pos, content.to_vec())).collect();
            self.put_right(&desc, runtime, row, &changes, &mut repair);
        }
        Ok(Some(Settled { data, rewritten: repair.blocks }))
    }

    /// Have the parity of the stripes in this range of the LD computed from their data, where it
    /// does not fit. For a caller that knows that the data is right, all of it that matters.
    pub fn make_parity_fit(&self, ld_id: LdId, offset: u64, len: u64) -> ChunkletResult<ParityFit> {
        let runtime = self.runtime_of(ld_id)?;
        let mut fit = ParityFit::default();
        let mut at = offset / BLOCK_SIZE * BLOCK_SIZE;
        let end = offset + len;
        while at < end {
            let n = (end - at).div_ceil(BLOCK_SIZE) * BLOCK_SIZE;
            let n = n.min(MAX_LEN as u64) as usize;
            self.make_some_parity_fit(ld_id, &runtime, at, n, &mut fit)?;
            at += n as u64;
        }
        Ok(fit)
    }

    fn make_some_parity_fit(
        &self,
        ld_id: LdId,
        runtime: &LdRuntime,
        offset: u64,
        len: usize,
        fit: &mut ParityFit,
    ) -> ChunkletResult<()> {
        let _io = runtime.io_lock.read();
        let desc = self.ld_for(ld_id, offset, len)?;
        if !super::resync::has_parity(&desc) {
            return Ok(());
        }
        let places = places(&desc, offset, len)?;
        let _stripes = runtime.stripe_locks.write_keys(&stripe_keys(&desc, &places)?);
        let mut repair = Repair::default();
        for row in self.read_rows(&desc, &places)? {
            let filling = runtime.rebuild.read().as_ref().is_some_and(|p| p.filling(row.set_idx).is_some());
            let is_whole = !filling && row.members.iter().all(|(_, pd)| pd.is_some());
            match parity_for(desc.raid_level, &row.strips()).filter(|_| is_whole) {
                Some(changes) => self.put_right(&desc, runtime, &row, &changes, &mut repair),
                None => fit.skipped += 1,
            }
        }
        fit.blocks += repair.blocks;
        Ok(())
    }

    /// Where on the disks the block at `offset` of an LD is, with the rest of its stripe. For
    /// tests that damage it there. It is out of date as soon as a member moves.
    pub fn places_on_disk(&self, ld_id: LdId, offset: u64) -> ChunkletResult<Vec<DiskPlace>> {
        let desc = self.ld_for(ld_id, offset, BLOCK)?;
        let place = desc.place_of(offset)?;
        let n = desc.set_size as usize;
        let is_parity = super::resync::has_parity(&desc);
        let data = if is_parity { n - desc.raid_level.tolerance(n) } else { n };
        let set = &desc.members[place.set_idx * n..][..n];
        let s = self.state.read();
        let on_disk = |(pos, member): (usize, &LdMember)| DiskPlace {
            pos,
            is_it: pos == place.pos || !is_parity,
            is_parity: pos >= data,
            path: s.pds.get(&member.pd).map(|pd| pd.path().to_path_buf()),
            offset: ChunkletId { pd: member.pd, index: member.chunklet_index }.user_offset_bytes()
                + place.in_chunklet_off,
        };
        Ok(set.iter().enumerate().map(on_disk).collect())
    }

    pub(super) fn runtime_of(&self, ld_id: LdId) -> ChunkletResult<Arc<LdRuntime>> {
        let runtime = self.state.read().ld_runtime.get(&ld_id).cloned();
        runtime.ok_or_else(|| ChunkletError::Invariant(format!("LD {ld_id} runtime not found")))
    }

    /// The LD as it is, for a caller that holds its `io_lock`.
    fn ld_for(&self, ld_id: LdId, offset: u64, len: usize) -> ChunkletResult<LdDescriptor> {
        let desc = self.find_ld(ld_id);
        let desc = desc.ok_or_else(|| ChunkletError::Invariant(format!("LD {ld_id} not found")))?;
        let is_aligned = offset % BLOCK_SIZE == 0 && len % BLOCK == 0 && len > 0 && len <= MAX_LEN;
        let capacity = desc.capacity_bytes()?;
        if is_aligned && offset.checked_add(len as u64).is_some_and(|end| end <= capacity) {
            return Ok(desc);
        }
        Err(ChunkletError::Invariant(format!(
            "checked read of LD {ld_id}: {len} bytes at {offset} of {capacity}"
        )))
    }

    fn read_rows(&self, desc: &LdDescriptor, places: &[Place]) -> ChunkletResult<Vec<Row>> {
        let n = desc.set_size as usize;
        let mut rows: Vec<Row> = Vec::new();
        for (block, place) in places.iter().enumerate() {
            let key = (place.set_idx, place.in_chunklet_off);
            let row = rows.iter_mut().find(|row| (row.set_idx, row.in_chunklet_off) == key);
            if let Some(row) = row {
                row.wanted.push((place.pos, block));
                continue;
            }
            let set = &desc.members[place.set_idx * n..][..n];
            let there = |m: &_| self.pd_unless_lost(m);
            let members: Vec<_> = set.iter().map(|m| (m.chunklet_index, there(m))).collect();
            rows.push(Row {
                set_idx: place.set_idx,
                in_chunklet_off: place.in_chunklet_off,
                has: members.iter().map(|(_, pd)| pd.is_some()).collect(),
                members,
                strips: AlignedBuf::new(n * BLOCK)?,
                wanted: vec![(place.pos, block)],
            });
        }
        let mut reads = Vec::new();
        for row in &mut rows {
            let strips = row.strips.as_mut_slice().chunks_exact_mut(BLOCK);
            for ((index, pd), data) in row.members.iter().zip(strips) {
                if let Some(pd) = pd {
                    reads.push(StripRead {
                        pd: pd.clone(),
                        chunklet_index: *index,
                        in_chunklet_off: row.in_chunklet_off,
                        data,
                    });
                }
            }
        }
        match parallel_strip_reads(&mut reads) {
            Ok(()) => return Ok(rows),
            Err(e) if is_runtime_read_fault(&e) => {}
            Err(e) => return Err(e),
        }
        drop(reads);
        // Find out which.
        let mut waited: BTreeMap<PdId, Duration> = BTreeMap::new();
        for row in &mut rows {
            for (pos, (index, pd)) in row.members.iter().enumerate() {
                let Some(pd) = pd else { continue };
                let waited = waited.entry(pd.pd_id()).or_default();
                let strip = &mut row.strips.as_mut_slice()[pos * BLOCK..][..BLOCK];
                let begun = Instant::now();
                let is_asked = *waited < PATIENCE;
                match is_asked.then(|| pd.read_chunklet_user(*index, row.in_chunklet_off, strip)) {
                    Some(Ok(())) => {}
                    Some(Err(e)) if !is_runtime_read_fault(&e) => return Err(e),
                    _ => {
                        row.has[pos] = false;
                        *waited += begun.elapsed();
                    }
                }
            }
        }
        Ok(rows)
    }

    fn unreadable(&self, desc: &LdDescriptor, rows: &[Row]) -> ChunkletError {
        let row = rows.iter().find(|row| row.wanted.iter().any(|(pos, _)| !row.has[*pos]));
        let row = row.unwrap_or(&rows[0]);
        ChunkletError::Io(std::io::Error::other(format!(
            "LD {} set {}: the blocks at {:#x} do not read, and what they were cannot be computed \
             from the others",
            desc.id, row.set_idx, row.in_chunklet_off
        )))
    }

    /// Write `changes` to the members that are there.
    fn put_right(
        &self,
        desc: &LdDescriptor,
        runtime: &LdRuntime,
        row: &Row,
        changes: &[(usize, Vec<u8>)],
        repair: &mut Repair,
    ) {
        for (pos, content) in changes {
            let (index, pd) = &row.members[*pos];
            let Some(pd) = pd else { continue };
            // A new member that is being filled can have been computed from the wrong ones.
            runtime.has_wrong_data(row.set_idx);
            if repair.given_up.contains(&pd.pd_id()) {
                repair.failed += 1;
                continue;
            }
            let put = put_strip(pd, *index, row.in_chunklet_off, content);
            let how = match &put {
                Ok(true) => "repaired".to_string(),
                Ok(false) => "written again, and still reads as something else".to_string(),
                Err(e) => format!("not repaired: {e}"),
            };
            tracing::warn!(
                "LD {} set {} member {pos}: damaged block at {:#x} of chunklet {index} on PD {} {how}",
                desc.id,
                row.set_idx,
                row.in_chunklet_off,
                pd.pd_id(),
            );
            match put {
                Ok(true) => {
                    repair.blocks += 1;
                    continue;
                }
                Ok(false) => {}
                Err(_) => {
                    repair.given_up.insert(pd.pd_id());
                }
            }
            repair.failed += 1;
            runtime.faults.report(vec![SuspectMember {
                pd_id: pd.pd_id(),
                chunklet_index: *index,
            }]);
        }
    }
}

/// What to write over `there` so that it `is_good`, which `right` is: that, but as much of the
/// start and of the end of `there` as can stay. The checksum of the caller is not of these. They
/// can be right and `right` wrong there, for the damage of another strip shows up in it.
fn mend(there: &[u8], right: &[u8], is_good: &dyn Fn(&[u8]) -> bool) -> Vec<u8> {
    let differs = |i: &usize| there[*i] != right[*i];
    let (Some(first), Some(last)) =
        ((0..right.len()).find(differs), (0..right.len()).rev().find(differs))
    else {
        return right.to_vec();
    };
    let mix = |from: usize, to: usize| [&there[..from], &right[from..to], &there[to..]].concat();
    let is_enough = |from: usize, to: usize| is_good(&mix(from, to));
    // `from` is known to do, and `not` is not.
    let (mut from, mut not) = (first, last + 1);
    if is_enough(not, not) {
        return there.to_vec();
    }
    while not - from > 1 {
        let middle = from + (not - from) / 2;
        if is_enough(middle, last + 1) {
            from = middle;
        } else {
            not = middle;
        }
    }
    let (mut to, mut not) = (last + 1, from);
    while to - not > 1 {
        let middle = not + (to - not) / 2;
        if is_enough(from, middle) {
            to = middle;
        } else {
            not = middle;
        }
    }
    mix(from, to)
}

/// Write a strip, and look whether it is there. The disk had it wrong before.
pub(super) fn put_strip(
    pd: &PhysicalDisk,
    chunklet_index: u32,
    in_chunklet_off: u64,
    content: &[u8],
) -> ChunkletResult<bool> {
    let mut buf = AlignedBuf::new(content.len())?;
    buf.as_mut_slice().copy_from_slice(content);
    with_io_class(IoClass::Maintenance, || {
        pd.write_chunklet_user(chunklet_index, in_chunklet_off, buf.as_slice())
            .and_then(|()| pd.sync())
            .inspect_err(|_| pd.set_unreliable())?;
        buf.as_mut_slice().fill(0);
        pd.read_chunklet_user(chunklet_index, in_chunklet_off, buf.as_mut_slice())?;
        Ok(buf.as_slice() == content)
    })
}

/// Where each block of the range is.
fn places(desc: &LdDescriptor, offset: u64, len: usize) -> ChunkletResult<Vec<Place>> {
    (offset..offset + len as u64).step_by(BLOCK).map(|at| desc.place_of(at)).collect()
}

fn stripe_keys(desc: &LdDescriptor, places: &[Place]) -> ChunkletResult<Vec<u64>> {
    let strip = compute_strip_bytes(desc.strip_size_log2)?;
    let key = |p: &Place| (p.set_idx as u64) << 32 | p.in_chunklet_off / strip;
    Ok(places.iter().map(key).collect::<BTreeSet<u64>>().into_iter().collect())
}

/// Pick one of the answers for each row so that `is_right`, which stays with that one. First
/// those where all rows were damaged in the same way, then those where no row has more than one
/// wrong strip, then the others, but not without end. Returns whether there is one.
fn search(answers: &[Vec<Choice>], max_tries: usize, mut is_right: impl FnMut(&[usize]) -> bool) -> bool {
    let mut tries = 0;
    let mut tried: BTreeSet<Vec<usize>> = BTreeSet::new();
    // `None` to go on.
    let mut try_it = |pick: &[usize]| {
        if !tried.insert(pick.to_vec()) {
            return None;
        }
        tries += 1;
        if tries > max_tries {
            return Some(false);
        }
        is_right(pick).then_some(true)
    };
    let ways: BTreeSet<u64> = answers.iter().flatten().flat_map(|c| c.which.iter().copied()).collect();
    let mut ways: Vec<u64> = ways.into_iter().collect();
    ways.sort_by_key(|way| way.count_ones());
    for way in ways {
        let same = |choices: &Vec<Choice>| choices.iter().position(|c| c.which.contains(&way));
        let pick: Vec<usize> = answers.iter().map(|choices| same(choices).unwrap_or(0)).collect();
        if let Some(result) = try_it(&pick) {
            return result;
        }
    }
    // The answers with fewer wrong strips are the first ones of a row. Of RAID6 there is mostly one
    // with a single wrong strip: both parities name the same.
    let is_simple = |choice: &&Choice| choice.which.iter().any(|way| way.count_ones() <= 1);
    let simple = |choices: &Vec<Choice>| choices.iter().take_while(is_simple).count().max(1);
    let simple: Vec<usize> = answers.iter().map(simple).collect();
    let all: Vec<usize> = answers.iter().map(Vec::len).collect();
    let last: Vec<usize> = simple.iter().map(|n| n - 1).collect();
    if let Some(result) = try_it(&last) {
        return result;
    }
    for most in [simple, all] {
        let mut pick = vec![0; answers.len()];
        loop {
            if let Some(result) = try_it(&pick) {
                return result;
            }
            // The next one, as with the digits of a number.
            let more = most.iter().zip(&mut pick).any(|(n, digit)| {
                *digit = (*digit + 1) % n;
                *digit > 0
            });
            if !more {
                break;
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::RawDevice;
    use crate::ld::LogicalDisk;
    use crate::pool::{LdSpec, PoolConfig, ScrubMismatchKind};
    use crate::types::{CHUNKLET_HEADER_BYTES, CHUNKLET_SIZE};
    use tempfile::TempDir;

    struct Case {
        _dir: TempDir,
        pool: Arc<Pool>,
        id: LdId,
        ld: Arc<dyn LogicalDisk>,
    }

    fn case(disks: usize, spec: LdSpec) -> Case {
        let dir = TempDir::new().unwrap();
        let raw = |i| RawDevice::open_or_create(&dir.path().join(format!("pd{i}")), 8 << 30);
        let raws = (0..disks).map(|i| raw(i).unwrap()).collect();
        let config = PoolConfig { spare_pct: 0, ..Default::default() };
        let pool = Pool::create(raws, config).unwrap();
        let id = pool.create_ld(spec).unwrap();
        let ld = pool.open_ld(id).unwrap();
        Case { _dir: dir, pool, id, ld }
    }

    fn data(blocks: usize, seed: u64) -> Vec<u8> {
        let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut out = vec![0; blocks * BLOCK];
        for word in out.chunks_exact_mut(8) {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            word.copy_from_slice(&x.to_le_bytes());
        }
        out
    }

    impl Case {
        fn on_disk(&self, set_idx: usize, pos: usize, off: u64) -> Vec<u8> {
            let desc = self.pool.find_ld(self.id).unwrap();
            let m = desc.members[set_idx * desc.set_size as usize + pos];
            let mut got = vec![0; BLOCK];
            let pd = self.pool.pd(m.pd).unwrap();
            pd.read_chunklet_user(m.chunklet_index, off, &mut got).unwrap();
            got
        }

        /// Change one byte of a block behind the back of the LD.
        fn damage(&self, set_idx: usize, pos: usize, off: u64, by: u8) {
            self.damage_at(set_idx, pos, off, 100, by);
        }

        fn damage_at(&self, set_idx: usize, pos: usize, off: u64, byte: usize, by: u8) {
            let desc = self.pool.find_ld(self.id).unwrap();
            let m = desc.members[set_idx * desc.set_size as usize + pos];
            let mut now = self.on_disk(set_idx, pos, off);
            now[byte] ^= by;
            let pd = self.pool.pd(m.pd).unwrap();
            pd.write_chunklet_user(m.chunklet_index, off, &now).unwrap();
        }

        fn checked(&self, offset: u64, want: &[u8]) -> CheckedRead {
            let mut got = vec![0; want.len()];
            let result = self.ld.read_checked(offset, &mut got, &|bytes| bytes == want).unwrap();
            assert_eq!(got == want, result != CheckedRead::Damaged);
            result
        }

        /// Make the parity fit. Returns how many blocks of it did not.
        fn parity_fits(&self, from: usize, blocks: usize) -> usize {
            let (at, len) = (from as u64 * BLOCK_SIZE, blocks as u64 * BLOCK_SIZE);
            let fit = self.pool.make_parity_fit(self.id, at, len).unwrap();
            assert_eq!(fit.skipped, 0);
            fit.blocks
        }

        /// At the start of each set, where the tests have their data.
        fn assert_clean(&self) {
            let desc = self.pool.find_ld(self.id).unwrap();
            for set in 0..desc.members.len() / desc.set_size as usize {
                let report = self.pool.scrub_sets(self.id, set..set + 1, &|_| false).unwrap();
                assert!(report.mismatches.is_empty(), "{:?}", report.mismatches);
                assert_eq!((report.batches_checked, report.sets_skipped_degraded), (1, 0));
            }
        }
    }

    const REPAIRED: fn(usize) -> CheckedRead = |blocks| CheckedRead::Repaired { blocks, failed: 0 };

    /// The addresses are those that the LDs use themselves.
    #[test]
    fn a_block_is_where_the_ld_puts_it() {
        let chunklet = CHUNKLET_SIZE - CHUNKLET_HEADER_BYTES;
        for spec in [
            LdSpec::raid6(3, 1, 2, 0),
            LdSpec::raid6(2, 3, 2, 15),
            LdSpec::raid5(2, 2, 2, 14),
            LdSpec::mirror(2, 3, 2, 16),
            LdSpec::mirror(3, 1, 1, 0),
            LdSpec::raid0(3, 2, 15),
            LdSpec::plain(3),
        ] {
            let case = case(5, spec.clone());
            let desc = case.pool.find_ld(case.id).unwrap();
            let blocks = desc.capacity_bytes().unwrap() / BLOCK_SIZE;
            let near = [0, 1, 7, 8, 9, 25, 100, chunklet / BLOCK_SIZE - 1, chunklet / BLOCK_SIZE];
            let ends = [blocks / 2 - 1, blocks / 2, blocks - 9, blocks - 1];
            for (i, block) in near.into_iter().filter(|b| *b < blocks).chain(ends).enumerate() {
                let want = data(1, i as u64 + 1);
                let offset = block * BLOCK_SIZE;
                case.ld.write_at(offset, &want).unwrap();
                let place = desc.place_of(offset).unwrap();
                let got = case.on_disk(place.set_idx, place.pos, place.in_chunklet_off);
                assert!(got == want, "{spec:?}: block {block} is not at {place:?}");
                assert_eq!(desc.offset_of(place).unwrap(), offset, "{spec:?}");
                let parts = desc.data_in(place.set_idx, place.in_chunklet_off, BLOCK_SIZE).unwrap();
                assert!(parts.iter().any(|(at, len)| (*at..at + len).contains(&offset)));
            }
        }
    }

    #[test]
    fn damage_is_repaired_as_far_as_the_redundancy_goes() {
        // Level, members, and how many wrong ones it can find.
        for (spec, k, can) in [
            (LdSpec::raid6(6, 1, 1, 0), 6, 2),
            (LdSpec::raid6(3, 1, 1, 0), 3, 2),
            (LdSpec::raid5(3, 1, 1, 0), 3, 1),
        ] {
            let n = k + can;
            let case = case(n, spec);
            // Three stripes, of which the caller has a part that begins and ends in between.
            let all = data(3 * k, 7);
            case.ld.write_at(0, &all).unwrap();
            let (from, to) = (1, 3 * k - 1);
            let want = &all[from * BLOCK..to * BLOCK];
            let offset = from as u64 * BLOCK_SIZE;
            assert_eq!(case.checked(offset, want), CheckedRead::Good);
            for mask in 1u32..1 << n {
                let hit: Vec<usize> = (0..n).filter(|pos| mask >> pos & 1 == 1).collect();
                if hit.len() > can {
                    continue;
                }
                hit.iter().for_each(|pos| case.damage(0, *pos, BLOCK_SIZE, 1 + *pos as u8));
                let result = case.checked(offset, want);
                // If all of the data is right, that is all that is known.
                let data = hit.iter().filter(|pos| **pos < k).count();
                let expected = if data > 0 { REPAIRED(data) } else { CheckedRead::Good };
                assert_eq!(result, expected, "{hit:?}");
                assert_eq!(case.parity_fits(0, 3 * k), hit.len() - data, "{hit:?}");
                case.assert_clean();
                let mut got = vec![0; all.len()];
                case.ld.read_at(0, &mut got).unwrap();
                assert!(got == all, "{hit:?}");
            }
            // One more than that, and it says so and leaves everything as it is.
            let hit: Vec<usize> = (0..=can).collect();
            hit.iter().for_each(|pos| case.damage(0, *pos, BLOCK_SIZE, 1 + *pos as u8));
            let before: Vec<_> = (0..n).map(|pos| case.on_disk(0, pos, BLOCK_SIZE)).collect();
            assert_eq!(case.checked(offset, want), CheckedRead::Damaged);
            let after: Vec<_> = (0..n).map(|pos| case.on_disk(0, pos, BLOCK_SIZE)).collect();
            assert!(before == after);
        }
    }

    /// The checksum of the caller is of a part of the block. What is damaged outside of it, there
    /// and in the rest of the stripe, is not touched, and the owner of that can still have it
    /// repaired: what can be computed is right in one place and wrong in the other.
    #[test]
    fn a_repair_does_not_damage_what_the_checksum_is_not_of() {
        // With a disk missing where one is given.
        for (spec, k, lost) in [
            (LdSpec::raid6(6, 1, 1, 0), 6, None),
            (LdSpec::raid6(2, 1, 1, 0), 2, None),
            (LdSpec::raid5(3, 1, 1, 0), 3, None),
            (LdSpec::raid6(4, 1, 1, 0), 4, Some(1)),
            (LdSpec::raid6(4, 1, 1, 0), 4, Some(4)),
            (LdSpec::raid6(4, 1, 1, 0), 4, Some(5)),
        ] {
            let n = spec.set_size as usize;
            let can = n - k - usize::from(lost.is_some());
            let mut case = case(n, spec);
            let all = data(k, 23);
            case.ld.write_at(0, &all).unwrap();
            if let Some(lost) = lost {
                let pd = case.pool.find_ld(case.id).unwrap().members[lost].pd;
                case.pool.mark_pd_failed(pd).unwrap();
                case.ld = case.pool.open_ld(case.id).unwrap();
            }
            let there = |pos: &usize| Some(*pos) != lost;
            let good: Vec<Vec<u8>> = (0..n).map(|pos| case.on_disk(0, pos, 0)).collect();
            let pairs = (0..k).flat_map(|mine| (0..n).map(move |other| (mine, other)));
            for (mine, other) in pairs.filter(|(mine, other)| there(mine) && there(other)) {
                // Within what the caller knows, elsewhere, and both of them in the same place
                // there.
                for (byte, too) in [(200, None), (3000, None), (3000, Some(3000)), (3000, Some(1))] {
                    if mine != other && can < 2 && (byte == 200 || too == Some(byte)) {
                        continue;
                    }
                    case.damage_at(0, mine, 0, 100, 7);
                    case.damage_at(0, other, 0, byte, 9);
                    if let Some(too) = too {
                        case.damage_at(0, mine, 0, too, 77);
                    }
                    let what = format!("{k}+{can}: {mine} at 100 and {too:?}, {other} at {byte}");
                    let bad: Vec<Vec<u8>> = (0..n).map(|pos| case.on_disk(0, pos, 0)).collect();
                    let want = &all[mine * BLOCK..][..BLOCK];
                    let is_good = |got: &[u8]| got[..2700] == want[..2700];
                    let mut got = vec![0; BLOCK];
                    let result = case.ld.read_checked((mine * BLOCK) as u64, &mut got, &is_good);
                    assert_eq!(result.unwrap(), REPAIRED(1), "{what}");
                    assert!(is_good(&got), "{what}");
                    for pos in (0..n).filter(there) {
                        let now = case.on_disk(0, pos, 0);
                        if pos == mine {
                            assert!(now[..2700] == good[pos][..2700], "{what}");
                            assert!(now[2700..] == bad[pos][2700..], "{what}");
                        } else {
                            assert!(now == bad[pos], "{what}: {pos}");
                        }
                    }
                    // The others look at theirs, and at the end everything is right.
                    for pos in 0..k {
                        case.checked((pos * BLOCK) as u64, &all[pos * BLOCK..][..BLOCK]);
                    }
                    match lost {
                        None => drop(case.parity_fits(0, k)),
                        // It is computed anew when there is a disk for it.
                        Some(_) if other >= k => case.damage_at(0, other, 0, byte, 9),
                        Some(_) => {}
                    }
                    for pos in (0..n).filter(there) {
                        assert!(case.on_disk(0, pos, 0) == good[pos], "{what}: {pos}");
                    }
                }
            }
        }
        // Two copies, each damaged in the part of another one.
        let case = case(2, LdSpec::mirror(2, 1, 1, 0));
        let all = data(1, 29);
        case.ld.write_at(0, &all).unwrap();
        for (mine, other) in [(0, 1), (1, 0)] {
            case.damage_at(0, mine, 0, 100, 7);
            case.damage_at(0, other, 0, 3000, 9);
            for part in [0..2700, 2700..BLOCK] {
                let is_good = |got: &[u8]| got[part.clone()] == all[part.clone()];
                let mut got = vec![0; BLOCK];
                assert_eq!(case.ld.read_checked(0, &mut got, &is_good).unwrap(), REPAIRED(1));
                assert!(is_good(&got));
            }
            assert!((0..2).all(|copy| case.on_disk(0, copy, 0) == all));
        }
    }

    /// An error in a strip that was written over in part is in both parities, and the strip is
    /// right again. With damage in another one, everything fits with that strip being wrong.
    #[test]
    fn a_strip_of_someone_else_is_not_written() {
        for by_checksum_of in [0, 3] {
            let case = case(8, LdSpec::raid6(6, 1, 1, 0));
            let all = data(6, 31);
            case.ld.write_at(0, &all).unwrap();
            case.damage(0, 3, 0, 5);
            case.ld.write_at(3 * BLOCK_SIZE, &all[3 * BLOCK..][..BLOCK]).unwrap();
            case.damage(0, 0, 0, 6);
            let read = |pos: usize| case.checked((pos * BLOCK) as u64, &all[pos * BLOCK..][..BLOCK]);
            let expected = if by_checksum_of == 0 { REPAIRED(1) } else { CheckedRead::Good };
            assert_eq!(read(by_checksum_of), expected);
            assert!(case.on_disk(0, 3, 0) == all[3 * BLOCK..][..BLOCK]);
            (0..6).for_each(|pos| assert_ne!(read(pos), CheckedRead::Damaged));
            assert_eq!(case.parity_fits(0, 6), 2);
            case.assert_clean();
            let mut got = vec![0; all.len()];
            case.ld.read_at(0, &mut got).unwrap();
            assert!(got == all);
        }
    }

    /// Also when there is nothing to write, for the disk is gone: another one is wrong then.
    #[test]
    fn where_reads_found_damage_is_remembered() {
        let case = case(8, LdSpec::raid6(6, 1, 1, 0));
        let all = data(12, 41);
        case.ld.write_at(0, &all).unwrap();
        let read = |ld: &Arc<dyn LogicalDisk>, block: usize, blocks: usize| {
            let want = &all[block * BLOCK..][..blocks * BLOCK];
            let mut got = vec![0; want.len()];
            let result = ld.read_checked((block * BLOCK) as u64, &mut got, &|bytes| bytes == want);
            assert!(got == want);
            result.unwrap()
        };
        let take = || case.pool.take_damaged_stripes(case.id).unwrap();
        case.damage(0, 1, 0, 5);
        assert_eq!(read(&case.ld, 0, 1), CheckedRead::Good);
        assert_eq!(take(), []);
        // Of two stripes only the one with the damage.
        assert_eq!(read(&case.ld, 0, 12), REPAIRED(1));
        assert_eq!((take(), take()), (vec![(0, 0)], vec![]));
        case.damage(0, 2, BLOCK_SIZE, 6);
        case.pool.mark_pd_failed(case.pool.find_ld(case.id).unwrap().members[4].pd).unwrap();
        let ld = case.pool.open_ld(case.id).unwrap();
        assert_eq!(read(&ld, 4, 1), CheckedRead::Good);
        assert_eq!(take(), []);
        assert_eq!(read(&ld, 10, 1), CheckedRead::Good);
        assert_eq!(take(), [(0, BLOCK_SIZE)]);
    }

    /// The disk next to one with damage is replaced: what is computed for it is wrong too, and
    /// all that still says so looks like the wrong one to a scrub.
    #[test]
    fn a_scrub_after_a_rebuild_leaves_what_is_right() {
        for (spec, disks, lost) in [
            (LdSpec::raid6(6, 1, 1, 0), 9, 2),
            (LdSpec::raid6(6, 1, 1, 0), 9, 6),
            (LdSpec::mirror(3, 1, 1, 0), 4, 1),
            (LdSpec::mirror(3, 1, 1, 0), 4, 2),
        ] {
            let is_mirror = spec.raid_level == RaidLevel::Mirror;
            let mut case = case(disks, spec);
            let all = data(if is_mirror { 1 } else { 6 }, 37);
            case.ld.write_at(0, &all).unwrap();
            case.damage(0, 0, 0, 5);
            let pd = case.pool.find_ld(case.id).unwrap().members[lost].pd;
            case.pool.mark_pd_failed(pd).unwrap();
            case.pool.rebuild_ld(case.id).unwrap();
            case.ld = case.pool.open_ld(case.id).unwrap();
            let report = case.pool.scrub_ld(case.id).unwrap();
            assert_eq!((report.repaired, report.marked_bad), (0, 0));
            assert!(report.mismatches.iter().all(|m| !m.repaired));
            for (block, want) in all.chunks_exact(BLOCK).enumerate() {
                assert_ne!(case.checked((block * BLOCK) as u64, want), CheckedRead::Damaged);
            }
            case.parity_fits(0, all.len() / BLOCK);
            case.assert_clean();
        }
    }

    /// A block of a parity that does not read, and a disk that takes its time to say so.
    #[test]
    fn nobody_waits_long_for_a_disk_that_fails() {
        let case = case(8, LdSpec::raid6(6, 1, 1, 0));
        let want = data(255, 41);
        case.ld.write_at(0, &want).unwrap();
        case.damage(0, 1, 5 * BLOCK_SIZE, 5);
        let member = case.pool.find_ld(case.id).unwrap().members[3];
        let pd = case.pool.pd(member.pd).unwrap();
        pd.set_read_faulting_after(Duration::from_millis(300));
        let begun = Instant::now();
        // Its own blocks are written again, and do not read after that either.
        assert_eq!(case.checked(0, &want), CheckedRead::Repaired { blocks: 1, failed: 42 });
        let report = case.pool.scrub_sets(case.id, 0..1, &|_| true).unwrap();
        assert_eq!((report.sets_skipped_degraded, report.repaired), (1, 0));
        assert_eq!(case.pool.make_parity_fit(case.id, 0, 6 * BLOCK_SIZE).unwrap().skipped, 1);
        assert!(begun.elapsed() < Duration::from_secs(8), "{:?}", begun.elapsed());
        pd.set_read_faulting(false);
        case.assert_clean();
        // Without a parity the data is still known to be right.
        let member = case.pool.find_ld(case.id).unwrap().members[7];
        let pd = case.pool.pd(member.pd).unwrap();
        pd.set_read_faulting(true);
        assert_eq!(case.checked(0, &want), CheckedRead::Good);
        assert_eq!(case.pool.make_parity_fit(case.id, 0, 6 * BLOCK_SIZE).unwrap().skipped, 0);
    }

    #[test]
    fn mends_no_more_than_it_takes() {
        let (there, right) = ([1u8; 40], [2u8; 40]);
        for (from, to) in (0..40).flat_map(|from| (from..=40).map(move |to| (from, to))) {
            let is_good = |bytes: &[u8]| bytes[from..to].iter().all(|byte| *byte == 2);
            let new = mend(&there, &right, &is_good);
            assert!(new.iter().enumerate().all(|(i, byte)| (*byte == 2) == (from..to).contains(&i)));
        }
        assert_eq!(mend(&right, &right, &|_| true), right);
    }

    /// Different members in each stripe, and all of one member.
    #[test]
    fn damage_can_be_in_several_stripes() {
        let case = case(8, LdSpec::raid6(6, 1, 1, 0));
        let want = data(255, 3);
        case.ld.write_at(0, &want).unwrap();
        (0..43).for_each(|stripe| case.damage(0, 2, stripe * BLOCK_SIZE, 9));
        assert_eq!(case.checked(0, &want), REPAIRED(43));
        case.assert_clean();
        case.damage(0, 1, 0, 9);
        case.damage(0, 7, 0, 5);
        case.damage(0, 4, 3 * BLOCK_SIZE, 9);
        assert_eq!(case.checked(0, &want), REPAIRED(2));
        assert_eq!(case.parity_fits(0, want.len() / BLOCK), 1);
        case.assert_clean();
        // One in each, but not the same one: the parities say which.
        (0..40).for_each(|i| case.damage(0, i % 7, i as u64 * BLOCK_SIZE, 1 + i as u8));
        assert_eq!(case.checked(0, &want), REPAIRED(40 - 40 / 7));
        assert_eq!(case.parity_fits(0, want.len() / BLOCK), 40 / 7);
        case.assert_clean();
        // Not without end: with two in more than two stripes some are not found.
        for i in 0..12 {
            case.damage(0, i % 6, i as u64 * BLOCK_SIZE, 1 + i as u8);
            case.damage(0, (i + 1 + i / 6) % 6, i as u64 * BLOCK_SIZE, 100 + i as u8);
        }
        let begun = std::time::Instant::now();
        let mut got = vec![0; want.len()];
        case.ld.read_checked(0, &mut got, &|bytes| bytes == want).unwrap();
        assert!(begun.elapsed().as_secs() < 20);
        // A caller with less at once finds them.
        for block in 0..72 {
            case.checked(block as u64 * BLOCK_SIZE, &want[block * BLOCK..][..BLOCK]);
        }
        assert_eq!(case.checked(0, &want), CheckedRead::Good);
        case.assert_clean();
    }

    /// With a disk gone, or a block that does not read, one parity is left to find an error with.
    #[test]
    fn damage_is_repaired_with_a_disk_missing() {
        for lost in 0..8 {
            for hit in (0..8).filter(|hit| *hit != lost) {
                let case = case(8, LdSpec::raid6(6, 1, 1, 0));
                let all = data(12, 5);
                case.ld.write_at(0, &all).unwrap();
                case.damage(0, hit, BLOCK_SIZE, 0x40);
                let pd = case.pool.find_ld(case.id).unwrap().members[lost].pd;
                case.pool.mark_pd_failed(pd).unwrap();
                let ld = case.pool.open_ld(case.id).unwrap();
                let case = Case { ld, ..case };
                let result = case.checked(0, &all);
                assert_eq!(result, if hit < 6 { REPAIRED(1) } else { CheckedRead::Good });
                case.pool.clear_pd_failed(pd).unwrap();
                assert_eq!(case.parity_fits(0, 12), usize::from(hit >= 6));
                case.assert_clean();
            }
        }
    }

    #[test]
    fn a_damaged_copy_of_a_mirror_is_replaced() {
        for copies in [2, 3] {
            let case = case(4, LdSpec::mirror(copies, 2, 1, 15));
            let all = data(40, 11);
            case.ld.write_at(0, &all).unwrap();
            for hit in 0..copies as usize {
                case.damage(1, hit, 2 * BLOCK_SIZE, 3);
                case.damage(0, (hit + 1) % copies as usize, 4 * BLOCK_SIZE, 3);
                assert_eq!(case.checked(0, &all), REPAIRED(2));
                case.assert_clean();
            }
            (0..copies as usize).for_each(|copy| case.damage(1, copy, 0, 3 + copy as u8));
            assert_eq!(case.checked(0, &all), CheckedRead::Damaged);
        }
    }

    /// Content with a number: the newest one that is whole counts, as with a page and its
    /// generation. `None` changes nothing.
    #[test]
    fn copies_are_settled_by_the_caller() {
        let case = case(3, LdSpec::mirror(2, 1, 1, 0));
        let all = data(4, 13);
        case.ld.write_at(0, &all).unwrap();
        let none = case.ld.settle_copies(0, 4 * BLOCK, &mut |copies| {
            assert_eq!(copies.len(), 2);
            assert!(copies.iter().all(|copy| *copy == all));
            None
        });
        assert!(none.unwrap().is_none());
        for hit in 0..2 {
            case.damage(0, hit, BLOCK_SIZE, 1);
            case.damage(0, hit, 3 * BLOCK_SIZE, 1);
            let right = |copies: &[&[u8]]| copies.iter().position(|copy| *copy == all);
            let settled = case.ld.settle_copies(0, 4 * BLOCK, &mut |c| right(c)).unwrap().unwrap();
            assert!(settled.data == all);
            assert_eq!(settled.rewritten, 2);
            case.assert_clean();
        }
        // Only what is on a disk that is in use is shown.
        let pd = case.pool.find_ld(case.id).unwrap().members[0].pd;
        case.pool.mark_pd_failed(pd).unwrap();
        let ld = case.pool.open_ld(case.id).unwrap();
        let settled = ld.settle_copies(0, BLOCK, &mut |copies| Some(copies.len() - 1));
        assert_eq!(settled.unwrap().unwrap().rewritten, 0);
        let mut shown = 0;
        ld.settle_copies(0, BLOCK, &mut |copies| {
            shown = copies.len();
            None
        })
        .unwrap();
        assert_eq!(shown, 1);
        // An LD without copies has nothing to choose from.
        let case = self::case(4, LdSpec::raid5(3, 1, 1, 0));
        assert!(case.ld.settle_copies(0, BLOCK, &mut |_| Some(0)).unwrap().is_none());
    }

    /// The scrub finds data that is wrong, and the caller with the checksums has it repaired.
    #[test]
    fn a_scrub_and_the_checksums_together_repair_everything() {
        let case = case(8, LdSpec::raid6(6, 1, 1, 0));
        let all = data(60, 17);
        case.ld.write_at(0, &all).unwrap();
        case.damage(0, 3, 2 * BLOCK_SIZE, 1);
        // An error that was in a strip when a part of it was written: that is right again, and
        // both parities are not.
        case.damage(0, 5, 7 * BLOCK_SIZE, 1);
        let block = 7 * 6 + 5;
        case.ld.write_at(block as u64 * BLOCK_SIZE, &all[block * BLOCK..][..BLOCK]).unwrap();
        let report = case.pool.scrub_ld(case.id).unwrap();
        assert_eq!((report.repaired, report.marked_bad), (0, 0));
        let desc = case.pool.find_ld(case.id).unwrap();
        let mut results = Vec::new();
        for m in &report.mismatches {
            assert_eq!((m.kind.clone(), m.repaired), (ScrubMismatchKind::Raid6Both, false));
            for (at, len) in desc.data_in(m.set_idx, m.batch_offset, m.len).unwrap() {
                results.push(case.checked(at, &all[at as usize..][..len as usize]));
                case.pool.make_parity_fit(case.id, at, len).unwrap();
            }
        }
        assert_eq!(results, [REPAIRED(1), CheckedRead::Good]);
        case.assert_clean();
        let mut got = vec![0; all.len()];
        case.ld.read_at(0, &mut got).unwrap();
        assert!(got == all);
    }

    /// Repairs, scrubs and writes to the same stripes at the same time.
    #[test]
    fn repairs_do_not_get_in_the_way_of_writes() {
        let case = case(8, LdSpec::raid6(6, 1, 1, 0));
        const STRIPES: usize = 8;
        let whole = |bytes: &[u8]| {
            // Each block is one number over and over, so a mix of two is noticed.
            bytes.chunks(8).all(|word| word == &bytes[..8])
        };
        case.ld.write_at(0, &vec![0; STRIPES * 6 * BLOCK]).unwrap();
        let end = std::time::Instant::now() + std::time::Duration::from_secs(3);
        let is_on = || std::time::Instant::now() < end;
        let last: Vec<Vec<u64>> = std::thread::scope(|s| {
            // Each writer has its own blocks, in every stripe.
            let writer = |pos: usize| {
                let ld = &case.ld;
                move || {
                    let mut last = vec![0u64; STRIPES];
                    let mut n = 0u64;
                    while is_on() {
                        n += 1;
                        let stripe = n as usize % STRIPES;
                        let at = ((stripe * 6 + pos) * BLOCK) as u64;
                        ld.write_at(at, &n.to_le_bytes().repeat(BLOCK / 8)).unwrap();
                        last[stripe] = n;
                    }
                    last
                }
            };
            let writers: Vec<_> = (0..5).map(|pos| s.spawn(writer(pos))).collect();
            s.spawn(|| {
                while is_on() {
                    let report = case.pool.scrub_sets(case.id, 0..1, &|_| false).unwrap();
                    assert!(report.mismatches.iter().all(|m| !m.repaired));
                }
            });
            // The last strip of each stripe is damaged and repaired all the time.
            let mut n = 0;
            while is_on() {
                n += 1;
                let stripe = n % STRIPES;
                case.damage(0, 5, stripe as u64 * BLOCK_SIZE, 1 + n as u8 % 200);
                let at = ((stripe * 6 + 5) * BLOCK) as u64;
                let mut got = vec![0; BLOCK];
                let result = case.ld.read_checked(at, &mut got, &whole).unwrap();
                assert_eq!(result, REPAIRED(1));
            }
            assert!(n > 100, "{n}");
            writers.into_iter().map(|w| w.join().unwrap()).collect()
        });
        case.assert_clean();
        for (pos, last) in last.iter().enumerate() {
            for (stripe, n) in last.iter().enumerate() {
                let mut got = vec![0; BLOCK];
                case.ld.read_at(((stripe * 6 + pos) * BLOCK) as u64, &mut got).unwrap();
                assert!(got == n.to_le_bytes().repeat(BLOCK / 8), "{pos} {stripe}");
            }
        }
    }

    #[test]
    fn says_where_a_block_is_on_the_disks() {
        for (disks, spec, members) in [
            (6, LdSpec::raid6(4, 1, 1, 0), 6),
            (8, LdSpec::raid5(3, 2, 2, 14), 4),
            (4, LdSpec::mirror(2, 2, 1, 0), 2),
        ] {
            let case = case(disks, spec);
            let want = data(300, 7);
            case.ld.write_at(0, &want).unwrap();
            for (at, content) in want.chunks_exact(BLOCK).enumerate() {
                let places = case.pool.places_on_disk(case.id, (at * BLOCK) as u64).unwrap();
                assert_eq!(places.len(), members);
                let mut its = 0;
                for place in &places {
                    let mut got = vec![0; BLOCK];
                    let file = std::fs::File::open(place.path.as_ref().unwrap()).unwrap();
                    std::os::unix::fs::FileExt::read_exact_at(&file, &mut got, place.offset).unwrap();
                    assert_eq!(got == content, place.is_it, "block {at}: {place:?}");
                    its += usize::from(place.is_it);
                }
                let is_mirror = places.iter().all(|place| !place.is_parity);
                assert_eq!(its, if is_mirror { members } else { 1 });
            }
        }
    }
}
