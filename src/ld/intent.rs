//! Which stripes of the RAID5/6 LDs are being written, on disk before the write begins.
//!
//! A crash in the middle of a write leaves a stripe of which some members are new and others
//! old. Its parity is wrong then, for data as well that the write had nothing to do with, and
//! nobody notices before a disk is lost and that data is computed from it. So a write first
//! puts down which stripes it is for. The next open looks at those and makes their parity fit
//! (`pool::resync`). To look at all stripes takes a day.
//!
//! # On disk
//! Every PD has an area of [`SLOTS`] slots in its reserved head. A record takes one slot, on
//! one PD more than the LD can lose. Nothing is written when the write is done: the slot is
//! used again by a later one. A record says instead which is the oldest that was not done when
//! it was written, so the newest one tells which of all those found still count ([`current`]).
//! One that a crash cut short fails its CRC. The write it was for had not begun.
//!
//! # A record outlives its write
//! - when the write failed, and nobody knows what is in the stripes ([`WriteIntent::finish`]);
//! - when it left out a member, until it is on disk that this one missed it: after a crash
//!   before that it would be back as a good one, with what it had (`Pool::settle_rechecks`);
//! - when an open cannot tell or not repair all, because members are missing;
//! - in any case until the disks have been told to flush, if their cache forgets. That is done
//!   for many records together. While one does not flush, nothing becomes free, and once all
//!   slots are taken no write begins.
//!
//! When many are kept for an LD, one that has all its stripes takes their place
//! (`Pool::merge_records`). Some slots are only for that.
//!
//! # Concurrency
//! A writer holds the locks of its stripes and waits for a free slot. Those who have one wait
//! for nobody but the disks, and a writer takes all its slots at once. `state` is a leaf lock.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Instant;

use parking_lot::{Condvar, Mutex};

use crate::error::{ChunkletError, ChunkletResult};
use crate::io::backend::{submit_strip_writes_detailed, StripWrite};
use crate::io::{with_io_class, AlignedBuf, IoClass};
use crate::ld::LdDescriptor;
use crate::pd::{PhysicalDisk, INTENT_AREA};
use crate::pool::Pool;
use crate::types::{LdId, PdId, PoolId, BLOCK_SIZE, WRITE_INTENT_BYTES};
use crate::write_path as wp;

const SLOT_BYTES: usize = 32 << 10;
pub(crate) const SLOTS: usize = WRITE_INTENT_BYTES as usize / SLOT_BYTES;
/// Writes leave so many free, for records that take the place of others.
const RESERVED: usize = SLOTS / 16;
/// So many can be kept for later at most, or the writers would run out of slots.
const MAX_KEPT: usize = SLOTS / 2 - RESERVED;
/// The disks are flushed when so many wait for it.
const FLUSH_AT: usize = SLOTS / 4;
/// Those kept for one LD are merged when they are more than this.
/// See [`WriteIntents::ld_to_merge`].
const MERGE_AT: usize = SLOTS / 8;
/// Of one write. With the others all kept or waiting for a flush, so many become free.
const MAX_PER_WRITE: usize = SLOTS - RESERVED - MAX_KEPT - FLUSH_AT;
/// A write to more stripes than this does not wait for others to have the disks flushed. An
/// open would have to read them all.
const MANY_STRIPES: u64 = 4096;

/// So many more records than were found can have been written, on PDs that are missing.
const SEQ_ROOM: u64 = 1 << 32;

/// Of a record: RAID6 can lose two PDs.
const MOST_COPIES: usize = 3;

const MAGIC: &[u8; 8] = b"ONYXWIN1";
const HEADER_BYTES: usize = 64;
const RUN_BYTES: usize = 12;
const CRC_BYTES: usize = 4;
const MAX_RUNS: usize = (SLOT_BYTES - HEADER_BYTES - CRC_BYTES) / RUN_BYTES;

/// Stripes that follow each other in one set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Run {
    pub set_idx: u32,
    pub first: u32,
    pub count: u32,
}

impl Run {
    /// As the keys of the stripe locks.
    pub fn stripes(&self) -> impl Iterator<Item = u64> {
        let set = (self.set_idx as u64) << 32;
        (self.first as u64..self.first as u64 + self.count as u64).map(move |n| set | n)
    }
}

pub(crate) fn runs_of(stripes: &[u64]) -> Vec<Run> {
    let mut sorted = stripes.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    let mut runs: Vec<Run> = Vec::new();
    for key in sorted {
        let (set_idx, stripe) = ((key >> 32) as u32, key as u32);
        match runs.last_mut() {
            Some(run) if run.set_idx == set_idx && run.first + run.count == stripe => {
                run.count += 1
            }
            _ => runs.push(Run { set_idx, first: stripe, count: 1 }),
        }
    }
    runs
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Record {
    pub seq: u64,
    /// The first that was not done.
    pub oldest: u64,
    pub ld: LdId,
    pub runs: Vec<Run>,
}

impl Record {
    fn encode(&self, pool: PoolId) -> ChunkletResult<AlignedBuf> {
        let used = HEADER_BYTES + self.runs.len() * RUN_BYTES + CRC_BYTES;
        let mut buf = AlignedBuf::new(used.next_multiple_of(BLOCK_SIZE as usize))?;
        let out = buf.as_mut_slice();
        out[..8].copy_from_slice(MAGIC);
        out[8..12].copy_from_slice(&(self.runs.len() as u32).to_le_bytes());
        out[16..24].copy_from_slice(&self.seq.to_le_bytes());
        out[24..32].copy_from_slice(&self.oldest.to_le_bytes());
        out[32..48].copy_from_slice(&pool.to_bytes());
        out[48..64].copy_from_slice(&self.ld.to_bytes());
        for (run, out) in self.runs.iter().zip(out[HEADER_BYTES..].chunks_exact_mut(RUN_BYTES)) {
            out[..4].copy_from_slice(&run.set_idx.to_le_bytes());
            out[4..8].copy_from_slice(&run.first.to_le_bytes());
            out[8..].copy_from_slice(&run.count.to_le_bytes());
        }
        let crc = crc32c::crc32c(&out[..used - CRC_BYTES]);
        out[used - CRC_BYTES..used].copy_from_slice(&crc.to_le_bytes());
        Ok(buf)
    }

    /// `None` for anything but a whole record of this pool.
    fn decode(slot: &[u8], pool: PoolId) -> Option<Self> {
        let u32_at = |at: usize| u32::from_le_bytes(slot[at..at + 4].try_into().expect("4 bytes"));
        let u64_at = |at: usize| u64::from_le_bytes(slot[at..at + 8].try_into().expect("8 bytes"));
        let uuid_at = |at: usize| -> [u8; 16] { slot[at..at + 16].try_into().expect("16 bytes") };
        let runs = u32_at(8) as usize;
        if &slot[..8] != MAGIC || runs > MAX_RUNS || PoolId::from_bytes(uuid_at(32)) != pool {
            return None;
        }
        let crc_at = HEADER_BYTES + runs * RUN_BYTES;
        if crc32c::crc32c(&slot[..crc_at]) != u32_at(crc_at) {
            return None;
        }
        let run = |i: usize| {
            let at = HEADER_BYTES + i * RUN_BYTES;
            Run { set_idx: u32_at(at), first: u32_at(at + 4), count: u32_at(at + 8) }
        };
        Some(Self {
            seq: u64_at(16),
            oldest: u64_at(24),
            ld: LdId::from_bytes(uuid_at(48)),
            runs: (0..runs).map(run).collect(),
        })
    }
}

/// Of the records found on the PDs, by slot, those of writes that may not have been done.
fn current(mut found: Vec<(u16, Record)>) -> Vec<(u16, Record)> {
    let Some(newest) = found.iter().map(|(_, r)| r.seq).max() else {
        return found;
    };
    // Two can be the newest: a PD that was away counted on its own.
    let oldest = found.iter().filter(|(_, r)| r.seq == newest).map(|(_, r)| r.oldest).min();
    let oldest = oldest.expect("there is a newest");
    found.retain(|(_, r)| r.seq >= oldest);
    found.sort_by_key(|(slot, r)| (r.seq, *slot));
    found.dedup();
    found
}

type Slot = (u64, u16);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Kept {
    slot: Slot,
    /// Of whose stripes `FaultReporter` knows what is left to look at. `None`: nobody knows, and
    /// it stays until the next open.
    ld: Option<LdId>,
}

struct State {
    next_seq: u64,
    /// The last one is taken first, so that few are in use.
    free: Vec<u16>,
    /// Of writes that run, by `seq`.
    running: BTreeMap<u64, u16>,
    /// Nobody has to look at their stripes, but that may be only in the cache of a disk.
    unflushed: Vec<Slot>,
    /// Of stripes that somebody has to look at, oldest first.
    kept: Vec<Kept>,
    /// All that was found is kept until it is merged.
    is_loading: bool,
}

impl State {
    fn oldest(&self) -> u64 {
        let running = self.running.keys().next().copied();
        let unflushed = self.unflushed.iter().map(|(seq, _)| *seq).min();
        let kept = self.kept.iter().map(|kept| kept.slot.0).min();
        [running, unflushed, kept].into_iter().flatten().min().unwrap_or(self.next_seq)
    }
}

/// One for the pool, shared by its LDs.
pub(crate) struct WriteIntents {
    on: AtomicBool,
    state: Mutex<State>,
    freed: Condvar,
    pool: OnceLock<Weak<Pool>>,
}

impl Default for WriteIntents {
    fn default() -> Self {
        Self {
            on: AtomicBool::new(true),
            state: Mutex::new(State {
                next_seq: 1,
                free: (0..SLOTS as u16).rev().collect(),
                running: BTreeMap::new(),
                unflushed: Vec::new(),
                kept: Vec::new(),
                is_loading: false,
            }),
            freed: Condvar::new(),
            pool: OnceLock::new(),
        }
    }
}

impl WriteIntents {
    /// Until then nothing is put down: an LD handle without a pool.
    pub fn attach(&self, pool: Weak<Pool>) {
        let _ = self.pool.set(pool);
    }

    pub fn is_on(&self) -> bool {
        self.on.load(Ordering::Relaxed)
    }

    pub fn set_on(&self, on: bool) {
        self.on.store(on, Ordering::Relaxed);
    }

    /// Put down that `stripes` of the LD, whose locks the caller holds, are about to be
    /// written. `pds` have good data of the set of the first one.
    pub fn begin(
        &self,
        desc: &LdDescriptor,
        pds: Vec<Arc<PhysicalDisk>>,
        stripes: &[u64],
    ) -> ChunkletResult<WriteIntent<'_>> {
        self.put_down(desc, pds, stripes, RESERVED)
    }

    /// [`Self::begin`] for a record that takes the place of others.
    pub fn begin_merged(
        &self,
        desc: &LdDescriptor,
        pds: Vec<Arc<PhysicalDisk>>,
        stripes: &[u64],
    ) -> ChunkletResult<WriteIntent<'_>> {
        self.put_down(desc, pds, stripes, 0)
    }

    fn put_down(
        &self,
        desc: &LdDescriptor,
        pds: Vec<Arc<PhysicalDisk>>,
        stripes: &[u64],
        leave: usize,
    ) -> ChunkletResult<WriteIntent<'_>> {
        let mut intent = WriteIntent { log: self, ld: desc.id, slots: Vec::new(), stripes: 0 };
        let pool = self.pool.get().and_then(Weak::upgrade);
        let Some(pool) = pool.filter(|_| self.is_on() && !stripes.is_empty()) else {
            return Ok(intent);
        };
        let started = Instant::now();
        let copies = desc.raid_level.tolerance(desc.set_size as usize) + 1;
        let runs = runs_of(stripes);
        let parts: Vec<_> = runs.chunks(MAX_RUNS).collect();
        let (slots, oldest) = self.take(parts.len(), leave)?;
        intent.slots = slots;
        intent.stripes = stripes.len() as u64;
        let mut records = intent.slots.iter().zip(parts);
        let written = records.try_for_each(|((seq, slot), runs)| {
            let record = Record { seq: *seq, oldest, ld: desc.id, runs: runs.to_vec() };
            write_copies(&record.encode(pool.id())?, *slot, &pds, copies)
        });
        if let Err(e) = written {
            // The stripes are as they were.
            intent.finish(true);
            return Err(e);
        }
        wp::add(&wp::INTENT_CALLS, 1);
        wp::record_since(&wp::INTENT_NS, started);
        Ok(intent)
    }

    /// Put down that nothing is being written, for as long as nobody begins: the next open has
    /// nothing to look at then but what is kept.
    pub fn note_idle(&self) -> ChunkletResult<()> {
        let Some(pool) = self.pool.get().and_then(Weak::upgrade) else {
            return Ok(());
        };
        // Or those that wait for it would count.
        self.flush();
        let (slots, oldest) = self.take(1, 0)?;
        let (seq, slot) = slots[0];
        let record = Record { seq, oldest, ld: LdId::nil(), runs: Vec::new() };
        let encoded = record.encode(pool.id());
        let written = encoded.and_then(|r| write_copies(&r, slot, &pool.pds_in_use(), MOST_COPIES));
        self.done(slots, 0);
        written
    }

    /// `n` free slots, each with its `seq`, and the first record that is not done. `leave` others
    /// stay free.
    fn take(&self, n: usize, leave: usize) -> ChunkletResult<(Vec<Slot>, u64)> {
        if n > MAX_PER_WRITE {
            let what = format!("a write to too many places at once: {n} records");
            return Err(ChunkletError::Invariant(what));
        }
        let mut state = self.state.lock();
        while state.free.len() < n + leave {
            wp::add(&wp::INTENT_WAITS, 1);
            if state.unflushed.is_empty() {
                self.freed.wait(&mut state);
                continue;
            }
            drop(state);
            if !self.flush() {
                // To wait for it to be out of use would keep it in use: that needs the locks
                // that the caller has.
                let what = "no write can begin: a PD failed to flush its cache";
                return Err(ChunkletError::Invariant(what.into()));
            }
            state = self.state.lock();
        }
        let mut slots = Vec::with_capacity(n);
        for _ in 0..n {
            let slot = state.free.pop().expect("there are enough");
            let seq = state.next_seq;
            state.next_seq += 1;
            state.running.insert(seq, slot);
            slots.push((seq, slot));
        }
        let oldest = state.oldest();
        Ok((slots, oldest))
    }

    /// The stripes of these records are as they should be, on all disks.
    fn done(&self, slots: Vec<Slot>, stripes: u64) {
        let needs_flush = !self.pds_to_flush().is_empty();
        let mut state = self.state.lock();
        for (seq, _) in &slots {
            state.running.remove(seq);
        }
        state.unflushed.extend(slots);
        let can_wait = state.unflushed.len() < FLUSH_AT && stripes < MANY_STRIPES;
        drop(state);
        if needs_flush && can_wait {
            // Who waits for a slot has them flushed.
            self.freed.notify_all();
        } else {
            self.flush();
        }
    }

    /// Have the disks flushed, and free the slots that wait for that. `false` if one does not.
    fn flush(&self) -> bool {
        // First these: what they are for can be on a disk that is new.
        let flushed = self.state.lock().unflushed.clone();
        let pds = self.pds_to_flush();
        let mut lost: Vec<_> = pds.iter().filter(|pd| pd.check_cache().is_err()).collect();
        if lost.is_empty() {
            lost = pds.iter().filter(|pd| pd.sync().is_err()).collect();
        }
        if !lost.is_empty() {
            if let Some(pool) = self.pool.get().and_then(Weak::upgrade) {
                pool.report_lost_caches(lost.iter().map(|pd| pd.pd_id()));
            }
            return false;
        }
        let mut state = self.state.lock();
        // Somebody else can have done the same.
        let (gone, rest): (Vec<_>, Vec<_>) =
            std::mem::take(&mut state.unflushed).into_iter().partition(|s| flushed.contains(s));
        state.unflushed = rest;
        self.free(&mut state, gone);
        true
    }

    /// Those in `gone` are in none of the lists any more.
    fn free(&self, state: &mut State, gone: Vec<Slot>) {
        // After an open, two can be in the same slot of different PDs.
        let kept = state.kept.iter().map(|kept| kept.slot.1);
        let used: BTreeSet<u16> = kept.chain(state.unflushed.iter().map(|s| s.1)).collect();
        let slots: BTreeSet<u16> = gone.into_iter().map(|s| s.1).collect();
        state.free.extend(slots.difference(&used));
        self.freed.notify_all();
    }

    fn pds_to_flush(&self) -> Vec<Arc<PhysicalDisk>> {
        let pool = self.pool.get().and_then(Weak::upgrade);
        let pds = pool.map_or(Vec::new(), |pool| pool.pds_that_can_be_back());
        pds.into_iter().filter(|pd| pd.sync_required()).collect()
    }

    fn keep(&self, slots: Vec<Slot>, ld: Option<LdId>) {
        let mut state = self.state.lock();
        for (seq, _) in &slots {
            state.running.remove(seq);
        }
        state.kept.extend(slots.into_iter().map(|slot| Kept { slot, ld }));
        self.give_up_some(&mut state);
    }

    fn give_up_some(&self, state: &mut State) {
        let too_many = state.kept.len().saturating_sub(MAX_KEPT);
        if too_many == 0 || state.is_loading {
            return;
        }
        state.kept.sort_unstable_by_key(|kept| (kept.ld.is_some(), kept.slot.0));
        let given_up: Vec<_> = state.kept.drain(..too_many).map(|kept| kept.slot).collect();
        tracing::error!("no room to remember more stripes whose parity is not reliable");
        self.free(state, given_up);
    }

    /// The next [`Self::flush`] frees them.
    fn release_those(&self, which: impl Fn(&Kept) -> bool) {
        let mut state = self.state.lock();
        let all = std::mem::take(&mut state.kept);
        let (gone, kept): (Vec<_>, _) = all.into_iter().partition(which);
        state.kept = kept;
        state.unflushed.extend(gone.iter().map(|kept| kept.slot));
        self.freed.notify_all();
    }

    /// No stripe of the LD needs to be looked at any more.
    pub fn forget(&self, ld: LdId) {
        self.release_those(|kept| kept.ld == Some(ld));
    }

    /// Another record has all that is left to look at of what these had.
    pub fn forget_these(&self, these: &[Kept]) {
        self.release_those(|kept| these.contains(kept));
    }

    pub fn kept_for(&self, ld: LdId) -> Vec<Kept> {
        let state = self.state.lock();
        state.kept.iter().filter(|kept| kept.ld == Some(ld)).copied().collect()
    }

    /// Whether [`Self::begin_merged`] can put down so many stripes and does not wait.
    pub fn has_room(&self, stripes: &[u64]) -> bool {
        let need = runs_of(stripes).len().div_ceil(MAX_RUNS);
        self.is_on() && need <= self.state.lock().free.len().min(MAX_PER_WRITE)
    }

    /// The LD that has the most records, if they had better be merged.
    pub fn ld_to_merge(&self) -> Option<LdId> {
        let state = self.state.lock();
        let mut by_ld: BTreeMap<LdId, usize> = BTreeMap::new();
        for ld in state.kept.iter().filter_map(|kept| kept.ld) {
            *by_ld.entry(ld).or_default() += 1;
        }
        let most = by_ld.into_iter().max_by_key(|(_, n)| *n);
        let enough = if state.kept.len() > MAX_KEPT / 2 { 1 } else { MERGE_AT };
        most.filter(|(_, n)| *n > enough).map(|(ld, _)| ld)
    }

    /// The records that count after a crash. They are kept until [`Self::forget`]. The caller
    /// merges them, and then calls [`Self::loaded`].
    pub fn load(&self, pool: PoolId, pds: &[Arc<PhysicalDisk>]) -> Vec<Record> {
        let mut found = Vec::new();
        std::thread::scope(|s| {
            let read = |pd: &Arc<PhysicalDisk>| {
                let pd = pd.clone();
                s.spawn(move || read_slots(&pd, pool))
            };
            let readers: Vec<_> = pds.iter().map(read).collect();
            for (reader, pd) in readers.into_iter().zip(pds) {
                match reader.join().expect("no panic") {
                    Ok(records) => found.extend(records),
                    // The other copies are on other PDs.
                    Err(e) => tracing::warn!("PD {}: no write intents: {}", pd.pd_id(), e),
                }
            }
        });
        let found = current(found);
        let mut state = self.state.lock();
        // A PD that is missing can have later ones. If it comes back they must not count more
        // than those from now on.
        state.next_seq = found.last().map_or(0, |(_, newest)| newest.seq) + SEQ_ROOM;
        let slots: BTreeSet<u16> = found.iter().map(|(slot, _)| *slot).collect();
        state.free.retain(|slot| !slots.contains(slot));
        let kept = |(slot, r): &(u16, Record)| Kept { slot: (r.seq, *slot), ld: Some(r.ld) };
        state.kept.extend(found.iter().map(kept));
        state.is_loading = true;
        found.into_iter().map(|(_, record)| record).collect()
    }

    pub fn loaded(&self) {
        let mut state = self.state.lock();
        state.is_loading = false;
        self.give_up_some(&mut state);
        drop(state);
        self.flush();
    }

    #[cfg(test)]
    pub fn kept(&self) -> usize {
        self.state.lock().kept.len()
    }
}

/// Write the record to its slot on so many of `pds`, or on all if there are fewer. Each slot has
/// its favourites, so that a record is mostly gone from everywhere once its slot is used again.
/// Fails if none takes it.
fn write_copies(
    record: &AlignedBuf,
    slot: u16,
    pds: &[Arc<PhysicalDisk>],
    wanted: usize,
) -> ChunkletResult<()> {
    let rank = |pd: &Arc<PhysicalDisk>| (pd.is_unreliable(), rank_of(pd.pd_id(), slot));
    let mut pds: Vec<_> = pds.iter().collect();
    pds.sort_by_cached_key(|pd| rank(pd));
    let (mut copies, mut error) = (0, None);
    while copies < wanted && !pds.is_empty() {
        let now: Vec<_> = pds.drain(..(wanted - copies).min(pds.len())).collect();
        let ops: Vec<StripWrite> = now
            .iter()
            .map(|pd| StripWrite {
                pd: (*pd).clone(),
                chunklet_index: INTENT_AREA,
                in_chunklet_off: slot as u64 * SLOT_BYTES as u64,
                data: record.as_slice(),
            })
            .collect();
        let written = with_io_class(IoClass::DrainMeta, || submit_strip_writes_detailed(&ops));
        for (result, pd) in written.into_iter().zip(now) {
            match result.and_then(|()| pd.sync()) {
                Ok(()) => copies += 1,
                Err(e) => error = Some(e),
            }
        }
    }
    wp::add(&wp::INTENT_BYTES, (copies * record.len()) as u64);
    match error {
        Some(e) if copies == 0 => Err(e),
        None if copies == 0 => Err(ChunkletError::Invariant("a write to a set without PDs".into())),
        _ => Ok(()),
    }
}

fn rank_of(pd: PdId, slot: u16) -> u32 {
    crc32c::crc32c_append(crc32c::crc32c(&slot.to_le_bytes()), &pd.to_bytes())
}

fn read_slots(pd: &PhysicalDisk, pool: PoolId) -> ChunkletResult<Vec<(u16, Record)>> {
    const AT_ONCE: usize = 1 << 20;
    let mut buf = AlignedBuf::new(AT_ONCE)?;
    let mut found = Vec::new();
    for first in (0..SLOTS).step_by(AT_ONCE / SLOT_BYTES) {
        pd.read_intent_area(first as u64 * SLOT_BYTES as u64, buf.as_mut_slice())?;
        for (i, slot) in buf.as_slice().chunks_exact(SLOT_BYTES).enumerate() {
            found.extend(Record::decode(slot, pool).map(|r| ((first + i) as u16, r)));
        }
    }
    Ok(found)
}

/// The write that a record was put down for. Dropped without [`Self::finish`], by a panic, the
/// record is kept until the next open.
#[must_use = "the record is kept when this is dropped"]
pub(crate) struct WriteIntent<'a> {
    log: &'a WriteIntents,
    pub ld: LdId,
    slots: Vec<Slot>,
    stripes: u64,
}

impl WriteIntent<'_> {
    /// `is_good`: the parity of all the stripes fits their data, and will after a crash. If not,
    /// the caller has them in `FaultReporter::torn` or `recheck` already, for
    /// [`WriteIntents::forget`] to wait for that.
    pub fn finish(mut self, is_good: bool) {
        let slots = std::mem::take(&mut self.slots);
        match (slots.is_empty(), is_good) {
            (true, _) => {}
            (_, true) => self.log.done(slots, self.stripes),
            (_, false) => self.log.keep(slots, Some(self.ld)),
        }
    }
}

impl Drop for WriteIntent<'_> {
    fn drop(&mut self) {
        let slots = std::mem::take(&mut self.slots);
        if !slots.is_empty() {
            self.log.keep(slots, None);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(seq: u64, oldest: u64, runs: usize) -> Record {
        let run = |i| Run { set_idx: i, first: 7 * i, count: i + 1 };
        Record { seq, oldest, ld: LdId::new_v4(), runs: (0..runs as u32).map(run).collect() }
    }

    #[test]
    fn a_record_reads_back_and_a_damaged_one_does_not() {
        let pool = PoolId::new_v4();
        for runs in [1, 2, 334, 335, 336, MAX_RUNS] {
            let r = record(5, 3, runs);
            let mut slot = vec![0xAA; SLOT_BYTES];
            let buf = r.encode(pool).unwrap();
            assert_eq!(buf.len() % 4096, 0);
            slot[..buf.len()].copy_from_slice(buf.as_slice());
            assert_eq!(Record::decode(&slot, pool), Some(r));
            assert_eq!(Record::decode(&slot, PoolId::new_v4()), None);
            let used = HEADER_BYTES + runs * RUN_BYTES + CRC_BYTES;
            for at in [0, 8, 17, 30, 50, HEADER_BYTES, used - 1] {
                slot[at] ^= 1;
                assert_eq!(Record::decode(&slot, pool), None, "byte {at}");
                slot[at] ^= 1;
            }
        }
        assert_eq!(Record::decode(&vec![0; SLOT_BYTES], pool), None);
        assert_eq!(Record::decode(&vec![0xFF; SLOT_BYTES], pool), None);
    }

    #[test]
    fn stripes_that_follow_each_other_are_one_run() {
        let set = |set: u64, stripe: u64| set << 32 | stripe;
        let stripes = [set(1, 5), set(0, 9), set(1, 4), set(0, 8), set(1, 7), set(1, 5)];
        let runs = runs_of(&stripes);
        let run = |set_idx, first, count| Run { set_idx, first, count };
        assert_eq!(runs, [run(0, 8, 2), run(1, 4, 2), run(1, 7, 1)]);
        let back: Vec<_> = runs.iter().flat_map(Run::stripes).collect();
        assert_eq!(back, [set(0, 8), set(0, 9), set(1, 4), set(1, 5), set(1, 7)]);
    }

    #[test]
    fn only_what_was_not_done_counts() {
        assert_eq!(current(Vec::new()), []);
        let r = |seq, oldest| record(seq, oldest, 1);
        let (a, b, c, d) = (r(3, 1), r(5, 5), r(7, 5), r(9, 7));
        let found = vec![(1, c.clone()), (0, d.clone()), (2, a), (1, c.clone()), (3, b)];
        assert_eq!(current(found), [(1, c), (0, d)]);
        // Of two that are the newest, the more careful one.
        let (old, x, y) = (r(4, 4), r(9, 9), r(9, 4));
        let found = vec![(0, old.clone()), (1, x.clone()), (2, y.clone())];
        assert_eq!(current(found), [(0, old), (1, x), (2, y)]);
    }

    #[test]
    fn a_slot_is_used_again_when_its_write_is_done_and_not_when_it_failed() {
        let log = WriteIntents::default();
        let ld = LdId::new_v4();
        let (a, oldest) = log.take(1, 0).unwrap();
        assert_eq!((a[0].0, oldest), (1, 1));
        let (b, oldest) = log.take(2, 0).unwrap();
        assert_eq!((b[0].0, b[1].0, oldest), (2, 3, 1));
        log.done(a.clone(), 1);
        let (c, oldest) = log.take(1, 0).unwrap();
        assert_eq!((c[0].1, oldest), (a[0].1, 2), "the slot of the first, which is done");
        log.keep(b, Some(ld));
        log.done(c, 1);
        assert_eq!(log.take(1, 0).unwrap().1, 2, "one that is kept still counts");
        log.forget(LdId::new_v4());
        assert_eq!(log.kept(), 2);
        log.forget(ld);
        assert_eq!((log.kept(), log.take(1, 0).unwrap().1), (0, 2), "nor before a flush");
        assert!(log.flush());
        assert_eq!(log.take(1, 0).unwrap().1, 5);
        assert!(log.take(MAX_PER_WRITE + 1, 0).is_err());
    }

    #[test]
    fn failed_writes_do_not_use_up_the_slots() {
        let log = WriteIntents::default();
        for _ in 0..3 * SLOTS {
            let (slots, _) = log.take(1, 0).unwrap();
            log.keep(slots, Some(LdId::new_v4()));
        }
        assert_eq!(log.kept(), MAX_KEPT);
        let (_, oldest) = log.take(1, 0).unwrap();
        assert_eq!(oldest, (3 * SLOTS - MAX_KEPT) as u64 + 1, "the oldest were given up");
        assert_eq!(log.state.lock().free.len(), SLOTS - MAX_KEPT - 1);
    }

    #[test]
    fn a_slot_with_two_records_is_free_when_both_are_forgotten() {
        let log = WriteIntents::default();
        let (slots, _) = log.take(1, 0).unwrap();
        let (a, b, slot) = (LdId::new_v4(), LdId::new_v4(), slots[0].1);
        log.keep(slots, Some(a));
        log.keep(vec![(99, slot)], Some(b));
        log.forget(a);
        assert!(log.flush());
        assert_eq!((log.kept(), log.state.lock().free.contains(&slot)), (1, false));
        log.forget_these(&log.kept_for(b));
        assert!(log.flush());
        assert_eq!((log.kept(), log.state.lock().free.contains(&slot)), (0, true));
        assert_eq!(log.state.lock().free.len(), SLOTS);
    }

    #[test]
    fn records_are_merged_when_the_pool_has_many_and_not_only_the_ld() {
        let log = WriteIntents::default();
        let lds: Vec<LdId> = (0..MAX_KEPT / MERGE_AT + 1).map(|_| LdId::new_v4()).collect();
        let keep = |ld: LdId| log.keep(log.take(1, 0).unwrap().0, Some(ld));
        (0..MERGE_AT).for_each(|_| keep(lds[0]));
        assert_eq!(log.ld_to_merge(), None);
        keep(lds[0]);
        assert_eq!(log.ld_to_merge(), Some(lds[0]));
        log.forget(lds[0]);
        lds.iter().for_each(|ld| (0..MERGE_AT / 2).for_each(|_| keep(*ld)));
        let to_merge = log.ld_to_merge();
        assert_eq!(to_merge.is_some(), log.kept() > MAX_KEPT / 2);
        // One each is as few as it gets.
        lds.iter().for_each(|ld| log.forget(*ld));
        (0..MAX_KEPT).for_each(|_| keep(LdId::new_v4()));
        assert_eq!(log.ld_to_merge(), None);
    }

    #[test]
    fn what_was_found_is_not_given_up_before_it_was_merged() {
        let log = WriteIntents::default();
        log.state.lock().is_loading = true;
        (0..MAX_KEPT + 5).for_each(|_| log.keep(log.take(1, 0).unwrap().0, Some(LdId::new_v4())));
        assert_eq!(log.kept(), MAX_KEPT + 5);
        log.loaded();
        assert_eq!(log.kept(), MAX_KEPT);
    }

    #[test]
    fn a_writer_waits_for_a_slot() {
        let log = WriteIntents::default();
        let mut held: Vec<_> = (0..SLOTS - 1).map(|_| log.take(1, 0).unwrap().0).collect();
        std::thread::scope(|s| {
            let waiting = s.spawn(|| log.take(1, 2).unwrap().0);
            for _ in 0..2 {
                std::thread::sleep(std::time::Duration::from_millis(20));
                assert!(!waiting.is_finished());
                log.done(held.pop().unwrap(), 1);
            }
            assert_eq!(waiting.join().unwrap().len(), 1);
        });
    }
}
