//! Pool::scrub_ld — periodic parity-verify + bad-chunklet quarantine.
//!
//! Walks every stripe in the LD and recomputes the expected parity / mirror
//! relationship from the live data. Where the comparison can pinpoint the
//! corrupt chunklet (e.g. RAID-5 parity disagrees with data → parity is the
//! suspect; RAID-6 P-only or Q-only mismatch), the offending chunklet is
//! marked `Bad` in its PD bitmap. After scrub, `Pool::rebuild_ld` will
//! treat those Bad chunklets like Failed members and route around them.
//!
//! Where the scrub finds a mismatch but cannot identify the culprit
//! (Mirror N=2, RAID-5 silent data corruption, RAID-6 P+Q both wrong), the
//! mismatch is logged in `ScrubReport::mismatches` and **no** Bad mark is
//! applied — the user must look at the report and decide.
//!
//! For Plain / Raid0, scrub is a no-op (no redundancy → no comparison possible).
//!
//! # Concurrency
//! Foreground IO, rebuilds and admin ops go on during a scrub. One batch at a time
//! is read under `io_lock.read()` and the stripe locks that writes take, like the
//! backfill of a rebuild. When the LD's members change in between, the scrub goes
//! on with the new ones. `manifest_lock` is taken only after each set, to persist its
//! `Bad` marks: a write that lost a member waits for that lock
//! (`Pool::record_missed_writes`), so it must not be held for a whole scrub.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::error::{ChunkletError, ChunkletResult};
use crate::ld::degrade::SuspectMember;
use crate::ld::descriptor::LdDescriptor;
use crate::ld::{compute_strip_bytes, gf256};
use crate::pd::PhysicalDisk;
use crate::pool::{LdRuntime, PdHealth, Pool};
use crate::types::{
    ChunkletState, LdId, LdMember, PdId, RaidLevel, CHUNKLET_HEADER_BYTES, CHUNKLET_SIZE,
};

/// What one stripe-lock acquisition covers; small for the reason given at
/// `rebuild::REBUILD_BATCH_BYTES`.
const SCRUB_BATCH_BYTES: u64 = 256 * 1024;
const CHUNKLET_USER_BYTES: u64 = CHUNKLET_SIZE - CHUNKLET_HEADER_BYTES;

#[derive(Clone, Debug)]
pub struct ScrubReport {
    pub ld_id: LdId,
    pub batches_checked: u64,
    pub mismatches: Vec<ScrubMismatch>,
    pub marked_bad: usize,
    /// Sets that scrub skipped because a redundancy member was missing
    /// (Failed PD or Bad chunklet). Without this counter, the scrub of a
    /// fully-degraded LD reads as "0 batches checked, 0 mismatches" — the
    /// operator can't tell whether the LD is healthy or just unscrubbable.
    pub sets_skipped_degraded: usize,
}

#[derive(Clone, Debug)]
pub struct ScrubMismatch {
    pub set_idx: usize,
    pub batch_offset: u64,
    pub kind: ScrubMismatchKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScrubMismatchKind {
    /// Mirror copies disagree. `divergent_count` says how many copies don't
    /// match the most-frequent value at this offset.
    MirrorDivergence {
        divergent_count: usize,
        total_copies: usize,
    },
    /// RAID-5 parity didn't equal XOR of data. Ambiguous: either parity or one
    /// data member may be corrupt, so scrub logs only and leaves quarantine to
    /// an operator or a stronger checksum layer.
    Raid5ParityMismatch,
    /// RAID-6: P didn't match (Q did). Marked the P chunklet Bad.
    Raid6P,
    /// RAID-6: Q didn't match (P did). Marked the Q chunklet Bad.
    Raid6Q,
    /// RAID-6: both P and Q mismatched. Cannot identify culprit; logged only.
    Raid6Both,
    /// Plain/Raid0 IO error during scrub (corruption surfacing as read error).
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
    skipped_degraded: bool,
    /// Culprits, by their place in the descriptor.
    bad: BTreeMap<usize, LdMember>,
}

impl Pool {
    /// Run a scrub pass on the LD. Returns a report summarizing checked
    /// batches and any mismatches; chunklets identified as the unique
    /// culprit are marked `Bad` in their PDs' bitmaps before returning.
    ///
    /// Scrub does NOT rebuild — the caller follows up with
    /// `Pool::rebuild_ld(ld_id)` to restore redundancy onto fresh chunklets.
    pub fn scrub_ld(&self, ld_id: LdId) -> ChunkletResult<ScrubReport> {
        let runtime = self
            .state
            .read()
            .ld_runtime
            .get(&ld_id)
            .cloned()
            .ok_or_else(|| ChunkletError::Invariant(format!("LD {} runtime not found", ld_id)))?;
        let mut target = self.scrub_target(ld_id, &runtime)?;
        let mut report = ScrubReport {
            ld_id,
            batches_checked: 0,
            mismatches: Vec::new(),
            marked_bad: 0,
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
        let sets = (target.desc.row_size as usize) * (target.desc.num_rows as usize);
        for set_idx in 0..sets {
            let found = self.scrub_set(&runtime, &mut target, set_idx)?;
            report.batches_checked += found.batches_checked;
            report.mismatches.extend(found.mismatches);
            report.sets_skipped_degraded += found.skipped_degraded as usize;
            report.marked_bad += self.commit_bad_marks(ld_id, &runtime, &found.bad)?;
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
    ) -> ChunkletResult<SetFindings> {
        let check = match target.desc.raid_level {
            RaidLevel::Mirror => check_mirror,
            RaidLevel::Raid5 => check_raid5,
            _ => check_raid6,
        };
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
            let _stripes = runtime.stripe_locks.write_keys(&keys);
            if !check(&members, set_idx, off, len as usize, &mut found)? {
                break;
            }
            off += len;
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
                    kind: ScrubMismatchKind::IoError(e.to_string()),
                });
            }
        }
        report.batches_checked += 1;
    }
}

// The checks of one batch. The caller holds its stripe locks. `Ok(false)` = done
// with this set.

/// Read all live copies and compare.
fn check_mirror(
    members: &[SetMember],
    set_idx: usize,
    off: u64,
    len: usize,
    found: &mut SetFindings,
) -> ChunkletResult<bool> {
    let mut copies: Vec<(Vec<u8>, &SetMember)> = Vec::with_capacity(members.len());
    for member in members {
        let (_, m, Some(pd)) = member else { continue };
        let mut buf = vec![0u8; len];
        if pd.read_chunklet_user(m.chunklet_index, off, &mut buf).is_ok() {
            copies.push((buf, member));
        }
    }
    found.batches_checked += 1;
    if copies.len() < 2 {
        // Need at least 2 alive copies to compare.
        found.skipped_degraded |= off == 0;
        return Ok(true);
    }
    // Find the most common value pattern (by byte equality).
    let votes = |copy: &[u8]| copies.iter().filter(|(other, _)| other == copy).count();
    let (majority, max) = copies
        .iter()
        .map(|(copy, _)| (copy, votes(copy)))
        .rev()
        .max_by_key(|(_, votes)| *votes)
        .expect("two copies");
    let divergent: Vec<&SetMember> = copies
        .iter()
        .filter(|(copy, _)| copy != majority)
        .map(|(_, member)| *member)
        .collect();
    if divergent.is_empty() {
        return Ok(true);
    }
    found.mismatches.push(ScrubMismatch {
        set_idx,
        batch_offset: off,
        kind: ScrubMismatchKind::MirrorDivergence {
            divergent_count: divergent.len(),
            total_copies: copies.len(),
        },
    });
    // Mark only when one byte pattern has a strict majority. A 2-vs-2 split in a
    // 4-way mirror is ambiguous, just like N=2.
    if max > copies.len() / 2 {
        found.bad.extend(divergent.iter().map(|(i, m, _)| (*i, *m)));
    }
    Ok(true)
}

/// Read every member of the set, data first. `None` if one is dead or out of date:
/// rebuild handles those. That is counted, so the report distinguishes "scrub clean" from "scrub
/// couldn't run".
fn read_whole_set(
    members: &[SetMember],
    off: u64,
    len: usize,
    found: &mut SetFindings,
) -> ChunkletResult<Option<Vec<Vec<u8>>>> {
    let usable = |(_, m, pd): &SetMember| {
        pd.as_ref().is_some_and(|pd| pd.is_up_to_date(m.chunklet_index))
    };
    if !members.iter().all(usable) {
        found.skipped_degraded = true;
        return Ok(None);
    }
    let mut strips = Vec::with_capacity(members.len());
    for (_, m, pd) in members {
        let mut buf = vec![0u8; len];
        let pd = pd.as_ref().expect("checked above");
        pd.read_chunklet_user(m.chunklet_index, off, &mut buf)?;
        strips.push(buf);
    }
    found.batches_checked += 1;
    Ok(Some(strips))
}

fn check_raid5(
    members: &[SetMember],
    set_idx: usize,
    off: u64,
    len: usize,
    found: &mut SetFindings,
) -> ChunkletResult<bool> {
    let Some(strips) = read_whole_set(members, off, len, found)? else {
        return Ok(false);
    };
    let mut sum = vec![0u8; len];
    for strip in &strips {
        xor_into(&mut sum, strip);
    }
    if sum.iter().all(|b| *b == 0) {
        return Ok(true);
    }
    found.mismatches.push(ScrubMismatch {
        set_idx,
        batch_offset: off,
        kind: ScrubMismatchKind::Raid5ParityMismatch,
    });
    // RAID-5 cannot identify the bad member from parity mismatch alone. Skip the
    // rest of this set after logging the first mismatch, but do not mark anything
    // Bad.
    Ok(false)
}

fn check_raid6(
    members: &[SetMember],
    set_idx: usize,
    off: u64,
    len: usize,
    found: &mut SetFindings,
) -> ChunkletResult<bool> {
    let Some(strips) = read_whole_set(members, off, len, found)? else {
        return Ok(false);
    };
    let k = strips.len() - 2;
    let mut p = vec![0u8; len];
    let mut q = vec![0u8; len];
    for (pos, strip) in strips[..k].iter().enumerate() {
        xor_into(&mut p, strip);
        gf256::mul_xor_into(&mut q, strip, gf256::g_pow(pos));
    }
    let (kind, culprit) = match (p == strips[k], q == strips[k + 1]) {
        (true, true) => return Ok(true),
        (false, true) => (ScrubMismatchKind::Raid6P, Some(&members[k])),
        (true, false) => (ScrubMismatchKind::Raid6Q, Some(&members[k + 1])),
        // Ambiguous: log only.
        (false, false) => (ScrubMismatchKind::Raid6Both, None),
    };
    found.mismatches.push(ScrubMismatch {
        set_idx,
        batch_offset: off,
        kind,
    });
    found.bad.extend(culprit.map(|(i, m, _)| (*i, *m)));
    // Nothing more to learn once both parities are to be replaced.
    Ok(found.bad.len() < 2)
}

fn xor_into(sum: &mut [u8], strip: &[u8]) {
    for (s, b) in sum.iter_mut().zip(strip) {
        *s ^= b;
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
