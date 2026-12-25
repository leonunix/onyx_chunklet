//! Returned-disk reintegration (Wipe strategy) + failed-PD retirement.
//!
//! # The gap this closes
//!
//! The fault→isolate→rebuild chain migrates a failed PD's members onto spares on
//! surviving PDs, but leaves the pool one member short: the failed slot lingers
//! as a `Failed` tombstone (present-but-flagged after `mark_pd_failed`, or absent
//! after `open_with_missing`), and a physically-returning disk has had no online
//! way back short of `chunklet-init --force` (destroy + rebuild the whole pool).
//!
//! These operations close it, all of them online:
//!
//! - [`Pool::reintegrate_wipe`] — a returned disk rejoins by being WIPED and
//!   re-admitted with a FRESH `PdId` that REUSES the tombstone's pool slot
//!   (`pd_seq`), so `pool_pd_count` is invariant across the whole operation — no
//!   quorum drift by construction, no schema change. The returned disk's stale
//!   contents are discarded by the wipe (never trusted, never reverse-
//!   reconciled); [`Pool::rebalance`] refills the now-empty member afterward.
//! - [`Pool::add_disk`] — a disk that is new to the pool. Also what a pool needs that is too
//!   full, or not wide enough, to rebuild on the disks it has.
//! - [`Pool::retire_failed_pd`] — for a disk that is gone for good: drop the
//!   tombstone, re-dense the surviving seqs to `[0, count-1)`, and shrink
//!   `pool_pd_count` so `open_with_missing`'s quorum tracks the smaller pool.
//!
//! # Safety gate (load-bearing)
//!
//! LD member descriptors reference PDs by `PdId`, never by `pd_seq`. So reusing
//! a tombstone's seq for a fresh `PdId` does NOT touch any descriptor — but it
//! also means a member still naming the old `PdId` would be silently orphaned if
//! we wiped the disk out from under it. `reintegrate_wipe` therefore REFUSES to
//! wipe a disk whose old `PdId` is still referenced by any live descriptor; it
//! first `rebuild_ld`s every such LD to migrate the member onto a spare (making
//! the old `PdId` unreferenced), and only then wipes. It never reduces a
//! degraded set's redundancy. Where the pool has no room for that without the disk, it is
//! wiped first, once it is clear that nothing on it is needed (`replace_first`).
//!
//! # Concurrency / crash-safety
//!
//! Both take `manifest_lock` and change the pool's lists with `commit_view`. A
//! crash inside that leaves some PDs with the old list and some with the new one;
//! the next open picks one (`view.rs`) and writes it to the others.
//!
//! A physically-returning *retired* disk must rejoin via `admit` as a brand-new
//! PD (its old `PdId` is no longer in the pd_list, so `reintegrate_wipe`
//! correctly rejects it with "use `admit`"). An open leaves such a disk out.

use crate::error::{ChunkletError, ChunkletResult};
use crate::io::RawDevice;
use crate::ld::descriptor::LdDescriptor;
use crate::pool::view::BitmapEdits;
use crate::pool::{PdHealth, Pool};
use crate::types::{LdId, LdMember, PdId, RaidLevel};

#[derive(Clone, Debug)]
pub struct ReintegrateReport {
    /// Fresh identity the wiped disk rejoined under.
    pub new_pd_id: PdId,
    /// Old tombstone whose pool slot (`pd_seq`) the new PD reused.
    pub replaced_pd_id: PdId,
    /// The reused `pd_seq` (unchanged `pool_pd_count`).
    pub reused_seq: u32,
    /// LDs the safety gate rebuilt to migrate members off the old PD before the
    /// wipe. Empty when the old PD was already unreferenced (auto-failover done).
    pub rebuilt_lds: Vec<LdId>,
    /// How many live descriptor members still named the old PD when reintegrate
    /// began (all migrated away by `rebuilt_lds` before the wipe).
    pub referenced_members_blocking: usize,
}

impl Pool {
    /// Reintegrate a physically-returned disk under the Wipe strategy: erase it
    /// and re-admit it with a fresh `PdId` that reuses the failed tombstone's
    /// pool slot, keeping `pool_pd_count` constant. See the module docs for the
    /// safety gate (never wipe a still-referenced disk) and crash-safety.
    ///
    /// Rejects a blank/foreign-pool device (operator must `admit` a genuinely
    /// new disk explicitly) and a disk whose old `PdId` is Healthy (`PoolLocked`)
    /// or already retired.
    pub fn reintegrate_wipe(&self, raw: RawDevice) -> ChunkletResult<ReintegrateReport> {
        // Claim the returned device up front (exclusive flock), same as
        // open/admit. A disk that was back before the pool opened is attached as a
        // failed PD, and the pool has the lock already.
        let attached = self.attached_pd(&raw);
        let failed = attached.filter(|id| self.pd_health(*id) == Some(PdHealth::Failed));
        let raw = match failed.and_then(|id| self.pd(id)) {
            Some(pd) => pd.clone_raw()?,
            None => {
                super::lock_devices_exclusive(std::slice::from_ref(&raw))?;
                raw
            }
        };

        // On-disk identity WITHOUT opening it as a member. A blank / foreign disk
        // is never auto-reintegrated (guards against a wrongly-inserted disk).
        let (disk_pool_id, old_pd_id) = match crate::ops::probe_pool_and_pd_id(&raw)? {
            Some(ids) => ids,
            None => {
                return Err(ChunkletError::Config(
                    "reintegrate: device has no valid superblock (blank/foreign); \
                     use `admit` to add a brand-new disk"
                        .into(),
                ));
            }
        };
        if disk_pool_id != self.pool_id {
            return Err(ChunkletError::PoolMismatch(format!(
                "reintegrate: device belongs to pool {}, this pool is {}",
                disk_pool_id, self.pool_id
            )));
        }

        self.check_failed_tombstone(old_pd_id)?;

        // ---- Safety gate: migrate any still-referenced members off the old PD
        // BEFORE wiping. Done WITHOUT manifest_lock (rebuild_ld takes it itself).
        let (affected, referenced_members_blocking) = {
            let s = self.state.read();
            let affected: Vec<LdId> = s
                .ld_list
                .lds
                .iter()
                .filter(|d| d.members.iter().any(|m| m.pd == old_pd_id))
                .map(|d| d.id)
                .collect();
            let referenced = s
                .ld_list
                .lds
                .iter()
                .flat_map(|d| d.members.iter())
                .filter(|m| m.pd == old_pd_id)
                .count();
            (affected, referenced)
        };
        let mut rebuilt_lds = Vec::new();
        for ld_id in &affected {
            // rebuild_ld migrates the Failed member onto a spare on a healthy PD,
            // rewriting the descriptor so it no longer names old_pd_id.
            match self.rebuild_ld(*ld_id) {
                Ok(_) => rebuilt_lds.push(*ld_id),
                // The disk itself is the room that is missing.
                Err(ChunkletError::NoRoom(_)) => {
                    let (new_pd_id, reused_seq) = self.replace_first(raw, old_pd_id)?;
                    return Ok(ReintegrateReport {
                        new_pd_id,
                        replaced_pd_id: old_pd_id,
                        reused_seq,
                        rebuilt_lds: affected,
                        referenced_members_blocking,
                    });
                }
                Err(e) => return Err(e),
            }
        }

        // ---- Replace-in-place under manifest_lock: wipe + admit a fresh PdId at
        // the same seq; pool_pd_count unchanged. The rebuilds took a while, so
        // look again at what is about to be wiped.
        let _commit = self.manifest_lock.lock();
        self.check_is_still(&raw, old_pd_id)?;
        self.check_failed_tombstone(old_pd_id)?;
        self.check_nothing_moves_onto(old_pd_id)?;
        // A leftover (e.g. unrecoverable set, or a Plain/Raid0 member with no
        // redundancy) must NOT be wiped — that would be data loss.
        if self
            .state
            .read()
            .ld_list
            .lds
            .iter()
            .flat_map(|d| d.members.iter())
            .any(|m| m.pd == old_pd_id)
        {
            return Err(ChunkletError::Invariant(format!(
                "reintegrate: PD {} still referenced after rebuild; cannot safely wipe",
                old_pd_id
            )));
        }

        let new_pd_id = PdId::new_v4();

        // Swap the tombstone entry (old_pd_id @ seq, FAILED) for the fresh PD
        // (new @ seq); spare_pct and the backend come from a SURVIVOR.
        let mut view = self.current_view()?;
        let entry = view
            .pd_list
            .iter_mut()
            .find(|e| e.pd_id == old_pd_id)
            .ok_or_else(|| {
                ChunkletError::Invariant(format!(
                    "reintegrate: PD {} vanished from pd_list",
                    old_pd_id
                ))
            })?;
        entry.pd_id = new_pd_id;
        entry.flags = 0;
        let seq = entry.pd_seq;
        let (spare_pct, shared_backend) = {
            let s = self.state.read();
            let survivor = s
                .pds
                .iter()
                .find(|(id, _)| s.pd_health.get(id) == Some(&PdHealth::Healthy))
                .map(|(_, pd)| pd)
                .ok_or_else(|| {
                    ChunkletError::Invariant("reintegrate: pool has no other live PD".into())
                })?;
            (survivor.with_body(|b| b.spare_pct), survivor.backend())
        };

        // No descriptor can issue new IO to old_pd_id after the safety gate.
        // Remove its scheduler/execution state before wiping so a stale queued
        // or active request aborts the replacement without touching the disk.
        shared_backend.unregister_pd(old_pd_id)?;

        // Wipe + initialize the returned device as the fresh PD (init zeroes the
        // bitmap → no stale Used chunklets survive, so no fsck needed), then commit
        // the swapped list to every SURVIVING PD; pool_pd_count is unchanged
        // (replace-in-place). The old PD is no longer in the list, so it is
        // skipped: its device is the one just wiped into `new_pd`, so writing
        // through a stale handle would clobber the fresh superblock.
        let new_pd = self.commit_new_pd(raw, new_pd_id, &view, spare_pct)?;
        // Registration is deliberately after every fallible manifest write:
        // an aborted replacement must not leave the fresh ID in shared lane
        // accounting when it was never published into PoolState.
        new_pd.set_backend(shared_backend);

        // Publish: drop the tombstone, install the fresh PD at the reused seq.
        {
            let mut s = self.state.write();
            s.pds.remove(&old_pd_id);
            s.returned.remove(&old_pd_id);
            s.pds.insert(new_pd_id, new_pd);
            s.set_pd_list(view.pd_list);
            s.pd_health.remove(&old_pd_id);
            s.pd_health.insert(new_pd_id, PdHealth::Healthy);
            s.draining.remove(&old_pd_id);
        }

        Ok(ReintegrateReport {
            new_pd_id,
            replaced_pd_id: old_pd_id,
            reused_seq: seq,
            rebuilt_lds,
            referenced_members_blocking,
        })
    }

    /// For a pool that is too full to rebuild without the returned disk: add it as a new PD
    /// next to the one it was, move the members there, and retire the old one. What was on
    /// it is not needed for that, or it is not touched. Returns the new PD and its seq.
    fn replace_first(&self, raw: RawDevice, old_pd_id: PdId) -> ChunkletResult<(PdId, u32)> {
        let new_pd_id = {
            // Held until the disk is wiped: no other PD is given up in between.
            let commit = self.manifest_lock.lock();
            self.check_is_still(&raw, old_pd_id)?;
            self.check_failed_tombstone(old_pd_id)?;
            self.check_nothing_moves_onto(old_pd_id)?;
            self.check_spareable(old_pd_id)?;
            let spare_pct = self.spare_pct_of_a_survivor()?;
            let backend = self.state.read().pds.values().next().map(|pd| pd.backend());
            if let Some(backend) = backend {
                backend.unregister_pd(old_pd_id)?;
            }
            // A handle of the old PD would write into the new one.
            {
                let mut s = self.state.write();
                s.pds.remove(&old_pd_id);
                s.returned.remove(&old_pd_id);
            }
            self.add_pd(raw, spare_pct, Some(old_pd_id), &commit)?
        };
        tracing::warn!(
            "the pool has no room to rebuild PD {old_pd_id} without its disk: that is PD \
             {new_pd_id} now, and the rebuild goes on there"
        );
        for ld_id in self.lds_on(old_pd_id) {
            self.rebuild_ld(ld_id).map_err(|e| {
                ChunkletError::Invariant(format!(
                    "the disk was added as PD {new_pd_id}, but the rebuild onto it failed, so \
                     PD {old_pd_id} has to be retired later: {e}"
                ))
            })?;
        }
        self.retire_failed_pd(old_pd_id)?;
        let s = self.state.read();
        let entry = s.pd_list.iter().find(|entry| entry.pd_id == new_pd_id);
        let seq = entry.map(|entry| entry.pd_seq);
        Ok((new_pd_id, seq.expect("a PD of the pool is listed")))
    }

    /// Whether the disk about to be wiped is what it was at the start. Of two calls for a disk
    /// that is attached, neither locks the other out: the first may have wiped it and put it
    /// to use as another PD by now. The caller holds `manifest_lock`.
    fn check_is_still(&self, raw: &RawDevice, pd_id: PdId) -> ChunkletResult<()> {
        let attached = self.attached_pd(raw).filter(|id| *id != pd_id);
        let on_disk = crate::ops::probe_pool_and_pd_id(raw)?;
        if attached.is_none() && on_disk == Some((self.pool_id, pd_id)) {
            return Ok(());
        }
        let now = attached.or(on_disk.map(|(_, id)| id)).map(|id| format!("PD {id}"));
        Err(ChunkletError::Invariant(format!(
            "reintegrate: the disk of PD {pd_id} was wiped meanwhile, it is {} now",
            now.unwrap_or("blank".into())
        )))
    }

    /// Whether all data that has a copy on the failed `pd_id` is there without it.
    fn check_spareable(&self, pd_id: PdId) -> ChunkletResult<()> {
        for ld in self.list_lds() {
            let n = ld.set_size as usize;
            let on_it = |set: &&[LdMember]| set.iter().any(|m| m.pd == pd_id);
            let lost = |set: &[LdMember]| set.iter().filter(|m| self.is_lost(m)).count();
            let can_lose = match ld.raid_level {
                RaidLevel::Plain | RaidLevel::Raid0 => 0,
                level => level.tolerance(n),
            };
            if ld.members.chunks(n).filter(on_it).any(|set| lost(set) > can_lose) {
                return Err(ChunkletError::Invariant(format!(
                    "PD {pd_id} may have the last good data of LD {}; refusing to wipe it",
                    ld.id
                )));
            }
        }
        Ok(())
    }

    pub(super) fn lds_on(&self, pd_id: PdId) -> Vec<LdId> {
        let s = self.state.read();
        let on_it = |ld: &&LdDescriptor| ld.members.iter().any(|m| m.pd == pd_id);
        s.ld_list.lds.iter().filter(on_it).map(|ld| ld.id).collect()
    }

    fn spare_pct_of_a_survivor(&self) -> ChunkletResult<u8> {
        let s = self.state.read();
        let mut healthy = s.pds.iter().filter(|(id, _)| !s.failed_pds().contains(id));
        let survivor = healthy.next().map(|(_, pd)| pd.with_body(|body| body.spare_pct));
        survivor.ok_or_else(|| ChunkletError::Invariant("the pool has no healthy PD".into()))
    }

    /// Add the disk `raw`, whatever is on it, to a pool that runs. It gets the share of
    /// spares that the others have. A rebuild that had no room can go on then, and
    /// [`Pool::rebalance`] moves data there.
    pub fn add_disk(&self, raw: RawDevice) -> ChunkletResult<PdId> {
        let known = crate::ops::probe_pool_and_pd_id(&raw)?.filter(|(pool_id, pd_id)| {
            *pool_id == self.pool_id && self.pd_health(*pd_id).is_some()
        });
        if let Some(pd_id) = self.attached_pd(&raw).or(known.map(|(_, pd_id)| pd_id)) {
            return Err(ChunkletError::Config(format!(
                "{} is PD {pd_id} of this pool; if that has failed, use `reintegrate`",
                raw.path().display()
            )));
        }
        self.add_pd(raw, self.spare_pct_of_a_survivor()?, None, &self.manifest_lock.lock())
    }

    /// A worker that is slow to see that `pd_id` failed still has a handle of it, and would
    /// write into what is on the disk after it was wiped. The caller holds `manifest_lock`.
    fn check_nothing_moves_onto(&self, pd_id: PdId) -> ChunkletResult<()> {
        self.move_onto(pd_id).map_or(Ok(()), |(ld_id, _)| {
            Err(ChunkletError::Invariant(format!(
                "reintegrate: members of LD {ld_id} are still being put on PD {pd_id}; try again"
            )))
        })
    }

    /// The PdId of a returned disk must be a declared, Failed tombstone. Healthy =
    /// an active member (double-insert); unknown = already retired (use `admit`).
    fn check_failed_tombstone(&self, pd_id: PdId) -> ChunkletResult<()> {
        match self.pd_health(pd_id) {
            Some(PdHealth::Failed) => Ok(()),
            Some(PdHealth::Healthy) => Err(ChunkletError::Invariant(format!(
                "reintegrate: PD {} is not Failed (still an active member?); refusing to wipe",
                pd_id
            ))),
            None => Err(ChunkletError::Invariant(format!(
                "reintegrate: PD {} is not in this pool's pd_list (already retired?); use `admit`",
                pd_id
            ))),
        }
    }

    /// Retire a `Failed`, ABSENT, unreferenced tombstone: remove it from the
    /// pd_list, re-dense the surviving seqs to `[0, count-1)`, and shrink
    /// `pool_pd_count` so quorum tracks the smaller pool. For a disk that is gone
    /// for good (a returned disk should use [`Pool::reintegrate_wipe`] instead).
    ///
    /// Refuses if the PD is Healthy, still present (a live handle means it isn't
    /// gone — drain it first), still referenced by an LD (rebuild first, else the
    /// member would be orphaned), or if retiring it would empty the pool.
    pub fn retire_failed_pd(&self, old_pd_id: PdId) -> ChunkletResult<()> {
        let _commit = self.manifest_lock.lock();
        {
            let s = self.state.read();
            if !s.pd_seq_to_id.values().any(|id| *id == old_pd_id) {
                return Err(ChunkletError::Invariant(format!(
                    "retire: PD {} is not in this pool",
                    old_pd_id
                )));
            }
            if s.pd_health.get(&old_pd_id) != Some(&PdHealth::Failed) {
                return Err(ChunkletError::Invariant(format!(
                    "retire: PD {} is not Failed; only a failed disk can be retired",
                    old_pd_id
                )));
            }
            if s.pds.contains_key(&old_pd_id) {
                return Err(ChunkletError::Invariant(format!(
                    "retire: PD {} still has a live handle (not gone); drain it first",
                    old_pd_id
                )));
            }
            if s.ld_list
                .lds
                .iter()
                .flat_map(|d| d.members.iter())
                .any(|m| m.pd == old_pd_id)
            {
                return Err(ChunkletError::Invariant(format!(
                    "retire: PD {} is still referenced by an LD; rebuild it away first",
                    old_pd_id
                )));
            }
            if s.pds.is_empty() {
                return Err(ChunkletError::Invariant(
                    "retire: pool has no surviving live PD".into(),
                ));
            }
        }
        // The failed ID is unreachable to new IO and has no live handle. Do
        // this before the first manifest write so scheduler/execution backlog
        // rejects retirement without partially changing the on-disk pd_list.
        self.state
            .read()
            .pds
            .values()
            .next()
            .expect("checked non-empty surviving PD set")
            .backend()
            .unregister_pd(old_pd_id)?;

        // Re-dense: survivors keep their flags, take new seqs [0, count-1) in
        // ascending old-seq order. Descriptors reference PdId (not seq), so no
        // descriptor changes — only the pool bookkeeping does.
        let mut view = self.current_view()?;
        view.pd_list.retain(|e| e.pd_id != old_pd_id);
        view.pd_list.sort_by_key(|e| e.pd_seq);
        for (new_seq, e) in view.pd_list.iter_mut().enumerate() {
            e.pd_seq = new_seq as u32;
        }
        self.commit_view(&view, &BitmapEdits::new(), None)?;

        // Publish: forget the tombstone, rebuild the seq map from the new list.
        {
            let mut s = self.state.write();
            s.pd_health.remove(&old_pd_id);
            s.draining.remove(&old_pd_id);
            s.set_pd_list(view.pd_list);
        }
        Ok(())
    }
}
