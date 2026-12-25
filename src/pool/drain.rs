//! Pool::drain_pd — migrate every LD member off a PD prior to removal.
//!
//! Drain marks a PD as "draining" in `PoolState.draining`, then runs a
//! rebuild pass for every LD that touches the PD. The existing rebuild
//! machinery (extended in this commit to consider draining PDs as
//! "needs-rebuild" sources) walks the affected LDs, allocates spare
//! chunklets on healthy non-draining PDs, copies the data over, and
//! commits the new descriptors. After all LDs are off, the PD's
//! `PoolPdEntry.flags` is bumped to include `DRAINED` and persisted on
//! every other PD's manifest.
//!
//! Drain is **synchronous** in P7 — for big LDs it can take a while.
//! Background-mode drain workers are deferred (Phase 9+).

use crate::error::{ChunkletError, ChunkletResult};
use crate::pool::pace::RecoveryWork;
use crate::pool::view::BitmapEdits;
use crate::pool::Pool;
use crate::superblock::pool_pd_flags;
use crate::types::{LdId, LdMember, PdId, RaidLevel};

#[derive(Clone, Debug)]
pub struct DrainReport {
    pub pd_id: PdId,
    pub lds_affected: Vec<LdId>,
    pub members_migrated: usize,
}

impl Pool {
    /// Drain a PD by migrating all of its LD members onto other PDs.
    ///
    /// Returns `DrainReport` summarizing the work done. After successful
    /// drain, the PD is left in the `pd_list` flagged `DRAINED`; subsequent
    /// `Pool::open` will refuse to use it for new allocations and will
    /// emit a warning in the log.
    ///
    /// LDs without redundancy (Plain / Raid0) that have a member on the
    /// draining PD will fail their rebuild step → the entire drain returns
    /// an error and nothing is persisted (caller must drop those LDs first
    /// or accept data loss explicitly).
    pub fn drain_pd(&self, pd_id: PdId) -> ChunkletResult<DrainReport> {
        // Sanity: PD must be present and Healthy. Failed PDs are already gone;
        // there's nothing to drain.
        {
            // A move is planned under this lock, so each of them is seen below or does not
            // use the PD.
            let _commit = self.manifest_lock.lock();
            let mut s = self.state.write();
            if !s.pds.contains_key(&pd_id) {
                return Err(ChunkletError::Invariant(format!(
                    "drain_pd: PD {} not present (Failed or unknown)",
                    pd_id
                )));
            }
            if s.draining.contains(&pd_id) {
                return Err(ChunkletError::Invariant(format!(
                    "drain_pd: PD {} already draining",
                    pd_id
                )));
            }
            s.draining.insert(pd_id);
        }
        let result = self.drain_marked(pd_id);
        self.state.write().draining.remove(&pd_id);
        result
    }

    fn drain_marked(&self, pd_id: PdId) -> ChunkletResult<DrainReport> {
        if self.move_onto(pd_id).is_some_and(|(_, work)| work == RecoveryWork::Rebalance) {
            self.stop_rebalances()?;
        }
        if let Some((ld_id, _)) = self.move_onto(pd_id) {
            return Err(ChunkletError::Invariant(format!(
                "drain_pd: a rebuild puts members of LD {ld_id} on PD {pd_id}, wait for its end"
            )));
        }

        // Find affected LDs: those with at least one member.pd == pd_id, AND
        // whose raid_level can be rebuilt (Mirror / Raid5 / Raid6).
        let lds_with_members: Vec<(LdId, usize)> = {
            let s = self.state.read();
            s.ld_list
                .lds
                .iter()
                .map(|d| {
                    let count = d.members.iter().filter(|m| m.pd == pd_id).count();
                    (d.id, count)
                })
                .filter(|(_, c)| *c > 0)
                .collect()
        };

        // Validate redundancy first — fail before doing any work if any
        // affected LD lacks redundancy.
        for (ld_id, _) in &lds_with_members {
            let desc = self.find_ld(*ld_id).unwrap();
            if matches!(desc.raid_level, RaidLevel::Plain | RaidLevel::Raid0) {
                return Err(ChunkletError::Unsupported(format!(
                    "drain_pd: LD {} is {:?} (no redundancy); drop it first",
                    ld_id, desc.raid_level
                )));
            }
        }

        // Nor can a member be moved whose set is destroyed.
        for (ld_id, _) in &lds_with_members {
            let desc = self.find_ld(*ld_id).unwrap();
            let n = desc.set_size as usize;
            let is_destroyed = |set: &[LdMember]| {
                let lost = set.iter().filter(|m| self.is_lost(m)).count();
                lost > desc.raid_level.tolerance(n) && set.iter().any(|m| m.pd == pd_id)
            };
            if let Some(set_idx) = desc.members.chunks(n).position(is_destroyed) {
                return Err(ChunkletError::Invariant(format!(
                    "drain_pd: set {set_idx} of LD {ld_id} lost too many members to be moved; \
                     drop that LD first"
                )));
            }
        }

        // A rebuild moves what there is room for. For a drain that is hours of copying, and
        // the PD can still not go.
        let homeless = self.room()?.homeless(|m| self.is_lost(m));
        if homeless > 0 {
            return Err(ChunkletError::NoRoom(format!(
                "drain_pd: {homeless} chunklets would find no place on the other PDs"
            )));
        }

        let mut affected = Vec::with_capacity(lds_with_members.len());
        let mut members_migrated = 0;
        for (ld_id, _) in &lds_with_members {
            // rebuild_ld treats draining PDs as needs-rebuild sources (see
            // pool/rebuild.rs `member_needs_rebuild`).
            let report = self.rebuild_ld(*ld_id)?;
            members_migrated += report.rebuilt_members;
            affected.push(*ld_id);
        }

        // After rebuild, the PD should have no Used chunklets that belong
        // to any LD. Set DRAINED in pool_pd_list on every manifest.
        self.persist_drained_flag(pd_id)?;

        Ok(DrainReport {
            pd_id,
            lds_affected: affected,
            members_migrated,
        })
    }

    fn persist_drained_flag(&self, pd_id: PdId) -> ChunkletResult<()> {
        let _commit = self.manifest_lock.lock();
        if !self.lds_on(pd_id).is_empty() || self.move_onto(pd_id).is_some() {
            return Err(ChunkletError::Invariant(format!(
                "drain_pd: members were put on PD {pd_id} meanwhile, drain it again"
            )));
        }
        let mut view = self.current_view()?;
        for entry in view.pd_list.iter_mut().filter(|e| e.pd_id == pd_id) {
            entry.flags |= pool_pd_flags::DRAINED;
        }
        self.commit_view(&view, &BitmapEdits::new(), None)?;
        self.state.write().set_pd_list(view.pd_list);
        Ok(())
    }

    /// Take a PD back into use that [`Pool::drain_pd`] emptied. A rebalance fills it again.
    pub fn undrain_pd(&self, pd_id: PdId) -> ChunkletResult<()> {
        let _commit = self.manifest_lock.lock();
        let mut view = self.current_view()?;
        let entry = view.pd_list.iter_mut().find(|e| e.pd_id == pd_id);
        let drained = entry.filter(|e| e.flags & pool_pd_flags::DRAINED != 0);
        let Some(entry) = drained else {
            return Err(ChunkletError::Invariant(format!(
                "undrain_pd: PD {pd_id} is not a drained one of this pool"
            )));
        };
        entry.flags &= !pool_pd_flags::DRAINED;
        self.commit_view(&view, &BitmapEdits::new(), None)?;
        self.state.write().set_pd_list(view.pd_list);
        Ok(())
    }

    /// Returns true if the given PD is currently being drained.
    pub fn is_pd_draining(&self, pd_id: PdId) -> bool {
        self.state.read().draining.contains(&pd_id)
    }
}
