//! Moving members of an LD to other PDs while it is in use: what a rebuild, a drain and a
//! rebalance have in common.
//!
//! - **A** (brief `manifest_lock` + `io_lock.write()`): plan where the members go, write
//!   the headers of these chunklets, mark them `Migrating`, install a [`RebuildProgress`]
//!   in the LD's rebuild cell. The descriptor stays as it is, so the open handles keep
//!   serving.
//! - **B** (`io_lock.read()`, next to foreground IO): [`Backfill`] fills the new chunklets
//!   ("shadows"), from the old ones where they are good and from the redundancy otherwise. It
//!   takes one batch of stripes at a time under the shared stripe locks and advances the
//!   cursor of the set. Foreground writes below the cursor also go to the shadow.
//! - **C** (brief `manifest_lock` + `io_lock.write()`, every few seconds for the sets that
//!   are done): the descriptor names the new chunklets (`Migrating` -> `Used`), the old ones
//!   become `Free`, and the epoch is bumped so that handles reopen. If a set could not be
//!   filled its shadows become `Free` again.
//!
//! The rebuild cell is also the lock of an LD against a second move. A rebuild does not
//! wait for a rebalance to finish, which can take hours: it stops it. It does wait for
//! another rebuild, and plans with what is left then. A crash leaves `Migrating` chunklets
//! that no descriptor names; the next open frees them.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::chunklet::ChunkletHeader;
use crate::error::{ChunkletError, ChunkletResult};
use crate::ld::descriptor::{LdDescriptor, LdList};
use crate::pd::PhysicalDisk;
use crate::pool::backfill::Backfill;
use crate::pool::pace::RecoveryWork;
use crate::pool::view::BitmapEdits;
use crate::pool::{LdRuntime, PdHealth, Pool, RebuildProgress, SetRebuild, ShadowTarget};
use crate::types::{ChunkletState, LdId, LdMember, LdRole, PdId};

/// A rebalance gives way to a rebuild once its workers finish their batches. This is for a
/// disk that hangs.
const GIVE_WAY_TIMEOUT: Duration = Duration::from_secs(60);

/// The LD that members are to be moved of. Nothing about it changes while a plan is made.
pub(super) struct Before {
    pub desc: LdDescriptor,
    /// The PDs that are healthy and up to date.
    pub pds: BTreeMap<PdId, Arc<PhysicalDisk>>,
    pub draining: BTreeSet<PdId>,
}

/// Where they go.
pub(super) struct Plan {
    pub desc: LdDescriptor,
    /// The positions in each set that differ from [`Before::desc`].
    pub moved: Vec<Vec<usize>>,
}

impl Pool {
    /// Move the members that `plan` picks, and return how many those are. On an error some
    /// of them can have moved.
    pub(super) fn move_members(
        &self,
        ld_id: LdId,
        work: RecoveryWork,
        plan: impl FnOnce(&Before) -> ChunkletResult<Plan>,
    ) -> ChunkletResult<usize> {
        let runtime = self.state.read().ld_runtime.get(&ld_id).cloned();
        let gone = || ChunkletError::Invariant(format!("LD {ld_id} not found"));
        let runtime = runtime.ok_or_else(gone)?;

        // ---------------------------- Phase A ----------------------------
        let (commit_a, io_a) = loop {
            let commit = self.manifest_lock.lock();
            let io = runtime.io_lock.write();
            if runtime.rebuild.read().is_none() {
                break (commit, io);
            }
            drop((io, commit));
            if work == RecoveryWork::Rebalance {
                return Err(already_running(ld_id));
            }
            wait_for_its_end(ld_id, &runtime);
        };
        let before = self.before_a_move(ld_id).ok_or_else(gone)?;
        let plan = plan(&before)?;
        let n_moved = plan.moved.iter().map(|moved| moved.len()).sum();
        if n_moved == 0 {
            return Ok(0);
        }

        let n_per_set = before.desc.set_size as usize;
        let mut claims: BTreeMap<PdId, Vec<(u32, LdRole, u8)>> = BTreeMap::new();
        let mut targets_by_set = Vec::with_capacity(plan.moved.len());
        for (set_idx, moved) in plan.moved.iter().enumerate() {
            let mut shadows = Vec::with_capacity(moved.len());
            for &pos in moved {
                let index = set_idx * n_per_set + pos;
                let (old, new) = (before.desc.members[index], plan.desc.members[index]);
                let claim = (new.chunklet_index, new.role, new.generation);
                claims.entry(new.pd).or_default().push(claim);
                let pd = before.pds.get(&new.pd).ok_or_else(|| {
                    ChunkletError::Invariant(format!("the plan names PD {}, which is gone", new.pd))
                })?;
                let good = before.pds.get(&old.pd).filter(|_| !self.is_lost(&old));
                shadows.push(ShadowTarget {
                    pos_in_set: pos,
                    pd: pd.clone(),
                    chunklet_index: new.chunklet_index,
                    copy_source: good.map(|pd| (pd.clone(), old.chunklet_index)),
                });
            }
            let set = &before.desc.members[set_idx * n_per_set..][..n_per_set];
            let lost = || set.iter().filter(|m| self.is_lost(m)).count();
            targets_by_set.push((!shadows.is_empty()).then(|| SetRebuild::new(shadows, lost())));
        }
        let progress = Arc::new(RebuildProgress::new(work, targets_by_set));
        if let Err(e) = self.claim_shadows(ld_id, &claims, &before.pds) {
            reclaim_uncommitted_shadows(&progress, &[]);
            return Err(e);
        }
        *runtime.rebuild.write() = Some(progress.clone());
        drop(io_a);
        drop(commit_a);

        // ------------------------- Phases B and C -------------------------
        let mut set_committed = vec![false; plan.moved.len()];
        let backfill = Backfill::new(self, &runtime, &before, &progress);
        let result = backfill.and_then(|b| b.run(&plan.desc, &mut set_committed));
        if result.is_err() {
            // The shadows of the sets that did commit are members now. `io_lock` first
            // waits for the writes that still forward to the others.
            let _commit = self.manifest_lock.lock();
            let _io = runtime.io_lock.write();
            *runtime.rebuild.write() = None;
            reclaim_uncommitted_shadows(&progress, &set_committed);
        } else {
            *runtime.rebuild.write() = None;
        }
        // There are sets that have all their members now.
        self.resync_ld(&before.desc, &runtime, false);
        result.map(|()| n_moved)
    }

    pub(super) fn before_a_move(&self, ld_id: LdId) -> Option<Before> {
        let s = self.state.read();
        let usable = |pd_id: &PdId, pd: &PhysicalDisk| {
            s.pd_health.get(pd_id) != Some(&PdHealth::Failed) && !pd.is_out_of_date()
        };
        let pds = s.pds.iter().filter(|(pd_id, pd)| usable(pd_id, pd));
        Some(Before {
            desc: s.ld_list.find(ld_id).cloned()?,
            pds: pds.map(|(pd_id, pd)| (*pd_id, pd.clone())).collect(),
            draining: s.draining.clone(),
        })
    }

    /// Have the rebalances end, whichever LD they are at. They hold chunklets that a
    /// rebuild may need, and the LD that it wants to work on.
    pub(super) fn stop_rebalances(&self) -> ChunkletResult<()> {
        let give_up = Instant::now() + GIVE_WAY_TIMEOUT;
        loop {
            let runtimes: Vec<_> = self.state.read().ld_runtime.values().cloned().collect();
            let running = runtimes.iter().filter_map(|runtime| runtime.rebuild.read().clone());
            let rebalances: Vec<_> =
                running.filter(|progress| progress.work == RecoveryWork::Rebalance).collect();
            if rebalances.is_empty() {
                return Ok(());
            }
            if Instant::now() > give_up {
                return Err(ChunkletError::Invariant("a rebalance does not stop".into()));
            }
            rebalances.iter().for_each(|progress| progress.stop.store(true, Ordering::Relaxed));
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// An LD that has members moved to `pd_id` now. Under `manifest_lock` no other one
    /// begins to.
    pub(super) fn move_onto(&self, pd_id: PdId) -> Option<(LdId, RecoveryWork)> {
        let runtimes = self.state.read().ld_runtime.clone();
        runtimes.iter().find_map(|(ld_id, runtime)| {
            let progress = runtime.rebuild.read().clone()?;
            let mut shadows = progress.targets_by_set.iter().flatten().flat_map(|sr| &sr.shadows);
            shadows.any(|s| s.pd.pd_id() == pd_id).then_some((*ld_id, progress.work))
        })
    }

    /// Write the headers of the chunklets that members move to and mark them `Migrating`.
    fn claim_shadows(
        &self,
        ld_id: LdId,
        new_alloc_by_pd: &BTreeMap<PdId, Vec<(u32, LdRole, u8)>>,
        pds_snapshot: &BTreeMap<PdId, Arc<PhysicalDisk>>,
    ) -> ChunkletResult<()> {
        for (pd_id, allocs) in new_alloc_by_pd {
            let pd = pds_snapshot
                .get(pd_id)
                .ok_or_else(|| ChunkletError::Invariant(format!("shadow PD {} missing", pd_id)))?;
            let headers = allocs.iter().try_for_each(|(chunklet_idx, role, gen)| {
                self.write_header(pd, *chunklet_idx, ld_id, *role, *gen)
            });
            let claimed = headers.and_then(|()| {
                self.commit_on_pd(pd, |_body, bitmap| {
                    for (idx, _, _) in allocs {
                        bitmap.set(*idx, ChunkletState::Migrating)?;
                    }
                    Ok(())
                })
            });
            if claimed.is_err() {
                pd.set_unreliable();
            }
            claimed?;
        }
        Ok(())
    }

    fn write_header(
        &self,
        pd: &PhysicalDisk,
        chunklet_idx: u32,
        owner_ld: LdId,
        role: LdRole,
        generation: u8,
    ) -> ChunkletResult<()> {
        let header = ChunkletHeader {
            owner_ld,
            chunklet_index: chunklet_idx,
            role,
            // ChunkletHeader carries u64 generation but only the low 8 bits
            // are meaningful; LdMember stores u8 to fit a previously-reserved
            // descriptor byte. Wrap-around at 256 same-position rebuilds is
            // theoretical, not realistic.
            generation: generation as u64,
        };
        pd.write_chunklet_header(chunklet_idx, &header.encode())?;
        Ok(())
    }

    /// The LD as it is now, with each `(index, old, new)` member replaced. The LD can
    /// have grown since a rebuild or a move of it was planned, so the descriptor of
    /// back then must not be committed. The caller holds `manifest_lock`.
    pub(super) fn with_moved_members(
        &self,
        ld_id: LdId,
        moves: &[(usize, LdMember, LdMember)],
    ) -> ChunkletResult<LdDescriptor> {
        let gone = || ChunkletError::Invariant(format!("LD {ld_id} was dropped meanwhile"));
        let mut desc = self.find_ld(ld_id).ok_or_else(gone)?;
        for (index, old, new) in moves {
            if desc.members.get(*index) != Some(old) {
                return Err(ChunkletError::Invariant(format!(
                    "member {index} of LD {ld_id} was moved meanwhile"
                )));
            }
            desc.members[*index] = *new;
        }
        Ok(desc)
    }

    /// Put `new_desc`, whose moved members `edits` claims and whose old ones it
    /// frees, on disk and publish it. Fails if one of the new members is on a PD
    /// that missed a write or failed since it was chosen. The caller holds
    /// `manifest_lock` and the LD's `io_lock`, and bumps the epoch.
    pub(super) fn commit_moved_members(
        &self,
        new_desc: &LdDescriptor,
        edits: &BitmapEdits,
    ) -> ChunkletResult<()> {
        let claims = |(_, edits): &(&PdId, &Vec<(u32, ChunkletState)>)| {
            edits.iter().any(|(_, state)| *state == ChunkletState::Used)
        };
        let new: BTreeSet<PdId> = edits.iter().filter(claims).map(|(pd_id, _)| *pd_id).collect();
        // One step for the writers. Those before it are seen here, and those after
        // it do not give up a PD that the new members need.
        let failed = self.faults.unrecorded.update(|_| {
            self.state.write().next_ld = Some(new_desc.clone());
            self.out_of_date_pd(&new)
        });
        let committed = match failed {
            Some(pd_id) => Err(ChunkletError::Invariant(format!(
                "move of members of LD {} aborted: PD {} failed meanwhile",
                new_desc.id, pd_id
            ))),
            None => self.commit_ld_list_with(new_desc, edits),
        };
        let mut s = self.state.write();
        s.next_ld = None;
        s.ld_list = committed?;
        Ok(())
    }

    /// Make the LD, which may be new, like `new`, but for the data. Returns how many of its
    /// members changed.
    #[cfg(test)]
    pub(super) fn move_without_data(&self, new: &LdDescriptor) -> usize {
        let old = self.find_ld(new.id).map_or(Vec::new(), |ld| ld.members);
        let mut edits = BitmapEdits::new();
        let mut moved = 0;
        for (index, new) in new.members.iter().enumerate() {
            let old = old.get(index);
            if old == Some(new) {
                continue;
            }
            moved += 1;
            edits.entry(new.pd).or_default().push((new.chunklet_index, ChunkletState::Used));
            if let Some(old) = old.filter(|m| self.pd_health(m.pd) == Some(PdHealth::Healthy)) {
                edits.entry(old.pd).or_default().push((old.chunklet_index, ChunkletState::Free));
            }
        }
        self.commit_moved_members(new, &edits).unwrap();
        moved
    }

    fn commit_ld_list_with(
        &self,
        desc: &LdDescriptor,
        edits: &BitmapEdits,
    ) -> ChunkletResult<LdList> {
        let mut view = self.current_view()?;
        let mut next = self.state.read().ld_list.clone();
        next.upsert(desc.clone());
        view.ld_list = next.encode()?;
        self.commit_view(&view, edits, None)?;
        Ok(next)
    }
}

fn already_running(ld_id: LdId) -> ChunkletError {
    ChunkletError::Invariant(format!("members of LD {ld_id} are being moved already"))
}

/// Wait until nobody moves members of the LD, however long that takes. A rebalance is told
/// to end.
fn wait_for_its_end(ld_id: LdId, runtime: &LdRuntime) {
    tracing::info!("members of LD {ld_id} are being moved already, waiting for the end of that");
    loop {
        // Not in a `while let`: that holds the cell's lock through the sleep.
        let running = runtime.rebuild.read().clone();
        let Some(progress) = running else {
            return;
        };
        if progress.work == RecoveryWork::Rebalance {
            progress.stop.store(true, Ordering::Relaxed);
        }
        drop(progress);
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Free (`Migrating`->`Free`) the shadow chunklets of every set that did NOT
/// commit during a per-set online rebuild. Committed sets' shadows are live
/// `Used` members and must never be touched. Best-effort: a failed reclaim is
/// swept up by `reclaim_orphan_migrating` at the next open. The caller holds
/// `manifest_lock`.
fn reclaim_uncommitted_shadows(progress: &RebuildProgress, set_committed: &[bool]) {
    let mut by_pd: BTreeMap<PdId, (&Arc<PhysicalDisk>, Vec<u32>)> = BTreeMap::new();
    for (set_idx, sr) in progress.targets_by_set.iter().enumerate() {
        let Some(sr) = sr else { continue };
        if set_committed.get(set_idx).copied().unwrap_or(false) {
            continue;
        }
        for shadow in &sr.shadows {
            by_pd
                .entry(shadow.pd.pd_id())
                .or_insert_with(|| (&shadow.pd, Vec::new()))
                .1
                .push(shadow.chunklet_index);
        }
    }
    for (pd, indices) in by_pd.values() {
        let _ = pd.commit_manifest(|_body, bitmap| {
            for &idx in indices {
                // Not so if marking them is what failed.
                if bitmap.get(idx)? == ChunkletState::Migrating {
                    bitmap.set(idx, ChunkletState::Free)?;
                }
            }
            Ok(())
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::RawDevice;
    use crate::pool::{LdSpec, PoolConfig, RebalanceOptions};
    use tempfile::TempDir;

    fn device(dir: &TempDir, name: &str) -> RawDevice {
        RawDevice::open_or_create(&dir.path().join(name), 20 << 30).unwrap()
    }

    fn make_pool(dir: &TempDir, pds: usize) -> Arc<Pool> {
        let raws = (0..pds).map(|i| device(dir, &format!("pd{i}"))).collect();
        Pool::create(raws, PoolConfig::default()).unwrap()
    }

    #[test]
    fn aborted_rebuild_frees_its_shadows_in_one_commit_per_pd() {
        let dir = TempDir::new().unwrap();
        let pool = make_pool(&dir, 2);
        let pds: Vec<_> = pool.state.read().pds.values().cloned().collect();
        for pd in &pds {
            pd.commit_manifest(|_, bitmap| {
                (4..8).try_for_each(|idx| bitmap.set(idx, ChunkletState::Migrating))
            })
            .unwrap();
        }
        // Set `s` shadows chunklet `4 + s` on both PDs; set 1 needs no rebuild.
        let targets_by_set = (0..4u32)
            .map(|set| {
                let shadow = |(pos_in_set, pd): (usize, &Arc<PhysicalDisk>)| ShadowTarget {
                    pos_in_set,
                    pd: pd.clone(),
                    chunklet_index: 4 + set,
                    copy_source: None,
                };
                let shadows = pds.iter().enumerate().map(shadow).collect();
                (set != 1).then(|| SetRebuild::new(shadows, 2))
            })
            .collect();
        let progress = RebuildProgress::new(RecoveryWork::Rebuild, targets_by_set);
        let gens: Vec<u64> = pds.iter().map(|pd| pd.manifest_gen()).collect();

        reclaim_uncommitted_shadows(&progress, &[true, false, false, false]);

        for (pd, gen) in pds.iter().zip(gens) {
            let states: Vec<_> = (4..8).map(|i| pd.chunklet_state(i).unwrap()).collect();
            use ChunkletState::{Free, Migrating};
            assert_eq!(states, [Migrating, Migrating, Free, Free]);
            assert_eq!(pd.manifest_gen(), gen + 1);
        }
    }

    /// Of another LD even: the chunklets that it is about to fill may be the last ones.
    #[test]
    fn a_rebuild_ends_a_rebalance() {
        let dir = TempDir::new().unwrap();
        let pool = make_pool(&dir, 4);
        pool.create_ld(LdSpec::mirror(2, 1, 20, 0)).unwrap();
        let small = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
        pool.admit(device(&dir, "new"), PoolConfig::default()).unwrap();
        let bad = pool.find_ld(small).unwrap().members[0];
        pool.mark_chunklet_bad(bad.pd, bad.chunklet_index).unwrap();
        let running = || pool.recovery_status().work == Some(RecoveryWork::Rebalance);
        let moved = std::thread::scope(|s| {
            let rebalance = s.spawn(|| pool.rebalance(RebalanceOptions::default()));
            while !running() {
                assert!(!rebalance.is_finished(), "it moved nothing");
                std::thread::yield_now();
            }
            assert_eq!(pool.rebuild_ld(small).unwrap().rebuilt_members, 1);
            assert!(!running());
            rebalance.join().unwrap()
        });
        assert!(moved.unwrap_err().to_string().contains("was stopped"));
        assert_eq!(pool.metrics().unwrap().migrating_chunklets, 0);
        // It goes on where it was.
        assert!(pool.rebalance(RebalanceOptions::default()).unwrap().converged);
        assert!(!pool.needs_rebalance(5.0).unwrap());
    }

    /// A pool of mirrors on 4 PDs and a fifth, new one, with a move onto that which does not
    /// get far. `f` gets the new PD; the move goes on when it returns.
    fn during_a_move_onto_a_new_pd(lost: bool, f: impl FnOnce(&Pool, PdId)) -> Arc<Pool> {
        let dir = TempDir::new().unwrap();
        let pool = make_pool(&dir, 4);
        let ld = pool.create_ld(LdSpec::mirror(2, 1, 20, 0)).unwrap();
        let new = pool.admit(device(&dir, "new"), PoolConfig::default()).unwrap();
        if lost {
            let gone = pool.find_ld(ld).unwrap().members[0].pd;
            pool.mark_pd_failed(gone).unwrap();
        }
        pool.pace.max_workers.store(0, Ordering::Relaxed);
        std::thread::scope(|s| {
            let moves = s.spawn(|| match lost {
                true => pool.rebuild_ld(ld).map(|_| ()),
                false => pool.rebalance(RebalanceOptions::default()).map(|_| ()),
            });
            while pool.move_onto(new).is_none() {
                assert!(!moves.is_finished(), "it moved nothing there");
                std::thread::yield_now();
            }
            f(&pool, new);
            pool.pace.max_workers.store(32, Ordering::Relaxed);
            let _ = moves.join().unwrap();
        });
        assert_eq!(pool.metrics().unwrap().migrating_chunklets, 0);
        pool
    }

    #[test]
    fn a_drained_pd_gets_nothing_from_a_move_that_was_running() {
        during_a_move_onto_a_new_pd(false, |pool, new| {
            assert_eq!(pool.drain_pd(new).unwrap().members_migrated, 0);
            assert!(pool.lds_on(new).is_empty());
            // It is not a target of the next one either.
            assert!(!pool.needs_rebalance(5.0).unwrap());
        });
        during_a_move_onto_a_new_pd(true, |pool, new| {
            let err = pool.drain_pd(new).unwrap_err().to_string();
            assert!(err.contains("a rebuild puts members"), "{err}");
            assert!(!pool.is_pd_draining(new));
        });
    }

    #[test]
    fn a_disk_is_not_wiped_while_members_are_put_on_it() {
        let pool = during_a_move_onto_a_new_pd(false, |pool, new| {
            let raw = pool.pd(new).unwrap().clone_raw().unwrap();
            pool.mark_pd_failed(new).unwrap();
            let err = pool.reintegrate_wipe(raw).unwrap_err().to_string();
            assert!(err.contains("still being put on"), "{err}");
        });
        assert!(pool.out_of_date_pd(&BTreeSet::from([PdId::new_v4()])).is_some());
    }

    /// Another LD needs a rebuild, or none does.
    #[test]
    fn auto_recover_leaves_a_healthy_ld_to_its_rebalance() {
        during_a_move_onto_a_new_pd(false, |pool, new| {
            assert_eq!(pool.auto_recover(false).failed, 0);
            assert!(pool.move_onto(new).is_some(), "the rebalance was stopped");
        });
    }
}
