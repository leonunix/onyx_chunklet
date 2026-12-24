//! Pool::rebuild_ld — synchronous LD rebuild after PD failure.
//!
//! Walks the LD descriptor, finds members on Failed PDs or without good data
//! ([`Pool::is_lost`]) or on draining PDs, allocates
//! replacement chunklets on live PDs (HA constraint: not on a PD already
//! used by other live members of the same set), reconstructs the data
//! via the LD's `reconstruct_member_strip` helper, and commits the new
//! descriptor + bitmap state across all live PDs. A member on a draining PD that has
//! good data is copied instead, like in a rebalance.
//!
//! Only Mirror / Raid5 / Raid6 can be rebuilt; Plain / Raid0 fail with
//! `Unsupported` since they have no redundancy. Raid5 can only tolerate
//! 1 failure per set, Raid6 up to 2. More failures than the level can
//! cover return `Invariant("unrecoverable")`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::chunklet::ChunkletHeader;
use crate::error::{ChunkletError, ChunkletResult};
use crate::ld::descriptor::{LdDescriptor, LdList};
use crate::pd::PhysicalDisk;
use crate::pool::backfill::Backfill;
use crate::pool::placement::{plan_replacements, plan_tight};
use crate::pool::view::BitmapEdits;
use crate::pool::{PdHealth, Pool, RebuildProgress, SetRebuild, ShadowTarget};
use crate::types::{ChunkletState, LdId, LdMember, LdRole, PdId, RaidLevel};

/// A rebuild may leave a target PD this fraction of a PD (0.8%) fuller than
/// strict balancing would, in exchange for long descriptor runs. Zero below 128
/// chunklets per PD, where descriptors are small anyway.
const RUN_SLACK_DIVISOR: u32 = 128;

#[derive(Clone, Debug)]
pub struct RebuildReport {
    pub ld_id: LdId,
    pub rebuilt_members: usize,
    pub skipped: bool,
}

impl Pool {
    /// Rebuild any failed members of the given LD onto spare chunklets.
    ///
    /// RAID6 uses the ONLINE (non-blocking) path — foreground IO keeps flowing
    /// during the backfill. Other levels still use the blocking path (converted
    /// in a follow-up). `auto_recover` / `drain_pd` reach this same entry point.
    pub fn rebuild_ld(&self, ld_id: LdId) -> ChunkletResult<RebuildReport> {
        let level = self
            .find_ld(ld_id)
            .ok_or_else(|| ChunkletError::Invariant(format!("LD {} not found", ld_id)))?
            .raid_level;
        match level {
            RaidLevel::Mirror | RaidLevel::Raid5 | RaidLevel::Raid6 => {
                self.rebuild_ld_online(ld_id)
            }
            RaidLevel::Plain | RaidLevel::Raid0 => Err(ChunkletError::Unsupported(format!(
                "{:?} has no redundancy; cannot rebuild after PD failure",
                level
            ))),
        }
    }

    /// Online (non-blocking) rebuild for redundant LDs (Mirror / Raid5 / Raid6).
    /// Three phases:
    ///
    /// - **A** (brief `manifest_lock` + `io_lock.write()`): plan spares, write
    ///   their chunklet headers, mark them `Migrating`, install `RebuildProgress`
    ///   into the runtime cell. The descriptor is NOT changed and the epoch is
    ///   NOT bumped, so live handles keep serving and just start observing the
    ///   rebuild cell.
    /// - **B** (`io_lock.read()`, concurrent with foreground): [`Backfill`] fills
    ///   each failed member's shadow chunklet from current survivors, one stripe
    ///   batch at a time under the SHARED stripe lock, advancing the per-set
    ///   cursor. Foreground writes below the cursor write-forward to the shadow
    ///   (see `LdRaid6::write_forward`); the failed position stays `None` so
    ///   reads reconstruct as before.
    /// - **C** (brief `manifest_lock` + `io_lock.write()`, every few seconds for the
    ///   sets that are done): swap the descriptor to the spares (`Migrating`→`Used`,
    ///   old chunklet→`Free`) and bump the epoch so handles reopen onto the spares.
    ///   If a shadow write or a survivor failed, reclaim the `Migrating` spares that
    ///   are left and return `Err`.
    fn rebuild_ld_online(&self, ld_id: LdId) -> ChunkletResult<RebuildReport> {
        // ---------------------------- Phase A ----------------------------
        let commit_a = self.manifest_lock.lock();
        let runtime = self
            .state
            .read()
            .ld_runtime
            .get(&ld_id)
            .cloned()
            .ok_or_else(|| ChunkletError::Invariant(format!("LD {} runtime not found", ld_id)))?;
        let io_a = runtime.io_lock.write();

        // Concurrency gate: the `rebuild` cell is the per-LD "migration in flight"
        // mutex. Phase B runs under `io_lock.read()`, so without this a second
        // rebuild / failover / rebalance entering Phase A could clobber the cell
        // and race the first migration's shadow set. Refuse if one is already
        // live. (Also hardens rebalance, which shares this cell.)
        if runtime.rebuild.read().is_some() {
            return Err(ChunkletError::Invariant(format!(
                "LD {} already has an online migration (rebuild/rebalance) in flight",
                ld_id
            )));
        }

        let desc = self
            .find_ld(ld_id)
            .ok_or_else(|| ChunkletError::Invariant(format!("LD {} not found", ld_id)))?;
        let pd_health = self.state.read().pd_health.clone();
        let pds_snapshot: BTreeMap<PdId, Arc<PhysicalDisk>> = self
            .state
            .read()
            .pds
            .iter()
            .filter(|(pd_id, _)| pd_health.get(pd_id) != Some(&PdHealth::Failed))
            .filter(|(_, pd)| !pd.is_out_of_date())
            .map(|(pd_id, pd)| (*pd_id, pd.clone()))
            .collect();
        let draining = self.state.read().draining.clone();

        // Identify members needing rebuild per set. `io_lock` keeps writes out, so
        // the answer stands until the end of Phase A.
        let member_needs_rebuild =
            |m: &LdMember| draining.contains(&m.pd) || self.is_lost(m);
        let n_per_set = desc.set_size as usize;
        let n_sets = (desc.row_size as usize) * (desc.num_rows as usize);
        let mut failed_per_set: Vec<Vec<usize>> = vec![Vec::new(); n_sets];
        let mut total_failed = 0usize;
        for set_idx in 0..n_sets {
            let base = set_idx * n_per_set;
            for pos in 0..n_per_set {
                if member_needs_rebuild(&desc.members[base + pos]) {
                    failed_per_set[set_idx].push(pos);
                    total_failed += 1;
                }
            }
        }
        if total_failed == 0 {
            return Ok(RebuildReport {
                ld_id,
                rebuilt_members: 0,
                skipped: true,
            });
        }
        let max_failed_per_set = desc.raid_level.tolerance(n_per_set);
        for (set_idx, failed) in failed_per_set.iter().enumerate() {
            if failed.len() > max_failed_per_set {
                return Err(ChunkletError::Invariant(format!(
                    "{:?} set {} lost {} members (max tolerable: {})",
                    desc.raid_level,
                    set_idx,
                    failed.len(),
                    max_failed_per_set
                )));
            }
        }

        // Plan the spare placement (same as blocking): new_desc points failed
        // positions at fresh chunklets on live PDs outside the surviving set.
        let new_desc = self.plan_placement(&desc, &failed_per_set, &pds_snapshot, &draining)?;
        // Shadow allocations per PD (Free->Migrating up front; flipped to Used
        // per-set at commit). The freed-old-member set is computed per-set at
        // commit time from `desc` vs `committed_desc`, not globally here.
        let mut new_alloc_by_pd: BTreeMap<PdId, Vec<(u32, LdRole, u8)>> = BTreeMap::new();
        for (set_idx, failed) in failed_per_set.iter().enumerate() {
            for &pos in failed {
                let m = &new_desc.members[set_idx * n_per_set + pos];
                new_alloc_by_pd.entry(m.pd).or_default().push((
                    m.chunklet_index,
                    m.role,
                    m.generation,
                ));
            }
        }

        // Build + install the rebuild plan cell. targets_by_set[s] carries the
        // shadow targets for set s (aligned to failed positions in new_desc).
        let mut targets_by_set: Vec<Option<SetRebuild>> = Vec::with_capacity(n_sets);
        for (set_idx, failed) in failed_per_set.iter().enumerate() {
            if failed.is_empty() {
                targets_by_set.push(None);
                continue;
            }
            let base = set_idx * n_per_set;
            let mut shadows = Vec::with_capacity(failed.len());
            for &pos in failed {
                let m = &new_desc.members[base + pos];
                let pd = pds_snapshot.get(&m.pd).ok_or_else(|| {
                    ChunkletError::Invariant(format!("shadow PD {} missing", m.pd))
                })?;
                let old = desc.members[base + pos];
                let good = pds_snapshot.get(&old.pd).filter(|_| !self.is_lost(&old));
                shadows.push(ShadowTarget {
                    pos_in_set: pos,
                    pd: pd.clone(),
                    chunklet_index: m.chunklet_index,
                    // On a PD that is drained.
                    copy_source: good.map(|pd| (pd.clone(), old.chunklet_index)),
                });
            }
            targets_by_set.push(Some(SetRebuild::new(shadows)));
        }
        let progress = Arc::new(RebuildProgress { targets_by_set });

        // Write the shadow chunklet headers + mark the spares Migrating (invisible
        // to the allocator; reclaimed at open if we crash before Phase C). The
        // descriptor still names the OLD failed members, so foreground stays
        // degraded (reads reconstruct) until Phase C swaps.
        if let Err(e) = self.claim_shadows(new_desc.id, &new_alloc_by_pd, &pds_snapshot) {
            reclaim_uncommitted_shadows(&progress, &[]);
            return Err(e);
        }
        *runtime.rebuild.write() = Some(progress.clone());

        drop(io_a);
        drop(commit_a);

        let mut set_committed = vec![false; n_sets];
        let backfill =
            Backfill::new(self, &runtime, &desc, &pds_snapshot, &pd_health, &progress);
        let result = backfill.and_then(|b| b.run(&new_desc, &mut set_committed));
        if let Err(e) = result {
            // Reclaim the shadows of every set that never committed (committed sets
            // are live `Used` members now). `io_lock` first waits for the writes
            // that still forward to them.
            let _commit = self.manifest_lock.lock();
            let _io = runtime.io_lock.write();
            *runtime.rebuild.write() = None;
            reclaim_uncommitted_shadows(&progress, &set_committed);
            return Err(e);
        }
        *runtime.rebuild.write() = None;

        Ok(RebuildReport {
            ld_id,
            rebuilt_members: total_failed,
            skipped: false,
        })
    }

    /// Phase A of a rebuild or a move: write the headers of the chunklets it moves members
    /// to and mark them `Migrating`.
    pub(super) fn claim_shadows(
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

    /// Choose the replacement chunklets of a rebuild: `desc` with every failed
    /// member moved to a live, non-draining PD outside its set.
    fn plan_placement(
        &self,
        desc: &LdDescriptor,
        failed_per_set: &[Vec<usize>],
        pds_snapshot: &BTreeMap<PdId, Arc<PhysicalDisk>>,
        draining: &BTreeSet<PdId>,
    ) -> ChunkletResult<LdDescriptor> {
        let mut working_free = self.snapshot_working_free(pds_snapshot)?;
        working_free.retain(|pd, _| !draining.contains(pd));
        let slack = working_free
            .keys()
            .map(|pd| pds_snapshot[pd].total_chunklets() / RUN_SLACK_DIVISOR)
            .min()
            .unwrap_or(0) as usize;
        // On a nearly full pool the first two can use up the only PD a later set may
        // move to. The last one fails only if there is no placement at all.
        let plan = |free: &BTreeMap<PdId, Vec<u32>>| {
            plan_replacements(desc, failed_per_set, free, Some(slack))
                .or_else(|_| plan_replacements(desc, failed_per_set, free, None))
                .or_else(|_| plan_tight(desc, failed_per_set, free))
        };
        // One target that fails its writes fails the whole rebuild, each time.
        let mut reliable = working_free.clone();
        reliable.retain(|pd, _| !pds_snapshot[pd].is_unreliable());
        plan(&reliable).or_else(|_| plan(&working_free))
    }

    /// Snapshot per-live-PD free chunklet index lists. Spare-state chunklets
    /// are folded in as well so rebuild can dip into the spare pool when free
    /// is exhausted. Thin wrapper over the shared `collect_free_indices_per_pd`
    /// helper in `pool/mod.rs`.
    fn snapshot_working_free(
        &self,
        pds_snapshot: &BTreeMap<PdId, Arc<PhysicalDisk>>,
    ) -> ChunkletResult<BTreeMap<PdId, Vec<u32>>> {
        crate::pool::collect_free_indices_per_pd(pds_snapshot, /* include_spare */ true)
    }

    pub(super) fn write_header(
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
    use crate::ld::LogicalDisk;
    use crate::pool::{LdSpec, PoolConfig};
    use crate::types::{HaDomain, LdMember, CHUNKLET_SIZE, PD_RESERVED_BYTES};
    use std::path::PathBuf;
    use tempfile::TempDir;

    fn sparse_pool(dir: &TempDir, pds: usize, chunklets: u64) -> (Arc<Pool>, Vec<PathBuf>) {
        let paths: Vec<PathBuf> = (0..pds)
            .map(|i| dir.path().join(format!("pd{i}")))
            .collect();
        let size = 2 * PD_RESERVED_BYTES + chunklets * CHUNKLET_SIZE;
        let raws = paths
            .iter()
            .map(|p| RawDevice::open_or_create(p, size).unwrap())
            .collect();
        (Pool::create(raws, PoolConfig::default()).unwrap(), paths)
    }

    fn reopen(paths: &[PathBuf]) -> Arc<Pool> {
        Pool::open(crate::pool::open_paths(paths).unwrap()).unwrap()
    }

    fn live_pds(pool: &Pool) -> BTreeMap<PdId, Arc<PhysicalDisk>> {
        let s = pool.state.read();
        s.pds
            .iter()
            .filter(|(id, _)| s.pd_health.get(id) != Some(&PdHealth::Failed))
            .map(|(id, pd)| (*id, pd.clone()))
            .collect()
    }

    /// Free (incl. spare) chunklets of the fullest and the emptiest live PD.
    fn free_range(pool: &Pool) -> (usize, usize) {
        let free = pool.snapshot_working_free(&live_pds(pool)).unwrap();
        let counts = || free.values().map(|v| v.len());
        (counts().min().unwrap(), counts().max().unwrap())
    }

    /// Per set, the positions of the members on `victim`.
    fn lost_members(desc: &LdDescriptor, victim: PdId) -> Vec<Vec<usize>> {
        let n = desc.set_size as usize;
        let lost = |set: &[LdMember]| (0..n).filter(|&i| set[i].pd == victim).collect();
        desc.members.chunks(n).map(lost).collect()
    }

    /// Fail `victim` and run a rebuild of `ld_id` minus the 1 GiB copy per set:
    /// the real plan, then the real manifest commit after every 200th set.
    fn fail_and_replace(pool: &Pool, ld_id: LdId, victim: PdId, compact: bool) -> LdDescriptor {
        pool.mark_pd_failed(victim).unwrap();
        let pds = live_pds(pool);
        let desc = pool.find_ld(ld_id).unwrap();
        let n = desc.set_size as usize;
        let failed = lost_members(&desc, victim);
        let new_desc = if compact {
            pool.plan_placement(&desc, &failed, &pds, &BTreeSet::new())
        } else {
            let free = pool.snapshot_working_free(&pds).unwrap();
            plan_replacements(&desc, &failed, &free, None)
        }
        .unwrap();

        let mut committed = desc.clone();
        let mut alloc = BitmapEdits::new();
        for (set_idx, failed) in failed.iter().enumerate() {
            for &pos in failed {
                let m = new_desc.members[set_idx * n + pos];
                committed.members[set_idx * n + pos] = m;
                alloc
                    .entry(m.pd)
                    .or_default()
                    .push((m.chunklet_index, ChunkletState::Used));
            }
            if set_idx % 200 == 199 || set_idx + 1 == new_desc.members.len() / n {
                pool.commit_moved_members(&committed, &alloc).unwrap();
                alloc.clear();
            }
        }
        assert_eq!(committed, new_desc);
        new_desc
    }

    fn assert_legal(desc: &LdDescriptor, dead: &[PdId]) {
        let mut seen = BTreeSet::new();
        for (set_idx, set) in desc.members.chunks(desc.set_size as usize).enumerate() {
            let pds: BTreeSet<PdId> = set.iter().map(|m| m.pd).collect();
            assert_eq!(pds.len(), set.len(), "set {set_idx} repeats a PD");
            for m in set {
                assert!(!dead.contains(&m.pd), "set {set_idx} is still on a dead PD");
                assert!(seen.insert((m.pd, m.chunklet_index)), "{m:?} placed twice");
            }
        }
    }

    #[test]
    fn aborted_rebuild_frees_its_shadows_in_one_commit_per_pd() {
        let dir = TempDir::new().unwrap();
        let (pool, _paths) = sparse_pool(&dir, 2, 16);
        let pds: Vec<_> = live_pds(&pool).into_values().collect();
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
                (set != 1).then(|| SetRebuild::new(pds.iter().enumerate().map(shadow).collect()))
            })
            .collect();
        let progress = RebuildProgress { targets_by_set };
        let gens: Vec<u64> = pds.iter().map(|pd| pd.manifest_gen()).collect();

        reclaim_uncommitted_shadows(&progress, &[true, false, false, false]);

        for (pd, gen) in pds.iter().zip(gens) {
            let states: Vec<_> = (4..8).map(|i| pd.chunklet_state(i).unwrap()).collect();
            use ChunkletState::{Free, Migrating};
            assert_eq!(states, [Migrating, Migrating, Free, Free]);
            assert_eq!(pd.manifest_gen(), gen + 1);
        }
    }

    /// The layout of a pool that fills its 10 disks but for the room to lose one: a RAID6
    /// of 7400 rows and two mirrors. Whichever disk fails, all its members find a place.
    #[test]
    fn a_full_pool_can_replace_any_one_pd() {
        let dir = TempDir::new().unwrap();
        let (pool, _) = sparse_pool(&dir, 10, 7_153);
        let specs = [
            LdSpec::raid6(6, 1, 7_400, 0),
            LdSpec::mirror(2, 2, 32, 0),
            LdSpec::mirror(2, 2, 1_024, 0),
        ];
        let lds = specs.map(|spec| pool.find_ld(pool.create_ld(spec).unwrap()).unwrap());
        for victim in live_pds(&pool).into_keys() {
            let mut pds = live_pds(&pool);
            pds.remove(&victim);
            for desc in &lds {
                let failed = lost_members(desc, victim);
                let new = pool.plan_placement(desc, &failed, &pds, &BTreeSet::new()).unwrap();
                assert_legal(&new, &[victim]);
            }
        }
    }

    /// Two PD failures in a row on a 10-PD pool with a RAID6 6+2 LD of thousands
    /// of rows. Strict balancing drives the descriptor past 64 KiB, which must
    /// still commit; the shipped placement keeps it tiny at the same balance.
    #[test]
    fn two_pd_failures_on_an_ld_of_thousands_of_rows() {
        const PD_CHUNKLETS: u64 = 7_700;
        let slack = (PD_CHUNKLETS / RUN_SLACK_DIVISOR as u64) as usize;
        let mut strict_spread = Vec::new();
        for compact in [false, true] {
            let dir = TempDir::new().unwrap();
            let (pool, paths) = sparse_pool(&dir, 10, PD_CHUNKLETS);
            let ld_id = pool.create_ld(LdSpec::raid6(6, 1, 7_000, 0)).unwrap();
            assert_eq!(free_range(&pool), (2_100, 2_100));

            let mut dead = Vec::new();
            for failure in 0..2 {
                let victim = *live_pds(&pool).keys().next().unwrap();
                dead.push(victim);
                let desc = fail_and_replace(&pool, ld_id, victim, compact);
                assert_legal(&desc, &dead);
                let (least, most) = free_range(&pool);
                let len = desc.encoded_len();
                if compact {
                    assert!(len < 16 * 1024, "failure {failure}: {len} B");
                    assert!(
                        most - least <= strict_spread[failure] + 2 * slack,
                        "failure {failure}: free {least}..{most}, strict balancing \
                         spreads {}",
                        strict_spread[failure]
                    );
                } else {
                    assert!(len > 64 * 1024, "failure {failure}: {len} B");
                    strict_spread.push(most - least);
                }
            }

            let want = pool.find_ld(ld_id).unwrap();
            drop(pool);
            let pool = reopen(&paths);
            assert_eq!(pool.find_ld(ld_id).unwrap(), want);
            assert_eq!(pool.last_reconciliation_count(), 0);
        }
    }

    /// The whole online rebuild, data included, on an LD whose descriptor is far
    /// past 64 KiB. Only two sets touch the PDs that fail, so it stays short.
    #[test]
    fn online_rebuild_of_a_fragmented_ld_across_two_failures() {
        const ROWS: usize = 3_000;
        let dir = TempDir::new().unwrap();
        let (pool, paths) = sparse_pool(&dir, 10, 3_600);
        let ids: Vec<PdId> = pool.list_pds().iter().map(|i| i.pd_id).collect();
        let (first, second) = (ids[8], ids[9]);
        // Neighbouring rows swap their chunklets, which breaks a run every 2 rows.
        let mut members: Vec<LdMember> = (0..ROWS * 8)
            .map(|flat| LdMember {
                pd: ids[flat % 8],
                chunklet_index: 200 + ((flat / 8) as u32 ^ 1),
                role: match flat % 8 {
                    6 => LdRole::ParityP,
                    7 => LdRole::ParityQ,
                    _ => LdRole::Data,
                },
                generation: 0,
            })
            .collect();
        members[5 * 8 + 2].pd = first;
        members[(ROWS - 1) * 8 + 4].pd = second;
        let desc = LdDescriptor {
            id: LdId::new_v4(),
            raid_level: RaidLevel::Raid6,
            set_size: 8,
            row_size: 1,
            num_rows: ROWS as u16,
            strip_size_log2: 0,
            ha_domain: HaDomain::Pd,
            members,
        };
        assert!(desc.encoded_len() > 4 * 64 * 1024);
        let mut alloc = BitmapEdits::new();
        for m in &desc.members {
            alloc
                .entry(m.pd)
                .or_default()
                .push((m.chunklet_index, ChunkletState::Used));
        }
        pool.commit_moved_members(&desc, &alloc).unwrap();
        drop(pool);

        let pool = reopen(&paths);
        let set_bytes = desc.capacity_bytes().unwrap() / ROWS as u64;
        let payload = |set: u64| -> Vec<u8> {
            (0..256 * 1024u64)
                .map(|i| ((i * 13 + set * 7 + i / 4096) % 251) as u8)
                .collect()
        };
        let sets = [0, 5, ROWS as u64 - 1];
        let ld = pool.open_ld(desc.id).unwrap();
        for set in sets {
            ld.write_at(set * set_bytes, &payload(set)).unwrap();
        }
        let check = |ld: &dyn LogicalDisk, what: &str| {
            for set in sets {
                let mut got = vec![0u8; payload(set).len()];
                ld.read_at(set * set_bytes, &mut got).unwrap();
                assert!(got == payload(set), "{what}: set {set} differs");
            }
        };

        let mut dead = Vec::new();
        for (victim, lost) in [(first, 1), (second, 2)] {
            dead.push(victim);
            pool.mark_pd_failed(victim).unwrap();
            check(&*pool.open_ld(desc.id).unwrap(), "degraded");
            let report = pool.rebuild_ld(desc.id).unwrap();
            // The first rebuild moves its member to the emptiest PD: `second`.
            assert_eq!(report.rebuilt_members, lost);
            assert_legal(&pool.find_ld(desc.id).unwrap(), &dead);
            check(&*pool.open_ld(desc.id).unwrap(), "rebuilt");
        }

        let want = pool.find_ld(desc.id).unwrap();
        drop((ld, pool));
        let pool = reopen(&paths);
        assert_eq!(pool.find_ld(desc.id).unwrap(), want);
        check(&*pool.open_ld(desc.id).unwrap(), "reopened");
    }
}
