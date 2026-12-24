//! Online data rebalance — migrate healthy members from over-full to under-full
//! PDs until per-PD used-skew converges, reusing the online-rebuild 3-phase
//! shadow machinery with a COPY backfill (the source member is healthy).
//!
//! # Why this reuses rebuild
//!
//! A rebalance move is a rebuild whose source is alive: instead of
//! reconstructing the target position from the set, Phase B copies the source
//! chunklet byte-for-byte into the shadow. The foreground `write_forward` path
//! is IDENTICAL — it mirrors the just-written strip of the moving position to
//! the shadow, and for both mirror and RAID5/6 those bytes equal what lands on
//! the source member (verified: full-stripe writes the buf slice / P / Q; RMW's
//! `new_strips[pos]` merges old+new so it equals the source's post-write
//! content). So only the backfill differs; the hot path is untouched.
//!
//! The `rebuild` cell doubles as the per-LD "migration in flight" mutex: both
//! `rebuild_ld_online` and this refuse to start if one is already live, so a
//! rebalance move never races a failover rebuild on the same LD.
//!
//! # Concurrency / crash-safety
//!
//! Same lock order as rebuild (`manifest_lock` → `io_lock` → ascending `PdId`
//! commits). Shadows are marked `Migrating`; a crash mid-move leaves them
//! reclaimed by `reclaim_orphan_migrating` at open with the descriptor still
//! naming the source → data intact. One move = one change of the lists = one epoch
//! bump (onyx's `with_stale_retry` absorbs it); moves run one at a time so a
//! single in-flight foreground IO can never approach the stale-refresh cap.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::error::{ChunkletError, ChunkletResult};
use crate::ld::descriptor::LdList;
use crate::pd::PhysicalDisk;
use crate::pool::backfill::Backfill;
use crate::pool::view::BitmapEdits;
use crate::pool::{PdHealth, Pool, RebuildProgress, SetRebuild, ShadowTarget};
use crate::types::{ChunkletState, LdId, LdMember, PdId, RaidLevel};

#[derive(Clone, Debug)]
pub struct RebalanceOptions {
    /// Stop once worst-case per-PD used skew (`max - min`) is within this
    /// percent of the mean healthy-PD used count.
    pub target_skew_pct: f64,
    /// Hard cap on committed moves per invocation (bounded work budget).
    pub max_moves: usize,
}

impl Default for RebalanceOptions {
    fn default() -> Self {
        Self {
            target_skew_pct: 20.0,
            max_moves: 256,
        }
    }
}

#[derive(Clone, Debug)]
pub struct RebalanceReport {
    pub moves_committed: usize,
    pub skew_before: u32,
    pub skew_after: u32,
    /// True ONLY if the planner declared the pool balanced (skew within target).
    /// False if it stopped for another reason (`max_moves` hit, or `stuck`).
    pub converged: bool,
    /// True if skew still exceeds target but NO legal skew-reducing move exists
    /// (e.g. every under-full PD has only Spare/no Free, or set-PD uniqueness /
    /// Plain-Raid0 blocks every candidate). Distinct from `converged` so an
    /// operator never reads a still-skewed pool as "balanced".
    pub stuck: bool,
}

#[derive(Clone, Copy, Debug)]
struct Move {
    ld_id: LdId,
    flat_index: usize,
    from_pd: PdId,
    to_pd: PdId,
    to_idx: u32,
}

/// Outcome of one planning step.
enum PlanOutcome {
    /// A concrete skew-reducing move to execute.
    Move(Move),
    /// Skew is within target (or the pool is too small to balance).
    Balanced,
    /// Skew exceeds target but no legal skew-reducing move exists.
    Stuck,
}

impl Pool {
    /// Rebalance data across PDs until per-PD used-skew converges below
    /// `opts.target_skew_pct` or `opts.max_moves` moves are committed. Online:
    /// each move keeps foreground IO flowing (write-forward), bounded by the
    /// 256 KiB backfill window and one-move-at-a-time commit.
    pub fn rebalance(&self, opts: RebalanceOptions) -> ChunkletResult<RebalanceReport> {
        let skew_before = self.metrics()?.used_skew_chunklets;
        let mut moves_committed = 0usize;
        let mut converged = false;
        let mut stuck = false;
        while moves_committed < opts.max_moves {
            // Re-plan from fresh per-PD counts each iteration so projections
            // never go stale (a concurrent failover could have changed health).
            match self.plan_one_move(opts.target_skew_pct) {
                PlanOutcome::Balanced => {
                    converged = true;
                    break;
                }
                PlanOutcome::Stuck => {
                    stuck = true;
                    break;
                }
                PlanOutcome::Move(mv) => {
                    self.migrate_one_member(mv)?;
                    moves_committed += 1;
                }
            }
        }
        let skew_after = self.metrics()?.used_skew_chunklets;
        Ok(RebalanceReport {
            moves_committed,
            skew_before,
            skew_after,
            converged,
            stuck,
        })
    }

    /// Pick one skew-reducing, set-safe move, or `None` when the pool is
    /// balanced / no legal move improves it. Reads only; the move is
    /// re-validated under lock in `migrate_one_member`.
    fn plan_one_move(&self, target_skew_pct: f64) -> PlanOutcome {
        let s = self.state.read();
        // Per-PD used + free over healthy, non-draining, present PDs only.
        let mut used: BTreeMap<PdId, u32> = BTreeMap::new();
        let mut first_free: BTreeMap<PdId, u32> = BTreeMap::new();
        for (pd_id, pd) in &s.pds {
            if s.pd_health.get(pd_id) != Some(&PdHealth::Healthy) {
                continue;
            }
            if s.draining.contains(pd_id) {
                continue;
            }
            let (_, bitmap, _) = pd.snapshot();
            used.insert(*pd_id, bitmap.count(ChunkletState::Used));
            if pd.is_unreliable() {
                continue;
            }
            for idx in 0..bitmap.len() {
                if matches!(bitmap.get(idx), Ok(ChunkletState::Free)) {
                    first_free.insert(*pd_id, idx);
                    break;
                }
            }
        }
        if used.len() < 2 {
            return PlanOutcome::Balanced;
        }
        let vals: Vec<u32> = used.values().copied().collect();
        let min = *vals.iter().min().unwrap();
        let max = *vals.iter().max().unwrap();
        let mean = vals.iter().map(|&u| u as f64).sum::<f64>() / vals.len() as f64;
        let skew_pct = if mean > 0.0 {
            (max - min) as f64 / mean * 100.0
        } else {
            0.0
        };
        // Balanced, or moving one chunklet can't help (diff < 2 would just
        // ping-pong the max/min between the two PDs).
        if skew_pct <= target_skew_pct || max - min < 2 {
            return PlanOutcome::Balanced;
        }
        // dst: least-used first, must have a free chunklet. src: most-used first.
        let mut dst_order: Vec<PdId> = used.keys().copied().collect();
        dst_order.sort_by_key(|pd| (used[pd], *pd));
        let mut src_order: Vec<PdId> = used.keys().copied().collect();
        src_order.sort_by_key(|pd| (std::cmp::Reverse(used[pd]), *pd));

        for dst in &dst_order {
            let Some(&to_idx) = first_free.get(dst) else {
                continue;
            };
            for src in &src_order {
                if src == dst || used[src] < used[dst] + 2 {
                    continue;
                }
                let is_good = |m: &LdMember| s.pds[src].has_good_data(m.chunklet_index);
                let member = find_movable_member(&s.ld_list, *src, *dst, is_good);
                if let Some((ld_id, flat_index)) = member {
                    return PlanOutcome::Move(Move {
                        ld_id,
                        flat_index,
                        from_pd: *src,
                        to_pd: *dst,
                        to_idx,
                    });
                }
            }
        }
        PlanOutcome::Stuck
    }

    /// Execute one member move via the rebuild 3-phase machinery with a copy
    /// backfill. All state is re-validated under `manifest_lock` (the plan is a
    /// hint; the pool may have changed since).
    fn migrate_one_member(&self, mv: Move) -> ChunkletResult<()> {
        // ---------------------------- Phase A ----------------------------
        let commit_a = self.manifest_lock.lock();
        let runtime = self
            .state
            .read()
            .ld_runtime
            .get(&mv.ld_id)
            .cloned()
            .ok_or_else(|| {
                ChunkletError::Invariant(format!("LD {} runtime not found", mv.ld_id))
            })?;
        let io_a = runtime.io_lock.write();
        if runtime.rebuild.read().is_some() {
            return Err(ChunkletError::Invariant(format!(
                "LD {} already has an online migration (rebuild/rebalance) in flight",
                mv.ld_id
            )));
        }

        let desc = self
            .find_ld(mv.ld_id)
            .ok_or_else(|| ChunkletError::Invariant(format!("LD {} not found", mv.ld_id)))?;
        let pd_health = self.state.read().pd_health.clone();
        let pds_snapshot: BTreeMap<PdId, Arc<PhysicalDisk>> = self
            .state
            .read()
            .pds
            .iter()
            .filter(|(pd_id, _)| pd_health.get(pd_id) != Some(&PdHealth::Failed))
            .map(|(id, pd)| (*id, pd.clone()))
            .collect();

        let old_member = desc.members[mv.flat_index];
        if old_member.pd != mv.from_pd {
            return Err(ChunkletError::Invariant(
                "rebalance: member moved since planning".into(),
            ));
        }
        let src_pd = pds_snapshot.get(&mv.from_pd).cloned().ok_or_else(|| {
            ChunkletError::Invariant(format!("rebalance src PD {} not healthy", mv.from_pd))
        })?;
        if !src_pd.has_good_data(old_member.chunklet_index) {
            return Err(ChunkletError::Invariant(format!(
                "rebalance: chunklet {}#{} has no good data",
                mv.from_pd, old_member.chunklet_index
            )));
        }
        let dst_pd = pds_snapshot.get(&mv.to_pd).cloned().ok_or_else(|| {
            ChunkletError::Invariant(format!("rebalance dst PD {} not healthy", mv.to_pd))
        })?;
        // A concurrent drain_pd could have marked the destination draining after
        // plan_one_move filtered it out. Never rebalance a live member ONTO a
        // draining PD (rebuild_ld_online strips draining PDs from its targets for
        // the same reason). Re-checked again in Phase C for a drain that starts
        // during the long Phase B copy.
        if self.state.read().draining.contains(&mv.to_pd) {
            return Err(ChunkletError::Invariant(format!(
                "rebalance dst PD {} is draining; abort move",
                mv.to_pd
            )));
        }

        let set_size = desc.set_size as usize;
        let set_idx = mv.flat_index / set_size;
        let base = set_idx * set_size;
        let pos_in_set = mv.flat_index % set_size;
        // Re-check set-PD uniqueness (no runtime assert enforces it; the
        // allocator only proves it by construction, so a hand-placed move must
        // verify it itself).
        for p in 0..set_size {
            if base + p != mv.flat_index && desc.members[base + p].pd == mv.to_pd {
                return Err(ChunkletError::Invariant(format!(
                    "rebalance of LD {} would break set-PD uniqueness (dst {} already in set {})",
                    mv.ld_id, mv.to_pd, set_idx
                )));
            }
        }
        // Confirm the planned dst chunklet is still Free.
        {
            let (_, bitmap, _) = dst_pd.snapshot();
            if !matches!(bitmap.get(mv.to_idx), Ok(ChunkletState::Free)) {
                return Err(ChunkletError::Invariant(format!(
                    "rebalance dst chunklet {}#{} no longer Free",
                    mv.to_pd, mv.to_idx
                )));
            }
        }

        let role = old_member.role;
        let new_gen = old_member.generation.wrapping_add(1);
        let new_member = LdMember {
            pd: mv.to_pd,
            chunklet_index: mv.to_idx,
            role,
            generation: new_gen,
        };

        // Write the shadow header + mark it Migrating (invisible to the
        // allocator; reclaimed at open if we crash before Phase C).
        let claim = BTreeMap::from([(mv.to_pd, vec![(mv.to_idx, role, new_gen)])]);
        self.claim_shadows(desc.id, &claim, &pds_snapshot)?;

        let n_sets = (desc.row_size as usize) * (desc.num_rows as usize);
        let mut targets_by_set: Vec<Option<SetRebuild>> = (0..n_sets).map(|_| None).collect();
        targets_by_set[set_idx] = Some(SetRebuild::new(vec![ShadowTarget {
            pos_in_set,
            pd: dst_pd.clone(),
            chunklet_index: mv.to_idx,
            copy_source: Some((src_pd.clone(), old_member.chunklet_index)),
        }]));
        let progress = Arc::new(RebuildProgress { targets_by_set });
        *runtime.rebuild.write() = Some(progress.clone());

        drop(io_a);
        drop(commit_a);

        let backfill = Backfill::new(self, &runtime, &desc, &pds_snapshot, &pd_health, &progress);
        let copied = backfill.and_then(|b| b.fill_one(set_idx));

        // ---------------------------- Phase C ----------------------------
        let _commit_c = self.manifest_lock.lock();
        let _io_c = runtime.io_lock.write();
        // Abort if a write to the shadow failed OR the destination started draining during
        // Phase B — a concurrent drain must not end with a live member on a
        // draining PD.
        let sr = progress.targets_by_set[set_idx].as_ref();
        let result = if sr.is_some_and(|sr| sr.failed.load(Ordering::Relaxed)) {
            Err(ChunkletError::Invariant(format!(
                "rebalance of LD {} aborted: the new member missed a write, or what it was \
                 copied from is bad",
                mv.ld_id
            )))
        } else if self.state.read().draining.contains(&mv.to_pd) {
            Err(ChunkletError::Invariant(format!(
                "rebalance of LD {} aborted: destination PD started draining",
                mv.ld_id
            )))
        } else {
            // What was copied and what the foreground wrote to it.
            let copied = copied.and_then(|()| dst_pd.sync());
            let edits = BitmapEdits::from([
                (mv.to_pd, vec![(mv.to_idx, ChunkletState::Used)]),
                (
                    mv.from_pd,
                    vec![(old_member.chunklet_index, ChunkletState::Free)],
                ),
            ]);
            let moves = [(mv.flat_index, old_member, new_member)];
            copied
                .and_then(|()| self.with_moved_members(mv.ld_id, &moves))
                .and_then(|desc| self.commit_moved_members(&desc, &edits))
        };
        // Clear the cell whatever the outcome, or the per-LD "migration in flight"
        // gate stays shut for good.
        *runtime.rebuild.write() = None;
        if let Err(e) = result {
            // Best effort, the next open sweeps up what is left.
            let _ = dst_pd
                .commit_manifest(|_body, bitmap| bitmap.set(mv.to_idx, ChunkletState::Free));
            return Err(e);
        }
        runtime.bump();
        Ok(())
    }
}

/// Find a member on `src` that `is_good`, in a redundant, striped LD whose set has no member on
/// `dst` (set-PD uniqueness must survive the move). Plain / Raid0 are skipped:
/// they have no `write_forward`, so an online copy could drift from concurrent
/// foreground writes.
fn find_movable_member(
    ld_list: &LdList,
    src: PdId,
    dst: PdId,
    is_good: impl Fn(&LdMember) -> bool,
) -> Option<(LdId, usize)> {
    for ld in &ld_list.lds {
        if matches!(ld.raid_level, RaidLevel::Plain | RaidLevel::Raid0) {
            continue;
        }
        let set_size = ld.set_size as usize;
        for (flat_index, m) in ld.members.iter().enumerate() {
            if m.pd != src || !is_good(m) {
                continue;
            }
            let base = (flat_index / set_size) * set_size;
            let collides = (0..set_size).any(|p| ld.members[base + p].pd == dst);
            if !collides {
                return Some((ld.id, flat_index));
            }
        }
    }
    None
}
