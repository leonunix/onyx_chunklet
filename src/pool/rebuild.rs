//! Pool::rebuild_ld — LD rebuild after PD failure.
//!
//! Finds the members on Failed PDs or without good data ([`Pool::is_lost`]) or on
//! draining PDs, picks replacement chunklets on live PDs (HA constraint: not on a PD
//! already used by other live members of the same set), and has [`super::migrate`] move
//! them there.
//!
//! Only Mirror / Raid5 / Raid6 can be rebuilt; Plain / Raid0 fail with
//! `Unsupported` since they have no redundancy. Raid5 can only tolerate
//! 1 failure per set, Raid6 up to 2. More failures than the level can
//! cover return `Invariant("unrecoverable")`.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::error::{ChunkletError, ChunkletResult};
use crate::ld::descriptor::LdDescriptor;
use crate::pd::PhysicalDisk;
use crate::pool::migrate::Plan;
use crate::pool::pace::RecoveryWork;
use crate::pool::placement::{plan_rebuild, Placement};
use crate::pool::Pool;
use crate::types::{LdId, LdMember, PdId, RaidLevel};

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

/// What became of the members that had to be replaced.
struct Replaced {
    rebuilt: usize,
    /// There was no place for these.
    homeless: usize,
    /// A set that lost too many members.
    broken: Option<ChunkletError>,
}

impl Pool {
    /// Rebuild any failed members of the given LD onto spare chunklets. `auto_recover` and
    /// `drain_pd` reach this same entry point.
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

    /// Replace the lost members of a redundant LD, and those on a PD that is drained. It
    /// stays in use meanwhile, see [`super::migrate`].
    fn rebuild_ld_online(&self, ld_id: LdId) -> ChunkletResult<RebuildReport> {
        let draining = self.state.read().draining.clone();
        let to_replace = |m: &LdMember| draining.contains(&m.pd) || self.is_lost(m);
        if !self.find_ld(ld_id).is_some_and(|desc| desc.members.iter().any(to_replace)) {
            return Ok(RebuildReport {
                ld_id,
                rebuilt_members: 0,
                skipped: true,
            });
        }
        self.stop_rebalances()?;
        let mut done = self.replace_members(ld_id, false)?;
        // One target that fails its writes fails the whole rebuild, each time. So the PDs that
        // did before get only what has no other place, once all the rest is done.
        let is_unreliable = || self.state.read().pds.values().any(|pd| pd.is_unreliable());
        if done.homeless > 0 && is_unreliable() {
            let first = done.rebuilt;
            done = self.replace_members(ld_id, true)?;
            done.rebuilt += first;
        }
        if let Some(e) = done.broken {
            return Err(e);
        }
        if done.homeless > 0 {
            return Err(ChunkletError::NoRoom(format!(
                "{} of {} members to replace do not fit on the live PDs outside their sets",
                done.homeless,
                done.homeless + done.rebuilt
            )));
        }
        Ok(RebuildReport {
            ld_id,
            rebuilt_members: done.rebuilt,
            skipped: done.rebuilt == 0,
        })
    }

    /// Replace what can be replaced: a set that cannot must not keep the others from it.
    fn replace_members(&self, ld_id: LdId, use_unreliable: bool) -> ChunkletResult<Replaced> {
        let mut broken = None;
        let mut homeless = 0;
        let rebuilt = self.move_members(ld_id, RecoveryWork::Rebuild, |before| {
            let desc = &before.desc;
            let n = desc.set_size as usize;
            let can_lose = desc.raid_level.tolerance(n);
            let mut to_replace = Vec::with_capacity(desc.members.len() / n);
            for (set_idx, set) in desc.members.chunks(n).enumerate() {
                let (mut members, others): (Vec<usize>, Vec<usize>) =
                    (0..n).partition(|pos| self.is_lost(&set[*pos]));
                if members.len() > can_lose {
                    broken.get_or_insert_with(|| {
                        ChunkletError::Invariant(format!(
                            "{:?} set {set_idx} lost {} members (max tolerable: {can_lose})",
                            desc.raid_level,
                            members.len(),
                        ))
                    });
                    members.clear();
                } else {
                    let drained = |pos: &usize| before.draining.contains(&set[*pos].pd);
                    members.extend(others.into_iter().filter(drained));
                }
                to_replace.push(members);
            }
            let mut targets = before.pds.clone();
            targets.retain(|pd_id, pd| {
                !before.draining.contains(pd_id) && (use_unreliable || !pd.is_unreliable())
            });
            let plan = self.plan_placement(desc, &to_replace, &targets)?;
            homeless = plan.homeless;
            Ok(Plan {
                desc: plan.desc,
                moved: plan.placed,
            })
        })?;
        Ok(Replaced {
            rebuilt,
            homeless,
            broken,
        })
    }

    /// Choose the replacement chunklets of a rebuild: `desc` with the members at
    /// `to_replace` moved to PDs of `targets` outside their sets, as far as there is room.
    fn plan_placement(
        &self,
        desc: &LdDescriptor,
        to_replace: &[Vec<usize>],
        targets: &BTreeMap<PdId, Arc<PhysicalDisk>>,
    ) -> ChunkletResult<Placement> {
        let n = desc.set_size as usize;
        let lost = |set: &[LdMember]| set.iter().filter(|m| self.is_lost(m)).count();
        let sets = desc.members.chunks(n);
        let urgent: Vec<bool> =
            sets.map(|set| lost(set) > 0 && lost(set) >= desc.raid_level.tolerance(n)).collect();
        let others = self.room()?.waiting(Some(desc.id), |m| self.is_lost(m));
        let free = self.snapshot_working_free(targets)?;
        let per_pd = targets.values().map(|pd| pd.total_chunklets());
        let slack = per_pd.min().unwrap_or(0) / RUN_SLACK_DIVISOR;
        Ok(plan_rebuild(desc, to_replace, &urgent, &free, &others, slack as usize))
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::RawDevice;
    use crate::ld::LogicalDisk;
    use crate::pool::placement::plan_replacements;
    use crate::pool::view::BitmapEdits;
    use crate::pool::{LdSpec, PdHealth, PoolConfig};
    use crate::types::{ChunkletState, HaDomain, LdRole, CHUNKLET_SIZE, PD_RESERVED_BYTES};
    use std::collections::BTreeSet;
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
            let plan = pool.plan_placement(&desc, &failed, &pds).unwrap();
            assert_eq!(plan.homeless, 0);
            plan.desc
        } else {
            let free = pool.snapshot_working_free(&pds).unwrap();
            plan_replacements(&desc, &failed, &free, None).unwrap()
        };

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
                let new = pool.plan_placement(desc, &failed, &pds).unwrap();
                assert_eq!(new.homeless, 0);
                assert_legal(&new.desc, &[victim]);
            }
        }
    }

    /// Fill random pools to the last row that the room check lets in, and fail a disk: the
    /// rebuilds of the LDs, one after the other, find a place for all that was on it.
    #[test]
    fn what_the_room_check_allows_can_be_rebuilt() {
        use rand::{Rng, SeedableRng};
        let mut rng = rand::rngs::StdRng::seed_from_u64(3);
        let mut replaced = 0;
        for round in 0..150 {
            let dir = TempDir::new().unwrap();
            let pds = rng.gen_range(4..11);
            let (pool, _) = sparse_pool(&dir, pds, rng.gen_range(20..60));
            for _ in 0..rng.gen_range(2..5) {
                let width = rng.gen_range(3..pds.max(4) as u8);
                let rows = rng.gen_range(1..40);
                let spec = |rows| match width % 3 {
                    0 => LdSpec::mirror(2, 1, rows, 0),
                    1 => LdSpec::raid5(width - 1, 1, rows, 0),
                    _ => LdSpec::raid6(width.max(4) - 2, 1, rows, 0),
                };
                // What cannot be replaced on any disk of the pool does not count here.
                if spec(1).set_size as usize >= pds {
                    continue;
                }
                let _ = pool.create_ld(spec(rows));
            }
            let Some(last) = pool.list_lds().pop() else { continue };
            for rows in [16, 8, 4, 2, 1, 1] {
                let _ = pool.extend_ld(last.id, rows);
            }
            assert_eq!(pool.recovery_room().unwrap().short, None);

            let ids: Vec<PdId> = live_pds(&pool).into_keys().collect();
            let victim = ids[rng.gen_range(0..pds)];
            pool.mark_pd_failed(victim).unwrap();
            for ld_id in pool.recovery_order() {
                let desc = pool.find_ld(ld_id).unwrap();
                let failed = lost_members(&desc, victim);
                let plan = pool.plan_placement(&desc, &failed, &live_pds(&pool)).unwrap();
                assert_eq!(plan.homeless, 0, "round {round}: LD {ld_id} of {pds} PDs");
                assert_legal(&plan.desc, &[victim]);
                replaced += pool.move_without_data(&plan.desc);
            }
        }
        assert!(replaced > 1_000, "{replaced}");
    }

    /// The sets of a dead LD cannot be rebuilt, so nothing has to be kept free for them.
    #[test]
    fn a_set_that_is_destroyed_needs_no_room() {
        let dir = TempDir::new().unwrap();
        let (pool, _) = sparse_pool(&dir, 5, 10);
        let mirror = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
        let raid6 = pool.create_ld(LdSpec::raid6(2, 1, 1, 0)).unwrap();
        let members = pool.find_ld(mirror).unwrap().members;
        let waiting = || {
            let waiting = pool.room().unwrap().waiting(None, |m| pool.is_lost(m));
            let mut waiting: Vec<_> = waiting.iter().map(|w| (w.lost, w.urgent)).collect();
            waiting.sort();
            waiting
        };
        let of_raid6 = |pds: &[PdId]| {
            let members = pool.find_ld(raid6).unwrap().members;
            members.iter().filter(|m| pds.contains(&m.pd)).count()
        };
        pool.mark_pd_failed(members[0].pd).unwrap();
        assert!(waiting().contains(&(1, true)));
        pool.mark_pd_failed(members[1].pd).unwrap();
        let lost = of_raid6(&[members[0].pd, members[1].pd]);
        assert_eq!(waiting(), [(lost, lost == 2)]);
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
