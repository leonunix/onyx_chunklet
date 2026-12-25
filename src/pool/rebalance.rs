//! Online data rebalance: move members from fuller to emptier PDs, without the redundancy
//! being touched. The copies are made like those of a rebuild ([`super::migrate`]), at the
//! lowest priority next to user IO, and a rebuild that has something to do ends it.
//!
//! Each LD is spread evenly for itself first. A small LD that takes every write, as onyx's
//! write buffer does, would otherwise stay off a new disk, which is filled just as well with
//! members of the largest LD. What is left is made even over all LDs, but only by moves that
//! do not make an LD less even. So every move brings one of the two nearer to its end, and
//! the next rebalance does not take it back.

use std::collections::{BTreeMap, VecDeque};

use crate::error::ChunkletResult;
use crate::ld::descriptor::LdDescriptor;
use crate::pool::migrate::{Before, Plan};
use crate::pool::pace::RecoveryWork;
use crate::pool::Pool;
use crate::types::{ChunkletState, LdId, PdId, RaidLevel};

#[derive(Clone, Debug)]
pub struct RebalanceOptions {
    /// Stop once the used chunklets of the PDs differ by at most this percentage of their
    /// mean. A difference of one is always good enough.
    pub target_skew_pct: f64,
    /// Hard cap on committed moves per invocation (bounded work budget).
    pub max_moves: usize,
}

impl Default for RebalanceOptions {
    fn default() -> Self {
        Self {
            target_skew_pct: 5.0,
            max_moves: usize::MAX,
        }
    }
}

#[derive(Clone, Debug)]
pub struct RebalanceReport {
    pub moves_committed: usize,
    pub skew_before: u32,
    pub skew_after: u32,
    /// True ONLY if the used skew is within the target now. False if it stopped for
    /// another reason (`max_moves` hit, or `stuck`).
    pub converged: bool,
    /// True if skew still exceeds target but NO legal skew-reducing move exists
    /// (e.g. every under-full PD has only Spare/no Free, or set-PD uniqueness /
    /// Plain-Raid0 blocks every candidate). Distinct from `converged` so an
    /// operator never reads a still-skewed pool as "balanced".
    pub stuck: bool,
}

/// What a rebalance makes even.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Even {
    Ld,
    Pool,
}

/// How full the PDs are that members may be on.
#[derive(Clone)]
struct Fill {
    /// `Used` chunklets of all LDs.
    used: BTreeMap<PdId, u32>,
    /// `Free` ones, lowest first. Only of PDs that may take more members.
    free: BTreeMap<PdId, VecDeque<u32>>,
}

impl Pool {
    /// Move members until the PDs are as evenly filled as `opts` asks for. After an error,
    /// what was moved until then stays moved.
    pub fn rebalance(&self, opts: RebalanceOptions) -> ChunkletResult<RebalanceReport> {
        let skew_before = self.metrics()?.used_skew_chunklets;
        let mut moves_committed = 0;
        for even in [Even::Ld, Even::Pool] {
            for ld_id in self.movable_lds() {
                let max = opts.max_moves - moves_committed;
                moves_committed += self.move_members(ld_id, RecoveryWork::Rebalance, |before| {
                    self.plan_rebalance(before, even, opts.target_skew_pct, max)
                })?;
            }
        }
        let after = self.metrics()?;
        let converged =
            after.used_skew_pct <= opts.target_skew_pct || after.used_skew_chunklets < 2;
        Ok(RebalanceReport {
            moves_committed,
            skew_before,
            skew_after: after.used_skew_chunklets,
            converged,
            stuck: !converged && moves_committed < opts.max_moves,
        })
    }

    /// Whether [`Pool::rebalance`] with that target finds something to move now.
    pub fn needs_rebalance(&self, target_skew_pct: f64) -> ChunkletResult<bool> {
        for ld_id in self.movable_lds() {
            let Some(before) = self.before_a_move(ld_id) else { continue };
            for even in [Even::Ld, Even::Pool] {
                let plan = self.plan_rebalance(&before, even, target_skew_pct, 1)?;
                if plan.moved.iter().any(|moved| !moved.is_empty()) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Without redundancy there is nothing that keeps a copy up to date.
    fn movable_lds(&self) -> Vec<LdId> {
        let s = self.state.read();
        let redundant = |ld: &&LdDescriptor| {
            !matches!(ld.raid_level, RaidLevel::Plain | RaidLevel::Raid0)
        };
        s.ld_list.lds.iter().filter(redundant).map(|ld| ld.id).collect()
    }

    fn plan_rebalance(
        &self,
        before: &Before,
        even: Even,
        target_skew_pct: f64,
        max_moves: usize,
    ) -> ChunkletResult<Plan> {
        // Leaves out what is drained.
        let mut free = crate::pool::collect_free_indices_per_pd(&before.pds, false)?;
        free.retain(|pd_id, _| !before.draining.contains(pd_id));
        let used = free.keys().map(|pd_id| {
            let (_, bitmap, _) = before.pds[pd_id].snapshot();
            (*pd_id, bitmap.count(ChunkletState::Used))
        });
        let used = used.collect();
        free.retain(|pd_id, _| !before.pds[pd_id].is_unreliable());
        let free = free.into_iter().map(|(pd_id, idxs)| (pd_id, idxs.into())).collect();
        // Those without good data are for a rebuild to replace.
        let good: Vec<bool> = before.desc.members.iter().map(|m| !self.is_lost(m)).collect();
        let fill = Fill { used, free };
        let mut max_moves = max_moves;
        loop {
            let plan =
                plan_moves(&before.desc, &good, fill.clone(), even, target_skew_pct, max_moves);
            let n = plan.moved.iter().map(|moved| moved.len()).sum::<usize>();
            if n == 0 || self.keeps_recovery_room(&plan.desc)? {
                return Ok(plan);
            }
            max_moves = n / 2;
        }
    }
}

/// Which members of `desc` go where to make the PDs even. Only those that are `good` move.
fn plan_moves(
    desc: &LdDescriptor,
    good: &[bool],
    mut fill: Fill,
    even: Even,
    target_skew_pct: f64,
    max_moves: usize,
) -> Plan {
    let n_per_set = desc.set_size as usize;
    let mut new_desc = desc.clone();
    let mut moved = vec![Vec::new(); desc.members.len() / n_per_set];

    let mut members_on: BTreeMap<PdId, Vec<usize>> =
        fill.used.keys().map(|pd_id| (*pd_id, Vec::new())).collect();
    for (index, m) in desc.members.iter().enumerate().filter(|(index, _)| good[*index]) {
        if let Some(members) = members_on.get_mut(&m.pd) {
            members.push(index);
        }
    }
    let mut of_ld: BTreeMap<PdId, u32> =
        members_on.iter().map(|(pd_id, members)| (*pd_id, members.len() as u32)).collect();
    // How many of the members on the first PD were looked at for the second one. They have
    // gone, or could not go there. If that changes later, the next rebalance finds them.
    let mut passed: BTreeMap<(PdId, PdId), usize> = BTreeMap::new();

    for _ in 0..max_moves {
        let count = match even {
            Even::Ld => &of_ld,
            Even::Pool => &fill.used,
        };
        let (Some(min), Some(max)) = (count.values().min(), count.values().max()) else { break };
        let mean = count.values().sum::<u32>() as f64 / count.len() as f64;
        if (max - min) as f64 <= mean * target_skew_pct / 100.0 {
            break;
        }
        let mut by_count: Vec<(u32, PdId)> = count.iter().map(|(pd_id, n)| (*n, *pd_id)).collect();
        by_count.sort();
        let from = by_count.iter().rev();
        let pairs = by_count.iter().flat_map(|to| from.clone().map(move |from| (from, to)));
        let helps = |from: &(u32, PdId), to: &(u32, PdId)| {
            from.0 >= to.0 + 2 && (even == Even::Ld || of_ld[&from.1] > of_ld[&to.1])
        };
        let found = pairs.filter(|(from, to)| helps(from, to)).find_map(|(from, to)| {
            let (from, to) = (from.1, to.1);
            fill.free.get(&to).filter(|free| !free.is_empty())?;
            let passed = passed.entry((from, to)).or_default();
            let fits = |index: &&usize| {
                let set = &new_desc.members[**index / n_per_set * n_per_set..][..n_per_set];
                new_desc.members[**index].pd == from && set.iter().all(|m| m.pd != to)
            };
            let left = &members_on[&from][*passed..];
            let skipped = left.iter().position(|index| fits(&index));
            *passed += skipped.map_or(left.len(), |n| n + 1);
            Some((left[skipped?], from, to))
        });
        let Some((index, from, to)) = found else { break };
        let free = fill.free.get_mut(&to).and_then(|free| free.pop_front());
        let m = &mut new_desc.members[index];
        m.pd = to;
        m.chunklet_index = free.expect("it was not empty");
        m.generation = m.generation.wrapping_add(1);
        moved[index / n_per_set].push(index % n_per_set);
        for count in [&mut of_ld, &mut fill.used] {
            *count.get_mut(&from).expect("a PD that is counted") -= 1;
            *count.get_mut(&to).expect("a PD that is counted") += 1;
        }
    }
    Plan {
        desc: new_desc,
        moved,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::RawDevice;
    use crate::pool::{LdSpec, PoolConfig};
    use crate::types::{HaDomain, LdMember, LdRole, CHUNKLET_SIZE, PD_RESERVED_BYTES};
    use std::sync::Arc;
    use tempfile::TempDir;

    struct TestPool {
        pool: Arc<Pool>,
        dir: TempDir,
        chunklets: u64,
    }

    impl TestPool {
        fn new(pds: usize, chunklets: u64) -> Self {
            let dir = TempDir::new().unwrap();
            let raws = (0..pds).map(|i| device(&dir, i, chunklets)).collect();
            let pool = Pool::create(raws, PoolConfig::default()).unwrap();
            Self {
                pool,
                dir,
                chunklets,
            }
        }

        fn add_pd(&self) -> PdId {
            let raw = device(&self.dir, self.pool.pd_count(), self.chunklets);
            self.pool.admit(raw, PoolConfig::default()).unwrap()
        }

        fn plan(&self, ld: LdId, even: Even, target: f64, max: usize) -> (Before, Plan) {
            let before = self.pool.before_a_move(ld).unwrap();
            let plan = self.pool.plan_rebalance(&before, even, target, max).unwrap();
            check(&before, &plan);
            (before, plan)
        }
    }

    fn device(dir: &TempDir, i: usize, chunklets: u64) -> RawDevice {
        let size = 2 * PD_RESERVED_BYTES + chunklets * CHUNKLET_SIZE;
        RawDevice::open_or_create(&dir.path().join(format!("pd{i}")), size).unwrap()
    }

    /// What must hold for any plan.
    fn check(before: &Before, plan: &Plan) {
        let n = before.desc.set_size as usize;
        let mut taken = std::collections::BTreeSet::new();
        for (set_idx, moved) in plan.moved.iter().enumerate() {
            for pos in 0..n {
                let index = set_idx * n + pos;
                let (old, new) = (before.desc.members[index], plan.desc.members[index]);
                assert_eq!(moved.contains(&pos), old != new);
                if old != new {
                    assert!(taken.insert((new.pd, new.chunklet_index)), "given out twice");
                    let state = before.pds[&new.pd].chunklet_state(new.chunklet_index).unwrap();
                    assert_eq!(state, ChunkletState::Free);
                }
            }
            let set = &plan.desc.members[set_idx * n..][..n];
            let pds: std::collections::BTreeSet<PdId> = set.iter().map(|m| m.pd).collect();
            assert_eq!(pds.len(), n, "two members of set {set_idx} on one PD");
        }
    }

    fn moves(plan: &Plan) -> usize {
        plan.moved.iter().map(|moved| moved.len()).sum()
    }

    /// How many members of `desc` the PDs have: the fewest and the most.
    fn range(desc: &LdDescriptor, pds: impl Iterator<Item = PdId>) -> (usize, usize) {
        let counts = pds.map(|pd| desc.members.iter().filter(|m| m.pd == pd).count());
        counts.fold((usize::MAX, 0), |(min, max), n| (min.min(n), max.max(n)))
    }

    /// The size of the pool that onyx runs on. A new one needs nothing, and after a disk is
    /// added every LD gets its part of it, not just the big one.
    #[test]
    fn a_new_disk_gets_members_of_every_ld() {
        let t = TestPool::new(9, 7153);
        let create = |spec| t.pool.create_ld(spec).unwrap();
        let data = create(LdSpec::raid6(6, 1, 6000, 0));
        let buffer = create(LdSpec::mirror(2, 1, 32, 0));
        let meta = create(LdSpec::mirror(2, 1, 1000, 0));
        assert!(!t.pool.needs_rebalance(5.0).unwrap());
        let new = t.add_pd();
        assert!(t.pool.needs_rebalance(5.0).unwrap());
        for (ld, all) in [(data, 48000), (buffer, 64), (meta, 2000)] {
            let (before, plan) = t.plan(ld, Even::Ld, 0.0, usize::MAX);
            let (fewest, most) = range(&plan.desc, before.pds.keys().copied());
            assert!(most - fewest <= 1, "{fewest} to {most}");
            // Nothing moves but to the new disk.
            assert_eq!(moves(&plan), all / 10);
            assert_eq!(plan.desc.members.iter().filter(|m| m.pd == new).count(), all / 10);

            let (before, plan) = t.plan(ld, Even::Ld, 5.0, usize::MAX);
            let (fewest, most) = range(&plan.desc, before.pds.keys().copied());
            assert!((most - fewest) as f64 <= (all / 200 + 1) as f64, "{fewest} to {most}");
            assert!(moves(&plan) < all / 10 || all == 64);
            assert_eq!(moves(&t.plan(ld, Even::Ld, 5.0, 3).1), 3);
        }
    }

    /// Two LDs, each as even as it can be, that have their extra member on the same PDs.
    #[test]
    fn what_no_ld_can_do_alone_is_done_without_undoing_it() {
        let t = TestPool::new(4, 20);
        let a = t.pool.create_ld(LdSpec::mirror(2, 1, 3, 0)).unwrap();
        let desc = t.pool.find_ld(a).unwrap();
        let pds: Vec<PdId> = t.pool.list_pds().iter().map(|pd| pd.pd_id).collect();
        let on = |pd: &PdId| desc.members.iter().filter(|m| m.pd == *pd).count() as u32;
        let used: BTreeMap<PdId, u32> = pds.iter().map(|pd| (*pd, 3 * on(pd))).collect();
        let free = || pds.iter().map(|pd| (*pd, VecDeque::from([15, 16, 17]))).collect();
        let plan = |even, used: &BTreeMap<PdId, u32>| {
            let fill = Fill {
                used: used.clone(),
                free: free(),
            };
            plan_moves(&desc, &[true; 6], fill, even, 0.0, 100)
        };
        assert_eq!(range(&desc, pds.iter().copied()), (1, 2));
        assert_eq!(moves(&plan(Even::Ld, &used)), 0);
        // 6 6 3 3: one from each of the fuller ones.
        let after = plan(Even::Pool, &used);
        assert_eq!(moves(&after), 2);
        assert_eq!(range(&after.desc, pds.iter().copied()), (1, 2));
        // Another LD is what makes them full, and this one has nothing to give.
        let other = pds.iter().map(|pd| (*pd, 10 - 3 * on(pd))).collect();
        assert_eq!(moves(&plan(Even::Pool, &other)), 0);
    }

    #[test]
    fn what_is_bad_or_drained_or_full_is_left_alone() {
        let t = TestPool::new(4, 20);
        let ld = t.pool.create_ld(LdSpec::mirror(2, 1, 20, 0)).unwrap();
        let first = t.pool.find_ld(ld).unwrap().members[0];
        t.pool.mark_chunklet_bad(first.pd, first.chunklet_index).unwrap();
        let (new, drained) = (t.add_pd(), t.add_pd());
        assert_eq!(t.pool.drain_pd(drained).unwrap().members_migrated, 0);
        let (before, plan) = t.plan(ld, Even::Ld, 0.0, usize::MAX);
        assert_eq!(moves(&plan), 7);
        assert_eq!(plan.desc.members[0], before.desc.members[0]);
        assert!(plan.desc.members.iter().all(|m| m.pd != drained));

        t.pool.pd(new).unwrap().set_unreliable();
        assert_eq!(moves(&t.plan(ld, Even::Ld, 0.0, usize::MAX).1), 0);
        assert!(!t.pool.needs_rebalance(5.0).unwrap());
    }

    /// Random pools of LDs that are off some of the disks, as full as is allowed.
    #[test]
    fn a_rebalance_does_not_use_up_the_room_to_recover() {
        use rand::seq::SliceRandom;
        use rand::{Rng, SeedableRng};
        let mut rng = rand::rngs::StdRng::seed_from_u64(11);
        let mut moved = 0;
        for round in 0..40 {
            let t = TestPool::new(rng.gen_range(4..9), rng.gen_range(8..30));
            let pds = t.pool.state.read().pds.clone();
            let mut free = crate::pool::collect_free_indices_per_pd(&pds, true).unwrap();
            let ids: Vec<PdId> = pds.into_keys().collect();
            for _ in 0..30 {
                let n = rng.gen_range(2..ids.len());
                let some: Vec<PdId> = ids.choose_multiple(&mut rng, n + 1).copied().collect();
                let mut free_then = free.clone();
                let members = (0..rng.gen_range(1..6)).flat_map(|_| {
                    let on = some.choose_multiple(&mut rng, n).copied().collect::<Vec<_>>();
                    let take = |pd| Some((pd, free_then.get_mut(&pd)?.pop()?));
                    on.into_iter().map(take).collect::<Vec<_>>()
                });
                let Some(members) = members.collect::<Option<Vec<_>>>() else { continue };
                let desc = LdDescriptor {
                    id: LdId::new_v4(),
                    raid_level: RaidLevel::Raid5,
                    set_size: n as u8,
                    row_size: 1,
                    num_rows: (members.len() / n) as u16,
                    strip_size_log2: 0,
                    ha_domain: HaDomain::Pd,
                    members: members
                        .into_iter()
                        .map(|(pd, chunklet_index)| LdMember {
                            pd,
                            chunklet_index,
                            role: LdRole::Data,
                            generation: 0,
                        })
                        .collect(),
                };
                if t.pool.keeps_recovery_room(&desc).unwrap() {
                    t.pool.move_without_data(&desc);
                    free = free_then;
                }
            }
            for even in [Even::Ld, Even::Pool] {
                for ld in t.pool.movable_lds() {
                    let (_, plan) = t.plan(ld, even, 5.0, usize::MAX);
                    moved += t.pool.move_without_data(&plan.desc);
                    assert_eq!(t.pool.recovery_room().unwrap().short, None, "round {round}");
                }
            }
        }
        assert!(moved > 200, "{moved}");
    }
}
