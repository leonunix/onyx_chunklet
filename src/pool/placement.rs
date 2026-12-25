//! Where a rebuild puts the members it replaces.
//!
//! Pure functions. The caller holds `manifest_lock` and the LD's `io_lock`, which
//! keep the descriptor and the free chunklets as they are.

use std::collections::{BTreeMap, VecDeque};

use crate::error::{ChunkletError, ChunkletResult};
use crate::ld::descriptor::LdDescriptor;
use crate::types::PdId;

/// Place every failed member on a free chunklet of a live PD outside its set.
/// Returns `desc` with those members rewritten and their generation bumped.
///
/// The PD with the most free chunklets takes each member. With `slack`, a
/// position first tries to stay on the PD that holds its previous row, for as
/// long as that PD is within `slack` free chunklets of the best one. Free
/// chunklets are taken lowest index first, so staying extends one descriptor run,
/// where strict balancing alternates between the eligible PDs and leaves one run
/// per row. Eligibility is the same either way.
pub(super) fn plan_replacements(
    desc: &LdDescriptor,
    failed_per_set: &[Vec<usize>],
    working_free: &BTreeMap<PdId, Vec<u32>>,
    slack: Option<usize>,
) -> ChunkletResult<LdDescriptor> {
    let n_per_set = desc.set_size as usize;
    let members_per_row = n_per_set * desc.row_size as usize;
    let mut free: BTreeMap<PdId, VecDeque<u32>> = working_free
        .iter()
        .map(|(pd, idxs)| (*pd, idxs.iter().copied().collect()))
        .collect();
    let mut new_desc = desc.clone();
    for (set_idx, failed) in failed_per_set.iter().enumerate() {
        let base = set_idx * n_per_set;
        let mut used_pds: Vec<PdId> = (0..n_per_set)
            .filter(|i| !failed.contains(i))
            .map(|i| desc.members[base + i].pd)
            .collect();
        for &failed_pos in failed {
            let flat = base + failed_pos;
            let new_gen = desc.members[flat].generation.wrapping_add(1);
            // A run needs one generation, so a neighbour with another one is
            // nothing to extend.
            let run_pd = flat
                .checked_sub(members_per_row)
                .map(|prev| &new_desc.members[prev])
                .filter(|prev| prev.generation == new_gen)
                .map(|prev| prev.pd);
            let target_pd = pick_replacement_pd(&free, &used_pds, run_pd.zip(slack))?;
            let chunklet_index = free
                .get_mut(&target_pd)
                .and_then(|idxs| idxs.pop_front())
                .expect("pick_replacement_pd returns a PD with a free chunklet");
            used_pds.push(target_pd);
            let m = &mut new_desc.members[flat];
            m.pd = target_pd;
            m.chunklet_index = chunklet_index;
            m.generation = new_gen;
        }
    }
    Ok(new_desc)
}

/// Pick a live PD that is not in `forbidden` and has at least one free
/// chunklet: the one with the most free chunklets (most balanced), or the PD in
/// `prefer` while it is at most that many free chunklets behind.
fn pick_replacement_pd(
    free: &BTreeMap<PdId, VecDeque<u32>>,
    forbidden: &[PdId],
    prefer: Option<(PdId, usize)>,
) -> ChunkletResult<PdId> {
    let eligible = || {
        free.iter()
            .filter(|(pd, idxs)| !forbidden.contains(pd) && !idxs.is_empty())
    };
    let (best, best_free) = eligible()
        .max_by_key(|(pd, idxs)| (idxs.len(), std::cmp::Reverse(*pd)))
        .map(|(pd, idxs)| (*pd, idxs.len()))
        .ok_or_else(|| {
            ChunkletError::NoRoom("no live PD has a free chunklet for a member of the set".into())
        })?;
    if let Some((run_pd, slack)) = prefer {
        if eligible().any(|(pd, idxs)| *pd == run_pd && idxs.len() + slack >= best_free) {
            return Ok(run_pd);
        }
    }
    Ok(best)
}

/// Sets of other LDs that wait for a place too.
pub(super) struct Waiting {
    /// The PDs of the members that they still have.
    pub stay: Vec<PdId>,
    /// Members that each of them has to replace.
    pub lost: usize,
    /// See [`SetGroup::urgent`].
    pub urgent: bool,
    pub sets: usize,
}

impl Waiting {
    /// What they need of `pds`. More members than there are PDs outside the set have no
    /// place, however empty the PDs are, so those are left out.
    pub fn group<'a>(&self, pds: impl Iterator<Item = &'a PdId>) -> SetGroup {
        let choice = pds.enumerate().filter(|(_, pd)| !self.stay.contains(pd));
        let pds: Vec<usize> = choice.map(|(p, _)| p).collect();
        SetGroup {
            lost: self.lost.min(pds.len()),
            pds,
            urgent: self.urgent,
            sets: (0..self.sets).collect(),
        }
    }
}

/// Where the members go that a rebuild replaces.
pub(super) struct Placement {
    pub desc: LdDescriptor,
    /// The positions in each set that have a new place.
    pub placed: Vec<Vec<usize>>,
    /// Members that there is no place for.
    pub homeless: usize,
}

/// Places as many failed members of `desc` as possible, and leaves room for as many of
/// `others` as possible. If there is too little room, the sets that are `urgent` get a place
/// for one member each before anything else does. Of the failed members of a set, those
/// that are first in `failed_per_set` go first.
///
/// The LDs are rebuilt one after the other. If each of them just took the emptiest PDs, the
/// first one could fill the only PD that a set of the next one may go to.
pub(super) fn plan_rebuild(
    desc: &LdDescriptor,
    failed_per_set: &[Vec<usize>],
    urgent: &[bool],
    working_free: &BTreeMap<PdId, Vec<u32>>,
    others: &[Waiting],
    slack: usize,
) -> Placement {
    let room: Vec<usize> = working_free.values().map(|idxs| idxs.len()).collect();
    for slack in [Some(slack), None] {
        let Ok(new) = plan_replacements(desc, failed_per_set, working_free, slack) else {
            continue;
        };
        if !others.is_empty() {
            let mut taken: BTreeMap<PdId, usize> = BTreeMap::new();
            for (set, failed) in new.members.chunks(desc.set_size as usize).zip(failed_per_set) {
                failed.iter().for_each(|pos| *taken.entry(set[*pos].pd).or_default() += 1);
            }
            let left = working_free.keys().zip(&room);
            let left: Vec<usize> =
                left.map(|(pd, n)| n - taken.get(pd).copied().unwrap_or(0)).collect();
            let others = others.iter().map(|w| w.group(working_free.keys()));
            if share_out(&others.collect::<Vec<_>>(), &left).1 > 0 {
                continue;
            }
        }
        return Placement {
            desc: new,
            placed: failed_per_set.to_vec(),
            homeless: 0,
        };
    }
    plan_tight(desc, failed_per_set, urgent, working_free, others)
}

/// The sets of `desc` that have members to replace.
fn groups_of(
    desc: &LdDescriptor,
    failed_per_set: &[Vec<usize>],
    urgent: &[bool],
    working_free: &BTreeMap<PdId, Vec<u32>>,
) -> Vec<SetGroup> {
    let n_per_set = desc.set_size as usize;
    let mut by_choice: BTreeMap<(Vec<usize>, usize, bool), Vec<usize>> = BTreeMap::new();
    for (set_idx, failed) in failed_per_set.iter().enumerate() {
        if failed.is_empty() {
            continue;
        }
        let set = &desc.members[set_idx * n_per_set..][..n_per_set];
        let stays_on = |pd: &PdId| (0..n_per_set).any(|i| !failed.contains(&i) && set[i].pd == *pd);
        let pds = working_free.keys().enumerate();
        let choice = pds.filter(|(_, pd)| !stays_on(pd)).map(|(p, _)| p).collect();
        by_choice.entry((choice, failed.len(), urgent[set_idx])).or_default().push(set_idx);
    }
    let group = |((pds, lost, urgent), sets)| SetGroup { pds, lost, urgent, sets };
    by_choice.into_iter().map(group).collect()
}

/// [`plan_rebuild`] for a pool with little room left: finds a placement if
/// there is one, where taking the emptiest PD for each member can run into a set
/// whose PDs are all full. Of those placements it takes one that leaves the
/// fullest PD as much room as possible.
///
/// Not a rare case on a small pool: with 10 PDs, a set of 8 that lost one can choose
/// between two.
fn plan_tight(
    desc: &LdDescriptor,
    failed_per_set: &[Vec<usize>],
    urgent: &[bool],
    working_free: &BTreeMap<PdId, Vec<u32>>,
    others: &[Waiting],
) -> Placement {
    let n_per_set = desc.set_size as usize;
    let pds: Vec<PdId> = working_free.keys().copied().collect();
    let room: Vec<usize> = working_free.values().map(|idxs| idxs.len()).collect();

    // Those of `desc` come first, and what has a place keeps one.
    let mut groups = groups_of(desc, failed_per_set, urgent, working_free);
    let n_own = groups.len();
    groups.extend(others.iter().map(|w| w.group(pds.iter())));
    let (mut shares, homeless) = share_out(&groups, &room);
    let placed = |shares: &[Vec<usize>]| -> Vec<usize> {
        shares.iter().map(|share| share.iter().sum()).collect()
    };
    let to_place = groups.iter().map(|g| g.lost * g.sets.len()).sum::<usize>() - homeless;
    let without = |keep: usize| room.iter().map(move |n| n.saturating_sub(keep));
    let most = room.iter().max().map_or(0, |most| *most);
    let (mut keep, mut too_much) = (0, most + 1);
    while keep + 1 < too_much {
        let try_keep = (keep + too_much) / 2;
        // Counting is quick and mostly tells.
        if without(try_keep).sum::<usize>() < to_place {
            too_much = try_keep;
            continue;
        }
        let less: Vec<usize> = without(try_keep).collect();
        match share_out(&groups, &less) {
            (found, _) if placed(&found) == placed(&shares) => (shares, keep) = (found, try_keep),
            _ => too_much = try_keep,
        }
    }

    let mut targets: Vec<Vec<PdId>> = vec![Vec::new(); failed_per_set.len()];
    for (group, share) in groups.iter().zip(&shares).take(n_own) {
        // Neighbouring sets get the same PD, which keeps the descriptor short. A PD
        // has at most one member of each set, so its part of `slots` is never longer
        // than `sets`, and those of one set are on different PDs.
        let slots: Vec<usize> = (0..pds.len())
            .flat_map(|p| std::iter::repeat_n(p, share[p]))
            .collect();
        for (i, &set_idx) in group.sets.iter().enumerate() {
            let of_set = slots.iter().skip(i).step_by(group.sets.len());
            targets[set_idx] = of_set.map(|&p| pds[p]).collect();
        }
    }

    let mut free: BTreeMap<PdId, VecDeque<u32>> = working_free
        .iter()
        .map(|(pd, idxs)| (*pd, idxs.iter().copied().collect()))
        .collect();
    let mut new_desc = desc.clone();
    let mut placed = vec![Vec::new(); failed_per_set.len()];
    for (set_idx, failed) in failed_per_set.iter().enumerate() {
        let targets = &mut targets[set_idx];
        // A member that lost its data on a good PD can go to another chunklet of that. No
        // other one of the set can, unless this one finds a place elsewhere.
        let mut places = Vec::new();
        let mut elsewhere = Vec::new();
        for &pos in failed {
            let old_pd = desc.members[set_idx * n_per_set + pos].pd;
            match targets.iter().position(|pd| *pd == old_pd) {
                Some(i) => places.push((pos, targets.swap_remove(i))),
                None => elsewhere.push(pos),
            }
        }
        places.extend(elsewhere.into_iter().zip(targets.drain(..)));
        places.sort();
        for (pos, pd) in places {
            placed[set_idx].push(pos);
            let m = &mut new_desc.members[set_idx * n_per_set + pos];
            m.pd = pd;
            m.chunklet_index = free
                .get_mut(&pd)
                .and_then(|idxs| idxs.pop_front())
                .expect("a PD is not given more members than it has room for");
            m.generation = m.generation.wrapping_add(1);
        }
    }
    let count = |of: &[Vec<usize>]| of.iter().map(|set| set.len()).sum::<usize>();
    Placement {
        homeless: count(failed_per_set) - count(&placed),
        desc: new_desc,
        placed,
    }
}

/// Sets that have to replace equally many members and may use the same PDs.
pub(super) struct SetGroup {
    /// Indices into the list of PDs.
    pub pds: Vec<usize>,
    /// Lost members of each set.
    pub lost: usize,
    /// They lost as much as they can. One more, and the data is gone.
    pub urgent: bool,
    pub sets: Vec<usize>,
}

/// How many members of each group go to each PD, and for how many there is no room.
/// This is a maximum flow from the groups to the PDs. Urgent sets come first, with one
/// member each: of the PDs of a group, no set gets a second one before all have one.
pub(super) fn share_out(groups: &[SetGroup], room: &[usize]) -> (Vec<Vec<usize>>, usize) {
    let mut room = room.to_vec();
    let mut shares = vec![vec![0; room.len()]; groups.len()];
    let all: Vec<usize> = groups.iter().map(|g| g.lost * g.sets.len()).collect();
    let urgent = groups.iter().enumerate().filter(|(_, group)| group.urgent);
    let urgent = urgent.map(|(g, group)| (g, group.sets.len().min(all[g])));
    for (g, wanted) in urgent.chain(all.iter().copied().enumerate()) {
        let mut left = wanted - shares[g].iter().sum::<usize>();
        while left > 0 {
            // A group that finds no room now finds none after the others either. What has a
            // place keeps one.
            let Some(moves) = find_room(groups, &shares, &room, g) else { break };
            let last_pd = moves.last().expect("a way to a PD has a step").1;
            let mut n = left.min(room[last_pd]);
            for (i, &(g, to)) in moves.iter().enumerate() {
                n = n.min(groups[g].sets.len() - shares[g][to]);
                if let Some(&(next, _)) = moves.get(i + 1) {
                    n = n.min(shares[next][to]);
                }
            }
            for (i, &(g, to)) in moves.iter().enumerate() {
                shares[g][to] += n;
                if let Some(&(next, _)) = moves.get(i + 1) {
                    shares[next][to] -= n;
                }
            }
            room[last_pd] -= n;
            left -= n;
        }
    }
    let homeless = all.iter().sum::<usize>() - shares.iter().flatten().sum::<usize>();
    (shares, homeless)
}

/// The shortest way to place one more member of group `start`: each step puts one of
/// a group on a PD, and all but the last one push out one of the next step's group.
fn find_room(
    groups: &[SetGroup],
    shares: &[Vec<usize>],
    room: &[usize],
    start: usize,
) -> Option<Vec<(usize, usize)>> {
    // Mostly there is a PD with room, and taking the emptiest one keeps it that way.
    let has_room = |pd: &&usize| room[**pd] > 0 && shares[start][**pd] < groups[start].sets.len();
    if let Some(&pd) = groups[start].pds.iter().filter(has_room).max_by_key(|pd| room[**pd]) {
        return Some(vec![(start, pd)]);
    }
    // The group that a PD was reached from, and the PD that a group was.
    let mut pd_from: Vec<Option<usize>> = vec![None; room.len()];
    let mut group_from: Vec<Option<usize>> = vec![None; groups.len()];
    let mut queue = VecDeque::from([start]);
    while let Some(g) = queue.pop_front() {
        for &pd in &groups[g].pds {
            if pd_from[pd].is_some() || shares[g][pd] == groups[g].sets.len() {
                continue;
            }
            pd_from[pd] = Some(g);
            if room[pd] > 0 {
                let mut moves = vec![(g, pd)];
                let mut at = g;
                while let Some(pd) = group_from[at] {
                    at = pd_from[pd].expect("a group is reached from a PD that was reached");
                    moves.push((at, pd));
                }
                moves.reverse();
                return Some(moves);
            }
            for (next, share) in shares.iter().enumerate() {
                if next != start && group_from[next].is_none() && share[pd] > 0 {
                    group_from[next] = Some(pd);
                    queue.push_back(next);
                }
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{HaDomain, LdId, LdMember, LdRole, RaidLevel};
    use rand::rngs::StdRng;
    use rand::seq::SliceRandom;
    use rand::{Rng, SeedableRng};
    use std::collections::BTreeSet;

    fn pd_ids(n: usize) -> Vec<PdId> {
        let mut ids: Vec<PdId> = (0..n).map(|_| PdId::new_v4()).collect();
        ids.sort();
        ids
    }

    /// An LD with `sets[i]` as the PDs of set `i`.
    fn ld_on(ids: &[PdId], sets: &[Vec<usize>]) -> LdDescriptor {
        let mut next = vec![0u32; ids.len()];
        let members = sets.iter().flatten().map(|&p| {
            next[p] += 1;
            LdMember {
                pd: ids[p],
                chunklet_index: next[p] - 1,
                role: LdRole::Data,
                generation: 0,
            }
        });
        LdDescriptor {
            id: LdId::new_v4(),
            raid_level: RaidLevel::Raid6,
            set_size: sets[0].len() as u8,
            row_size: 1,
            num_rows: sets.len() as u16,
            strip_size_log2: 0,
            ha_domain: HaDomain::Pd,
            members: members.collect(),
        }
    }

    fn lost_on(sets: &[Vec<usize>], dead: &[usize]) -> Vec<Vec<usize>> {
        let lost = |set: &Vec<usize>| (0..set.len()).filter(|i| dead.contains(&set[*i])).collect();
        sets.iter().map(lost).collect()
    }

    /// `room[p]` free chunklets on every PD that is not dead.
    fn free_on(ids: &[PdId], room: &[usize], dead: &[usize]) -> BTreeMap<PdId, Vec<u32>> {
        let live = (0..ids.len()).filter(|p| !dead.contains(p));
        live.map(|p| (ids[p], (100_000..100_000 + room[p] as u32).collect())).collect()
    }

    /// Every lost member moved to a free chunklet outside its set, no other one moved.
    /// Returns what is left free on the PDs.
    fn check(
        old: &LdDescriptor,
        new: &LdDescriptor,
        failed: &[Vec<usize>],
        free: &BTreeMap<PdId, Vec<u32>>,
    ) -> Vec<usize> {
        let n = old.set_size as usize;
        let mut left: BTreeMap<PdId, BTreeSet<u32>> =
            free.iter().map(|(pd, idxs)| (*pd, idxs.iter().copied().collect())).collect();
        for (s, failed) in failed.iter().enumerate() {
            let set = &new.members[s * n..][..n];
            assert_eq!(set.iter().map(|m| m.pd).collect::<BTreeSet<_>>().len(), n, "set {s}");
            for (i, m) in set.iter().enumerate() {
                let was = &old.members[s * n + i];
                if !failed.contains(&i) {
                    assert_eq!(m, was);
                    continue;
                }
                assert_eq!((m.role, m.generation), (was.role, was.generation + 1));
                let idxs = left.get_mut(&m.pd).expect("moved to a PD that is not live");
                assert!(idxs.remove(&m.chunklet_index), "{m:?} was not free");
            }
        }
        left.values().map(|idxs| idxs.len()).collect()
    }

    /// The pool on which a rebuild found no room on 2026-12-24: 10 PDs, RAID6 6+2 in
    /// ten bands of 740 rows, one PD gone. Each set can go to two PDs only.
    #[test]
    fn finds_the_room_that_balancing_runs_out_of() {
        let ids = pd_ids(10);
        // The two PDs that each band does not use.
        #[rustfmt::skip]
        let unused = [
            (0, 5), (0, 6), (1, 7), (2, 8), (3, 4), (3, 5), (4, 8), (6, 7), (1, 9), (2, 9),
        ];
        let sets: Vec<Vec<usize>> = unused
            .iter()
            .flat_map(|&(a, b)| {
                let set: Vec<usize> = (0..10).filter(|p| *p != a && *p != b).collect();
                std::iter::repeat_n(set, 740)
            })
            .collect();
        let desc = ld_on(&ids, &sets);
        let failed = lost_on(&sets, &[9]);
        let free = free_on(&ids, &[764, 752, 761, 754, 807, 754, 763, 765, 753, 0], &[9]);

        assert!(plan_replacements(&desc, &failed, &free, Some(55)).is_err());
        assert!(plan_replacements(&desc, &failed, &free, None).is_err());
        let new = plan_rebuild(&desc, &failed, &[false; 7_400], &free, &[], 55);
        assert_eq!((new.homeless, &new.placed), (0, &failed));
        let new = new.desc;
        let left = check(&desc, &new, &failed, &free);
        // 953 chunklets are left over on 9 PDs.
        assert_eq!(left.iter().sum::<usize>(), 953);
        assert!(*left.iter().min().unwrap() >= 100, "{left:?}");
        let (before, after) = (desc.encoded_len(), new.encoded_len());
        assert!(after < 2 * before, "descriptor grows from {before} to {after} B");
    }

    #[test]
    fn places_as_many_as_there_is_room_for() {
        let ids = pd_ids(4);
        let sets = vec![vec![0, 1, 3]; 5];
        let failed = lost_on(&sets, &[3]);
        // PD 2 is the only one outside the sets.
        let free = free_on(&ids, &[50, 50, 3, 0], &[3]);
        let desc = ld_on(&ids, &sets);
        let new = plan_rebuild(&desc, &failed, &[false; 5], &free, &[], 0);
        assert_eq!(new.homeless, 2);
        assert_eq!(new.placed.iter().filter(|placed| **placed == [2]).count(), 3);
        check(&desc, &new.desc, &new.placed, &free);
    }

    /// Members of random sets on random PDs, dead or not, have to be replaced, one or two of
    /// each set, and there is too little room. As many as possible are, and as many sets
    /// that lost two as possible get back one.
    #[test]
    fn with_too_little_room_the_sets_that_lost_most_come_first() {
        let mut rng = StdRng::seed_from_u64(11);
        let (mut too_little, mut on_good_pds) = (0, 0);
        for round in 0..4_000 {
            let n_pds = rng.gen_range(5..8);
            let ids = pd_ids(n_pds);
            let all: Vec<usize> = (0..n_pds).collect();
            let sets: Vec<Vec<usize>> = (0..6)
                .map(|_| all.choose_multiple(&mut rng, 4).copied().collect())
                .collect();
            let dead: Vec<usize> = if rng.gen() { vec![0, 1] } else { vec![] };
            let mut failed = lost_on(&sets, &dead);
            for failed in &mut failed {
                let more = rng.gen_range(0..=2 - failed.len());
                let good: Vec<usize> = (0..4).filter(|pos| !failed.contains(pos)).collect();
                failed.extend(good.choose_multiple(&mut rng, more));
                on_good_pds += more;
            }
            let urgent: Vec<bool> = failed.iter().map(|failed| failed.len() == 2).collect();
            let room: Vec<usize> = (0..n_pds).map(|_| rng.gen_range(0..3)).collect();
            let desc = ld_on(&ids, &sets);
            let free = free_on(&ids, &room, &dead);
            let choices = |of: &dyn Fn(usize) -> usize| -> Vec<(Vec<usize>, usize)> {
                let choice = |s: usize| {
                    let stays = |p| (0..4).any(|i| sets[s][i] == p && !failed[s].contains(&i));
                    let may = (0..n_pds).filter(|p| !dead.contains(p) && !stays(*p));
                    (may.collect(), of(s))
                };
                (0..sets.len()).map(choice).collect()
            };
            // The first of all and the second one of each set are placed separately.
            let most = |of: &dyn Fn(usize) -> usize| most(&choices(of), &mut room.clone());
            let plan = plan_rebuild(&desc, &failed, &urgent, &free, &[], 0);
            check(&desc, &plan.desc, &plan.placed, &free);
            let placed: usize = plan.placed.iter().map(|placed| placed.len()).sum();
            assert_eq!(placed, most(&|s| failed[s].len()), "round {round}");
            let helped = plan.placed.iter().zip(&urgent).filter(|(p, u)| **u && !p.is_empty());
            assert_eq!(helped.count(), most(&|s| urgent[s] as usize), "round {round}");
            too_little += (plan.homeless > 0) as usize;
        }
        assert!(too_little > 1_000 && on_good_pds > 1_000, "{too_little} {on_good_pds}");
    }

    /// How many of the members can be placed, by trying all ways.
    fn most(choices: &[(Vec<usize>, usize)], room: &mut [usize]) -> usize {
        let Some(((pds, lost), rest)) = choices.split_first() else { return 0 };
        let mut best = most(rest, room);
        for i in (0..pds.len()).filter(|_| *lost > 0) {
            if room[pds[i]] == 0 {
                continue;
            }
            room[pds[i]] -= 1;
            let mut next = vec![(pds[i + 1..].to_vec(), lost - 1)];
            next.extend_from_slice(rest);
            best = best.max(1 + most(&next, room));
            room[pds[i]] += 1;
        }
        best
    }

    /// Two LDs, one after the other: if there is a way to place the lost members of both,
    /// the first one does not take it.
    #[test]
    fn leaves_the_room_that_the_next_ld_needs() {
        let mut rng = StdRng::seed_from_u64(7);
        let (mut both, mut greedy_fails) = (0, 0);
        for round in 0..4_000 {
            let n_pds = rng.gen_range(5..8);
            let ids = pd_ids(n_pds);
            let all: Vec<usize> = (0..n_pds).collect();
            let mut sets = |width: usize| -> Vec<Vec<usize>> {
                let sets = 0..rng.gen_range(1..6);
                sets.map(|_| all.choose_multiple(&mut rng, width).copied().collect()).collect()
            };
            let lds = [sets(3), sets(4)];
            let room: Vec<usize> = (0..n_pds).map(|_| rng.gen_range(0..4)).collect();
            let free = free_on(&ids, &room, &[0]);
            let choices = lds.iter().flatten().map(|set| {
                let may = (1..n_pds).filter(|p| !set.contains(p));
                (may.collect(), set.contains(&0) as usize)
            });
            if !exists(&choices.collect::<Vec<_>>(), &mut room.clone()) {
                continue;
            }
            both += 1;
            let [a, b] = lds.each_ref().map(|sets| (ld_on(&ids, sets), lost_on(sets, &[0])));
            let waiting: Vec<Waiting> = lds[1]
                .iter()
                .filter(|set| set.contains(&0))
                .map(|set| Waiting {
                    stay: set.iter().filter(|p| **p != 0).map(|p| ids[*p]).collect(),
                    lost: 1,
                    urgent: rng.gen(),
                    sets: 1,
                })
                .collect();
            let place_both = |waiting: &[Waiting]| {
                let first = plan_rebuild(&a.0, &a.1, &[false; 5], &free, waiting, 0);
                assert_eq!(first.homeless, 0);
                check(&a.0, &first.desc, &a.1, &free);
                let mut left = free.clone();
                for (m, old) in first.desc.members.iter().zip(&a.0.members) {
                    if m != old {
                        left.get_mut(&m.pd).unwrap().retain(|idx| *idx != m.chunklet_index);
                    }
                }
                plan_rebuild(&b.0, &b.1, &[false; 5], &left, &[], 0).homeless
            };
            greedy_fails += (place_both(&[]) > 0) as usize;
            assert_eq!(place_both(&waiting), 0, "round {round}");
        }
        assert!(both > 1_000 && greedy_fails > 20, "{both} {greedy_fails}");
    }

    /// Placements of one lost member after the other, all of them.
    fn exists(choices: &[(Vec<usize>, usize)], room: &mut [usize]) -> bool {
        let Some(((pds, lost), rest)) = choices.split_first() else { return true };
        if *lost == 0 {
            return exists(rest, room);
        }
        (0..pds.len()).any(|i| {
            let p = pds[i];
            if room[p] == 0 {
                return false;
            }
            room[p] -= 1;
            let mut next = vec![(pds[i + 1..].to_vec(), lost - 1)];
            next.extend_from_slice(rest);
            let found = exists(&next, room);
            room[p] += 1;
            found
        })
    }

    /// On random small pools, with up to two dead PDs: it finds a placement exactly if
    /// there is one, and none leaves the fullest PD more room.
    #[test]
    fn finds_a_placement_exactly_if_there_is_one() {
        let mut rng = StdRng::seed_from_u64(24);
        let (mut found, mut none, mut only_tight) = (0, 0, 0);
        for round in 0..4_000 {
            let n_pds = rng.gen_range(5..8);
            let ids = pd_ids(n_pds);
            let all: Vec<usize> = (0..n_pds).collect();
            let sets: Vec<Vec<usize>> = (0..rng.gen_range(1..7))
                .map(|_| all.choose_multiple(&mut rng, 4).copied().collect())
                .collect();
            let dead: Vec<usize> = (0..rng.gen_range(1..3)).collect();
            let room: Vec<usize> = (0..n_pds).map(|_| rng.gen_range(0..4)).collect();
            let desc = ld_on(&ids, &sets);
            let failed = lost_on(&sets, &dead);
            let free = free_on(&ids, &room, &dead);
            let choices: Vec<(Vec<usize>, usize)> = sets
                .iter()
                .zip(&failed)
                .map(|(set, failed)| {
                    let may = (0..n_pds).filter(|p| !dead.contains(p) && !set.contains(p));
                    (may.collect(), failed.len())
                })
                .collect();
            let possible = |keep: usize| {
                let mut room: Vec<usize> = room.iter().map(|n| n.saturating_sub(keep)).collect();
                exists(&choices, &mut room)
            };
            let plan = plan_tight(&desc, &failed, &[false; 6], &free, &[]);
            assert_eq!(plan.homeless == 0, possible(0), "round {round}");
            check(&desc, &plan.desc, &plan.placed, &free);
            if plan.homeless > 0 {
                none += 1;
                continue;
            }
            let new = plan.desc;
            found += 1;
            only_tight += plan_replacements(&desc, &failed, &free, None).is_err() as usize;
            let left = check(&desc, &new, &failed, &free);
            // PDs that took a member; one that had little room to begin with says nothing.
            let live: Vec<usize> = (0..n_pds).filter(|p| !dead.contains(p)).collect();
            let least = live.iter().zip(&left).filter(|(p, left)| room[**p] > **left);
            if let Some(least) = least.map(|(_, left)| *left).min() {
                assert!(!possible(least + 1), "round {round}: {left:?} of {room:?}");
            }
        }
        assert!(found > 1_000 && none > 300 && only_tight > 20, "{found} {none} {only_tight}");
    }
}
