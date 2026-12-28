//! Which strips of a stripe hold something else than they should, and what they should hold.
//!
//! The parity alone says that something is wrong, but hardly ever what: with every strip that
//! may be the one, the others give another answer that fits. So there are two ways to use this.
//!
//! - A caller with a checksum of its data tries one answer after the other ([`choices`]). That
//!   tells what its data is. It does not tell what else is wrong: the checksum says nothing of
//!   the other strips, nor of the rest of its own block.
//! - One without a checksum gets to know whether everything fits ([`judge`]), and what a strip
//!   was that does not read. Never which of the others is wrong, however clear it looks:
//!   - A write to part of a strip that was wrong leaves the error in both parities, while the
//!     strip is right again. That looks like damage in the strip.
//!   - A strip that is computed for a new disk while another one is wrong comes out wrong too,
//!     and with the one parity that was used for it everything fits. The other parity is the
//!     only one that still knows better, and looks like the damaged one. For a mirror with
//!     three copies it is the same: the copy that was made from the wrong one is with it.
//!
//! Strips are given in the order of the members of the set, all of the same length: a block, or
//! any part of one. `None` is one that is lost or does not read.

use crate::ld::gf256;
use crate::types::RaidLevel;

/// New content of strips, by their position.
pub(crate) type Changes = Vec<(usize, Vec<u8>)>;

/// One way in which the stripe can have come to be what it is.
pub(crate) struct Choice {
    /// The strips that are wrong then, one bit for each; for a mirror the copy that is right.
    /// Damage in one place mostly goes over several stripes, so the same one is likely to be
    /// the answer in all of them.
    pub which: Vec<u64>,
    /// What the strips at `wanted` are then, in that order.
    pub looks: Vec<Vec<u8>>,
}

/// What can be said of a stripe without a checksum.
#[derive(Debug, PartialEq)]
pub(crate) enum Verdict {
    Fits,
    /// Those that do not read, as all the others say. Nothing else is wrong.
    Lost(Changes),
    /// The strips do not fit, or too many do not read.
    Unclear,
}

/// The strips at `wrong` as the others say they should be, or `None` if the others do not fit
/// together. For RAID5 and RAID6. `wrong` is in order, has every strip that is `None`, and not
/// more than there are parities.
fn solve(level: RaidLevel, strips: &[Option<&[u8]>], wrong: &[usize]) -> Option<Changes> {
    let k = strips.len() - level.tolerance(strips.len());
    let len = strips.iter().flatten().next()?.len();
    let use_it = |pos: usize| !wrong.contains(&pos);
    // What the data that is there and each parity add up to: what the wrong ones have to.
    let sum = |parity: usize, factor: &dyn Fn(usize) -> u8| {
        let mut sum = strips.get(parity).copied().flatten().filter(|_| use_it(parity))?.to_vec();
        for pos in (0..k).filter(|pos| use_it(*pos)) {
            gf256::mul_xor_into(&mut sum, strips[pos].expect("not in `wrong`"), factor(pos));
        }
        Some(sum)
    };
    let by_p = sum(k, &|_| 1);
    let by_q = if level == RaidLevel::Raid6 { sum(k + 1, &gf256::g_pow) } else { None };
    let times = |bytes: &[u8], factor: u8| {
        let mut out = vec![0; len];
        gf256::mul_xor_into(&mut out, bytes, factor);
        out
    };
    let is_zero = |bytes: &[u8]| bytes.iter().all(|b| *b == 0);
    let data: Vec<usize> = wrong.iter().copied().filter(|pos| *pos < k).collect();
    let mut changes: Changes = match (&data[..], by_p, by_q) {
        ([], p, q) => {
            if !p.iter().chain(&q).all(|sum| is_zero(sum)) {
                return None;
            }
            Vec::new()
        }
        ([x], Some(p), q) => {
            if q.is_some_and(|q| times(&p, gf256::g_pow(*x)) != q) {
                return None;
            }
            vec![(*x, p)]
        }
        ([x], None, Some(q)) => vec![(*x, times(&q, gf256::inv(gf256::g_pow(*x))))],
        ([x, y], Some(p), Some(q)) => {
            // p = x + y and q = gx*x + gy*y, so (gx + gy) * x = q + gy*p.
            let (gx, gy) = (gf256::g_pow(*x), gf256::g_pow(*y));
            let by = gf256::inv(gx ^ gy);
            let mut at_x = times(&q, by);
            gf256::mul_xor_into(&mut at_x, &p, gf256::mul(gy, by));
            let mut at_y = p;
            gf256::xor_into(&mut at_y, &at_x);
            vec![(*x, at_x), (*y, at_y)]
        }
        _ => return None,
    };
    for parity in wrong.iter().copied().filter(|pos| *pos >= k) {
        let mut sum = vec![0; len];
        for pos in 0..k {
            let new = changes.iter().find(|(at, _)| *at == pos).map(|(_, new)| &new[..]);
            let factor = if parity == k { 1 } else { gf256::g_pow(pos) };
            gf256::mul_xor_into(&mut sum, new.or(strips[pos])?, factor);
        }
        changes.push((parity, sum));
    }
    // One that is right does not have to be written. The first that is wrong tells about the rest.
    changes.retain(|(pos, new)| strips[*pos] != Some(&new[..]));
    Some(changes)
}

/// The parity strips that do not fit the data, or do not read, as they should be. `None` if some
/// of the data does not read.
pub(crate) fn parity_for(level: RaidLevel, strips: &[Option<&[u8]>]) -> Option<Changes> {
    let k = strips.len() - level.tolerance(strips.len());
    solve(level, strips, &(k..strips.len()).collect::<Vec<_>>())
}

/// Everything that the stripe can be meant to be, with the simplest answers first, for a caller
/// that knows how to tell which one is right. Only those that differ in the strips at `wanted`.
/// If these can be right as they are, that is the first one. Empty if nothing is left to compute
/// them from.
pub(crate) fn choices(
    level: RaidLevel,
    strips: &[Option<&[u8]>],
    wanted: &[usize],
) -> Vec<Choice> {
    let mut found: Vec<Choice> = Vec::new();
    let mut add = |which: u64, changes: Changes| {
        let look = |pos: &usize| {
            let new = changes.iter().find(|(at, _)| at == pos).map(|(_, new)| &new[..]);
            new.or(strips[*pos]).expect("a lost one is changed").to_vec()
        };
        let looks: Vec<Vec<u8>> = wanted.iter().map(look).collect();
        match found.iter_mut().find(|other| other.looks == looks) {
            Some(other) => other.which.push(which),
            None => found.push(Choice { which: vec![which], looks }),
        }
    };
    if level == RaidLevel::Mirror {
        for (copy, content) in strips.iter().enumerate() {
            let Some(content) = content else { continue };
            add(1 << copy, wanted.iter().map(|pos| (*pos, content.to_vec())).collect());
        }
        return found;
    }
    let lost: Vec<usize> = (0..strips.len()).filter(|pos| strips[*pos].is_none()).collect();
    let budget = level.tolerance(strips.len());
    let mask = |wrong: &[usize]| wrong.iter().map(|pos| 1u64 << pos).sum();
    if lost.len() > budget {
        return found;
    }
    // If the rest fits together there is no doubt.
    if let Some(changes) = solve(level, strips, &lost) {
        add(mask(&lost), changes);
        return found;
    }
    if wanted.iter().all(|pos| strips[*pos].is_some()) {
        add(0, Vec::new());
    }
    let with = |more: &[usize]| {
        let mut wrong = lost.clone();
        wrong.extend(more);
        wrong.sort();
        wrong.dedup();
        (wrong.len() == lost.len() + more.len()).then_some(wrong)
    };
    let all = 0..strips.len();
    let ones = all.clone().filter_map(|x| with(&[x]));
    let twos = all.clone().flat_map(|x| all.clone().skip(x + 1).map(move |y| [x, y]));
    let twos = twos.filter_map(|both| with(&both));
    for wrong in ones.chain(twos).filter(|wrong| wrong.len() <= budget) {
        if let Some(changes) = solve(level, strips, &wrong) {
            add(mask(&wrong), changes);
        }
    }
    found
}

/// Whether the stripe fits together, all of it that reads.
pub(crate) fn judge(level: RaidLevel, strips: &[Option<&[u8]>]) -> Verdict {
    let lost: Vec<usize> = (0..strips.len()).filter(|pos| strips[*pos].is_none()).collect();
    let changes = if level == RaidLevel::Mirror {
        let mut there = strips.iter().copied().flatten();
        let first = there.next();
        first.filter(|first| there.all(|other| other == *first)).map(|content| {
            lost.iter().map(|pos| (*pos, content.to_vec())).collect()
        })
    } else if lost.len() > level.tolerance(strips.len()) {
        None
    } else {
        solve(level, strips, &lost)
    };
    match changes {
        None => Verdict::Unclear,
        Some(changes) if changes.is_empty() => Verdict::Fits,
        Some(changes) => Verdict::Lost(changes),
    }
}

/// The parity of a RAID6 stripe with which nothing else fits, if the rest does.
pub(crate) fn odd_parity(strips: &[Option<&[u8]>]) -> Option<usize> {
    let k = strips.len() - 2;
    let all_read = strips.iter().all(|strip| strip.is_some());
    [k, k + 1].into_iter().find(|pos| all_read && solve(RaidLevel::Raid6, strips, &[*pos]).is_some())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ld::parity::encode_pq;

    const LEN: usize = 64;

    fn random(seed: u64) -> impl FnMut() -> u64 {
        let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        }
    }

    fn stripe(level: RaidLevel, n: usize, next: &mut impl FnMut() -> u64) -> Vec<Vec<u8>> {
        let mut strip = || (0..LEN).map(|_| next() as u8).collect::<Vec<u8>>();
        if level == RaidLevel::Mirror {
            return vec![strip(); n];
        }
        let k = n - level.tolerance(n);
        let mut strips: Vec<Vec<u8>> = (0..k).map(|_| strip()).collect();
        let (mut p, mut q) = (vec![0; LEN], vec![0; LEN]);
        let data: Vec<_> = strips.iter().enumerate().map(|(i, s)| (&s[..], gf256::g_pow(i))).collect();
        encode_pq(&mut p, &mut q, &data);
        strips.extend([p, q].into_iter().take(n - k));
        strips
    }

    fn view<'a>(strips: &'a [Vec<u8>], lost: &[usize]) -> Vec<Option<&'a [u8]>> {
        let there = |(i, s): (usize, &'a Vec<u8>)| (!lost.contains(&i)).then_some(&s[..]);
        strips.iter().enumerate().map(there).collect()
    }

    fn apply(strips: &[Vec<u8>], changes: &Changes) -> Vec<Vec<u8>> {
        let mut now = strips.to_vec();
        changes.iter().for_each(|(pos, new)| now[*pos] = new.clone());
        now
    }

    const LEVELS: [(RaidLevel, usize); 6] = [
        (RaidLevel::Raid5, 3),
        (RaidLevel::Raid5, 5),
        (RaidLevel::Raid6, 4),
        (RaidLevel::Raid6, 8),
        (RaidLevel::Mirror, 2),
        (RaidLevel::Mirror, 3),
    ];

    /// Whatever is damaged or lost, as long as the redundancy is enough for it, the right
    /// answer is one of those that are offered.
    #[test]
    fn the_right_answer_is_among_the_choices() {
        for (level, n) in LEVELS {
            let budget = level.tolerance(n);
            for mask in 0u32..1 << n {
                if mask.count_ones() as usize > budget {
                    continue;
                }
                let hit: Vec<usize> = (0..n).filter(|i| mask >> i & 1 == 1).collect();
                for lost in 0..=hit.len() {
                    let mut next = random(mask as u64 * 31 + lost as u64);
                    let good = stripe(level, n, &mut next);
                    let mut bad = good.clone();
                    hit.iter().for_each(|i| bad[*i][next() as usize % LEN] ^= next() as u8 | 1);
                    let strips = view(&bad, &hit[..lost]);
                    let wanted: Vec<usize> = (0..n).collect();
                    let found = choices(level, &strips, &wanted);
                    let right = found.iter().filter(|c| c.looks == good).count();
                    assert_eq!(right, 1, "{level:?} {n}: {hit:?} damaged, {lost} of them lost");
                    assert!(found.len() <= 1 + n + n * n);
                }
            }
        }
    }

    /// Two answers that look the same to the caller are one try.
    #[test]
    fn choices_differ_in_what_is_wanted() {
        let mut next = random(5);
        let mut bad = stripe(RaidLevel::Raid6, 8, &mut next);
        bad[2][7] ^= 1;
        let found = choices(RaidLevel::Raid6, &view(&bad, &[]), &[2]);
        let mut looks: Vec<Vec<Vec<u8>>> = found.iter().map(|c| c.looks.clone()).collect();
        let n = looks.len();
        looks.sort();
        looks.dedup();
        assert_eq!(looks.len(), n);
        assert!(found[0].looks == [bad[2].clone()], "as it is");
        assert!(found[1].which[0] == 1 << 2, "the simplest is first");
    }

    #[test]
    fn only_what_does_not_read_is_certain() {
        for (level, n) in LEVELS {
            let k = n - level.tolerance(n);
            for hit in 0..n {
                let mut next = random(hit as u64 + 77);
                let good = stripe(level, n, &mut next);
                assert_eq!(judge(level, &view(&good, &[])), Verdict::Fits);
                let mut bad = good.clone();
                bad[hit][next() as usize % LEN] ^= 0x10;
                assert_eq!(judge(level, &view(&bad, &[])), Verdict::Unclear, "{level:?} {n}: {hit}");
                if level == RaidLevel::Raid6 {
                    let odd = odd_parity(&view(&bad, &[]));
                    assert_eq!(odd, (hit >= k).then_some(hit));
                }
                // One that does not read is computed, unless another one is wrong and that shows.
                match judge(level, &view(&bad, &[hit])) {
                    Verdict::Lost(changes) => assert!(apply(&bad, &changes) == good),
                    other => panic!("{level:?} {n}: {hit} is not computed: {other:?}"),
                }
                let other = (hit + 1) % n;
                let shows = match level {
                    RaidLevel::Raid6 => true,
                    RaidLevel::Mirror => n > 2,
                    _ => false,
                };
                let verdict = judge(level, &view(&bad, &[other]));
                assert_eq!(verdict == Verdict::Unclear, shows, "{level:?} {n}: {hit}, {other} lost");
            }
        }
    }

    /// The stripe looks as if P or Q was damaged, or a data strip, and it was another one.
    #[test]
    fn what_looks_clear_is_not() {
        let mut next = random(9);
        let good = stripe(RaidLevel::Raid6, 8, &mut next);
        let error = 0x3c;
        // A write to part of strip 3, which was wrong, took the error over into both parities.
        let mut now = good.clone();
        now[6][5] ^= error;
        now[7][5] ^= gf256::mul(gf256::g_pow(3), error);
        assert_eq!(judge(RaidLevel::Raid6, &view(&now, &[])), Verdict::Unclear);
        // Strip 2 was computed from P for a new disk, when strip 5 was wrong.
        let mut now = good.clone();
        now[5][9] ^= error;
        now[2][9] ^= error;
        assert_eq!(judge(RaidLevel::Raid6, &view(&now, &[])), Verdict::Unclear);
        assert_eq!(odd_parity(&view(&now, &[])), Some(7));
        // Those with a checksum find it.
        for wanted in [2, 5] {
            let found = choices(RaidLevel::Raid6, &view(&now, &[]), &[wanted]);
            assert_eq!(found.iter().filter(|c| c.looks[0] == good[wanted]).count(), 1);
        }
    }

    #[test]
    fn too_much_is_lost() {
        let mut next = random(3);
        for (level, n) in LEVELS {
            let good = stripe(level, n, &mut next);
            let lost: Vec<usize> = (0..=level.tolerance(n)).collect();
            assert!(choices(level, &view(&good, &lost), &[0]).is_empty());
            assert_eq!(judge(level, &view(&good, &lost)), Verdict::Unclear);
        }
    }
}
