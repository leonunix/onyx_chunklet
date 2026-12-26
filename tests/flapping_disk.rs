//! A disk fails one write and answers again, while the pool runs on.
//!
//! The write was acknowledged with the help of redundancy, so what this disk
//! holds is old from then on. Nobody may use it any more, from the moment the
//! write returns and not only once somebody marked the disk failed.

mod common;

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use common::fault::FaultInjectingBackend;
use common::{make_pool_with, make_read_only, make_writable, open_full, pattern};
use onyx_chunklet::error::ChunkletResult;
use onyx_chunklet::io::{IoBackend, IoBackendKind, StripWrite};
use onyx_chunklet::pool::{CpgSpec, LdSpec};
use onyx_chunklet::types::HaDomain;
use onyx_chunklet::{LdId, LogicalDisk, PdId, Pool, RaidLevel};
use tempfile::TempDir;

const STRIP: usize = 4096;
const BACKENDS: [IoBackendKind; 2] = [IoBackendKind::Sync, IoBackendKind::Uring];

/// Run `f` while the disks `pds` fail every write.
fn while_failing<T>(pool: &Pool, pds: &[PdId], f: impl FnOnce() -> T) -> T {
    let pds = pds.to_vec();
    while_failing_at(pool, move |pd, _, _| pds.contains(&pd), f)
}

/// Run `f` while the writes fail that `at` picks by PD, chunklet and offset.
fn while_failing_at<T>(
    pool: &Pool,
    at: impl Fn(PdId, u32, u64) -> bool + Send + Sync + 'static,
    f: impl FnOnce() -> T,
) -> T {
    let healthy = pool.pd(pool.list_pds()[0].pd_id).unwrap().backend();
    let is_target = Box::new(move |op: &StripWrite<'_>| {
        at(op.pd.pd_id(), op.chunklet_index, op.in_chunklet_off)
    });
    let faulty = Arc::new(FaultInjectingBackend::new_where(healthy.clone(), is_target, 0));
    let install = |backend: Arc<dyn IoBackend>| {
        for info in pool.list_pds() {
            pool.pd(info.pd_id).unwrap().set_backend(backend.clone());
        }
    };
    install(faulty.clone());
    let out = f();
    assert!(faulty.failed_count() > 0);
    install(healthy);
    out
}

fn read(ld: &dyn LogicalDisk, strip: usize, strips: usize) -> Vec<u8> {
    let mut got = vec![0u8; strips * STRIP];
    ld.read_at((strip * STRIP) as u64, &mut got).unwrap();
    got
}

fn members(pool: &Pool, ld: LdId) -> Vec<PdId> {
    let desc = pool.find_ld(ld).unwrap();
    desc.members.iter().map(|m| m.pd).collect()
}

#[test]
fn a_mirror_does_not_read_the_copy_that_missed_a_write() {
    for backend in BACKENDS {
        let dir = TempDir::new().unwrap();
        let (pool, _paths) = make_pool_with(&dir, 4, backend);
        let id = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
        let ld = pool.open_ld(id).unwrap();
        ld.write_at(0, &pattern(1, 8 * STRIP, 0)).unwrap();
        let new = pattern(2, 8 * STRIP, 0);
        let copies = members(&pool, id);
        while_failing(&pool, &copies[..1], || ld.write_at(0, &new)).unwrap();
        for turn in 0..4 {
            assert!(read(&*ld, 0, 8) == new, "{backend:?}: read {turn}");
            let mut parts = [vec![0u8; STRIP], vec![0u8; STRIP]];
            let [a, b] = &mut parts;
            ld.read_many_at(&mut [(0, a), (3 * STRIP as u64, b)]).unwrap();
            assert!(parts[0] == new[..STRIP] && parts[1] == new[3 * STRIP..4 * STRIP]);
        }
    }
}

/// The later writes to the stripe compute its parity. From an old strip it would
/// come out such that the first write is gone once the disk is left out.
fn parity_is_not_computed_from_an_old_strip(spec: LdSpec, later: std::ops::Range<usize>) {
    for backend in BACKENDS {
        for batched in [false, true] {
            let dir = TempDir::new().unwrap();
            let (pool, _paths) = make_pool_with(&dir, 7, backend);
            let id = pool.create_ld(spec.clone()).unwrap();
            let ld = pool.open_ld(id).unwrap();
            let mut want = pattern(1, 2 * 3 * STRIP, 0);
            ld.write_at(0, &want).unwrap();

            let first = pattern(2, STRIP, 0);
            want[..STRIP].copy_from_slice(&first);
            let flapped = members(&pool, id)[0];
            while_failing(&pool, &[flapped], || ld.write_at(0, &first)).unwrap();
            let second = pattern(3, later.len() * STRIP, 0);
            want[later.start * STRIP..later.end * STRIP].copy_from_slice(&second);
            let at = (later.start * STRIP) as u64;
            if batched {
                // With a second stripe, so that it takes the batched writer.
                let other = pattern(4, STRIP, 0);
                let other_at = at as usize + 3 * STRIP;
                want[other_at..other_at + STRIP].copy_from_slice(&other);
                ld.write_many_at(&[(at, &second), (other_at as u64, &other)])
                    .unwrap();
            } else {
                ld.write_at(at, &second).unwrap();
            }
            let what = format!("{backend:?} batched={batched}");
            assert!(read(&*ld, 0, 6) == want, "{what}: before the mark");

            pool.mark_pd_failed(flapped).unwrap();
            let ld = pool.open_ld(id).unwrap();
            assert!(read(&*ld, 0, 6) == want, "{what}: without the disk");
        }
    }
}

#[test]
fn raid6_parity_is_not_computed_from_an_old_strip() {
    parity_is_not_computed_from_an_old_strip(LdSpec::raid6(3, 1, 1, 0), 1..2);
    parity_is_not_computed_from_an_old_strip(LdSpec::raid6(3, 1, 1, 0), 0..1);
}

#[test]
fn raid5_parity_is_not_computed_from_an_old_strip() {
    parity_is_not_computed_from_an_old_strip(LdSpec::raid5(3, 1, 1, 0), 1..3);
    parity_is_not_computed_from_an_old_strip(LdSpec::raid5(3, 1, 1, 0), 0..1);
}

/// A write that reached no other copy than one on that disk is lost with it, so
/// it must not be acknowledged.
#[test]
fn a_disk_that_missed_a_write_does_not_count_as_a_copy() {
    for backend in BACKENDS {
        for (spec, more) in [
            (LdSpec::mirror(2, 1, 1, 0), 1),
            (LdSpec::raid5(3, 1, 1, 0), 1),
            (LdSpec::raid6(3, 1, 1, 0), 2),
        ] {
            let dir = TempDir::new().unwrap();
            let (pool, _paths) = make_pool_with(&dir, 7, backend);
            let id = pool.create_ld(spec.clone()).unwrap();
            let ld = pool.open_ld(id).unwrap();
            let data = pattern(1, 6 * STRIP, 0);
            let pds = members(&pool, id);
            while_failing(&pool, &pds[..1], || ld.write_at(0, &data)).unwrap();
            let rest = &pds[1..1 + more];
            while_failing(&pool, rest, || ld.write_at(0, &data)).unwrap_err();
            let halves = data.split_at(3 * STRIP);
            let ops = [(0, halves.0), (3 * STRIP as u64, halves.1)];
            while_failing(&pool, rest, || ld.write_many_at(&ops)).unwrap_err();
        }
    }
}

/// Two members of a RAID6 set out of date at once, and not marked failed yet.
#[test]
fn raid6_reads_and_writes_without_two_members_that_missed_a_write() {
    for backend in BACKENDS {
        for lost in [[0, 1], [0, 3], [0, 4], [3, 4]] {
            let dir = TempDir::new().unwrap();
            let (pool, _paths) = make_pool_with(&dir, 7, backend);
            let id = pool.create_ld(LdSpec::raid6(3, 1, 1, 0)).unwrap();
            let ld = pool.open_ld(id).unwrap();
            let pds = members(&pool, id);
            let mut want = pattern(1, 6 * STRIP, 0);
            while_failing(&pool, &lost.map(|m| pds[m]), || ld.write_at(0, &want)).unwrap();
            assert!(read(&*ld, 0, 6) == want, "{backend:?} {lost:?}");
            let new = pattern(2, STRIP, 0);
            for strip in [1, 3] {
                ld.write_at((strip * STRIP) as u64, &new).unwrap();
                want[strip * STRIP..][..STRIP].copy_from_slice(&new);
                assert!(read(&*ld, 0, 6) == want, "{backend:?} {lost:?} after {strip}");
            }
        }
    }
}

/// Each stripe can do without the disk that failed it, but all of them together
/// cannot do without all those disks.
#[test]
fn disks_that_each_miss_another_stripe_are_not_all_left_out() {
    for backend in BACKENDS {
        for (spec, stripe) in [
            (LdSpec::mirror(2, 1, 1, 0), 1),
            (LdSpec::mirror(3, 1, 1, 0), 1),
            (LdSpec::raid5(3, 1, 1, 0), 3),
            (LdSpec::raid6(3, 1, 1, 0), 3),
        ] {
            for batched in [false, true] {
                let dir = TempDir::new().unwrap();
                let (pool, _paths) = make_pool_with(&dir, 7, backend);
                let id = pool.create_ld(spec.clone()).unwrap();
                let ld = pool.open_ld(id).unwrap();
                let pds = members(&pool, id);
                // One more than the LD can lose.
                let stripes = match pds.len() {
                    set if stripe == 1 => set,
                    set => set - stripe + 1,
                };
                let len = stripes * stripe * STRIP;
                ld.write_at(0, &pattern(1, len, 0)).unwrap();
                let new = pattern(2, len, 0);
                // Not the records of what is about to be written, which are elsewhere.
                let fails = move |pd, _, off| pds.get(off as usize / STRIP) == Some(&pd);
                let res = while_failing_at(&pool, fails, || match batched {
                    false => ld.write_at(0, &new),
                    true => {
                        let parts = new.chunks(stripe * STRIP).enumerate();
                        let ops: Vec<_> = parts
                            .map(|(i, part)| ((i * stripe * STRIP) as u64, part))
                            .collect();
                        ld.write_many_at(&ops)
                    }
                });
                let what = format!("{backend:?} {spec:?} batched={batched}");
                assert!(res.is_err(), "{what}: acknowledged");
                read(&*ld, 0, stripes * stripe);
                ld.write_at(0, &new).unwrap();
                for _ in 0..4 {
                    assert!(read(&*ld, 0, stripes * stripe) == new, "{what}");
                }
            }
        }
    }
}

/// The same with two writers that do not know of each other.
#[test]
fn two_writers_do_not_leave_out_both_copies() {
    for round in 0..40 {
        let dir = TempDir::new().unwrap();
        let (pool, _paths) = make_pool_with(&dir, 3, IoBackendKind::Sync);
        let id = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
        let ld = pool.open_ld(id).unwrap();
        let pds = members(&pool, id);
        let data = pattern(1, STRIP, 0);
        let fails = move |pd, _, off| pds[off as usize / STRIP] == pd;
        let start = std::sync::Barrier::new(2);
        let acknowledged = while_failing_at(&pool, fails, || {
            std::thread::scope(|s| {
                let writer = |strip: usize| {
                    let (ld, start, data) = (&ld, &start, &data);
                    s.spawn(move || {
                        start.wait();
                        ld.write_at((strip * STRIP) as u64, data).is_ok()
                    })
                };
                let writers = [writer(0), writer(1)];
                writers.map(|w| w.join().unwrap())
            })
        });
        assert!(acknowledged != [true, true], "round {round}");
        for (strip, _) in acknowledged.iter().enumerate().filter(|(_, ok)| **ok) {
            assert!(read(&*ld, strip, 1) == data, "round {round}");
        }
    }
}

/// A partial write does not touch it, and counts on it all the same: what it
/// writes is parity for the old data too.
#[test]
fn a_member_that_missed_a_write_counts_in_the_stripes_it_is_not_written_in() {
    for backend in BACKENDS {
        for (spec, more) in [
            (LdSpec::raid5(3, 1, 1, 0), 3..4),
            (LdSpec::raid6(3, 1, 1, 0), 3..5),
        ] {
            for batched in [false, true] {
                let dir = TempDir::new().unwrap();
                let (pool, _paths) = make_pool_with(&dir, 7, backend);
                let id = pool.create_ld(spec.clone()).unwrap();
                let ld = pool.open_ld(id).unwrap();
                let data = pattern(1, 6 * STRIP, 0);
                ld.write_at(0, &data).unwrap();
                let pds = members(&pool, id);
                let strip = &data[..STRIP];
                let second = STRIP as u64;
                while_failing(&pool, &pds[1..2], || ld.write_at(second, strip)).unwrap();
                let ops = [(0, strip), (3 * STRIP as u64, strip)];
                let parity = &pds[more.clone()];
                let res = while_failing(&pool, parity, || match batched {
                    false => ld.write_at(0, strip),
                    true => ld.write_many_at(&ops),
                });
                res.expect_err(&format!("{backend:?} {spec:?} batched={batched}"));
            }
        }
    }
}

const PAIRS: u16 = 9;

/// A disk that is out, and one that must stay in use, as it has the other copy of
/// data of the first. The LD under test has a member on the second only.
struct LastCopy {
    paths: Vec<PathBuf>,
    pool: Arc<Pool>,
    pair: LdId,
    out: PdId,
    needed: PdId,
    /// Of the LD under test, on `needed`.
    member: usize,
    _dir: TempDir,
}

impl LastCopy {
    /// With the LD under test of `spec`, which has one set.
    fn new(spec: LdSpec) -> (Self, LdId) {
        let dir = TempDir::new().unwrap();
        let (pool, paths) = make_pool_with(&dir, 11, IoBackendKind::Sync);
        let ld = pool.create_ld(spec).unwrap();
        let pair = pool.create_ld(LdSpec::mirror(2, PAIRS, 1, 0)).unwrap();
        let on = members(&pool, ld);
        let pairs = members(&pool, pair);
        let mut pairs = pairs.chunks(2).flat_map(|p| [(p[0], p[1]), (p[1], p[0])]);
        let fits = |(out, needed): &(PdId, PdId)| !on.contains(out) && on.contains(needed);
        let (out, needed) = pairs.find(fits).expect("a pair with one disk of the LD");
        pool.open_ld(pair).unwrap().write_at(0, &Self::pair_data()).unwrap();
        pool.mark_pd_failed(out).unwrap();
        let member = on.iter().position(|pd| *pd == needed).unwrap();
        let this = Self {
            paths,
            pool,
            pair,
            out,
            needed,
            member,
            _dir: dir,
        };
        (this, ld)
    }

    fn pair_data() -> Vec<u8> {
        pattern(9, PAIRS as usize * STRIP, 0)
    }

    fn assert_pair_is_readable(&self) {
        let ld = self.pool.open_ld(self.pair).unwrap();
        for _ in 0..4 {
            assert!(read(&*ld, 0, PAIRS as usize) == Self::pair_data());
        }
    }

    fn path(&self, pd: PdId) -> PathBuf {
        self.pool.pd(pd).unwrap().path().to_path_buf()
    }

    fn restart(self) -> Self {
        let Self { paths, pool, .. } = self;
        drop(pool);
        let pool = open_full(&paths);
        Self { paths, pool, ..self }
    }
}

/// Write one strip of the first stripe, on the disk that is needed, which fails it.
fn miss_a_write(case: &LastCopy, id: LdId, want: &mut [u8]) -> ChunkletResult<()> {
    let at = strip_on(case, want) * STRIP;
    let new = pattern(2, STRIP, 0);
    want[at..][..STRIP].copy_from_slice(&new);
    let ld = case.pool.open_ld(id).unwrap();
    while_failing(&case.pool, &[case.needed], || ld.write_at(at as u64, &new))
}

/// The strip that the needed disk has of the first of two stripes. Any if it has
/// the parity, which every write goes to.
fn strip_on(case: &LastCopy, two_stripes: &[u8]) -> usize {
    let data_strips = two_stripes.len() / STRIP / 2;
    if case.member < data_strips { case.member } else { 0 }
}

const LAST_COPY_LDS: [fn() -> LdSpec; 3] = [
    || LdSpec::mirror(2, 1, 1, 0),
    || LdSpec::raid5(5, 1, 1, 0),
    || LdSpec::raid6(6, 1, 1, 0),
];

/// Only the chunklet that missed the write is left out. The write is good, also
/// when another disk of its set goes, and so is the last copy of the other data.
#[test]
fn a_disk_with_the_last_copy_of_other_data_stays_in_use() {
    for spec in LAST_COPY_LDS {
        for restart in [false, true] {
            let (mut case, id) = LastCopy::new(spec());
            let mut want = pattern(1, 2 * data_strips(&spec()) * STRIP, 0);
            case.pool.open_ld(id).unwrap().write_at(0, &want).unwrap();
            miss_a_write(&case, id, &mut want).unwrap();
            assert!(!case.pool.isolate_pd(case.needed).unwrap());
            if restart {
                case = case.restart();
            }
            let what = format!("{:?} restart={restart}", spec());
            assert_eq!(case.pool.failed_pds(), vec![case.out], "{what}");
            case.assert_pair_is_readable();
            let ld = case.pool.open_ld(id).unwrap();
            for _ in 0..4 {
                assert!(read(&*ld, 0, want.len() / STRIP) == want, "{what}");
            }
            if let Some(more) = other_member_it_can_lose(&case, id) {
                case.pool.mark_pd_failed(more).unwrap();
                let ld = case.pool.open_ld(id).unwrap();
                assert!(read(&*ld, 0, want.len() / STRIP) == want, "{what}: one less");
            }
        }
    }
}

/// Data strips of a stripe.
fn data_strips(spec: &LdSpec) -> usize {
    match spec.raid_level {
        RaidLevel::Mirror => 1,
        RaidLevel::Raid5 => spec.set_size as usize - 1,
        _ => spec.set_size as usize - 2,
    }
}

fn other_member_it_can_lose(case: &LastCopy, id: LdId) -> Option<PdId> {
    if case.pool.find_ld(id).unwrap().raid_level != RaidLevel::Raid6 {
        return None;
    }
    let pairs = members(&case.pool, case.pair);
    let needed = |pd: &PdId| {
        *pd == case.needed || pairs.chunks(2).any(|p| p.contains(pd) && p.contains(&case.out))
    };
    members(&case.pool, id).into_iter().find(|pd| !needed(pd))
}

/// With everything rebuilt, the pool can do without the disk like without any other.
#[test]
fn after_a_rebuild_a_disk_is_no_longer_needed() {
    let (case, id) = LastCopy::new(LdSpec::raid6(6, 1, 1, 0));
    let mut want = pattern(1, 12 * STRIP, 0);
    case.pool.open_ld(id).unwrap().write_at(0, &want).unwrap();
    miss_a_write(&case, id, &mut want).unwrap();
    let report = case.pool.rebuild_ld(id).unwrap();
    assert_eq!(report.rebuilt_members, 1);
    case.pool.rebuild_ld(case.pair).unwrap();
    let ld = case.pool.open_ld(case.pair).unwrap();
    let all = || ld.write_at(0, &LastCopy::pair_data());
    while_failing(&case.pool, &[case.needed], all).unwrap();
    assert!(case.pool.isolate_pd(case.needed).unwrap());
    case.assert_pair_is_readable();
    let ld = case.pool.open_ld(id).unwrap();
    assert!(read(&*ld, 0, 12) == want);
    assert!(case.pool.scrub_ld(id).unwrap().mismatches.is_empty());
}

/// A disk that did not take a change of the pool's lists, and works again.
fn miss_a_change(pool: &Pool, pd: PdId, change: impl FnOnce()) {
    let disk = pool.pd(pd).unwrap().path().to_path_buf();
    make_read_only(&disk);
    change();
    make_writable(&disk);
}

/// It must get the lists first, before it can note anything.
#[test]
fn a_disk_that_missed_a_change_of_the_lists_can_miss_a_write_too() {
    for spec in LAST_COPY_LDS {
        let (mut case, id) = LastCopy::new(spec());
        let mut want = pattern(1, 2 * data_strips(&spec()) * STRIP, 0);
        case.pool.open_ld(id).unwrap().write_at(0, &want).unwrap();
        let any_change = CpgSpec {
            name: "new".into(),
            raid_level: RaidLevel::Mirror,
            set_size: 2,
            row_size: 1,
            strip_size_log2: 0,
            ha_domain: HaDomain::Pd,
        };
        miss_a_change(&case.pool, case.needed, || {
            case.pool.create_cpg(any_change).unwrap();
        });
        miss_a_write(&case, id, &mut want).unwrap();
        case = case.restart();
        assert_eq!(case.pool.failed_pds(), vec![case.out]);
        case.assert_pair_is_readable();
        let ld = case.pool.open_ld(id).unwrap();
        for _ in 0..4 {
            assert!(read(&*ld, 0, want.len() / STRIP) == want, "{:?}", spec());
        }
    }
}

#[test]
fn a_rebuild_can_use_a_disk_that_missed_a_change_of_the_lists() {
    let dir = TempDir::new().unwrap();
    let (pool, _paths) = make_pool_with(&dir, 3, IoBackendKind::Sync);
    let id = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
    let data = pattern(1, STRIP, 0);
    pool.open_ld(id).unwrap().write_at(0, &data).unwrap();
    let [failed, _] = members(&pool, id)[..] else { panic!() };
    let mut others = pool.list_pds().into_iter().map(|pd| pd.pd_id);
    let third = others.find(|pd| !members(&pool, id).contains(pd)).unwrap();
    miss_a_change(&pool, third, || pool.mark_pd_failed(failed).unwrap());
    pool.rebuild_ld(id).unwrap();
    assert!(members(&pool, id).contains(&third));
    let ld = pool.open_ld(id).unwrap();
    for _ in 0..4 {
        assert!(read(&*ld, 0, 1) == data);
    }
}

/// More disks than the set can lose fail a write, and then take it. Its parity can
/// be new already, so it must not come from the difference to the old data.
#[test]
fn a_write_repeated_after_an_error_leaves_good_parity() {
    for (spec, failing) in [
        (LdSpec::raid5(6, 1, 1, 0), 2),
        (LdSpec::raid6(8, 1, 1, 0), 3),
    ] {
        for batched in [false, true] {
            let dir = TempDir::new().unwrap();
            let (pool, _paths) = make_pool_with(&dir, 10, IoBackendKind::Sync);
            let id = pool.create_ld(spec.clone()).unwrap();
            let ld = pool.open_ld(id).unwrap();
            let mut want = pattern(1, 2 * data_strips(&spec) * STRIP, 0);
            ld.write_at(0, &want).unwrap();
            let new = pattern(2, failing * STRIP, 0);
            want[..new.len()].copy_from_slice(&new);
            let write = || {
                if !batched {
                    return ld.write_at(0, &new);
                }
                let strips = new.chunks(STRIP).enumerate();
                let ops: Vec<_> = strips.map(|(i, data)| ((i * STRIP) as u64, data)).collect();
                ld.write_many_at(&ops)
            };
            let pds = members(&pool, id);
            while_failing(&pool, &pds[..failing], write).unwrap_err();
            write().unwrap();
            pool.mark_pd_failed(pds[failing]).unwrap();
            let ld = pool.open_ld(id).unwrap();
            let strips = want.len() / STRIP;
            assert!(read(&*ld, 0, strips) == want, "{spec:?} batched={batched}");
        }
    }
}

/// The same write leaves parity that fits none of the data. A drain must not compute
/// the strips from it that the write did not touch, their own disk has them.
#[test]
fn a_drain_after_a_failed_write_keeps_the_data() {
    for (spec, failing) in [
        (LdSpec::raid5(4, 1, 1, 0), 2),
        (LdSpec::raid6(4, 1, 1, 0), 3),
    ] {
        let dir = TempDir::new().unwrap();
        let (pool, _paths) = make_pool_with(&dir, 8, IoBackendKind::Sync);
        let id = pool.create_ld(spec.clone()).unwrap();
        let ld = pool.open_ld(id).unwrap();
        let old = pattern(1, 4 * STRIP, 0);
        ld.write_at(0, &old).unwrap();
        let new = pattern(2, failing * STRIP, 0);
        let pds = members(&pool, id);
        while_failing(&pool, &pds[..failing], || ld.write_at(0, &new)).unwrap_err();
        pool.drain_pd(pds[failing]).unwrap();
        assert!(!members(&pool, id).contains(&pds[failing]));
        let ld = pool.open_ld(id).unwrap();
        assert!(read(&*ld, 0, 4) == old, "{spec:?}");
    }
}

/// It cannot even note that its chunklet is out of date, so the write fails. What
/// the others have of it must not harm the rest of the stripe, whether the write
/// is tried again or not.
#[test]
fn a_disk_that_takes_no_writes_fails_them_but_harms_no_other_data() {
    for spec in LAST_COPY_LDS {
        for again in [false, true] {
            let what = format!("{:?} again={again}", spec());
            let (case, id) = LastCopy::new(spec());
            let mut want = pattern(1, 2 * data_strips(&spec()) * STRIP, 0);
            case.pool.open_ld(id).unwrap().write_at(0, &want).unwrap();
            let disk = case.path(case.needed);
            make_read_only(&disk);
            miss_a_write(&case, id, &mut want).expect_err(&what);
            case.assert_pair_is_readable();
            // Writes to other LDs go on.
            let pairs = members(&case.pool, case.pair);
            let mut pairs = pairs.chunks(2);
            let elsewhere = pairs.position(|p| !p.contains(&case.needed)).unwrap() * STRIP;
            let data = &LastCopy::pair_data()[elsewhere..][..STRIP];
            let ld = case.pool.open_ld(case.pair).unwrap();
            ld.write_at(elsewhere as u64, data).expect(&what);

            make_writable(&disk);
            let ld = case.pool.open_ld(id).unwrap();
            let strips = want.len() / STRIP;
            assert!(read(&*ld, 0, strips) == want, "{what}");
            if again {
                let at = strip_on(&case, &want) * STRIP;
                ld.write_at(at as u64, &want[at..][..STRIP]).expect(&what);
            }
            if let Some(more) = other_member_it_can_lose(&case, id) {
                case.pool.mark_pd_failed(more).unwrap();
            }
            let ld = case.pool.open_ld(id).unwrap();
            assert!(read(&*ld, 0, strips) == want, "{what}: at the end");
            case.assert_pair_is_readable();
        }
    }
}

/// Nor does it keep the LD from getting another chunklet instead.
#[test]
fn a_chunklet_on_a_disk_that_takes_no_writes_can_be_replaced() {
    for spec in LAST_COPY_LDS {
        let (case, id) = LastCopy::new(spec());
        let mut want = pattern(1, 2 * data_strips(&spec()) * STRIP, 0);
        case.pool.open_ld(id).unwrap().write_at(0, &want).unwrap();
        make_read_only(&case.path(case.needed));
        miss_a_write(&case, id, &mut want).unwrap_err();
        case.pool.rebuild_ld(id).unwrap();
        assert!(!members(&case.pool, id).contains(&case.needed));
        let ld = case.pool.open_ld(id).unwrap();
        ld.write_at(0, &want).unwrap();
        for _ in 0..4 {
            assert!(read(&*ld, 0, want.len() / STRIP) == want, "{:?}", spec());
        }
        case.assert_pair_is_readable();
    }
}

/// One stripe of a batch is beyond repair and fails it, but the disk that dropped
/// out of another stripe is out of date there all the same.
#[test]
fn a_failed_batch_still_records_who_missed_it() {
    let dir = TempDir::new().unwrap();
    let (pool, _paths) = make_pool_with(&dir, 4, IoBackendKind::Sync);
    let id = pool.create_ld(LdSpec::mirror(2, 2, 1, 0)).unwrap();
    let ld = pool.open_ld(id).unwrap();
    let new = pattern(1, 2 * STRIP, 0);
    ld.write_at(0, &pattern(2, 2 * STRIP, 0)).unwrap();
    // Both copies of the first set, one of the second.
    let pds = members(&pool, id);
    let (a, b) = new.split_at(STRIP);
    let ops = [(0, a), (STRIP as u64, b)];
    while_failing(&pool, &pds[..3], || ld.write_many_at(&ops)).unwrap_err();
    for _ in 0..4 {
        assert!(read(&*ld, 1, 1) == b, "the two copies differ");
    }
}

/// Such a disk must not get new data either.
#[test]
fn a_disk_that_missed_a_write_is_no_target() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool_with(&dir, 4, IoBackendKind::Sync);
    let id = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
    let ld = pool.open_ld(id).unwrap();
    let flapped = members(&pool, id)[0];
    let data = pattern(1, STRIP, 0);
    while_failing(&pool, &[flapped], || ld.write_at(0, &data)).unwrap();
    let new = pool.create_ld(LdSpec::mirror(3, 1, 1, 0)).unwrap();
    assert!(!members(&pool, new).contains(&flapped));
    drop((ld, pool));
    let pool = open_full(&paths);
    assert_eq!(pool.failed_pds(), vec![flapped]);
}

/// Writes that lost a member wait until that is on disk, and marking a disk
/// failed waits for the LDs it is in. Neither may take as long as a scrub.
#[test]
fn a_scrub_does_not_hold_up_a_failing_disk() {
    let dir = TempDir::new().unwrap();
    let (pool, _paths) = make_pool_with(&dir, 4, IoBackendKind::Sync);
    let id = pool.create_ld(LdSpec::mirror(2, 1, 2, 0)).unwrap();
    let ld = pool.open_ld(id).unwrap();
    let data = pattern(1, STRIP, 0);
    ld.write_at(0, &data).unwrap();
    let failing = *members(&pool, id).last().unwrap();
    let last = ld.capacity_bytes() - STRIP as u64;

    let done = AtomicBool::new(false);
    std::thread::scope(|s| {
        s.spawn(|| {
            let report = pool.scrub_ld(id);
            done.store(true, Ordering::SeqCst);
            assert!(report.unwrap().mismatches.is_empty());
        });
        std::thread::sleep(Duration::from_millis(100));
        while_failing(&pool, &[failing], || ld.write_at(last, &data)).unwrap();
        pool.mark_pd_failed(failing).unwrap();
        assert!(!done.load(Ordering::SeqCst), "waited for the scrub");
    });
    let ld = pool.open_ld(id).unwrap();
    assert!(read(&*ld, last as usize / STRIP, 1) == data);
}
