//! Rebuilds and moves of an LD while it is written to or grows.

mod common;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use onyx_chunklet::io::{IoBackendKind, RawDevice};
use onyx_chunklet::pool::{LdSpec, RebalanceOptions, RecoveryPriority};
use onyx_chunklet::types::{LdId, BLOCK_SIZE};
use onyx_chunklet::{LogicalDisk, PdId, Pool, PoolConfig};
use rand::{rngs::StdRng, Rng, SeedableRng};
use tempfile::TempDir;

use common::{make_pool, make_pool_with, open_full, path_for_member, pattern};

const BLOCK: usize = BLOCK_SIZE as usize;
/// Part of each set that the tests write to: its beginning.
const USED: usize = 8 << 20;

fn migrating(pool: &Pool) -> bool {
    pool.metrics().unwrap().migrating_chunklets > 0
}

/// Run `long`, and `meanwhile` once it migrates.
fn during<T: Send>(pool: &Pool, long: impl FnOnce() -> T + Send, meanwhile: impl FnOnce()) -> T {
    std::thread::scope(|s| {
        let running = s.spawn(long);
        while !migrating(pool) {
            assert!(!running.is_finished(), "nothing migrated");
            std::thread::yield_now();
        }
        meanwhile();
        running.join().unwrap()
    })
}

fn sets(pool: &Pool, ld: LdId) -> usize {
    let desc = pool.find_ld(ld).unwrap();
    desc.num_rows as usize * desc.row_size as usize
}

/// Overwrite random blocks of an area until `stop`, and return what it holds then.
fn keep_writing(pool: &Pool, id: LdId, at: u64, seed: u64, stop: &AtomicBool) -> Vec<u8> {
    let mut ld = pool.open_ld(id).unwrap();
    // Each commit of the rebuild makes the open handles stale.
    let mut write = |ops: &[(u64, &[u8])], at_once: bool| {
        let write = |ld: &dyn LogicalDisk| match at_once {
            true => ld.write_many_at(ops),
            false => ops.iter().try_for_each(|(at, data)| ld.write_at(*at, data)),
        };
        while let Err(e) = write(&*ld) {
            assert!(e.to_string().contains("stale"), "{e}");
            ld = pool.open_ld(id).unwrap();
        }
    };
    let mut rng = StdRng::seed_from_u64(seed);
    let mut area = vec![0u8; USED / 4];
    write(&[(at, &area)], false);
    let mut round = 0;
    while !stop.load(Ordering::Relaxed) || round < 100 {
        let blocks = rng.gen_range(1..=24);
        let from = rng.gen_range(0..=area.len() / BLOCK - blocks) * BLOCK;
        let data = pattern(seed ^ (round << 8), blocks * BLOCK, from as u64);
        // All of it, or pieces with gaps between them.
        let piece = if rng.gen() { blocks } else { rng.gen_range(1..=4) };
        let pieces = data.chunks(piece * BLOCK).enumerate().step_by(2);
        let pieces: Vec<_> = pieces.map(|(i, data)| (from + i * piece * BLOCK, data)).collect();
        let ops: Vec<_> = pieces.iter().map(|(from, data)| (at + *from as u64, *data)).collect();
        write(&ops, rng.gen());
        for (from, data) in pieces {
            area[from..from + data.len()].copy_from_slice(data);
        }
        round += 1;
    }
    area
}

/// Let `priority` decide how many workers a rebuild has: there is always user IO.
fn keep_busy(pool: &Pool, priority: RecoveryPriority) {
    let ios = AtomicU64::new(0);
    pool.set_user_io_count(move || ios.fetch_add(1 << 20, Ordering::Relaxed));
    pool.set_recovery_priority(priority);
}

fn write_during_a_rebuild(spec: LdSpec, priority: RecoveryPriority) {
    write_during_a_rebuild_with(spec, priority, false);
}

fn write_during_a_rebuild_with(spec: LdSpec, priority: RecoveryPriority, exact_locks: bool) {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool_with(&dir, 7, IoBackendKind::Uring);
    keep_busy(&pool, priority);
    let id = pool.create_ld(spec).unwrap();
    let n_sets = sets(&pool, id);
    let set_bytes = pool.open_ld(id).unwrap().capacity_bytes() / n_sets as u64;
    // Four writers on each set, and the PD with the most members fails.
    let areas: Vec<u64> = (0..n_sets as u64)
        .flat_map(|set| (0..4).map(move |i| set * set_bytes + i * USED as u64 / 4))
        .collect();
    let members = pool.find_ld(id).unwrap().members;
    let on = |pd: PdId| members.iter().filter(|m| m.pd == pd).count();
    let victim = members.iter().map(|m| m.pd).max_by_key(|pd| on(*pd)).unwrap();
    let stop = AtomicBool::new(false);
    let written: Vec<Vec<u8>> = std::thread::scope(|s| {
        let (pool, stop) = (&pool, &stop);
        let write = |(i, at): (usize, &u64)| {
            let at = *at;
            s.spawn(move || keep_writing(pool, id, at, i as u64 + 1, stop))
        };
        let writers: Vec<_> = areas.iter().enumerate().map(write).collect();
        pool.mark_pd_failed(victim).unwrap();
        assert_eq!(pool.set_exact_key_locks(id, exact_locks), Some(false));
        let report = pool.rebuild_ld(id).unwrap();
        assert!(report.rebuilt_members > 1, "one is no work for two");
        stop.store(true, Ordering::Relaxed);
        writers.into_iter().map(|w| w.join().unwrap()).collect()
    });
    assert!(pool.find_ld(id).unwrap().members.iter().all(|m| m.pd != victim));
    assert!(!migrating(&pool));

    let check = |pool: &Arc<Pool>, when: &str| {
        let ld = pool.open_ld(id).unwrap();
        for (at, want) in areas.iter().zip(&written) {
            let mut got = vec![0u8; want.len()];
            ld.read_at(*at, &mut got).unwrap();
            assert!(got == *want, "{when}: other data at {at}");
        }
    };
    check(&pool, "rebuilt");
    // The parity or the other copies fit the data.
    let scrub = pool.scrub_ld(id).unwrap();
    assert_eq!((scrub.mismatches.len(), scrub.marked_bad), (0, 0), "{:?}", scrub.mismatches);
    drop(pool);
    check(&open_full(&paths), "reopened");
}

#[test]
fn writes_during_a_rebuild_mirror() {
    write_during_a_rebuild(LdSpec::mirror(2, 2, 3, 0), RecoveryPriority::Medium);
}

#[test]
fn writes_during_a_rebuild_raid5() {
    write_during_a_rebuild(LdSpec::raid5(3, 1, 3, 0), RecoveryPriority::Medium);
}

#[test]
fn writes_during_a_rebuild_raid6() {
    write_during_a_rebuild(LdSpec::raid6(3, 1, 3, 0), RecoveryPriority::Medium);
}

#[test]
fn writes_during_a_rebuild_with_one_worker() {
    write_during_a_rebuild(LdSpec::raid6(3, 1, 3, 0), RecoveryPriority::Low);
}

#[test]
fn writes_during_a_rebuild_with_exact_locks() {
    write_during_a_rebuild_with(LdSpec::raid6(3, 1, 3, 0), RecoveryPriority::Medium, true);
}

/// Add a row to `ld` and write to it, which a commit of the older member list undoes.
fn grow(pool: &Pool, id: LdId) -> (u64, Vec<u8>) {
    let before = pool.open_ld(id).unwrap().capacity_bytes();
    pool.extend_ld(id, 1).unwrap();
    assert!(migrating(pool), "too late");
    let data = pattern(7, 64 * BLOCK, before);
    pool.open_ld(id).unwrap().write_at(before, &data).unwrap();
    (before, data)
}

fn assert_grown(pool: &Arc<Pool>, id: LdId, (at, data): &(u64, Vec<u8>)) {
    let ld = pool.open_ld(id).unwrap();
    assert!(ld.capacity_bytes() > *at, "the new row is gone");
    let mut got = vec![0u8; data.len()];
    ld.read_at(*at, &mut got).unwrap();
    assert!(got == *data);
}

#[test]
fn an_ld_that_grows_during_its_rebuild_stays_grown() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool(&dir, 7);
    let id = pool.create_ld(LdSpec::raid6(3, 1, 2, 0)).unwrap();
    let victim = pool.find_ld(id).unwrap().members[0].pd;
    pool.mark_pd_failed(victim).unwrap();
    pool.set_keep_recovery_room(false);
    let mut grown = None;
    let rebuild = || pool.rebuild_ld(id);
    during(&pool, rebuild, || grown = Some(grow(&pool, id))).unwrap();
    assert!(pool.find_ld(id).unwrap().members.iter().all(|m| m.pd != victim));
    let grown = grown.unwrap();
    assert_grown(&pool, id, &grown);
    drop(pool);
    assert_grown(&open_full(&paths), id, &grown);
}

#[test]
fn an_ld_that_grows_while_a_member_moves_stays_grown() {
    let dir = TempDir::new().unwrap();
    let (pool, mut paths) = make_pool(&dir, 4);
    let id = pool.create_ld(LdSpec::mirror(2, 1, 4, 0)).unwrap();
    let new = dir.path().join("new");
    let config = PoolConfig {
        spare_pct: 0,
        ..Default::default()
    };
    pool.admit(RawDevice::open_or_create(&new, 4 << 30).unwrap(), config).unwrap();
    paths.push(new);
    let opts = RebalanceOptions {
        target_skew_pct: 0.0,
        max_moves: 1,
    };
    let mut grown = None;
    let report = during(&pool, || pool.rebalance(opts), || grown = Some(grow(&pool, id)));
    assert_eq!(report.unwrap().moves_committed, 1);
    let grown = grown.unwrap();
    assert_grown(&pool, id, &grown);
    drop(pool);
    assert_grown(&open_full(&paths), id, &grown);
}

/// A rebuild gives the lock of the LD back all the time, so a change that needs it to
/// itself does not wait for a whole member to be copied.
#[test]
fn a_disk_that_fails_during_a_rebuild_is_marked_at_once() {
    let dir = TempDir::new().unwrap();
    let (pool, _) = make_pool(&dir, 7);
    keep_busy(&pool, RecoveryPriority::Low);
    let id = pool.create_ld(LdSpec::raid6(3, 1, 1, 0)).unwrap();
    let members = pool.find_ld(id).unwrap().members;
    pool.mark_pd_failed(members[0].pd).unwrap();
    let rebuild = || pool.rebuild_ld(id);
    let err = during(&pool, rebuild, || {
        pool.mark_pd_failed(members[1].pd).unwrap();
        assert!(migrating(&pool), "the rebuild was done before the disk was marked");
    });
    assert!(err.unwrap_err().to_string().contains("failed meanwhile"));
    // The next one replaces both.
    assert_eq!(pool.rebuild_ld(id).unwrap().rebuilt_members, 2);
}

/// It is wiped, which the members on it have to be rebuilt for: that rebuild runs already.
#[test]
fn a_disk_that_returns_during_the_rebuild_is_taken_back_after_it() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool(&dir, 7);
    keep_busy(&pool, RecoveryPriority::Medium);
    let id = pool.create_ld(LdSpec::raid6(3, 1, 1, 0)).unwrap();
    let data = pattern(7, USED, 0);
    pool.open_ld(id).unwrap().write_at(0, &data).unwrap();
    let victim = pool.find_ld(id).unwrap().members[0].pd;
    let path = &paths[path_for_member(&pool, &paths, 0)];
    pool.mark_pd_failed(victim).unwrap();
    let rebuilt = during(&pool, || pool.rebuild_ld(id), || {
        let report = pool.reintegrate_wipe(RawDevice::open(path).unwrap()).unwrap();
        assert_eq!(report.replaced_pd_id, victim);
        assert!(!migrating(&pool));
    });
    assert_eq!(rebuilt.unwrap().rebuilt_members, 1);
    assert!(pool.failed_pds().is_empty());
    drop(pool);
    let mut got = vec![0u8; data.len()];
    open_full(&paths).open_ld(id).unwrap().read_at(0, &mut got).unwrap();
    assert!(got == data);
}
