//! Integration tests for `Pool::admit`: extending an existing pool with a
//! new blank PD and verifying that pre-existing LDs continue to serve IO
//! correctly afterward.

mod common;

use onyx_chunklet::io::RawDevice;
use onyx_chunklet::pool::{LdSpec, PdHealth};
use onyx_chunklet::superblock::{pool_pd_flags, PoolPdEntry};
use onyx_chunklet::types::ChunkletState;
use onyx_chunklet::{PdId, Pool, PoolConfig};
use tempfile::TempDir;

use common::{make_pool, open_full, open_subset, pattern};

const PD_SIZE: u64 = 4 * 1024 * 1024 * 1024;

/// Regression: after admit-extending a pool, every existing LD's IO path
/// must still route through the original PDs (whose chunklets host the
/// data) and the new PD must end up with all-Free chunklets — admitted
/// PDs don't inherit any membership of pre-existing LDs.
#[test]
fn admit_then_existing_ld_io_round_trips() {
    let dir = TempDir::new().unwrap();
    let (pool, _paths) = make_pool(&dir, 4);
    let id = pool.create_ld(LdSpec::raid5(3, 1, 1, 0)).unwrap();
    let ld = pool.open_ld(id).unwrap();
    let payload: Vec<u8> = (0..(36 << 10))
        .map(|i| ((i * 31 + 5) % 251) as u8)
        .collect();
    ld.write_at(0, &payload).unwrap();

    // Admit a 5th PD into the running pool.
    let new_path = dir.path().join("pd_admit");
    let new_raw = RawDevice::open_or_create(&new_path, PD_SIZE).unwrap();
    let new_pd_id = pool
        .admit(
            new_raw,
            PoolConfig {
                spare_pct: 0,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(pool.pd_count(), 5);

    // The new PD has no chunklets allocated to the existing LD.
    let new_pd = pool.pd(new_pd_id).unwrap();
    let (_, bm, _) = new_pd.snapshot();
    assert_eq!(bm.count(ChunkletState::Used), 0);

    // The pre-existing LD reads back the original payload.
    let ld_post = pool.open_ld(id).unwrap();
    let mut readback = vec![0u8; payload.len()];
    ld_post.read_at(0, &mut readback).unwrap();
    assert_eq!(readback, payload, "IO after admit returned wrong data");

    // Writes still hit the same set of PDs (no descriptor migration).
    let new_payload = vec![0xc7u8; payload.len()];
    ld_post.write_at(0, &new_payload).unwrap();
    let mut readback2 = vec![0u8; payload.len()];
    ld_post.read_at(0, &mut readback2).unwrap();
    assert_eq!(readback2, new_payload);

    // Every member's PD is one of the original 4 (not the admitted 5th).
    let desc = pool.find_ld(id).unwrap();
    for m in &desc.members {
        assert_ne!(m.pd, new_pd_id, "post-admit member shouldn't be on new PD");
    }
}

/// After admit + reopen (full pool), the LD list is intact and IO still
/// works. Catches a regression where admit could leave a partially-updated
/// manifest such that reopen sees an inconsistent pool_pd_count.
#[test]
fn admit_persists_then_full_reopen_serves_io() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool(&dir, 3);
    let id = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
    let ld = pool.open_ld(id).unwrap();
    let payload: Vec<u8> = (0..(8 << 10)).map(|i| (i % 199) as u8).collect();
    ld.write_at(0, &payload).unwrap();
    drop(ld);

    let new_path = dir.path().join("pd_admit");
    let new_raw = RawDevice::open_or_create(&new_path, PD_SIZE).unwrap();
    pool.admit(
        new_raw,
        PoolConfig {
            spare_pct: 0,
            ..Default::default()
        },
    )
    .unwrap();
    drop(pool);

    let mut all_paths = paths;
    all_paths.push(new_path);
    let pool2 = open_full(&all_paths);
    assert_eq!(pool2.pd_count(), 4);
    let ld2 = pool2.open_ld(id).unwrap();
    let mut readback = vec![0u8; payload.len()];
    ld2.read_at(0, &mut readback).unwrap();
    assert_eq!(readback, payload);
}

fn admit(pool: &Pool, path: &std::path::Path) -> PdId {
    let cfg = PoolConfig {
        spare_pct: 0,
        ..Default::default()
    };
    pool.admit(RawDevice::open_or_create(path, PD_SIZE).unwrap(), cfg)
        .unwrap()
}

/// The PD list every attached PD holds, after checking that they all agree.
fn pd_list(pool: &Pool) -> Vec<PoolPdEntry> {
    let mut lists = pool.list_pds().into_iter().map(|info| {
        let (body, _, _) = pool.pd(info.pd_id).unwrap().snapshot();
        assert_eq!(body.pool_pd_count as usize, body.pd_list.len());
        body.pd_list
    });
    let first = lists.next().unwrap();
    assert!(lists.all(|l| l == first), "PDs disagree on the pd_list");
    first
}

/// Regression: admit numbered the new PD by the count of ATTACHED PDs. With PD 1
/// of 4 missing it took seq 3, dropping the healthy PD 3 from the pool.
#[test]
fn admit_on_a_pool_with_a_missing_pd_keeps_every_pd_and_takes_the_rebuild() {
    let dir = TempDir::new().unwrap();
    let (pool, mut paths) = make_pool(&dir, 4);
    let id = pool.create_ld(LdSpec::raid5(3, 1, 1, 0)).unwrap();
    let payload = pattern(11, 768 << 10, 0);
    pool.open_ld(id).unwrap().write_at(0, &payload).unwrap();
    let before = pd_list(&pool);
    drop(pool);
    let check = |pool: &Pool, what: &str| {
        let mut got = vec![0u8; payload.len()];
        pool.open_ld(id).unwrap().read_at(0, &mut got).unwrap();
        assert!(got == payload, "{what}: data differs");
    };

    let pool = open_subset(&paths, &[1]);
    let missing = pool.failed_pds()[0];
    paths.push(dir.path().join("new"));
    let new = admit(&pool, &paths[4]);
    let after = pd_list(&pool);
    assert_eq!(after[..4], before[..]);
    assert_eq!((after[4].pd_id, after[4].pd_seq), (new, 4));
    assert_eq!(after.len(), 5);
    drop(pool);

    let pool = open_subset(&paths, &[1]);
    assert_eq!(pd_list(&pool), after);
    assert_eq!(pool.failed_pds(), vec![missing]);
    assert_eq!(pool.pd_count(), 4);
    check(&pool, "degraded, after admit");

    // Every other PD already holds a member, so the rebuild must use the new one.
    assert_eq!(pool.rebuild_ld(id).unwrap().rebuilt_members, 1);
    let desc = pool.find_ld(id).unwrap();
    assert!(desc.members.iter().any(|m| m.pd == new));
    assert!(desc.members.iter().all(|m| m.pd != missing));
    check(&pool, "rebuilt");

    // With the dead PD retired the pool is whole again under a strict open.
    pool.retire_failed_pd(missing).unwrap();
    drop(pool);
    paths.remove(1);
    drop(open_full(&paths));
    // Losing another PD makes reads depend on what the rebuild wrote.
    check(&open_subset(&paths, &[0]), "degraded, relying on the new PD");
}

/// Regression: admit rewrote every entry with `flags: 0`, so a failed PD came
/// back as healthy, with stale data, at the next open.
#[test]
fn failed_but_attached_pd_stays_failed_across_admit_and_reopen() {
    let dir = TempDir::new().unwrap();
    let (pool, mut paths) = make_pool(&dir, 5);
    let ids: Vec<PdId> = pool.list_pds().iter().map(|i| i.pd_id).collect();
    pool.drain_pd(ids[0]).unwrap();
    drop(pool);
    // PD 4 is away while PD 2 is failed, so it comes back with an older list. The
    // open gives it the current one, before it collects more commits of its own
    // than any other PD.
    let pool = open_subset(&paths, &[4]);
    pool.mark_pd_failed(ids[2]).unwrap();
    let before = pd_list(&pool);
    assert_eq!(before[0].flags, pool_pd_flags::DRAINED);
    assert_eq!(before[2].flags, pool_pd_flags::FAILED);
    drop(pool);
    let pool = open_full(&paths);
    let returned = pool.pd(ids[4]).unwrap();
    for _ in 0..10 {
        returned.commit_manifest(|_, _| Ok(())).unwrap();
    }
    assert_eq!(returned.snapshot().0.pd_list, before);
    drop(returned);

    paths.push(dir.path().join("new"));
    let new = admit(&pool, &paths[5]);
    assert_eq!(pd_list(&pool)[..5], before[..]);
    drop(pool);

    let pool = open_full(&paths);
    assert_eq!(pd_list(&pool)[..5], before[..]);
    assert_eq!(pool.failed_pds(), vec![ids[2]]);
    assert_eq!(pool.pd_health(new), Some(PdHealth::Healthy));
}
