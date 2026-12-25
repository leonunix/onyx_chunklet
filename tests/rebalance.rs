//! Online data-rebalance: converge per-PD used-skew by copying healthy members
//! onto an under-full PD, without data loss and without breaking set-PD
//! uniqueness. Skew is created by admitting a fresh (empty) PD after the LD is
//! laid out — exactly the returned-disk → rebalance scenario.

mod common;

use std::sync::Arc;

use common::fault::FaultInjectingBackend;
use common::{make_pool, open_full, pattern};
use onyx_chunklet::io::{IoBackend, IoBackendKind, RawDevice};
use onyx_chunklet::pool::{LdSpec, RebalanceOptions};
use onyx_chunklet::{LdId, Pool, PoolConfig};

const PD_SIZE: u64 = 4 * 1024 * 1024 * 1024;

fn make_raid6(pool: &Pool, num_rows: u16) -> LdId {
    pool.create_ld(LdSpec::raid6(6, 1, num_rows, 12)).unwrap()
}

/// Admit a fresh blank PD → the existing PDs hold the LD, the new one is empty,
/// so per-PD used-skew jumps. Returns nothing; the pool now has one more PD.
fn admit_blank(pool: &Pool, dir: &tempfile::TempDir, name: &str) {
    let p = dir.path().join(name);
    let raw = RawDevice::open_or_create(&p, PD_SIZE).unwrap();
    pool.admit(
        raw,
        PoolConfig {
            spare_pct: 0,
            io_backend: IoBackendKind::Sync,
        },
    )
    .unwrap();
}

#[test]
fn rebalance_converges_and_preserves_data() {
    let dir = tempfile::tempdir().unwrap();
    let (pool, _paths) = make_pool(&dir, 10);
    let ld = make_raid6(&pool, 2);

    let data = pattern(0x55, 256 * 1024, 0);
    {
        let h = pool.open_ld(ld).unwrap();
        h.write_at(0, &data).unwrap();
        h.flush().unwrap();
    }

    admit_blank(&pool, &dir, "pd10");
    let skew_before = pool.metrics().unwrap().used_skew_chunklets;
    assert!(
        skew_before >= 2,
        "admitting an empty PD should create skew, got {skew_before}"
    );

    let report = pool
        .rebalance(RebalanceOptions {
            target_skew_pct: 15.0,
            max_moves: 100,
        })
        .unwrap();
    assert!(
        report.moves_committed >= 1,
        "rebalance should move at least one member onto the empty PD"
    );
    assert!(
        report.skew_after < skew_before,
        "skew must shrink: before={} after={}",
        skew_before,
        report.skew_after
    );

    // Data survives the move.
    let mut got = vec![0u8; data.len()];
    pool.open_ld(ld).unwrap().read_at(0, &mut got).unwrap();
    assert_eq!(got, data, "data must survive rebalance");
}

/// A failed member of the same set is no reason not to move another one.
#[test]
fn rebalance_works_on_a_degraded_set() {
    let dir = tempfile::tempdir().unwrap();
    let (pool, _paths) = make_pool(&dir, 8);
    let ld = make_raid6(&pool, 2);
    let data = pattern(0x56, 256 * 1024, 0);
    pool.open_ld(ld).unwrap().write_at(0, &data).unwrap();
    let failed = pool.find_ld(ld).unwrap().members[7].pd;
    pool.mark_pd_failed(failed).unwrap();
    admit_blank(&pool, &dir, "pd8");

    let options = RebalanceOptions {
        target_skew_pct: 15.0,
        max_moves: 1,
    };
    assert_eq!(pool.rebalance(options).unwrap().moves_committed, 1);
    let mut got = vec![0u8; data.len()];
    pool.open_ld(ld).unwrap().read_at(0, &mut got).unwrap();
    assert_eq!(got, data);
}

/// Such a chunklet has old data, which must not become good again on another PD.
/// Its replacement is the rebuild's business.
#[test]
fn rebalance_does_not_copy_a_bad_chunklet() {
    let specs = [
        LdSpec::mirror(2, 1, 8, 12),
        LdSpec::raid5(7, 1, 2, 12),
        LdSpec::raid6(6, 1, 2, 12),
    ];
    for spec in specs {
        let dir = tempfile::tempdir().unwrap();
        let (pool, mut paths) = make_pool(&dir, 8);
        let ld = pool.create_ld(spec.clone()).unwrap();
        // The second move takes the first member of the first PD: `other` makes up
        // for the bad chunklet, which does not count as used.
        let other = pool.create_ld(LdSpec::mirror(2, 1, 1, 12)).unwrap();
        let desc = pool.find_ld(ld).unwrap();
        let first = desc.members.iter().map(|m| m.pd).min().unwrap();
        let index = desc.members.iter().position(|m| m.pd == first).unwrap();
        let bad = desc.members[index];
        assert!(pool.find_ld(other).unwrap().members.iter().any(|m| m.pd == first));
        let handle = pool.open_ld(ld).unwrap();
        let row = (index / desc.set_size as usize) as u64;
        let at = handle.capacity_bytes() / desc.num_rows as u64 * row;
        handle.write_at(at, &pattern(1, 256 * 1024, 0)).unwrap();
        pool.mark_chunklet_bad(bad.pd, bad.chunklet_index).unwrap();
        let data = pattern(2, 256 * 1024, 0);
        pool.open_ld(ld).unwrap().write_at(at, &data).unwrap();
        for name in ["pd8", "pd9"] {
            admit_blank(&pool, &dir, name);
            paths.push(dir.path().join(name));
        }
        drop((handle, pool));

        let pool = open_full(&paths);
        let options = RebalanceOptions {
            target_skew_pct: 15.0,
            max_moves: 2,
        };
        assert_eq!(pool.rebalance(options).unwrap().moves_committed, 2);
        assert_eq!(pool.find_ld(ld).unwrap().members[index], bad, "{spec:?}");
        let handle = pool.open_ld(ld).unwrap();
        for _ in 0..4 {
            let mut got = vec![0u8; data.len()];
            handle.read_at(at, &mut got).unwrap();
            assert!(got == data, "{spec:?}");
        }
    }
}

/// Both new PDs are as empty. The one that it tries first fails.
#[test]
fn rebalance_tries_another_pd_after_one_failed() {
    let dir = tempfile::tempdir().unwrap();
    let (pool, _paths) = make_pool(&dir, 8);
    let handle = pool.open_ld(make_raid6(&pool, 2)).unwrap();
    // Zeros would not be written to the new PDs.
    for row in 0..2 {
        let at = handle.capacity_bytes() / 2 * row;
        handle.write_at(at, &pattern(1, 256 * 1024, 0)).unwrap();
    }
    let old: Vec<_> = pool.list_pds().iter().map(|pd| pd.pd_id).collect();
    admit_blank(&pool, &dir, "pd8");
    admit_blank(&pool, &dir, "pd9");
    let now = pool.list_pds();
    let new = now.iter().map(|pd| pd.pd_id).filter(|pd| !old.contains(pd));
    let healthy = pool.pd(old[0]).unwrap().backend();
    let faulty = FaultInjectingBackend::new(healthy, new.min().unwrap(), 0);
    let faulty: Arc<dyn IoBackend> = Arc::new(faulty);
    for pd in &now {
        pool.pd(pd.pd_id).unwrap().set_backend(faulty.clone());
    }
    let options = || RebalanceOptions {
        target_skew_pct: 15.0,
        max_moves: 1,
    };
    pool.rebalance(options()).unwrap_err();
    assert_eq!(pool.rebalance(options()).unwrap().moves_committed, 1);
}

#[test]
fn rebalance_preserves_set_uniqueness() {
    let dir = tempfile::tempdir().unwrap();
    let (pool, _paths) = make_pool(&dir, 10);
    let ld = make_raid6(&pool, 2);
    admit_blank(&pool, &dir, "pd10");

    pool.rebalance(RebalanceOptions {
        target_skew_pct: 5.0,
        max_moves: 100,
    })
    .unwrap();

    let desc = pool.list_lds().into_iter().find(|d| d.id == ld).unwrap();
    let set_size = desc.set_size as usize;
    for (set_idx, set) in desc.members.chunks(set_size).enumerate() {
        let mut pds: Vec<_> = set.iter().map(|m| m.pd).collect();
        pds.sort();
        pds.dedup();
        assert_eq!(
            pds.len(),
            set_size,
            "set {set_idx} has duplicate PDs after rebalance: {:?}",
            set
        );
    }
}

#[test]
fn rebalance_respects_move_budget() {
    let dir = tempfile::tempdir().unwrap();
    let (pool, _paths) = make_pool(&dir, 10);
    let _ld = make_raid6(&pool, 2);
    admit_blank(&pool, &dir, "pd10");

    // Tight target so it wants to move; budget of 1 caps this invocation.
    let r1 = pool
        .rebalance(RebalanceOptions {
            target_skew_pct: 1.0,
            max_moves: 1,
        })
        .unwrap();
    assert!(r1.moves_committed <= 1, "budget must cap committed moves");

    // A follow-up invocation continues toward balance.
    let r2 = pool
        .rebalance(RebalanceOptions {
            target_skew_pct: 1.0,
            max_moves: 100,
        })
        .unwrap();
    assert!(
        r1.moves_committed + r2.moves_committed >= 1,
        "rebalance should make progress across invocations"
    );
}
