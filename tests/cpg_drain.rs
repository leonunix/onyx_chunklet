//! P7 tests: CPG creation + LD-in-CPG, plus PD drain.

mod common;

use std::path::PathBuf;
use std::sync::{mpsc, Arc, Once};
use std::time::Duration;

use onyx_chunklet::io::{IoBackend, RawDevice, StripWrite};
use onyx_chunklet::metrics::PdOperationalState;
use onyx_chunklet::pool::{CpgSpec, LdSpec};
use onyx_chunklet::types::{ChunkletState, HaDomain, RaidLevel};
use onyx_chunklet::{Pool, PoolConfig};
use tempfile::TempDir;

use common::fault::FaultInjectingBackend;
use common::pattern;

const PD_SIZE: u64 = 4 * 1024 * 1024 * 1024;

fn make_pool(dir: &TempDir, n: usize) -> (Arc<Pool>, Vec<PathBuf>) {
    let mut raws = Vec::new();
    let mut paths = Vec::new();
    for i in 0..n {
        let p = dir.path().join(format!("pd{}", i));
        raws.push(RawDevice::open_or_create(&p, PD_SIZE).unwrap());
        paths.push(p);
    }
    let pool = Pool::create(
        raws,
        PoolConfig {
            spare_pct: 0,
            ..Default::default()
        },
    )
    .unwrap();
    (pool, paths)
}

fn open_full(paths: &[PathBuf]) -> Arc<Pool> {
    let raws: Vec<_> = paths.iter().map(|p| RawDevice::open(p).unwrap()).collect();
    Pool::open(raws).unwrap()
}

// ---- CPG ------------------------------------------------------------------

#[test]
fn cpg_create_list_persist_drop() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool(&dir, 5);
    let cpg_id = pool
        .create_cpg(CpgSpec {
            name: "lv3-r6".into(),
            raid_level: RaidLevel::Raid6,
            set_size: 5,
            row_size: 1,
            strip_size_log2: 0,
            ha_domain: HaDomain::Pd,
        })
        .unwrap();
    assert_eq!(pool.list_cpgs().len(), 1);
    assert_eq!(pool.find_cpg(cpg_id).unwrap().name, "lv3-r6");
    assert_eq!(pool.find_cpg_by_name("lv3-r6").unwrap().id, cpg_id);
    drop(pool);

    let pool2 = open_full(&paths);
    let cpgs = pool2.list_cpgs();
    assert_eq!(cpgs.len(), 1);
    assert_eq!(cpgs[0].id, cpg_id);
    assert_eq!(cpgs[0].name, "lv3-r6");
    assert_eq!(cpgs[0].raid_level, RaidLevel::Raid6);

    pool2.drop_cpg(cpg_id).unwrap();
    assert!(pool2.list_cpgs().is_empty());
    drop(pool2);

    let pool3 = open_full(&paths);
    assert!(pool3.list_cpgs().is_empty());
}

#[test]
fn cpg_rejects_duplicate_names() {
    let dir = TempDir::new().unwrap();
    let (pool, _) = make_pool(&dir, 3);
    pool.create_cpg(CpgSpec {
        name: "dup".into(),
        raid_level: RaidLevel::Mirror,
        set_size: 2,
        row_size: 1,
        strip_size_log2: 0,
        ha_domain: HaDomain::Pd,
    })
    .unwrap();
    let err = pool
        .create_cpg(CpgSpec {
            name: "dup".into(),
            raid_level: RaidLevel::Raid5,
            set_size: 4,
            row_size: 1,
            strip_size_log2: 0,
            ha_domain: HaDomain::Pd,
        })
        .err()
        .unwrap();
    assert!(format!("{}", err).contains("already in use"));
}

#[test]
fn create_ld_in_cpg_uses_cpg_policy() {
    let dir = TempDir::new().unwrap();
    let (pool, _) = make_pool(&dir, 5);
    let cpg_id = pool
        .create_cpg(CpgSpec {
            name: "raid5-3p1".into(),
            raid_level: RaidLevel::Raid5,
            set_size: 4,
            row_size: 1,
            strip_size_log2: 0,
            ha_domain: HaDomain::Pd,
        })
        .unwrap();
    let ld_id = pool.create_ld_in_cpg(cpg_id, 1).unwrap();
    let desc = pool.find_ld(ld_id).unwrap();
    assert_eq!(desc.raid_level, RaidLevel::Raid5);
    assert_eq!(desc.set_size, 4);
    assert_eq!(desc.members.len(), 4);
}

#[test]
fn pool_metrics_report_capacity_and_ld_health() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool(&dir, 4);
    let id = pool.create_ld(LdSpec::raid5(3, 1, 1, 0)).unwrap();
    let metrics = pool.metrics().unwrap();

    assert_eq!(metrics.pd_count, 4);
    assert_eq!(metrics.healthy_pds, 4);
    assert_eq!(metrics.failed_pds, 0);
    assert_eq!(metrics.ld_count, 1);
    assert_eq!(metrics.total_chunklets, 12);
    assert_eq!(metrics.used_chunklets, 4);
    assert_eq!(metrics.free_chunklets, 8);
    assert_eq!(
        metrics.used_bytes,
        4 * (onyx_chunklet::types::CHUNKLET_SIZE - onyx_chunklet::types::CHUNKLET_HEADER_BYTES)
    );

    let ld = metrics.lds.iter().find(|ld| ld.ld_id == id).unwrap();
    assert_eq!(ld.raid_level, RaidLevel::Raid5);
    assert_eq!(
        ld.capacity_bytes,
        3 * onyx_chunklet::types::CHUNKLET_SIZE - 3 * 4096
    );
    assert_eq!(ld.member_count, 4);
    assert_eq!(ld.unavailable_members, 0);

    drop(pool);

    let degraded_raws = paths
        .iter()
        .take(3)
        .map(|path| RawDevice::open(path).unwrap())
        .collect();
    let degraded = Pool::open_with_missing(degraded_raws).unwrap();
    let degraded_metrics = degraded.metrics().unwrap();
    assert_eq!(degraded_metrics.pd_count, 4);
    assert_eq!(degraded_metrics.healthy_pds, 3);
    assert_eq!(degraded_metrics.failed_pds, 1);

    let degraded_ld = degraded_metrics
        .lds
        .iter()
        .find(|ld| ld.ld_id == id)
        .unwrap();
    assert_eq!(degraded_ld.failed_members, 1);
    assert_eq!(degraded_ld.unavailable_members, 1);
}

// ---- Drain ----------------------------------------------------------------

#[test]
fn drain_pd_migrates_mirror_lds() {
    let dir = TempDir::new().unwrap();
    let (pool, _) = make_pool(&dir, 4); // 2-way mirror + 2 spare PDs
    let id = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
    let ld = pool.open_ld(id).unwrap();
    let payload: Vec<u8> = (0..(8 << 10)).map(|i| (i % 251) as u8).collect();
    ld.write_at(0, &payload).unwrap();
    drop(ld);

    let desc = pool.find_ld(id).unwrap();
    let drain_target = desc.members[0].pd;
    let report = pool.drain_pd(drain_target).unwrap();
    assert_eq!(report.lds_affected, vec![id]);
    assert_eq!(report.members_migrated, 1);

    let new_desc = pool.find_ld(id).unwrap();
    for m in &new_desc.members {
        assert_ne!(m.pd, drain_target, "member still on drained PD");
    }
    // Read back via remaining live copy.
    let ld_post = pool.open_ld(id).unwrap();
    let mut readback = vec![0u8; payload.len()];
    ld_post.read_at(0, &mut readback).unwrap();
    assert_eq!(readback, payload);
}

/// The drained PD can hold data or parity, and another one of the set can be gone.
#[test]
fn drain_pd_migrates_parity_lds() {
    let raid5 = (0..4).map(|i| (LdSpec::raid5(3, 1, 1, 0), i, None));
    let raid6 = (0..5).flat_map(|i| {
        let failed = [None, Some((i + 1) % 5), Some((i + 3) % 5)];
        failed.map(|failed| (LdSpec::raid6(3, 1, 1, 0), i, failed))
    });
    std::thread::scope(|s| {
        for (spec, drained, failed) in raid5.chain(raid6) {
            s.spawn(move || {
                let what = format!("{:?}: {drained} {failed:?}", spec.raid_level);
                let dir = TempDir::new().unwrap();
                let (pool, _) = make_pool(&dir, 9);
                let id = pool.create_ld(spec).unwrap();
                let payload = pattern(1, 36 << 10, 0);
                pool.open_ld(id).unwrap().write_at(0, &payload).unwrap();
                let members = pool.find_ld(id).unwrap().members;
                if let Some(failed) = failed {
                    pool.mark_pd_failed(members[failed].pd).unwrap();
                }
                let from = members[drained].pd;
                pool.drain_pd(from).unwrap_or_else(|e| panic!("{what}: {e}"));
                let now = pool.find_ld(id).unwrap().members;
                assert!(now.iter().all(|m| m.pd != from), "{what}");
                // The read has to use what was migrated.
                let other = (0..members.len()).find(|i| *i != drained && Some(*i) != failed);
                pool.mark_pd_failed(members[other.unwrap()].pd).unwrap();
                let mut got = vec![0u8; payload.len()];
                pool.open_ld(id).unwrap().read_at(0, &mut got).unwrap();
                assert!(got == payload, "{what}");
            });
        }
    });
}

/// A disk is often drained because it is going bad.
#[test]
fn drain_pd_works_when_the_disk_cannot_be_read() {
    for spec in [
        LdSpec::mirror(2, 1, 1, 0),
        LdSpec::raid5(3, 1, 1, 0),
        LdSpec::raid6(3, 1, 1, 0),
    ] {
        let dir = TempDir::new().unwrap();
        let (pool, _) = make_pool(&dir, 6);
        let id = pool.create_ld(spec.clone()).unwrap();
        let payload = pattern(1, 36 << 10, 0);
        pool.open_ld(id).unwrap().write_at(0, &payload).unwrap();
        let from = pool.find_ld(id).unwrap().members[0].pd;
        pool.pd(from).unwrap().set_read_faulting(true);
        pool.drain_pd(from).unwrap();
        let mut got = vec![0u8; payload.len()];
        pool.open_ld(id).unwrap().read_at(0, &mut got).unwrap();
        assert!(got == payload, "{spec:?}");
    }
}

/// Somebody finds the drained chunklet bad while it is copied. What was copied then is
/// not good either.
#[test]
fn drain_pd_does_not_make_a_bad_chunklet_a_good_one() {
    let dir = TempDir::new().unwrap();
    let (pool, _) = make_pool(&dir, 6);
    let id = pool.create_ld(LdSpec::raid5(3, 1, 1, 0)).unwrap();
    let payload = pattern(1, 36 << 10, 0);
    pool.open_ld(id).unwrap().write_at(0, &payload).unwrap();
    // Zeros would not be copied, and the copy is stopped at 5 MiB.
    let more = pattern(2, 8 << 20, 0);
    pool.open_ld(id).unwrap().write_at(12 << 20, &more).unwrap();
    let bad = pool.find_ld(id).unwrap().members[0];
    let pd = pool.pd(bad.pd).unwrap();
    pd.write_chunklet_user(bad.chunklet_index, 0, &[7; 4096]).unwrap();

    let (reached, copying) = mpsc::channel();
    let once = Once::new();
    let never = move |op: &StripWrite<'_>| {
        if op.in_chunklet_off >= 5 << 20 {
            once.call_once(|| {
                reached.send(()).unwrap();
                // Until the mark waits for the end of the copy.
                std::thread::sleep(Duration::from_millis(300));
            });
        }
        false
    };
    let watched = FaultInjectingBackend::new_where(pd.backend(), Box::new(never), 0);
    let watched: Arc<dyn IoBackend> = Arc::new(watched);
    for info in pool.list_pds() {
        pool.pd(info.pd_id).unwrap().set_backend(watched.clone());
    }
    std::thread::scope(|s| {
        let drain = s.spawn(|| pool.drain_pd(bad.pd));
        copying.recv().unwrap();
        pool.mark_chunklet_bad(bad.pd, bad.chunklet_index).unwrap();
        drain.join().unwrap().unwrap_err();
    });
    pool.drain_pd(bad.pd).unwrap();
    let mut got = vec![0u8; payload.len()];
    pool.open_ld(id).unwrap().read_at(0, &mut got).unwrap();
    assert!(got == payload);
}

#[test]
fn drain_pd_refuses_when_plain_ld_uses_it() {
    let dir = TempDir::new().unwrap();
    let (pool, _) = make_pool(&dir, 3);
    let plain_id = pool.create_ld(LdSpec::plain(2)).unwrap();
    let plain_desc = pool.find_ld(plain_id).unwrap();
    let drain_target = plain_desc.members[0].pd;
    let err = pool.drain_pd(drain_target).err().unwrap();
    assert!(format!("{}", err).contains("no redundancy"));
    // After failure, drain flag is cleared.
    assert!(!pool.is_pd_draining(drain_target));
}

#[test]
fn drained_flag_persists_across_reopen() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool(&dir, 4);
    let id = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
    let drain_target = pool.find_ld(id).unwrap().members[0].pd;
    pool.drain_pd(drain_target).unwrap();
    drop(pool);

    let pool2 = open_full(&paths);
    // Drained PD should still appear in pd_list with DRAINED flag set.
    // (We don't have a public flag accessor yet; check via PD's body.)
    let pd = pool2.pd(drain_target).unwrap();
    let (body, _, _) = pd.snapshot();
    let entry = body
        .pd_list
        .iter()
        .find(|e| e.pd_id == drain_target)
        .unwrap();
    assert!(entry.flags & onyx_chunklet::superblock::pool_pd_flags::DRAINED != 0);

    let metrics = pool2.metrics().unwrap();
    let drained = metrics
        .pds
        .iter()
        .find(|pd| pd.pd_id == drain_target)
        .unwrap();
    assert_eq!(drained.state, PdOperationalState::Drained);
    assert_eq!(metrics.drained_pds, 1);
}

#[test]
fn a_drained_pd_is_filled_again_after_it_was_taken_back() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool(&dir, 4);
    let id = pool.create_ld(LdSpec::mirror(2, 2, 1, 0)).unwrap();
    let payload = pattern(3, 64 << 10, 0);
    pool.open_ld(id).unwrap().write_at(0, &payload).unwrap();
    let pd_id = pool.find_ld(id).unwrap().members[0].pd;
    let on_it = |pool: &Pool| {
        let members = pool.find_ld(id).unwrap().members;
        members.iter().filter(|m| m.pd == pd_id).count()
    };
    let refused = |pool: &Pool| pool.undrain_pd(pd_id).unwrap_err().to_string();
    assert!(refused(&pool).contains("is not a drained one"));

    pool.drain_pd(pd_id).unwrap();
    pool.rebalance(Default::default()).unwrap();
    assert_eq!(on_it(&pool), 0);
    pool.undrain_pd(pd_id).unwrap();
    assert!(refused(&pool).contains("is not a drained one"));
    drop(pool);

    let pool = open_full(&paths);
    let metrics = pool.metrics().unwrap();
    assert_eq!((metrics.drained_pds, metrics.healthy_pds), (0, 4));
    assert!(pool.needs_rebalance(5.0).unwrap());
    pool.rebalance(Default::default()).unwrap();
    assert_eq!(on_it(&pool), 1);
    let mut got = vec![0u8; payload.len()];
    pool.open_ld(id).unwrap().read_at(0, &mut got).unwrap();
    assert!(got == payload);
}

#[test]
fn drain_pd_rejects_failed_or_unknown_pd() {
    let dir = TempDir::new().unwrap();
    let (pool, _) = make_pool(&dir, 3);
    let bogus = onyx_chunklet::PdId::new_v4();
    assert!(pool.drain_pd(bogus).is_err());
}

#[test]
fn drain_marks_target_chunklets_used_on_replacement() {
    let dir = TempDir::new().unwrap();
    let (pool, _) = make_pool(&dir, 4);
    let id = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
    let drain_target = pool.find_ld(id).unwrap().members[0].pd;
    pool.drain_pd(drain_target).unwrap();
    // The replacement member's chunklet must be Used in the new PD's bitmap.
    let new_desc = pool.find_ld(id).unwrap();
    let new_member = new_desc.members[0];
    let pd = pool.pd(new_member.pd).unwrap();
    let (_, bitmap, _) = pd.snapshot();
    assert_eq!(
        bitmap.get(new_member.chunklet_index).unwrap(),
        ChunkletState::Used
    );
}

/// Regression: create_cpg must reject placement domains the allocator cannot
/// honor. Numa is wired now; PcieSwitch remains a future topology domain.
#[test]
fn create_cpg_rejects_unsupported_ha_domain() {
    let dir = TempDir::new().unwrap();
    let (pool, _) = make_pool(&dir, 4);
    let spec = onyx_chunklet::pool::CpgSpec {
        name: "bad".into(),
        raid_level: onyx_chunklet::types::RaidLevel::Mirror,
        set_size: 2,
        row_size: 1,
        strip_size_log2: 0,
        ha_domain: onyx_chunklet::types::HaDomain::PcieSwitch,
    };
    let err = pool.create_cpg(spec).err().unwrap();
    assert!(format!("{}", err).contains("HaDomain") || format!("{}", err).contains("PcieSwitch"));
    assert!(
        pool.list_cpgs().is_empty(),
        "CPG must not persist on rejection"
    );
}

#[test]
fn create_cpg_accepts_numa_domain() {
    let dir = TempDir::new().unwrap();
    let (pool, _) = make_pool(&dir, 4);
    let spec = onyx_chunklet::pool::CpgSpec {
        name: "numa-local".into(),
        raid_level: onyx_chunklet::types::RaidLevel::Mirror,
        set_size: 2,
        row_size: 1,
        strip_size_log2: 0,
        ha_domain: onyx_chunklet::types::HaDomain::Numa,
    };
    let id = pool.create_cpg(spec).unwrap();
    assert_eq!(
        pool.find_cpg(id).unwrap().ha_domain,
        onyx_chunklet::types::HaDomain::Numa
    );
}

/// Regression: rebuild used to leave the OLD chunklet on a drained
/// (alive but evicted) PD marked Used, even though the descriptor no
/// longer referenced it. After many drains a "drained" PD's bitmap
/// would accumulate orphan-Used entries that nothing actually owned.
/// The rebuild now frees those entries right after the commit that marks
/// the new chunklet Used.
#[test]
fn drain_frees_old_chunklets_on_drained_pd() {
    let dir = TempDir::new().unwrap();
    let (pool, _) = make_pool(&dir, 4);
    let id = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();

    // Snapshot pre-drain state.
    let pre_desc = pool.find_ld(id).unwrap();
    let drain_pd_id = pre_desc.members[0].pd;
    let drain_chunklet_idx = pre_desc.members[0].chunklet_index;

    // Sanity: pre-drain the chunklet on drain_pd_id is Used.
    {
        let pd = pool.pd(drain_pd_id).unwrap();
        let (_, bm, _) = pd.snapshot();
        assert_eq!(bm.get(drain_chunklet_idx).unwrap(), ChunkletState::Used);
    }

    pool.drain_pd(drain_pd_id).unwrap();

    // Post-drain: descriptor must point to a different PD AND the old
    // chunklet's bitmap entry on the drained PD must be Free, not
    // orphan-Used.
    let post_desc = pool.find_ld(id).unwrap();
    assert_ne!(post_desc.members[0].pd, drain_pd_id);
    let pd = pool.pd(drain_pd_id).unwrap();
    let (_, bm, _) = pd.snapshot();
    assert_eq!(
        bm.get(drain_chunklet_idx).unwrap(),
        ChunkletState::Free,
        "old chunklet on drained PD must be reclaimed (not orphan-Used)"
    );
}
