//! A disk that was away comes back at the next start of the pool.
//!
//! While it was away the pool moved on without it: logical disks were created or
//! rebuilt, and writes rode on redundancy. Nothing the disk brings back, neither
//! its copy of the pool's lists nor its strips, may be taken for current.

mod common;

use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use common::fault::FaultInjectingBackend;
use common::{make_pool, make_read_only, make_writable, open_full, open_subset, path_for_member, pattern};
use onyx_chunklet::error::ChunkletResult;
use onyx_chunklet::io::{IoBackend, RawDevice, StripWrite};
use onyx_chunklet::pool::{LdSpec, PdHealth};
use onyx_chunklet::types::{
    ChunkletState, BITMAP_SLOT_A_OFFSET, BITMAP_SLOT_B_OFFSET, PD_RESERVED_BYTES,
    SUPERBLOCK_SLOT_A_OFFSET, SUPERBLOCK_SLOT_B_OFFSET,
};
use onyx_chunklet::{LdId, PdId, Pool, PoolConfig};
use tempfile::TempDir;

const LEN: usize = 96 * 1024;
const TAIL: u64 = (4 << 30) - PD_RESERVED_BYTES;
/// The superblocks and bitmaps of a PD.
const SLOTS: [u64; 8] = [
    SUPERBLOCK_SLOT_A_OFFSET,
    SUPERBLOCK_SLOT_B_OFFSET,
    BITMAP_SLOT_A_OFFSET,
    BITMAP_SLOT_B_OFFSET,
    TAIL + SUPERBLOCK_SLOT_A_OFFSET,
    TAIL + SUPERBLOCK_SLOT_B_OFFSET,
    TAIL + BITMAP_SLOT_A_OFFSET,
    TAIL + BITMAP_SLOT_B_OFFSET,
];

fn write(pool: &Pool, ld: LdId, tag: u64) -> Vec<u8> {
    let data = pattern(tag, LEN, 0);
    let ld = pool.open_ld(ld).unwrap();
    ld.write_at(0, &data).unwrap();
    ld.flush().unwrap();
    data
}

/// Reads several times: a mirror takes turns between its copies.
fn assert_reads(pool: &Pool, ld: LdId, want: &[u8], what: &str) {
    let ld = pool.open_ld(ld).unwrap();
    for turn in 0..4 {
        let mut got = vec![0u8; want.len()];
        ld.read_at(0, &mut got).unwrap();
        assert!(got == want, "{what}: read {turn} returned other data");
    }
}

/// Manifest commits that touch one PD only (scrub marks, rebuild targets, spare
/// changes) are normal, and leave its generation ahead of the others'.
fn commit_on_one_pd(pool: &Pool, id: PdId, times: usize) {
    let pd = pool.pd(id).unwrap();
    for _ in 0..times {
        pd.commit_manifest(|_, _| Ok(())).unwrap();
    }
}

fn index_of(pool: &Pool, paths: &[PathBuf], id: PdId) -> usize {
    let path = pool.pd(id).unwrap().path().to_path_buf();
    paths.iter().position(|p| *p == path).unwrap()
}

#[test]
fn a_returning_disk_does_not_roll_the_pool_back() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool(&dir, 5);
    let old = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
    let old_data = write(&pool, old, 1);
    let away = pool
        .list_pds()
        .iter()
        .map(|i| i.pd_id)
        .find(|id| pool.find_ld(old).unwrap().members.iter().all(|m| m.pd != *id))
        .unwrap();
    commit_on_one_pd(&pool, away, 20);
    let away_idx = index_of(&pool, &paths, away);
    drop(pool);

    let pool = open_subset(&paths, &[away_idx]);
    let new = pool.create_ld(LdSpec::raid5(3, 1, 1, 0)).unwrap();
    let new_data = write(&pool, new, 2);
    let members = pool.find_ld(new).unwrap().members;
    drop(pool);

    let pool = open_full(&paths);
    assert!(
        pool.find_ld(new).is_some(),
        "the LD created while the disk was away is gone"
    );
    for m in &members {
        assert_eq!(
            pool.pd(m.pd).unwrap().chunklet_state(m.chunklet_index).unwrap(),
            ChunkletState::Used,
            "a chunklet of the new LD was freed"
        );
    }
    assert_reads(&pool, old, &old_data, "old LD");
    assert_reads(&pool, new, &new_data, "new LD");
}

fn missed_writes_are_not_read_back(spec: LdSpec, pds: usize) {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool(&dir, pds);
    let ld = pool.create_ld(spec).unwrap();
    write(&pool, ld, 1);
    let away = pool.find_ld(ld).unwrap().members[0].pd;
    let away_idx = path_for_member(&pool, &paths, 0);
    drop(pool);

    let pool = open_subset(&paths, &[away_idx]);
    let data = write(&pool, ld, 2);
    drop(pool);

    let pool = open_full(&paths);
    assert_reads(&pool, ld, &data, "after the disk came back");
    assert_eq!(pool.pd_health(away), Some(PdHealth::Failed));
}

#[test]
fn a_disk_missing_at_start_is_not_trusted_after_its_return_mirror() {
    missed_writes_are_not_read_back(LdSpec::mirror(2, 1, 1, 0), 4);
}

#[test]
fn a_disk_missing_at_start_is_not_trusted_after_its_return_raid6() {
    missed_writes_are_not_read_back(LdSpec::raid6(3, 1, 1, 0), 6);
}

/// [`write`] while `pd` takes no data, as a disk that just dropped.
fn write_that_fails_on(pool: &Pool, pd: PdId, ld: LdId, tag: u64) -> Vec<u8> {
    let healthy = pool.pd(pd).unwrap().backend();
    let faulty = Arc::new(FaultInjectingBackend::new(healthy.clone(), pd, 0));
    let install = |backend: Arc<dyn IoBackend>| {
        for info in pool.list_pds() {
            pool.pd(info.pd_id).unwrap().set_backend(backend.clone());
        }
    };
    install(faulty.clone());
    let data = write(pool, ld, tag);
    assert!(faulty.failed_count() > 0);
    install(healthy);
    data
}

/// The disk drops while the pool runs, a write rides through on redundancy and is
/// acknowledged, and the process dies before anybody marked the disk failed.
#[test]
fn a_disk_dropped_just_before_a_crash_is_not_trusted_after_the_restart() {
    for spec in [LdSpec::mirror(2, 1, 1, 0), LdSpec::raid6(3, 1, 1, 0)] {
        let dir = TempDir::new().unwrap();
        let (pool, paths) = make_pool(&dir, 6);
        let ld = pool.create_ld(spec).unwrap();
        write(&pool, ld, 1);
        let dropped = pool.find_ld(ld).unwrap().members[0].pd;
        let data = write_that_fails_on(&pool, dropped, ld, 2);
        drop(pool);

        let pool = open_full(&paths);
        assert_reads(&pool, ld, &data, "after the crash");
        assert_eq!(pool.pd_health(dropped), Some(PdHealth::Failed));
    }
}

/// Nothing was written without the disk, so it has nothing to make up for.
#[test]
fn a_disk_missing_from_a_read_only_start_stays_healthy() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool(&dir, 4);
    let ld = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
    let data = write(&pool, ld, 1);
    let away_idx = path_for_member(&pool, &paths, 0);
    drop(pool);

    let pool = open_subset(&paths, &[away_idx]);
    assert_eq!(pool.failed_pds().len(), 1);
    assert_reads(&pool, ld, &data, "without the disk");
    drop(pool);

    let pool = open_full(&paths);
    assert_eq!(pool.failed_pds(), vec![]);
    assert_reads(&pool, ld, &data, "with the disk");
}

#[test]
fn a_retired_disk_that_returns_is_left_out() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool(&dir, 5);
    let ids: Vec<PdId> = pool.list_pds().iter().map(|i| i.pd_id).collect();
    commit_on_one_pd(&pool, ids[1], 20);
    drop(pool);
    let pool = open_subset(&paths, &[1]);
    pool.retire_failed_pd(ids[1]).unwrap();
    let ld = pool.create_ld(LdSpec::raid6(2, 1, 1, 0)).unwrap();
    let data = write(&pool, ld, 1);
    drop(pool);

    let pool = open_full(&paths);
    let left: Vec<PdId> = pool.list_pds().iter().map(|i| i.pd_id).collect();
    assert_eq!(left, [ids[0], ids[2], ids[3], ids[4]]);
    assert_reads(&pool, ld, &data, "beside the retired disk");
    // It is free for a new life in the pool.
    let raw = RawDevice::open(&paths[1]).unwrap();
    pool.admit(raw, PoolConfig::default()).unwrap();
    drop(pool);
    assert_eq!(open_full(&paths).pd_count(), 5);
}

/// The pool used to refuse to open with PDs that disagree on their number.
#[test]
fn a_disk_that_missed_an_admit_joins_the_larger_pool() {
    let dir = TempDir::new().unwrap();
    let (pool, mut paths) = make_pool(&dir, 4);
    let ids: Vec<PdId> = pool.list_pds().iter().map(|i| i.pd_id).collect();
    drop(pool);
    let pool = open_subset(&paths, &[2]);
    paths.push(dir.path().join("new"));
    let raw = RawDevice::open_or_create(&paths[4], 4 << 30).unwrap();
    pool.admit(raw, PoolConfig::default()).unwrap();
    drop(pool);

    let pool = open_full(&paths);
    assert_eq!(pool.pd_count(), 5);
    assert_eq!(pool.failed_pds(), vec![]);
    let list = |id: PdId| pool.pd(id).unwrap().snapshot().0.pd_list;
    assert_eq!(list(ids[2]).len(), 5);
    assert_eq!(list(ids[2]), list(ids[0]));
}

#[test]
fn a_failed_mark_can_be_cleared_only_until_the_first_write() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool(&dir, 4);
    let ld = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
    let mut data = write(&pool, ld, 1);
    let pd = pool.find_ld(ld).unwrap().members[0].pd;

    pool.mark_pd_failed(pd).unwrap();
    pool.clear_pd_failed(pd).unwrap();
    assert_reads(&pool, ld, &data, "cleared before a write");

    pool.mark_pd_failed(pd).unwrap();
    data = write(&pool, ld, 2);
    pool.clear_pd_failed(pd).unwrap_err();
    assert_reads(&pool, ld, &data, "still failed");
    drop(pool);
    let pool = open_full(&paths);
    pool.clear_pd_failed(pd).unwrap_err();

    // Without members it has no data to be out of date.
    pool.rebuild_ld(ld).unwrap();
    pool.clear_pd_failed(pd).unwrap();
    assert_reads(&pool, ld, &data, "rebuilt");
    drop(pool);
    let pool = open_full(&paths);
    assert_eq!(pool.failed_pds(), vec![]);
    assert_reads(&pool, ld, &data, "reopened");
}

/// Such a disk is attached, so its lock is taken by the pool itself.
#[test]
fn a_returned_disk_is_reintegrated_after_the_restart() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool(&dir, 5);
    let ld = pool.create_ld(LdSpec::raid6(2, 1, 1, 0)).unwrap();
    write(&pool, ld, 1);
    let away = pool.find_ld(ld).unwrap().members[0].pd;
    let away_idx = path_for_member(&pool, &paths, 0);
    drop(pool);
    let pool = open_subset(&paths, &[away_idx]);
    let data = write(&pool, ld, 2);
    drop(pool);

    // It stays recognisable over any number of restarts.
    drop(open_full(&paths));
    let pool = open_full(&paths);
    assert_eq!(pool.returned_pds(), vec![away]);
    let open_disk = || RawDevice::open(&paths[away_idx]).unwrap();
    let report = pool.reintegrate_wipe(open_disk()).unwrap();
    assert_eq!(report.replaced_pd_id, away);
    assert_eq!(report.rebuilt_lds, vec![ld]);
    assert_eq!(pool.failed_pds(), vec![]);
    assert_eq!(pool.returned_pds(), vec![]);
    assert_reads(&pool, ld, &data, "reintegrated");
    // Now it is a healthy PD, and not up for a wipe.
    pool.reintegrate_wipe(open_disk()).unwrap_err();
    drop(pool);

    let pool = open_full(&paths);
    assert_eq!(pool.failed_pds(), vec![]);
    assert_eq!(pool.pd_health(report.new_pd_id), Some(PdHealth::Healthy));
    assert_reads(&pool, ld, &data, "reopened");
}

/// A rebuild reads the members that were healthy when it began. One of them
/// failing a write must stop it, not put old data into the new member.
#[test]
fn a_rebuild_does_not_read_a_member_that_missed_a_write() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool(&dir, 7);
    let ld = pool.create_ld(LdSpec::raid6(3, 1, 1, 0)).unwrap();
    write(&pool, ld, 1);
    // Zeros would not be written to the new disk.
    let more = pattern(3, 8 << 20, 0);
    pool.open_ld(ld).unwrap().write_at(12 << 20, &more).unwrap();
    let members = pool.find_ld(ld).unwrap().members;
    pool.mark_pd_failed(members[0].pd).unwrap();

    // The write comes while the rebuild is at 5 MiB. Should the two want the same
    // stripe lock there, the rebuild goes on first.
    let (reached, in_rebuild) = mpsc::channel();
    let (go_on, may_go_on) = mpsc::channel::<()>();
    let gate = Mutex::new(Some((reached, may_go_on)));
    let healthy = pool.pd(members[1].pd).unwrap().backend();
    let is_target = {
        let [_, failing, ..] = members[..] else { panic!() };
        let members = members.clone();
        move |op: &StripWrite<'_>| {
            let is_new = members.iter().all(|m| m.pd != op.pd.pd_id());
            if is_new && op.in_chunklet_off >= 5 << 20 && op.data.len() > LEN {
                if let Some((reached, may_go_on)) = gate.lock().unwrap().take() {
                    reached.send(()).unwrap();
                    let _ = may_go_on.recv_timeout(Duration::from_secs(5));
                }
            }
            op.pd.pd_id() == failing.pd
        }
    };
    let faulty = FaultInjectingBackend::new_where(healthy.clone(), Box::new(is_target), 0);
    let faulty: Arc<dyn IoBackend> = Arc::new(faulty);
    let install = |backend: &Arc<dyn IoBackend>| {
        for info in pool.list_pds() {
            pool.pd(info.pd_id).unwrap().set_backend(backend.clone());
        }
    };
    install(&faulty);
    let (result, data) = std::thread::scope(|s| {
        let rebuild = s.spawn(|| pool.rebuild_ld(ld));
        in_rebuild.recv().unwrap();
        let data = write(&pool, ld, 2);
        let _ = go_on.send(());
        (rebuild.join().unwrap(), data)
    });
    install(&healthy);
    let err = result.unwrap_err().to_string();
    assert!(err.contains("failed meanwhile"), "{err}");
    assert_eq!(pool.metrics().unwrap().migrating_chunklets, 0);
    assert_eq!(pool.find_ld(ld).unwrap().members, members);

    pool.mark_pd_failed(members[1].pd).unwrap();
    assert_eq!(pool.rebuild_ld(ld).unwrap().rebuilt_members, 2);
    assert_reads(&pool, ld, &data, "rebuilt");
    drop(pool);
    // Reads now depend on what the rebuild wrote.
    let others = [members[2].pd, members[3].pd];
    let pool = open_full(&paths);
    others.iter().for_each(|pd| pool.mark_pd_failed(*pd).unwrap());
    assert_reads(&pool, ld, &data, "on the rebuilt members");
}

/// A PD that is marked failed is of no use to the pool. It must not keep it from
/// opening either, whatever is wrong with the disk.
#[test]
fn a_failed_disk_that_takes_no_writes_does_not_stop_the_start() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool(&dir, 5);
    let ld = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
    let data = write(&pool, ld, 1);
    let failed = pool.find_ld(ld).unwrap().members[0].pd;
    let idx = index_of(&pool, &paths, failed);
    pool.mark_pd_failed(failed).unwrap();
    // Leaves the old chunklet on the failed PD in use, for nobody.
    pool.rebuild_ld(ld).unwrap();
    drop(pool);

    let open = |open: fn(Vec<RawDevice>) -> ChunkletResult<Arc<Pool>>| {
        let raws: Vec<_> = paths.iter().map(|p| RawDevice::open(p).unwrap()).collect();
        let read_only = std::fs::File::open(&paths[idx]).unwrap();
        assert!(unsafe { libc::dup2(read_only.as_raw_fd(), raws[idx].as_raw_fd()) } >= 0);
        open(raws)
    };
    let pool = open(Pool::open_with_missing).unwrap();
    assert_reads(&pool, ld, &data, "with the failed disk");
    drop(pool);
    let pool = open(Pool::open).unwrap();
    assert_reads(&pool, ld, &data, "with the failed disk, strictly");
}

/// Open the disks at `there`, that at `read_only` for reading only.
fn open_with_read_only(
    paths: &[PathBuf],
    there: impl Iterator<Item = usize>,
    read_only: usize,
    open: fn(Vec<RawDevice>) -> ChunkletResult<Arc<Pool>>,
) -> ChunkletResult<Arc<Pool>> {
    let raws = there.map(|i| {
        let raw = RawDevice::open(&paths[i]).unwrap();
        if i == read_only {
            let file = std::fs::File::open(&paths[i]).unwrap();
            assert!(unsafe { libc::dup2(file.as_raw_fd(), raw.as_raw_fd()) } >= 0);
        }
        raw
    });
    open(raws.collect())
}

/// Chunklets that a crash left behind for nobody are freed at the start. Where that
/// fails they stay as they are, and nothing else is wrong with the disk.
#[test]
fn a_disk_that_turned_read_only_does_not_stop_the_start() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool(&dir, 5);
    let ld = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
    let data = write(&pool, ld, 1);
    let desc = pool.find_ld(ld).unwrap();
    let [read_only, other] = [0, 1].map(|i| desc.members[i].pd);
    let [read_only_at, other_at] = [read_only, other].map(|id| index_of(&pool, &paths, id));
    for (chunklet, state) in [(1, ChunkletState::Used), (2, ChunkletState::Migrating)] {
        let pd = pool.pd(read_only).unwrap();
        pd.commit_manifest(|_, bitmap| bitmap.set(chunklet, state)).unwrap();
    }
    drop(pool);

    let all: Vec<usize> = (0..5).collect();
    let without_other: Vec<usize> = (0..5).filter(|i| *i != other_at).collect();
    let open = |disks: &[usize], how| {
        open_with_read_only(&paths, disks.iter().copied(), read_only_at, how).unwrap()
    };
    for (disks, how) in [
        (&all, Pool::open as fn(_) -> _),
        (&all, Pool::open_with_missing),
        (&without_other, Pool::open_with_missing),
    ] {
        let pool = open(disks, how);
        assert_eq!(pool.pd_health(read_only), Some(PdHealth::Healthy));
        assert_reads(&pool, ld, &data, "with the read-only disk");
    }
    let pool = open(&all, Pool::open);
    let data = write(&pool, ld, 2);
    drop(pool);
    let pool = open_full(&paths);
    assert_eq!(pool.failed_pds(), vec![read_only]);
    assert_reads(&pool, ld, &data, "without what the disk missed");
}

/// A crash while an LD was created: one disk does not know that a chunklet of it is
/// in use. While that cannot be put right, nothing new may go to the disk.
#[test]
fn a_disk_with_a_wrong_bitmap_gets_nothing_new() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool(&dir, 5);
    let before: Vec<_> = paths.iter().map(Metadata::save).collect();
    let ld = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
    let data = write(&pool, ld, 1);
    let desc = pool.find_ld(ld).unwrap();
    let [stale, other] = [0, 1].map(|i| desc.members[i].pd);
    let [stale_at, other_at] = [stale, other].map(|id| index_of(&pool, &paths, id));
    drop(pool);
    before.into_iter().nth(stale_at).unwrap().put_back();

    let open_all = |how| open_with_read_only(&paths, 0..5, stale_at, how);
    assert!(open_all(Pool::open).is_err());
    let without_other = (0..5).filter(|i| *i != other_at);
    let refused = open_with_read_only(&paths, without_other, stale_at, Pool::open_with_missing);
    assert!(refused.is_err(), "its data has no other copy there");

    let pool = open_all(Pool::open_with_missing).unwrap();
    assert_eq!(pool.failed_pds(), vec![stale]);
    assert_reads(&pool, ld, &data, "without the disk");
    make_writable(&paths[stale_at]);
    let new = pool.create_ld(LdSpec::mirror(4, 1, 1, 0)).unwrap();
    assert!(pool.find_ld(new).unwrap().members.iter().all(|m| m.pd != stale));
    drop(pool);

    let pool = open_full(&paths);
    assert_eq!(pool.failed_pds(), vec![]);
    let state = pool.pd(stale).unwrap().chunklet_state(desc.members[0].chunklet_index);
    assert_eq!(state.unwrap(), ChunkletState::Used);
    assert_reads(&pool, ld, &data, "with the disk");
}

/// Whoever clears a mark while a write arrives gets either an error or a disk that
/// is in use, also after a restart.
#[test]
fn a_mark_cleared_during_a_write_is_gone() {
    for round in 0..10 {
        let dir = TempDir::new().unwrap();
        let (pool, paths) = make_pool(&dir, 4);
        let id = pool.create_ld(LdSpec::mirror(2, 2, 1, 0)).unwrap();
        let desc = pool.find_ld(id).unwrap();
        let [marked, elsewhere] = [0, 2].map(|i| desc.members[i].pd);
        assert_ne!(marked, elsewhere);
        pool.mark_pd_failed(marked).unwrap();
        let ld = pool.open_ld(id).unwrap();
        let start = std::sync::Barrier::new(2);
        let cleared = std::thread::scope(|s| {
            s.spawn(|| {
                start.wait();
                std::thread::sleep(std::time::Duration::from_micros(50 * round));
                // Refused once the LD has to be opened again.
                let _ = ld.write_at(4096, &[1; 4096]);
            });
            start.wait();
            pool.clear_pd_failed(marked).is_ok()
        });
        drop((ld, pool));
        let failed = open_full(&paths).failed_pds();
        assert_eq!(failed.is_empty(), cleared, "round {round}: {failed:?}");
    }
}

/// Its superblock is fine, so the pool knows it. A crash during its preparation
/// can leave it like this.
#[test]
fn a_disk_with_a_broken_bitmap_counts_as_missing() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool(&dir, 5);
    let ld = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
    let data = write(&pool, ld, 1);
    let idx = path_for_member(&pool, &paths, 0);
    drop(pool);
    let disk = std::fs::OpenOptions::new().write(true).open(&paths[idx]).unwrap();
    for slot in SLOTS.into_iter().filter(|at| at % TAIL >= BITMAP_SLOT_A_OFFSET) {
        disk.write_all_at(&[0xa5; 4096], slot).unwrap();
    }
    let raws = paths.iter().map(|p| RawDevice::open(p).unwrap()).collect();
    assert!(Pool::open(raws).is_err());
    let pool = open_subset(&paths, &[]);
    assert_eq!(pool.failed_pds().len(), 1);
    assert_reads(&pool, ld, &data, "without the disk");
}

/// Retiring a PD renumbers the others, also the one that is being replaced.
#[test]
fn a_disk_retired_during_a_reintegrate_leaves_no_seq_twice() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = make_pool(&dir, 7);
    let ids: Vec<PdId> = pool.list_pds().iter().map(|i| i.pd_id).collect();
    drop(pool);
    let pool = open_subset(&paths, &[0]);
    let ld = pool.create_ld(LdSpec::mirror(2, 3, 1, 0)).unwrap();
    let data = write(&pool, ld, 1);
    pool.mark_pd_failed(ids[5]).unwrap();
    let raw = RawDevice::open(&paths[5]).unwrap();
    let rebuilding = || pool.metrics().unwrap().migrating_chunklets > 0;
    std::thread::scope(|s| {
        let back = s.spawn(|| pool.reintegrate_wipe(raw));
        while !rebuilding() {
            assert!(!back.is_finished(), "no rebuild to run into");
            std::thread::yield_now();
        }
        pool.retire_failed_pd(ids[0]).unwrap();
        assert!(rebuilding(), "retired too late");
        back.join().unwrap().unwrap();
    });
    drop(pool);

    let pool = open_full(&paths[1..]);
    assert_eq!(pool.failed_pds(), vec![]);
    let mut seqs: Vec<u32> = pool.list_pds().iter().map(|i| i.pd_seq_in_pool).collect();
    seqs.sort();
    assert_eq!(seqs, [0, 1, 2, 3, 4, 5]);
    assert_reads(&pool, ld, &data, "after both");
}

/// What a crash leaves of the metadata on the disk at `path`: put it back later to
/// undo everything written there meanwhile.
struct Metadata(PathBuf, Vec<Vec<u8>>);

impl Metadata {
    fn save(path: &PathBuf) -> Self {
        let disk = std::fs::File::open(path).unwrap();
        let read = |at| {
            let mut buf = vec![0u8; 64 * 1024];
            disk.read_exact_at(&mut buf, at).unwrap();
            buf
        };
        Self(path.clone(), SLOTS.into_iter().map(read).collect())
    }

    fn put_back(self) {
        let disk = std::fs::OpenOptions::new().write(true).open(self.0).unwrap();
        for (at, old) in SLOTS.into_iter().zip(self.1) {
            disk.write_all_at(&old, at).unwrap();
        }
    }
}

/// The disk is a new PD by then, which the others do not know yet.
#[test]
fn a_crash_between_wiping_a_disk_and_telling_the_others() {
    for (pds, absent) in [(2, 0), (3, 1), (4, 1), (5, 0)] {
        let dir = TempDir::new().unwrap();
        let (pool, paths) = make_pool(&dir, pds);
        let ids: Vec<PdId> = pool.list_pds().iter().map(|i| i.pd_id).collect();
        drop(pool);
        // The last PD is replaced, the ones before it are absent.
        let absent: Vec<usize> = (pds - 1 - absent..pds - 1).collect();
        let pool = open_subset(&paths, &absent);
        pool.mark_pd_failed(ids[pds - 1]).unwrap();
        let live = (0..pds - 1).filter(|i| !absent.contains(i));
        let before: Vec<_> = live.map(|i| Metadata::save(&paths[i])).collect();
        let raw = RawDevice::open(&paths[pds - 1]).unwrap();
        pool.reintegrate_wipe(raw).unwrap();
        drop(pool);
        before.into_iter().for_each(Metadata::put_back);

        let pool = open_subset(&paths, &absent);
        let ld = pool.create_ld(LdSpec::plain(1)).unwrap();
        let data = write(&pool, ld, 1);
        drop(pool);
        assert_reads(&open_subset(&paths, &absent), ld, &data, "after the crash");
    }
}

/// With half of its PDs gone a pool still runs. It must take new disks, or it
/// can never be repaired.
#[test]
fn a_pool_with_half_its_disks_takes_a_new_one() {
    for pds in [2, 4] {
        let dir = TempDir::new().unwrap();
        let (pool, mut paths) = make_pool(&dir, pds);
        let ids: Vec<PdId> = pool.list_pds().iter().map(|i| i.pd_id).collect();
        for id in &ids[..pds / 2] {
            pool.mark_pd_failed(*id).unwrap();
            let disk = pool.pd(*id).unwrap().path().to_path_buf();
            make_read_only(&disk);
        }
        paths.push(dir.path().join("new"));
        let raw = RawDevice::open_or_create(&paths[pds], 4 << 30).unwrap();
        let new = pool.admit(raw, PoolConfig::default()).unwrap();
        drop(pool);
        let pool = open_subset(&paths, &(0..pds / 2).collect::<Vec<_>>());
        assert_eq!(pool.pd_health(new), Some(PdHealth::Healthy));
        assert_eq!(pool.failed_pds().len(), pds / 2);
    }
}
