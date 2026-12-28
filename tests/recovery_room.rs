//! A pool must not be filled so far that a failed disk cannot be replaced, and one that is
//! that full must be able to take another disk.

mod common;

use std::path::PathBuf;
use std::sync::Arc;

use common::fault::FaultInjectingBackend;
use common::{open_full, pattern};
use onyx_chunklet::io::RawDevice;
use onyx_chunklet::ops::open_new_disk;
use onyx_chunklet::pool::{LdSpec, RecoveryRoom};
use onyx_chunklet::types::{CHUNKLET_SIZE, PD_RESERVED_BYTES};
use onyx_chunklet::{ChunkletError, LdId, PdId, Pool, PoolConfig};
use tempfile::TempDir;

struct TestPool {
    pool: Arc<Pool>,
    dir: TempDir,
    chunklets: u64,
    paths: Vec<PathBuf>,
}

impl TestPool {
    fn new(pds: usize, chunklets: u64) -> Self {
        let dir = TempDir::new().unwrap();
        let paths: Vec<PathBuf> = (0..pds).map(|i| dir.path().join(format!("pd{i}"))).collect();
        let raws = paths.iter().map(|path| device(path, chunklets)).collect();
        let config = PoolConfig {
            spare_pct: 0,
            ..Default::default()
        };
        Self {
            pool: Pool::create(raws, config).unwrap(),
            dir,
            chunklets,
            paths,
        }
    }

    /// A blank disk.
    fn new_disk(&mut self) -> PathBuf {
        let path = self.dir.path().join("new");
        device(&path, self.chunklets);
        self.paths.push(path.clone());
        path
    }

    fn room(&self) -> RecoveryRoom {
        self.pool.recovery_room().unwrap()
    }

    /// Fill the pool with mirrors, and each of their sets with other data.
    fn fill(&self) -> LdId {
        self.pool.set_keep_recovery_room(false);
        let most = self.pool.metrics().unwrap().free_chunklets as u16 / 2;
        let mut lds = (1..=most).rev().map(|rows| {
            let ld = self.pool.create_ld(LdSpec::mirror(2, 1, rows, 0)).ok()?;
            Some((rows, ld))
        });
        let (_, ld) = lds.find_map(|ld| ld).unwrap();
        self.write_rows(ld);
        assert!(self.room().short.is_some());
        ld
    }

    /// Zeros would not be written to other disks.
    fn write_rows(&self, ld: LdId) {
        let handle = self.pool.open_ld(ld).unwrap();
        let rows = self.pool.find_ld(ld).unwrap().num_rows as u64;
        for row in 0..rows {
            handle.write_at(row * handle.capacity_bytes() / rows, &data(row)).unwrap();
        }
    }

    fn assert_holds_data(&self, ld: LdId) {
        let handle = self.pool.open_ld(ld).unwrap();
        let rows = self.pool.find_ld(ld).unwrap().num_rows as u64;
        for row in 0..rows {
            let mut got = vec![0; data(row).len()];
            // From both copies.
            for _ in 0..2 {
                handle.read_at(row * handle.capacity_bytes() / rows, &mut got).unwrap();
                assert!(got == data(row), "row {row}");
            }
        }
    }

    fn members_on(&self, ld: LdId, pd: PdId) -> usize {
        self.pool.find_ld(ld).unwrap().members.iter().filter(|m| m.pd == pd).count()
    }

    fn path_of(&self, pd: PdId) -> PathBuf {
        self.pool.pd(pd).unwrap().path().to_path_buf()
    }
}

fn device(path: &std::path::Path, chunklets: u64) -> RawDevice {
    RawDevice::open_or_create(path, 2 * PD_RESERVED_BYTES + chunklets * CHUNKLET_SIZE).unwrap()
}

fn data(row: u64) -> Vec<u8> {
    pattern(row + 1, 64 << 10, 0)
}

fn no_room(err: ChunkletError) -> String {
    assert!(matches!(err, ChunkletError::NoRoom(_)), "{err}");
    err.to_string()
}

/// Five disks of 20 chunklets with two copies of all: 40 rows are the most that four of
/// them can hold.
#[test]
fn an_allocation_leaves_the_room_that_a_failed_disk_needs() {
    let t = TestPool::new(5, 20);
    let mirror = |rows| t.pool.create_ld(LdSpec::mirror(2, 1, rows, 0));
    // The last one does not fit into the pool at all.
    for rows in [41, 50, 500] {
        let err = no_room(mirror(rows).unwrap_err());
        assert!(err.contains("There is room for 40 rows"), "{err}");
    }
    assert_eq!(t.pool.list_lds().len(), 0);
    let ld = mirror(38).unwrap();
    let err = no_room(t.pool.extend_ld(ld, 5).unwrap_err());
    assert!(err.contains("There is room for 2 rows"), "{err}");
    t.pool.extend_ld(ld, 2).unwrap();
    assert_eq!(t.room(), RecoveryRoom::default());
    // One without redundancy needs no room itself, but would take it.
    let plain = || t.pool.create_ld(LdSpec::plain(1));
    for err in [mirror(1), plain()].map(|res| no_room(res.unwrap_err())) {
        assert!(err.contains("no room for even one"), "{err}");
    }
    // It was not too careful.
    let gone = t.pool.list_pds()[2].pd_id;
    t.pool.mark_pd_failed(gone).unwrap();
    let lost = t.members_on(ld, gone);
    assert!(lost >= 15);
    assert_eq!(t.pool.rebuild_ld(ld).unwrap().rebuilt_members, lost);
    assert!(t.room().short.is_some());
}

#[test]
fn the_room_can_be_given_up() {
    let t = TestPool::new(5, 20);
    t.pool.set_keep_recovery_room(false);
    t.pool.create_ld(LdSpec::mirror(2, 1, 45, 0)).unwrap();
    assert_eq!(t.room().short.unwrap().1, 10);
}

/// What an installer asks before it makes the LD.
#[test]
fn the_rows_that_fit_are_known_beforehand() {
    let t = TestPool::new(5, 20);
    let mirror = |rows| LdSpec::mirror(2, 1, rows, 0);
    assert_eq!(t.pool.rows_that_fit(mirror(1)).unwrap(), 40);
    t.pool.create_ld(mirror(10)).unwrap();
    assert_eq!(t.pool.rows_that_fit(mirror(0)).unwrap(), 30);
    // Two disks can fail one after the other: a set needs four of the five.
    let raid6 = |rows| LdSpec::raid6(2, 1, rows, 0);
    let rows = t.pool.rows_that_fit(raid6(1)).unwrap();
    no_room(t.pool.create_ld(raid6(rows + 1)).unwrap_err());
    t.pool.create_ld(raid6(rows)).unwrap();
    assert_eq!(t.pool.rows_that_fit(mirror(1)).unwrap(), 0);

    t.pool.set_keep_recovery_room(false);
    let rows = t.pool.rows_that_fit(mirror(1)).unwrap();
    assert!(rows > 0);
    t.pool.create_ld(mirror(rows)).unwrap();
    assert_eq!(t.pool.metrics().unwrap().free_chunklets, 0);
    // Wider than the pool.
    assert_eq!(t.pool.rows_that_fit(LdSpec::raid6(4, 1, 1, 0)).unwrap(), 0);
}

/// Every set is on every disk. No amount of free room helps, a new disk does.
#[test]
fn a_pool_as_wide_as_its_sets_can_be_filled() {
    let t = TestPool::new(4, 6);
    t.pool.create_ld(LdSpec::raid6(2, 1, 6, 0)).unwrap();
    let want = RecoveryRoom {
        short: None,
        needs_new_disk: true,
    };
    assert_eq!(t.room(), want);
}

#[test]
fn a_full_pool_recovers_on_a_disk_that_is_added() {
    let mut t = TestPool::new(4, 3);
    let ld = t.fill();
    let gone = t.pool.list_pds()[0].pd_id;
    t.pool.mark_pd_failed(gone).unwrap();
    no_room(t.pool.rebuild_ld(ld).unwrap_err());
    t.assert_holds_data(ld);

    let new = t.new_disk();
    let new_pd = t.pool.add_disk(open_new_disk(&new, false).unwrap()).unwrap();
    assert_eq!(t.pool.rebuild_ld(ld).unwrap().rebuilt_members, 3);
    assert_eq!((t.members_on(ld, gone), t.members_on(ld, new_pd)), (0, 3));
    t.assert_holds_data(ld);
    // The next start finds all of it.
    drop(std::mem::replace(&mut t.pool, TestPool::new(1, 1).pool));
    t.pool = open_full(&t.paths);
    t.assert_holds_data(ld);
}

/// The sets that there is a place for do not wait for the others.
#[test]
fn what_fits_is_rebuilt() {
    let mut t = TestPool::new(4, 5);
    t.pool.set_keep_recovery_room(false);
    let ld = t.pool.create_ld(LdSpec::mirror(2, 1, 8, 0)).unwrap();
    let gone = t.pool.list_pds()[3].pd_id;
    t.pool.mark_pd_failed(gone).unwrap();
    let err = no_room(t.pool.rebuild_ld(ld).unwrap_err());
    assert!(err.contains("1 of 4 members"), "{err}");
    assert_eq!(t.members_on(ld, gone), 1);
    assert_eq!(t.pool.metrics().unwrap().migrating_chunklets, 0);
    // Nothing is left to do for the next try, which says so again.
    let err = no_room(t.pool.rebuild_ld(ld).unwrap_err());
    assert!(err.contains("1 of 1 members"), "{err}");
    let new = t.new_disk();
    t.pool.add_disk(open_new_disk(&new, false).unwrap()).unwrap();
    assert_eq!(t.pool.rebuild_ld(ld).unwrap().rebuilt_members, 1);
}

/// It would be hours of copying for a disk that can still not go.
#[test]
fn a_drain_without_enough_room_moves_nothing() {
    let t = TestPool::new(4, 5);
    t.pool.set_keep_recovery_room(false);
    let ld = t.pool.create_ld(LdSpec::mirror(2, 1, 8, 0)).unwrap();
    let pd = t.pool.list_pds()[3].pd_id;
    let before = t.pool.find_ld(ld).unwrap();
    let err = no_room(t.pool.drain_pd(pd).unwrap_err());
    assert!(err.contains(" 1 chunklets"), "{err}");
    assert_eq!(t.pool.find_ld(ld).unwrap(), before);
}

/// A disk that fails writes is not used while others have room, and what the others take
/// does not wait for it.
#[test]
fn a_disk_that_fails_writes_is_used_last() {
    let t = TestPool::new(4, 6);
    t.pool.set_keep_recovery_room(false);
    let ld = t.pool.create_ld(LdSpec::mirror(2, 1, 10, 0)).unwrap();
    t.write_rows(ld);
    let pds: Vec<PdId> = t.pool.list_pds().iter().map(|pd| pd.pd_id).collect();
    let (gone, flaky) = (pds[3], pds[0]);
    let was_on = [gone, flaky].map(|pd| t.members_on(ld, pd));
    assert_eq!(was_on, [5, 5]);
    t.pool.mark_pd_failed(gone).unwrap();
    let backend = t.pool.pd(flaky).unwrap().backend();
    let failing = Arc::new(FaultInjectingBackend::new(backend.clone(), flaky, 0));
    pds.iter().for_each(|pd| t.pool.pd(*pd).unwrap().set_backend(failing.clone()));
    // The disks have room for one more each. The first try finds out about the flaky one.
    for _ in 0..2 {
        t.pool.rebuild_ld(ld).unwrap_err();
    }
    let on_good: usize = pds[1..3].iter().map(|pd| t.members_on(ld, *pd)).sum();
    assert_eq!((on_good, t.members_on(ld, flaky)), (12, 5));
    pds.iter().for_each(|pd| t.pool.pd(*pd).unwrap().set_backend(backend.clone()));
    let err = no_room(t.pool.rebuild_ld(ld).unwrap_err());
    assert!(err.contains("2 of 3 members"), "{err}");
    assert_eq!(t.members_on(ld, flaky), 6);
}

/// The disk that is back is the only one with room for what was on it.
#[test]
fn a_disk_returns_to_a_full_pool() {
    let mut t = TestPool::new(4, 3);
    let ld = t.fill();
    let gone = t.pool.list_pds()[1].pd_id;
    let path = t.path_of(gone);
    t.pool.mark_pd_failed(gone).unwrap();
    let report = t.pool.reintegrate_wipe(RawDevice::open(&path).unwrap()).unwrap();
    assert_eq!((report.replaced_pd_id, report.referenced_members_blocking), (gone, 3));
    assert_eq!((t.members_on(ld, gone), t.members_on(ld, report.new_pd_id)), (0, 3));
    assert_eq!((t.pool.pd_count(), t.pool.failed_pds()), (4, vec![]));
    let seqs: Vec<u32> = t.pool.list_pds().iter().map(|pd| pd.pd_seq_in_pool).collect();
    assert_eq!(seqs, [0, 1, 2, 3]);
    assert_eq!(t.pool.list_pds()[report.reused_seq as usize].pd_id, report.new_pd_id);
    t.assert_holds_data(ld);
    drop(std::mem::replace(&mut t.pool, TestPool::new(1, 1).pool));
    t.pool = open_full(&t.paths);
    assert_eq!(t.pool.failed_pds(), vec![]);
    t.assert_holds_data(ld);
}

/// Two at once take the same disk back. The pool has its lock, so neither locks out the
/// other, and the one that is late must not wipe a disk that holds data again.
fn take_back_twice(chunklets: u64, fill: bool) {
    let mut t = TestPool::new(4, chunklets);
    let ld = match fill {
        true => t.fill(),
        false => t.pool.create_ld(LdSpec::mirror(2, 1, 2, 0)).unwrap(),
    };
    if !fill {
        let handle = t.pool.open_ld(ld).unwrap();
        (0..2).for_each(|i| handle.write_at(i * handle.capacity_bytes() / 2, &data(i)).unwrap());
    }
    let gone = t.pool.find_ld(ld).unwrap().members[0].pd;
    let path = t.path_of(gone);
    t.pool.mark_pd_failed(gone).unwrap();
    let start = std::sync::Barrier::new(2);
    let take_back = || {
        start.wait();
        t.pool.reintegrate_wipe(RawDevice::open(&path).unwrap()).map_err(|e| e.to_string())
    };
    let results = std::thread::scope(|s| {
        let both = [s.spawn(take_back), s.spawn(take_back)];
        both.map(|call| call.join().unwrap())
    });
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1, "{results:?}");
    let on_path = t.pool.list_pds().iter().filter(|pd| t.path_of(pd.pd_id) == path).count();
    assert_eq!((on_path, t.pool.pd_count(), t.pool.failed_pds()), (1, 4, vec![]));
    t.assert_holds_data(ld);
    drop(std::mem::replace(&mut t.pool, TestPool::new(1, 1).pool));
    t.pool = open_full(&t.paths);
    t.assert_holds_data(ld);
}

#[test]
fn a_disk_is_taken_back_once_by_a_full_pool() {
    (0..4).for_each(|_| take_back_twice(3, true));
}

#[test]
fn a_disk_is_taken_back_once_by_a_pool_with_room() {
    (0..4).for_each(|_| take_back_twice(8, false));
}

/// It failed, but the other copy of one of its chunklets is bad.
#[test]
fn a_disk_with_the_last_copy_is_not_wiped() {
    let t = TestPool::new(4, 4);
    let other = t.pool.create_ld(LdSpec::mirror(2, 2, 1, 0)).unwrap();
    let members = t.pool.find_ld(other).unwrap().members;
    let ld = t.fill();
    t.pool.mark_chunklet_bad(members[1].pd, members[1].chunklet_index).unwrap();
    let gone = members[0].pd;
    let path = t.path_of(gone);
    t.pool.mark_pd_failed(gone).unwrap();
    let before = t.pool.find_ld(ld).unwrap();
    let err = t.pool.reintegrate_wipe(RawDevice::open(&path).unwrap()).unwrap_err();
    assert!(!matches!(err, ChunkletError::NoRoom(_)), "{err}");
    assert_eq!(t.pool.find_ld(ld).unwrap(), before);
    t.pool.clear_pd_failed(gone).unwrap();
    t.assert_holds_data(ld);
}

#[test]
fn a_disk_with_something_on_it_is_not_added() {
    let mut t = TestPool::new(4, 3);
    let pd = t.pool.list_pds()[0].pd_id;
    let of_pool = t.path_of(pd);
    let err = open_new_disk(&of_pool, false).err().unwrap().to_string();
    assert!(err.contains(&pd.to_string()), "{err}");
    let forced = open_new_disk(&of_pool, true).unwrap();
    let err = t.pool.add_disk(forced).unwrap_err().to_string();
    assert!(err.contains("use `reintegrate`"), "{err}");

    let used = t.new_disk();
    let raw = RawDevice::open(&used).unwrap();
    let mut block = onyx_chunklet::io::AlignedBuf::new(4096).unwrap();
    block.as_mut_slice().fill(0);
    block.as_mut_slice()[510] = 0x55;
    raw.write_at(block.as_slice(), raw.size() - 4096).unwrap();
    let err = open_new_disk(&used, false).err().unwrap().to_string();
    assert!(err.contains("not blank"), "{err}");
    t.pool.add_disk(open_new_disk(&used, true).unwrap()).unwrap();
    assert_eq!(t.pool.pd_count(), 5);
}
