//! What a crash inside a change of the pool leaves behind, or disks that fail there.

use std::path::PathBuf;
use std::sync::Arc;

use tempfile::TempDir;

use crate::error::ChunkletResult;
use crate::io::RawDevice;
use crate::pd::crash_point;
use crate::pool::{LdSpec, Pool};
use crate::types::{ChunkletState, LdId, LdMember};
use crate::PoolConfig;

const PD_SIZE: u64 = 4 << 30;
const LEN: usize = 128 << 10;

struct TestPool {
    paths: Vec<PathBuf>,
    pool: Arc<Pool>,
    ld: LdId,
    /// One on the PD that takes every change first.
    member: LdMember,
    /// Where the set of `member` starts.
    at: u64,
    _dir: TempDir,
}

/// The LD in it holds 1s.
fn make_pool(pds: usize, spec: LdSpec) -> TestPool {
    let dir = TempDir::new().unwrap();
    let paths: Vec<_> = (0..pds).map(|i| dir.path().join(format!("pd{i}"))).collect();
    let raws = paths.iter().map(|p| RawDevice::open_or_create(p, PD_SIZE).unwrap());
    let config = PoolConfig {
        spare_pct: 0,
        ..Default::default()
    };
    let pool = Pool::create(raws.collect(), config).unwrap();
    let ld = pool.create_ld(spec).unwrap();
    let desc = pool.find_ld(ld).unwrap();
    let first = pool.list_pds().iter().map(|pd| pd.pd_id).min().unwrap();
    let index = desc.members.iter().position(|m| m.pd == first);
    let index = index.expect("the LD is on all PDs");
    let member = desc.members[index];
    let set = index as u64 / desc.set_size as u64;
    let at = pool.open_ld(ld).unwrap().capacity_bytes() / desc.num_rows as u64 * set;
    let this = TestPool {
        paths,
        pool,
        ld,
        member,
        at,
        _dir: dir,
    };
    this.write(1);
    this
}

/// The LD in it holds 2s. `member` missed that, holds 1s, and is marked bad.
fn pool_with_a_bad_chunklet(pds: usize, spec: LdSpec) -> TestPool {
    let this = make_pool(pds, spec);
    let bad = this.member;
    this.pool.mark_chunklet_bad(bad.pd, bad.chunklet_index).unwrap();
    this.write(2);
    this
}

impl TestPool {
    fn write(&self, byte: u8) {
        let ld = self.pool.open_ld(self.ld).unwrap();
        ld.write_at(self.at, &[byte; LEN]).unwrap();
    }

    fn restart(self) -> Self {
        let Self { paths, pool, .. } = self;
        drop(pool);
        let raws = paths.iter().map(|p| RawDevice::open(p).unwrap()).collect();
        let pool = Pool::open(raws).unwrap();
        Self { paths, pool, ..self }
    }

    fn assert_holds(&self, byte: u8, what: &str) {
        let ld = self.pool.open_ld(self.ld).unwrap();
        for _ in 0..4 {
            let mut got = vec![0; LEN];
            ld.read_at(self.at, &mut got).unwrap();
            assert!(got == [byte; LEN], "{what}: not all {byte}");
        }
    }

    /// Nobody else can get a chunklet that the LD has data in.
    fn assert_members_are_taken(&self, what: &str) {
        let desc = self.pool.find_ld(self.ld);
        for m in desc.iter().flat_map(|desc| &desc.members) {
            let state = self.pool.pd(m.pd).unwrap().chunklet_state(m.chunklet_index);
            assert_eq!(state.unwrap(), ChunkletState::Used, "{what}: {m:?}");
        }
    }

    /// It is not read, and somebody else can have it once it is no member any more.
    fn assert_bad_is_not_used(&self, what: &str) {
        let is_member = |m: &LdMember| {
            (m.pd, m.chunklet_index) == (self.member.pd, self.member.chunklet_index)
        };
        let desc = self.pool.find_ld(self.ld);
        let still_bad = desc.as_ref().is_some_and(|desc| desc.members.iter().any(is_member));
        let state = self.pool.pd(self.member.pd).unwrap().chunklet_state(self.member.chunklet_index);
        let want = if still_bad { ChunkletState::Bad } else { ChunkletState::Free };
        assert_eq!(state.unwrap(), want, "{what}");
        if desc.is_some() {
            self.assert_holds(2, what);
        }
    }
}

/// Crash `change`, which lets go of the bad chunklet, at each of its commits.
fn crash_in(change: fn(&Pool, LdId), pds: usize, spec: LdSpec) {
    for commits in 0.. {
        let t = pool_with_a_bad_chunklet(pds, spec.clone());
        let crashed = crash_point::after(commits, || change(&t.pool, t.ld));
        t.restart().assert_bad_is_not_used(&format!("after {commits} commits"));
        if !crashed {
            assert!(commits > pds, "the lists on every PD, and the chunklet");
            return;
        }
    }
}

fn rebuild(pool: &Pool, ld: LdId) {
    assert_eq!(pool.rebuild_ld(ld).unwrap().rebuilt_members, 1);
}

#[test]
fn a_crash_while_a_bad_chunklet_is_replaced_mirror() {
    crash_in(rebuild, 4, LdSpec::mirror(2, 1, 4, 0));
}

#[test]
fn a_crash_while_a_bad_chunklet_is_replaced_raid5() {
    crash_in(rebuild, 5, LdSpec::raid5(3, 1, 2, 0));
}

#[test]
fn a_crash_while_a_bad_chunklet_is_replaced_raid6() {
    crash_in(rebuild, 6, LdSpec::raid6(3, 1, 2, 0));
}

#[test]
fn a_crash_while_an_ld_with_a_bad_chunklet_is_dropped() {
    crash_in(|pool, ld| pool.drop_ld(ld).unwrap(), 4, LdSpec::mirror(2, 1, 4, 0));
}

/// Have all disks fail from each of the commits of `change` on, which lets go of a
/// good chunklet. Then not even taking it back works.
fn fail_in(change: fn(&TestPool) -> ChunkletResult<()>, pds: usize, spec: LdSpec) {
    for commits in 0.. {
        let t = make_pool(pds, spec.clone());
        let what = format!("after {commits} commits");
        let result = crash_point::failing_after(commits, || change(&t));
        t.assert_members_are_taken(&what);
        let t = t.restart();
        t.assert_members_are_taken(&what);
        if t.pool.find_ld(t.ld).is_some() {
            t.assert_holds(1, &what);
        }
        if result.is_ok() {
            assert!(commits >= pds / 2, "that many PDs must have the lists");
            return;
        }
    }
}

#[test]
fn disks_that_fail_while_a_member_is_moved() {
    let drain = |t: &TestPool| t.pool.drain_pd(t.member.pd).map(|_| ());
    fail_in(drain, 4, LdSpec::mirror(2, 1, 2, 0));
}

#[test]
fn disks_that_fail_while_an_ld_is_dropped() {
    fail_in(|t| t.pool.drop_ld(t.ld), 4, LdSpec::mirror(2, 1, 2, 0));
}
