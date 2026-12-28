//! What was on the disks before must not be in the parity of a new LD.
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use onyx_chunklet::io::RawDevice;
use onyx_chunklet::pool::LdSpec;
use onyx_chunklet::types::{CHUNKLET_HEADER_BYTES, CHUNKLET_SIZE, PD_RESERVED_BYTES};
use onyx_chunklet::{LdId, Pool, PoolConfig};

const JUNK: usize = 64 << 10;

/// Pools of disks that somebody else has used, with junk at the start and the end of the data of
/// each chunklet.
fn used_pool(dir: &tempfile::TempDir) -> Arc<Pool> {
    let mut raws = Vec::new();
    for i in 0..8u64 {
        let path = dir.path().join(format!("pd{i}"));
        raws.push(RawDevice::open_or_create(&path, 6 * CHUNKLET_SIZE).unwrap());
        let f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        let mut x = 0x9E37_79B9_7F4A_7C15u64.wrapping_mul(i + 1);
        for c in 0..5u64 {
            let start = PD_RESERVED_BYTES + c * CHUNKLET_SIZE;
            for at in [start + CHUNKLET_HEADER_BYTES, start + CHUNKLET_SIZE - JUNK as u64] {
                let mut junk = vec![0u8; JUNK];
                junk.iter_mut().for_each(|b| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    *b = x as u8;
                });
                f.write_all_at(&junk, at).unwrap();
            }
        }
    }
    Pool::create(raws, PoolConfig { spare_pct: 0, ..Default::default() }).unwrap()
}

/// A block at `offset` can be computed from the others, and nothing else is in the LD.
fn assert_can_lose(pool: &Pool, id: LdId, offset: u64) {
    let ld = pool.open_ld(id).unwrap();
    ld.write_at(offset, &[0xA5; 4096]).unwrap();
    let report = pool.scrub_ld(id).unwrap();
    assert!(report.mismatches.is_empty(), "{:?}", report.mismatches);
    for m in &pool.find_ld(id).unwrap().members {
        pool.mark_pd_failed(m.pd).unwrap();
        let mut got = vec![0u8; 8192];
        pool.open_ld(id).unwrap().read_at(offset, &mut got).unwrap();
        assert!(got[..4096] == [0xA5; 4096], "computed wrong without {m:?}");
        assert!(got[4096..] == [0; 4096], "what was on the disks is in the LD");
        pool.clear_pd_failed(m.pd).unwrap();
    }
}

#[test]
fn a_small_write_to_a_new_ld_survives_a_lost_disk() {
    for spec in [LdSpec::raid6(6, 1, 1, 0), LdSpec::raid5(3, 2, 1, 0), LdSpec::mirror(2, 2, 1, 0)] {
        let dir = tempfile::tempdir().unwrap();
        let pool = used_pool(&dir);
        let id = pool.create_ld(spec).unwrap();
        assert_can_lose(&pool, id, 0);
    }
}

#[test]
fn so_does_one_to_rows_that_were_added() {
    let dir = tempfile::tempdir().unwrap();
    let pool = used_pool(&dir);
    let id = pool.create_ld(LdSpec::raid6(6, 1, 1, 0)).unwrap();
    let before = pool.find_ld(id).unwrap().capacity_bytes().unwrap();
    pool.extend_ld(id, 2).unwrap();
    assert_can_lose(&pool, id, before);
    assert_can_lose(&pool, id, 2 * before);
}

/// The chunklets of an LD that is gone are used again.
#[test]
fn an_ld_does_not_get_what_the_last_one_left() {
    let dir = tempfile::tempdir().unwrap();
    let pool = used_pool(&dir);
    let fill = |id| {
        let ld = pool.open_ld(id).unwrap();
        ld.write_at(0, &vec![0x77; 1 << 20]).unwrap();
        // Only one strip, so that the parity differs.
        ld.write_at(0, &[0x78; 4096]).unwrap();
    };
    for _ in 0..3 {
        let id = pool.create_ld(LdSpec::raid6(6, 1, 3, 0)).unwrap();
        assert_can_lose(&pool, id, 0);
        fill(id);
        pool.drop_ld(id).unwrap();
        // Discarded by the background, and then written again.
        pool.discard_unused(|| true);
    }
}
