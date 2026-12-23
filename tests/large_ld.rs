//! LDs with thousands of rows on a fragmented pool.
//!
//! The manifest stores an LD's placement as run-length extents, so a clean
//! create stays tiny at any size; only fragmentation makes the descriptor grow.
//! These tests fragment the free space first, so every manifest commit carries
//! a descriptor well past 64 KiB — also past the reader's 64 KiB first read of a
//! superblock slot.

mod common;

use std::path::PathBuf;
use std::sync::Arc;

use onyx_chunklet::io::{IoBackendKind, RawDevice};
use onyx_chunklet::pool::LdSpec;
use onyx_chunklet::types::{ChunkletState, CHUNKLET_SIZE, PD_RESERVED_BYTES};
use onyx_chunklet::{Pool, PoolConfig};
use tempfile::TempDir;

use common::{open_full, open_subset, pattern};

const PD_CHUNKLETS: u32 = 3_500;
const ROWS: u16 = 2_400;

/// 10 sparse PDs where a third of the chunklets, scattered pseudo-randomly, are
/// quarantined `Bad`, so no long contiguous free run exists.
fn fragmented_pool(dir: &TempDir) -> (Arc<Pool>, Vec<PathBuf>) {
    let paths: Vec<PathBuf> = (0..10).map(|i| dir.path().join(format!("pd{i}"))).collect();
    let raws = paths
        .iter()
        .map(|p| {
            let size = 2 * PD_RESERVED_BYTES + PD_CHUNKLETS as u64 * CHUNKLET_SIZE;
            RawDevice::open_or_create(p, size).unwrap()
        })
        .collect();
    let pool = Pool::create(
        raws,
        PoolConfig {
            spare_pct: 0,
            io_backend: IoBackendKind::Sync,
        },
    )
    .unwrap();
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    for info in pool.list_pds() {
        let pd = pool.pd(info.pd_id).unwrap();
        pd.commit_manifest(|_body, bitmap| {
            for idx in 0..bitmap.len() {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                if x % 3 == 0 {
                    bitmap.set(idx, ChunkletState::Bad)?;
                }
            }
            Ok(())
        })
        .unwrap();
    }
    (pool, paths)
}

#[test]
fn fragmented_ld_of_thousands_of_rows_survives_reopen_and_rebuild() {
    let dir = TempDir::new().unwrap();
    let (pool, paths) = fragmented_pool(&dir);
    let ld_id = pool.create_ld(LdSpec::raid6(6, 1, ROWS, 0)).unwrap();
    let created = pool.find_ld(ld_id).unwrap();
    assert!(
        created.encoded_len() > 2 * 64 * 1024,
        "the test needs a descriptor well past 64 KiB, got {}",
        created.encoded_len()
    );

    // Data at the start, in the middle and at the very end of the LD.
    let ld = pool.open_ld(ld_id).unwrap();
    let len = 256 * 1024;
    let offsets = [0, ld.capacity_bytes() / 2 / 4096 * 4096, ld.capacity_bytes() - len as u64];
    for off in offsets {
        ld.write_at(off, &pattern(7, len, off)).unwrap();
    }
    drop((ld, pool));

    let check = |pool: &Pool, what: &str| {
        let ld = pool.open_ld(ld_id).unwrap();
        for off in offsets {
            let mut got = vec![0u8; len];
            ld.read_at(off, &mut got).unwrap();
            assert!(got == pattern(7, len, off), "{what}: data differs at {off}");
        }
    };

    let pool = open_full(&paths);
    assert_eq!(pool.find_ld(ld_id).unwrap(), created);
    check(&pool, "after reopen");

    // Rebuild one member of the first set: its commit rewrites the whole
    // descriptor on every PD.
    let lost = created.members[0];
    pool.mark_chunklet_bad(lost.pd, lost.chunklet_index).unwrap();
    let report = pool.rebuild_ld(ld_id).unwrap();
    assert_eq!(report.rebuilt_members, 1);
    let rebuilt = pool.find_ld(ld_id).unwrap();
    assert_ne!(rebuilt.members[0], lost);
    assert_eq!(rebuilt.members[1..], created.members[1..]);
    check(&pool, "after rebuild");
    drop(pool);

    let pool = open_full(&paths);
    assert_eq!(pool.find_ld(ld_id).unwrap(), rebuilt);
    assert_eq!(pool.last_reconciliation_count(), 0);
    drop(pool);

    let pool = open_subset(&paths, &[0, 1]);
    assert_eq!(pool.failed_pds().len(), 2);
    check(&pool, "with two PDs missing");
}
