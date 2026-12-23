//! Crash-recovery integration tests for the superblock COW pair.
//!
//! Each test creates a pool of sparse files, corrupts one or more on-disk
//! slots, then reopens the pool and asserts that the surviving slot is
//! used.
//!
//! These tests exercise the public Pool / PD APIs only; the corruption is
//! done by overwriting raw file bytes via `RawDevice`, which is what a
//! real torn write or media error would look like to us.

use std::path::PathBuf;

use onyx_chunklet::io::{AlignedBuf, RawDevice};
use onyx_chunklet::pool::LdSpec;
use onyx_chunklet::types::{
    ChunkletState, BITMAP_SLOT_A_OFFSET, BITMAP_SLOT_BYTES, BITMAP_SLOT_B_OFFSET, BLOCK_SIZE,
    PD_RESERVED_BYTES, SUPERBLOCK_SLOT_A_OFFSET, SUPERBLOCK_SLOT_B_OFFSET, SUPERBLOCK_VERSION,
};
use onyx_chunklet::{ops, Pool, PoolConfig};
use tempfile::TempDir;

const PD_SIZE: u64 = 4 * 1024 * 1024 * 1024;

/// A slot with a small (test-scale) manifest body occupies exactly one 4 KiB
/// block — its header, body and CRC all live there — so clobbering one block at
/// a slot offset invalidates it (CRC/magic destroyed). Length-aware slots no
/// longer span a fixed multi-KiB region.
const SLOT_BYTES: usize = BLOCK_SIZE as usize;

fn make_pool(dir: &TempDir, names: &[&str]) -> Vec<PathBuf> {
    let mut raws = Vec::new();
    let mut paths = Vec::new();
    for n in names {
        let p = dir.path().join(n);
        raws.push(RawDevice::open_or_create(&p, PD_SIZE).unwrap());
        paths.push(p);
    }
    let _pool = Pool::create(raws, PoolConfig::default()).unwrap();
    paths
}

fn corrupt(path: &PathBuf, offset: u64, len: usize) {
    let raw = RawDevice::open(path).unwrap();
    let buf = vec![0xa5u8; len];
    raw.write_at(&buf, offset).unwrap();
    raw.sync().unwrap();
}

fn open_paths(paths: &[PathBuf]) -> Vec<RawDevice> {
    paths.iter().map(|p| RawDevice::open(p).unwrap()).collect()
}

#[test]
fn survives_head_slot_a_corruption() {
    let dir = TempDir::new().unwrap();
    let paths = make_pool(&dir, &["pd0", "pd1", "pd2"]);
    // Trash superblock head slot A on pd0.
    corrupt(&paths[0], SUPERBLOCK_SLOT_A_OFFSET, SLOT_BYTES);
    // Reopen — should fall back to head B / tail A / tail B.
    let pool = Pool::open(open_paths(&paths)).unwrap();
    assert_eq!(pool.pd_count(), 3);
}

#[test]
fn survives_head_slot_b_corruption() {
    let dir = TempDir::new().unwrap();
    let paths = make_pool(&dir, &["pd0", "pd1"]);
    corrupt(&paths[1], SUPERBLOCK_SLOT_B_OFFSET, SLOT_BYTES);
    let pool = Pool::open(open_paths(&paths)).unwrap();
    assert_eq!(pool.pd_count(), 2);
}

#[test]
fn survives_both_head_slots_via_tail_mirror() {
    let dir = TempDir::new().unwrap();
    let paths = make_pool(&dir, &["pd0", "pd1"]);
    corrupt(&paths[0], SUPERBLOCK_SLOT_A_OFFSET, SLOT_BYTES);
    corrupt(&paths[0], SUPERBLOCK_SLOT_B_OFFSET, SLOT_BYTES);
    let pool = Pool::open(open_paths(&paths)).unwrap();
    assert_eq!(pool.pd_count(), 2);
}

#[test]
fn fails_when_all_four_slots_dead() {
    let dir = TempDir::new().unwrap();
    let paths = make_pool(&dir, &["pd0"]);
    let pd_size = PD_SIZE;
    let tail_base = pd_size - PD_RESERVED_BYTES;
    corrupt(&paths[0], SUPERBLOCK_SLOT_A_OFFSET, SLOT_BYTES);
    corrupt(&paths[0], SUPERBLOCK_SLOT_B_OFFSET, SLOT_BYTES);
    corrupt(&paths[0], tail_base + SUPERBLOCK_SLOT_A_OFFSET, SLOT_BYTES);
    corrupt(&paths[0], tail_base + SUPERBLOCK_SLOT_B_OFFSET, SLOT_BYTES);
    let err = Pool::open(open_paths(&paths))
        .err()
        .expect("expected open to fail");
    assert!(format!("{}", err).contains("no valid superblock"));
}

/// Restamp every superblock slot on `path` as format `version`, CRC included,
/// so that only the version tells it apart from a current one.
fn restamp_version(path: &PathBuf, version: u32) {
    let raw = RawDevice::open(path).unwrap();
    let tail_base = PD_SIZE - PD_RESERVED_BYTES;
    for offset in [
        SUPERBLOCK_SLOT_A_OFFSET,
        SUPERBLOCK_SLOT_B_OFFSET,
        tail_base + SUPERBLOCK_SLOT_A_OFFSET,
        tail_base + SUPERBLOCK_SLOT_B_OFFSET,
    ] {
        let mut slot = vec![0u8; SLOT_BYTES];
        raw.read_at(&mut slot, offset).unwrap();
        slot[8..12].copy_from_slice(&version.to_le_bytes());
        let body_len = u32::from_le_bytes(slot[56..60].try_into().unwrap()) as usize;
        let crc_pos = 64 + body_len;
        let crc = crc32c::crc32c(&slot[..crc_pos]);
        slot[crc_pos..crc_pos + 4].copy_from_slice(&crc.to_le_bytes());
        raw.write_at(&slot, offset).unwrap();
    }
    raw.sync().unwrap();
}

/// A pool written by the previous format must be refused by name, not reported
/// as a blank disk (which invites `admit` / `init` over live data).
#[test]
fn previous_superblock_version_is_refused_with_a_clear_message() {
    let dir = TempDir::new().unwrap();
    let paths = make_pool(&dir, &["pd0", "pd1", "pd2"]);
    let current = make_pool(&dir, &["new0", "new1", "new2"]);
    for p in &paths {
        restamp_version(p, SUPERBLOCK_VERSION - 1);
    }
    let expect_refusal = |what: &str, err: String| {
        assert!(
            err.contains(&format!("superblock version {}", SUPERBLOCK_VERSION - 1))
                && err.contains("recreate the pool"),
            "{what}: {err}"
        );
    };

    expect_refusal(
        "open",
        Pool::open(open_paths(&paths)).err().unwrap().to_string(),
    );
    expect_refusal(
        "open_with_missing",
        Pool::open_with_missing(open_paths(&paths[..2]))
            .err()
            .unwrap()
            .to_string(),
    );
    expect_refusal(
        "device selection",
        ops::open_available_pool_devices(&paths)
            .err()
            .unwrap()
            .to_string(),
    );
    for probe in ops::probe_devices(&paths) {
        assert_eq!(probe.pool_id, None);
        expect_refusal("probe", probe.error.unwrap());
    }
    let pool = Pool::open(open_paths(&current)).unwrap();
    expect_refusal(
        "reintegrate",
        pool.reintegrate_wipe(RawDevice::open(&paths[0]).unwrap())
            .err()
            .unwrap()
            .to_string(),
    );
    drop(pool);

    // One stale disk among the current pool's disks is skipped, not fatal.
    let mut mixed = current.clone();
    mixed.push(paths[0].clone());
    let (raws, probes, _) = ops::open_available_pool_devices(&mixed).unwrap();
    assert_eq!(raws.len(), 3);
    expect_refusal("stale disk probe", probes[3].error.clone().unwrap());

    // One readable slot of the current version is still enough to open a PD.
    let one = make_pool(&dir, &["solo"]);
    let mut stale = vec![0u8; SLOT_BYTES];
    RawDevice::open(&paths[0])
        .unwrap()
        .read_at(&mut stale, SUPERBLOCK_SLOT_A_OFFSET)
        .unwrap();
    let raw = RawDevice::open(&one[0]).unwrap();
    raw.write_at(&stale, SUPERBLOCK_SLOT_A_OFFSET).unwrap();
    drop(raw);
    assert_eq!(Pool::open(open_paths(&one)).unwrap().pd_count(), 1);
}

#[test]
fn survives_bitmap_head_slot_corruption_via_tail() {
    let dir = TempDir::new().unwrap();
    let paths = make_pool(&dir, &["pd0", "pd1"]);
    // Trash both bitmap slots on the head of pd0 — must fall back to tail.
    corrupt(&paths[0], BITMAP_SLOT_A_OFFSET, BITMAP_SLOT_BYTES as usize);
    corrupt(&paths[0], BITMAP_SLOT_B_OFFSET, BITMAP_SLOT_BYTES as usize);
    let pool = Pool::open(open_paths(&paths)).unwrap();
    assert_eq!(pool.pd_count(), 2);
}

/// Regression: cross-PD `commit_manifest` loops in `create_ld` /
/// `commit_rebuild` aren't atomic. If one PD's commit lands but another
/// crashes / is delayed, the loaded LD list (best-view by gen) references
/// chunklets whose bitmap on the lagging PD still says Free → future
/// allocator can pick the same chunklet again. Pool::open should run a
/// forward bitmap reconciliation (mark every descriptor-referenced
/// chunklet Used).
#[test]
fn forward_reconciles_descriptor_to_bitmap_on_open() {
    let dir = TempDir::new().unwrap();
    let raws: Vec<_> = (0..4)
        .map(|i| {
            let p = dir.path().join(format!("pd{}", i));
            (p.clone(), RawDevice::open_or_create(&p, PD_SIZE).unwrap())
        })
        .collect();
    let paths: Vec<_> = raws.iter().map(|(p, _)| p.clone()).collect();
    let pool = Pool::create(
        raws.into_iter().map(|(_, r)| r).collect(),
        PoolConfig {
            spare_pct: 0,
            ..Default::default()
        },
    )
    .unwrap();
    let _ld = pool.create_ld(LdSpec::raid5(3, 1, 1, 0)).unwrap();

    // Pick a member, manually revert its bitmap entry to Free (simulate a
    // PD whose commit_manifest didn't land while best-view does).
    let desc = pool.list_lds().into_iter().next().unwrap();
    let target = desc.members[0];
    let pd = pool.pd(target.pd).unwrap();
    pd.commit_manifest(|_body, bitmap| bitmap.set(target.chunklet_index, ChunkletState::Free))
        .unwrap();
    {
        let (_, bitmap, _) = pd.snapshot();
        assert_eq!(
            bitmap.get(target.chunklet_index).unwrap(),
            ChunkletState::Free
        );
    }

    // Release the borrowed PD handle before dropping the pool — otherwise its
    // fd (and the pool's exclusive flock) outlives `pool` and the reopen below
    // would be rejected as still-held.
    drop(pd);
    drop(pool);

    let raws: Vec<_> = paths.iter().map(|p| RawDevice::open(p).unwrap()).collect();
    let pool2 = Pool::open(raws).unwrap();
    assert_eq!(
        pool2.last_reconciliation_count(),
        1,
        "expected forward reconcile to fix one bitmap entry"
    );
    let pd2 = pool2.pd(target.pd).unwrap();
    let (_, bitmap, _) = pd2.snapshot();
    assert_eq!(
        bitmap.get(target.chunklet_index).unwrap(),
        ChunkletState::Used,
        "reconciliation must restore Used mark for descriptor-referenced chunklet"
    );
}

#[test]
fn commit_rotates_to_inactive_slot() {
    // After init, gen=1 lives in slot A. Commit once: gen=2 should land in
    // slot B without touching slot A. Verify by reading slot A directly.
    let dir = TempDir::new().unwrap();
    let paths = make_pool(&dir, &["pd0"]);

    // Read & remember the slot A bytes before commit.
    let raw_pre = RawDevice::open(&paths[0]).unwrap();
    let mut a_pre = AlignedBuf::new(SLOT_BYTES).unwrap();
    raw_pre
        .read_at(a_pre.as_mut_slice(), SUPERBLOCK_SLOT_A_OFFSET)
        .unwrap();
    let a_pre_bytes = a_pre.as_slice().to_vec();
    drop(raw_pre);

    // Reopen as a Pool, do one manifest commit on the only PD, then re-read.
    let pool = Pool::open(open_paths(&paths)).unwrap();
    let info = pool.list_pds()[0].clone();
    let pd = pool.pd(info.pd_id).unwrap();
    pd.commit_manifest(|_, _| Ok(())).unwrap();
    // Drop the borrowed PD handle before the pool so its fd/flock is released
    // and the direct re-read + reopen below can take the device.
    drop(pd);
    drop(pool);

    let raw_post = RawDevice::open(&paths[0]).unwrap();
    let mut a_post = AlignedBuf::new(SLOT_BYTES).unwrap();
    raw_post
        .read_at(a_post.as_mut_slice(), SUPERBLOCK_SLOT_A_OFFSET)
        .unwrap();
    assert_eq!(
        a_post.as_slice(),
        &a_pre_bytes[..],
        "commit must not touch the active slot"
    );

    // Reopen and verify gen=2 is what's loaded.
    let pool2 = Pool::open(open_paths(&paths)).unwrap();
    let info2 = pool2.list_pds()[0].clone();
    assert_eq!(info2.manifest_gen, 2);
}
