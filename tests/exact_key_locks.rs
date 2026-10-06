//! Exact key locks (`Pool::set_exact_key_locks`) on a live RAID6 LD: the switch
//! round-trips, neighbouring writes stop excluding each other, and concurrent
//! IO under exact locks stays byte-correct — including two writers that share
//! one stripe, which only the inner (stripe) table can serialize.

use std::sync::Arc;
use std::thread;

use onyx_chunklet::io::RawDevice;
use onyx_chunklet::pool::LdSpec;
use onyx_chunklet::types::{LdId, BLOCK_SIZE};
use onyx_chunklet::LogicalDisk;
use onyx_chunklet::{Pool, PoolConfig};
use tempfile::TempDir;

const PD_SIZE: u64 = 4 * 1024 * 1024 * 1024;
const BLOCK: usize = BLOCK_SIZE as usize;

fn raid6(dir: &TempDir) -> (Arc<Pool>, LdId, Arc<dyn LogicalDisk>) {
    let devices = (0..5)
        .map(|i| RawDevice::open_or_create(&dir.path().join(format!("pd{i}")), PD_SIZE).unwrap())
        .collect();
    let pool = Pool::create(
        devices,
        PoolConfig {
            spare_pct: 0,
            ..Default::default()
        },
    )
    .unwrap();
    // 3 data + 2 parity, 4 KiB strips: a stripe is 3 blocks.
    let id = pool.create_ld(LdSpec::raid6(3, 1, 1, 0)).unwrap();
    let ld = pool.open_ld(id).unwrap();
    (pool, id, ld)
}

fn block_of(tag: u8, idx: usize) -> Vec<u8> {
    (0..BLOCK)
        .map(|i| tag ^ ((idx * 31 + i) % 251) as u8)
        .collect()
}

#[test]
fn the_switch_round_trips_and_reports_the_mode() {
    let dir = TempDir::new().unwrap();
    let (pool, id, _ld) = raid6(&dir);
    assert_eq!(pool.set_exact_key_locks(id, true), Some(false));
    let (range, stripe) = pool.lock_contention_of(id).unwrap();
    assert!(range.exact_mode && stripe.exact_mode);
    assert_eq!(pool.set_exact_key_locks(id, false), Some(true));
    let (range, stripe) = pool.lock_contention_of(id).unwrap();
    assert!(!range.exact_mode && !stripe.exact_mode);
    assert_eq!(pool.set_exact_key_locks(LdId::new_v4(), true), None);
}

/// Thread `t` writes blocks `t + k * stride` in `write_many_at` batches. With
/// `stride` a multiple of the stripe width the threads own whole stripes;
/// otherwise neighbouring threads share every stripe.
fn interleaved_writers(ld: &Arc<dyn LogicalDisk>, threads: usize, stride_blocks: usize) -> usize {
    const ROUNDS: usize = 40;
    const OPS: usize = 24;
    thread::scope(|scope| {
        for t in 0..threads {
            let ld = ld.clone();
            scope.spawn(move || {
                for round in 0..ROUNDS {
                    let bufs: Vec<(u64, Vec<u8>)> = (0..OPS)
                        .map(|k| {
                            let blk = blk_of(t, k, threads, stride_blocks);
                            ((blk * BLOCK) as u64, block_of(round as u8, blk))
                        })
                        .collect();
                    let ops: Vec<(u64, &[u8])> =
                        bufs.iter().map(|(off, b)| (*off, b.as_slice())).collect();
                    ld.write_many_at(&ops).unwrap();
                }
            });
        }
    });
    ROUNDS
}

/// Block written by thread `t`'s `k`-th op: whole stripes per thread when
/// `stride_blocks` is the stripe width, one block per thread per stripe when 1.
fn blk_of(t: usize, k: usize, threads: usize, stride_blocks: usize) -> usize {
    let group = k / stride_blocks;
    let within = k % stride_blocks;
    (group * threads + t) * stride_blocks + within
}

fn assert_last_writes_and_parity(
    pool: &Pool,
    id: LdId,
    ld: &Arc<dyn LogicalDisk>,
    threads: usize,
    stride: usize,
    rounds: usize,
) {
    let blocks: Vec<usize> = (0..threads)
        .flat_map(|t| (0..24).map(move |k| blk_of(t, k, threads, stride)))
        .collect();
    let total = blocks.iter().max().unwrap() + 1;
    let mut got = vec![0u8; total * BLOCK];
    ld.read_at(0, &mut got).unwrap();
    for &blk in &blocks {
        assert_eq!(
            &got[blk * BLOCK..(blk + 1) * BLOCK],
            block_of((rounds - 1) as u8, blk).as_slice(),
            "block {blk} lost its last write"
        );
    }
    // Parity must agree with the data: fail one member and reconstruct.
    let desc = pool.find_ld(id).unwrap();
    pool.pd(desc.members[0].pd).unwrap().set_read_faulting(true);
    let mut degraded = vec![0u8; total * BLOCK];
    ld.read_at(0, &mut degraded).unwrap();
    pool.pd(desc.members[0].pd)
        .unwrap()
        .set_read_faulting(false);
    assert_eq!(degraded, got, "parity diverged from data under exact locks");
}

/// Writers that own whole stripes interleave at stripe granularity — hashed,
/// they would share lock buckets (group shift 10 = 1024 stripes); exact, they
/// must never wait on either table.
#[test]
fn stripe_disjoint_writers_never_wait_under_exact_locks() {
    const THREADS: usize = 6;
    let dir = TempDir::new().unwrap();
    let (pool, id, ld) = raid6(&dir);
    let stripe_blocks = ld.strip_size() / BLOCK;
    // Control: hashed, the same traffic waits on same-group holders.
    interleaved_writers(&ld, THREADS, stripe_blocks);
    let (hashed, _) = pool.lock_contention_of(id).unwrap();
    assert!(
        hashed.same_group > 0,
        "the hashed control must show grouping waits"
    );

    pool.set_exact_key_locks(id, true);
    let rounds = interleaved_writers(&ld, THREADS, stripe_blocks);
    let (range, stripe) = pool.lock_contention_of(id).unwrap();
    assert_eq!((range.exact_waits, stripe.exact_waits), (0, 0));
    assert_eq!(
        range.write_calls - hashed.write_calls,
        (THREADS * rounds) as u64
    );
    assert_last_writes_and_parity(&pool, id, &ld, THREADS, stripe_blocks, rounds);
}

/// Writers that share EVERY stripe (one block each per stripe): the exact
/// tables must serialize them — partial-stripe parity updates race otherwise —
/// and every block and the parity must come out right.
#[test]
fn stripe_sharing_writers_serialize_and_stay_correct_under_exact_locks() {
    const THREADS: usize = 6;
    let dir = TempDir::new().unwrap();
    let (pool, id, ld) = raid6(&dir);
    pool.set_exact_key_locks(id, true);
    let rounds = interleaved_writers(&ld, THREADS, 1);
    let (range, _) = pool.lock_contention_of(id).unwrap();
    assert!(range.exact_waits > 0, "shared stripes must have serialized");
    assert_last_writes_and_parity(&pool, id, &ld, THREADS, 1, rounds);
}
