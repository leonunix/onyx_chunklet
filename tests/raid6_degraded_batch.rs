//! `write_many_at` of a RAID6 LD that lost members: every surviving strip holds what it
//! should, and the batch stays one submit.

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use onyx_chunklet::error::ChunkletResult;
use onyx_chunklet::io::{IoBackend, StripRead, StripWrite};
use onyx_chunklet::ld::gf256::{g_pow, mul};
use onyx_chunklet::ld::raid6::LdRaid6;
use onyx_chunklet::pool::LdSpec;
use onyx_chunklet::types::BLOCK_SIZE;
use onyx_chunklet::{LogicalDisk, PdId, PhysicalDisk, Pool};
use rand::{rngs::StdRng, Rng, SeedableRng};
use tempfile::TempDir;

use common::{make_pool, pattern};

const BLOCK: usize = BLOCK_SIZE as usize;
const DATA: usize = 4;
const ROWS: usize = 2;
const STRIPES: usize = 6;

struct Counting {
    inner: Arc<dyn IoBackend>,
    reads: AtomicUsize,
    writes: AtomicUsize,
}

impl IoBackend for Counting {
    fn name(&self) -> &'static str {
        "counting"
    }

    fn submit_reads(&self, ops: &mut [StripRead<'_>]) -> ChunkletResult<()> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.inner.submit_reads(ops)
    }

    fn submit_writes_detailed(&self, ops: &[StripWrite<'_>]) -> Vec<ChunkletResult<()>> {
        self.writes.fetch_add(1, Ordering::Relaxed);
        self.inner.submit_writes_detailed(ops)
    }
}

/// Each position of the set, and each two of them.
fn lost_members() -> Vec<Vec<usize>> {
    let n = DATA + 2;
    let pairs = (0..n).flat_map(|a| (a + 1..n).map(move |b| vec![a, b]));
    (0..n).map(|a| vec![a]).chain(pairs).collect()
}

/// Ranges that do not overlap: whole stripes, and pieces with gaps between them.
fn some_ranges(rng: &mut StdRng, len: usize, stripe: usize) -> Vec<(usize, usize)> {
    let mut ranges = Vec::new();
    let mut at = 0;
    while at < len {
        let most = (len - at).min(2 * stripe) / BLOCK;
        let len = if at % stripe == 0 && rng.gen_bool(0.3) {
            stripe
        } else {
            rng.gen_range(1..=most) * BLOCK
        };
        if rng.gen_bool(0.6) {
            ranges.push((at, at + len));
        }
        at += len;
    }
    ranges
}

/// The strips that hold the stripe `data`, with P and Q.
fn strips(data: &[u8], strip: usize) -> Vec<Vec<u8>> {
    let mut strips: Vec<Vec<u8>> = data.chunks(strip).map(|strip| strip.to_vec()).collect();
    let (mut p, mut q) = (vec![0u8; strip], vec![0u8; strip]);
    for (pos, data) in strips.iter().enumerate() {
        for i in 0..strip {
            p[i] ^= data[i];
            q[i] ^= mul(g_pow(pos), data[i]);
        }
    }
    strips.extend([p, q]);
    strips
}

fn check(pool: &Pool, ld: &LdRaid6, lost: &[usize], rows: &[Vec<u8>], strip: usize) {
    let desc = ld.descriptor();
    for (row, data) in rows.iter().enumerate() {
        for (stripe, data) in data.chunks(DATA * strip).enumerate() {
            for (pos, want) in strips(data, strip).iter().enumerate() {
                let m = &desc.members[row * (DATA + 2) + pos];
                if lost.iter().any(|pos| desc.members[*pos].pd == m.pd) {
                    continue;
                }
                let mut got = vec![0u8; strip];
                let off = (stripe * strip) as u64;
                let pd = pool.pd(m.pd).unwrap();
                pd.read_chunklet_user(m.chunklet_index, off, &mut got).unwrap();
                assert!(got == *want, "{lost:?}: row {row} stripe {stripe} member {pos}");
            }
        }
        let mut got = vec![0u8; data.len()];
        ld.read_at(row as u64 * ld.capacity_bytes() / ROWS as u64, &mut got).unwrap();
        assert!(got == *data, "{lost:?}: row {row} reads other data");
    }
}

/// The PDs with some members of the first set fail. The second set can be on them too,
/// with others.
fn write_batches(strip_log2: u8) {
    let dir = TempDir::new().unwrap();
    let (pool, _) = make_pool(&dir, DATA + 4);
    let id = pool.create_ld(LdSpec::raid6(DATA as u8, 1, ROWS as u16, strip_log2)).unwrap();
    let desc = pool.find_ld(id).unwrap();
    let inner = pool.pd(desc.members[0].pd).unwrap().backend();
    let counting = Arc::new(Counting {
        inner,
        reads: AtomicUsize::new(0),
        writes: AtomicUsize::new(0),
    });
    let pds: BTreeMap<PdId, Arc<PhysicalDisk>> = pool
        .list_pds()
        .iter()
        .map(|pd| (pd.pd_id, pool.pd(pd.pd_id).unwrap()))
        .collect();
    let strip = BLOCK.max(1 << strip_log2);
    let mut rng = StdRng::seed_from_u64(strip_log2 as u64);
    for lost in lost_members() {
        let mut there = pds.clone();
        lost.iter().for_each(|pos| drop(there.remove(&desc.members[*pos].pd)));
        let healthy = LdRaid6::open(desc.clone(), &pds).unwrap();
        let ld = LdRaid6::open(desc.clone(), &there).unwrap();
        let row_bytes = ld.capacity_bytes() / ROWS as u64;
        let len = STRIPES * DATA * strip;
        let mut rows: Vec<Vec<u8>> = (0..ROWS).map(|_| pattern(rng.gen(), len, 0)).collect();
        for (row, data) in rows.iter().enumerate() {
            healthy.write_at(row as u64 * row_bytes, data).unwrap();
        }
        pds.values().for_each(|pd| pd.set_backend(counting.clone()));
        for _ in 0..12 {
            let mut ops: Vec<(u64, Vec<u8>)> = Vec::new();
            for (row, data) in rows.iter_mut().enumerate() {
                for (from, to) in some_ranges(&mut rng, len, DATA * strip) {
                    let new = pattern(rng.gen(), to - from, 0);
                    data[from..to].copy_from_slice(&new);
                    ops.push((row as u64 * row_bytes + from as u64, new));
                }
            }
            let ops: Vec<(u64, &[u8])> = ops.iter().map(|(at, new)| (*at, &new[..])).collect();
            let before = [&counting.reads, &counting.writes].map(|n| n.load(Ordering::Relaxed));
            ld.write_many_at(&ops).unwrap();
            let after = [&counting.reads, &counting.writes].map(|n| n.load(Ordering::Relaxed));
            assert!(after[0] <= before[0] + 1 && after[1] <= before[1] + 1, "{lost:?}");
        }
        pds.values().for_each(|pd| pd.set_backend(counting.inner.clone()));
        check(&pool, &ld, &lost, &rows, strip);
    }
}

#[test]
fn batches_on_a_degraded_ld_of_small_strips() {
    write_batches(12);
}

#[test]
fn batches_on_a_degraded_ld_of_large_strips() {
    write_batches(14);
}
