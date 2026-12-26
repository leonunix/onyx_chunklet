//! Discarding what is free inside of an LD.
//!
//! In a pool that is one big LD, nearly all the space that nobody uses is in there, and only
//! the one who keeps data in the LD knows where. Whole stripes only, on all members: their
//! parity is then that of zeros, which is what they read as. A disk that reads as anything
//! else (`PhysicalDisk::gives_zeros`) must not take part. Nor does an LD that has lost
//! members or that a rebuild or a move runs on, for that takes its data from the others.
//!
//! After a crash in between, the parity of a stripe can be wrong, as after one in a write. The
//! next open has to look at all that one call was given, which had better not be much.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::error::{ChunkletError, ChunkletResult};
use crate::ld::compute_strip_bytes;
use crate::ld::descriptor::LdDescriptor;
use crate::pd::PhysicalDisk;
use crate::pool::{resync, Pool};
use crate::types::{LdId, LdMember, CHUNKLET_HEADER_BYTES, CHUNKLET_SIZE};

/// The same stripes of all chunklets of a set, first and past the last.
#[derive(Debug, PartialEq, Eq)]
struct SetRange {
    set_idx: usize,
    stripes: (u64, u64),
}

/// Where the data of an LD is, the same for all levels.
struct Layout {
    strip: u64,
    /// Data of one stripe.
    stripe: u64,
    row_size: u64,
    /// Data stripes of one row.
    row_stripes: u64,
    rows: u64,
}

impl Layout {
    fn of(desc: &LdDescriptor) -> ChunkletResult<Self> {
        let strip = compute_strip_bytes(desc.strip_size_log2)?;
        let set_size = desc.set_size as usize;
        let row_size = desc.row_size as u64;
        let data_chunklets = match desc.raid_level {
            crate::RaidLevel::Mirror => 1,
            level => set_size - level.tolerance(set_size),
        };
        Ok(Self {
            strip,
            stripe: strip * data_chunklets as u64,
            row_size,
            row_stripes: (CHUNKLET_SIZE - CHUNKLET_HEADER_BYTES) / strip * row_size,
            rows: desc.num_rows as u64,
        })
    }

    /// The parts of the sets that `len` bytes at `offset` are in.
    fn sets_of(&self, offset: u64, len: u64, out: &mut Vec<SetRange>) -> ChunkletResult<()> {
        let end = offset.checked_add(len).filter(|end| {
            offset % self.stripe == 0
                && end % self.stripe == 0
                && *end <= self.rows * self.row_stripes * self.stripe
        });
        let end = end.ok_or_else(|| {
            ChunkletError::Invariant(format!("{len} bytes at {offset} are not stripes of the LD"))
        })?;
        let (mut at, end) = (offset / self.stripe, end / self.stripe);
        while at < end {
            let row = at / self.row_stripes;
            let row_end = end.min((row + 1) * self.row_stripes);
            let (first, last) = (at % self.row_stripes, row_end - row * self.row_stripes);
            for set in 0..self.row_size {
                let up_to = |stripes: u64| (stripes + self.row_size - 1 - set) / self.row_size;
                let stripes = (up_to(first), up_to(last));
                if stripes.0 < stripes.1 {
                    let set_idx = (row * self.row_size + set) as usize;
                    out.push(SetRange { set_idx, stripes });
                }
            }
            at = row_end;
        }
        Ok(())
    }
}

impl Pool {
    /// Tell the disks that nobody needs `ranges` (offset and length) of the LD any more. They
    /// must be whole stripes, and until this returns the caller leaves them alone. They read
    /// as zeros after `true`. `false`: nothing was done, this LD or its disks are not in the
    /// state for it now. After an error some of it may be done.
    ///
    /// All the disks work at the same time. A range takes each about 0.1 ms whatever its
    /// length, so many short ones are a waste.
    pub fn discard_in_ld(&self, ld_id: LdId, ranges: &[(u64, u64)]) -> ChunkletResult<bool> {
        let not_found = || ChunkletError::Invariant(format!("LD {ld_id} not found"));
        let runtime = self.state.read().ld_runtime.get(&ld_id).cloned().ok_or_else(not_found)?;
        // The members and what runs on the LD change under `io_lock.write()`.
        let _io = runtime.io_lock.read();
        let desc = self.find_ld(ld_id).ok_or_else(not_found)?;
        let layout = Layout::of(&desc)?;
        let mut parts = Vec::new();
        for (offset, len) in ranges {
            layout.sets_of(*offset, *len, &mut parts)?;
        }
        if runtime.rebuild.read().is_some() {
            return Ok(false);
        }
        let mut keys = Vec::new();
        for part in &parts {
            let set = (part.set_idx as u64) << 32;
            keys.extend((part.stripes.0..part.stripes.1).map(|stripe| set | stripe));
        }
        // Not next to a scrub, nor to a write that leaves out a disk from now on.
        let _stripes = runtime.stripe_locks.write_keys(&keys);
        let Some(work) = self.pieces_by_disk(&desc, &layout, &parts) else {
            return Ok(false);
        };
        // The other levels have no parity.
        let recorded = if resync::has_parity(&desc) { &keys[..] } else { &[] };
        let pds = self.pds_of_set(&desc, parts.first().map_or(0, |part| part.set_idx));
        let intent = runtime.faults.intents.begin(&desc, pds, recorded)?;
        let done = PhysicalDisk::discard_parts(&work);
        runtime.faults.note_parity(recorded, intent, done).map(|()| true)
    }

    /// Chunklet, offset and length of what each disk is to discard. `None` if one of the
    /// members is lost or its disk is not to be asked.
    #[allow(clippy::type_complexity)]
    fn pieces_by_disk(
        &self,
        desc: &LdDescriptor,
        layout: &Layout,
        parts: &[SetRange],
    ) -> Option<Vec<(Arc<PhysicalDisk>, Vec<(u32, u64, u64)>)>> {
        let set_size = desc.set_size as usize;
        let mut work = BTreeMap::new();
        for part in parts {
            let (first, end) = part.stripes;
            let set: &[LdMember] = &desc.members[part.set_idx * set_size..][..set_size];
            for member in set {
                if self.is_lost(member) {
                    return None;
                }
                let pd = self.pd(member.pd).filter(|pd| pd.gives_zeros())?;
                let (_, pieces) = work.entry(member.pd).or_insert_with(|| (pd, Vec::new()));
                let len = (end - first) * layout.strip;
                pieces.push((member.chunklet_index, first * layout.strip, len));
            }
        }
        Some(work.into_values().collect())
    }
}

#[cfg(test)]
mod tests {
    use std::os::fd::AsRawFd;

    use super::*;
    use crate::io::RawDevice;
    use crate::ld::LogicalDisk;
    use crate::pool::{LdSpec, PoolConfig};
    use rand::rngs::StdRng;
    use rand::{Rng, RngCore, SeedableRng};
    use tempfile::TempDir;

    const MIB: u64 = 1 << 20;
    const USER: u64 = CHUNKLET_SIZE - CHUNKLET_HEADER_BYTES;

    fn device(dir: &TempDir, name: &str) -> RawDevice {
        RawDevice::open_or_create(&dir.path().join(name), 6 << 30).unwrap()
    }

    fn make_pool(dir: &TempDir) -> Arc<Pool> {
        let devices = (0..7).map(|i| device(dir, &format!("pd{i}"))).collect();
        let pool = Pool::create(devices, PoolConfig::default()).unwrap();
        pool.discard_unused(|| true);
        pool
    }

    /// Some data of an LD, and a copy of it.
    struct Data {
        ld: Arc<dyn LogicalDisk>,
        at: u64,
        copy: Vec<u8>,
    }

    impl Data {
        /// At the seam of two rows.
        fn write(pool: &Pool, id: LdId, stripe: u64) -> Self {
            let ld = pool.open_ld(id).unwrap();
            let mut copy = vec![0; (120 * stripe) as usize];
            StdRng::seed_from_u64(stripe).fill_bytes(&mut copy);
            let at = ld.capacity_bytes() / 2 - 61 * stripe;
            ld.write_at(at, &copy).unwrap();
            Self { ld, at, copy }
        }

        fn part(&mut self, offset: u64, len: u64) -> &mut [u8] {
            &mut self.copy[(offset - self.at) as usize..][..len as usize]
        }

        fn assert_intact(&self, pool: &Pool) {
            let mut got = vec![1; self.copy.len()];
            let ld = pool.open_ld(self.ld.id()).unwrap();
            ld.read_at(self.at, &mut got).unwrap();
            let wrong = got.chunks(4096).zip(self.copy.chunks(4096)).position(|(a, b)| a != b);
            assert_eq!(wrong, None, "of {} blocks", got.len() / 4096);
        }
    }

    fn stripe_of(pool: &Pool, id: LdId) -> u64 {
        Layout::of(&pool.find_ld(id).unwrap()).unwrap().stripe
    }

    fn make_read_only(pd: &PhysicalDisk) {
        let read_only = std::fs::File::open(pd.path()).unwrap();
        // SAFETY: both descriptors are open, and `pd` owns the replaced one.
        assert!(unsafe { libc::dup2(read_only.as_raw_fd(), pd.raw_fd()) } >= 0);
    }

    #[test]
    fn what_is_discarded_reads_as_zeros_and_the_rest_stays() {
        let specs = [
            LdSpec::plain(2),
            LdSpec::raid0(3, 2, 14),
            LdSpec::mirror(2, 1, 2, 0),
            LdSpec::mirror(2, 3, 2, 0),
            LdSpec::raid5(3, 1, 2, 0),
            LdSpec::raid6(3, 1, 2, 14),
            LdSpec::raid6(2, 3, 2, 0),
        ];
        std::thread::scope(|s| {
            for (i, spec) in specs.into_iter().enumerate() {
                s.spawn(move || {
                    let dir = TempDir::new().unwrap();
                    let pool = make_pool(&dir);
                    let set_size = spec.set_size as usize;
                    let tolerance = spec.raid_level.tolerance(set_size);
                    let id = pool.create_ld(spec).unwrap();
                    let stripe = stripe_of(&pool, id);
                    let mut data = Data::write(&pool, id, stripe);
                    let mut rng = StdRng::seed_from_u64(i as u64);
                    for _ in 0..30 {
                        let mut ranges = Vec::new();
                        let mut next = data.at;
                        while next < data.at + data.copy.len() as u64 {
                            let left = (data.at + data.copy.len() as u64 - next) / stripe;
                            let skip = rng.gen_range(0..20.min(left) + 1) * stripe;
                            let len = rng.gen_range(0..9.min(left - skip / stripe) + 1) * stripe;
                            data.part(next + skip, len).fill(0);
                            ranges.push((next + skip, len));
                            next += skip + len.max(stripe);
                        }
                        assert!(pool.discard_in_ld(id, &ranges).unwrap());
                        data.assert_intact(&pool);
                        // Of any size, so that some take the old parity for the new one.
                        let blocks = data.copy.len() as u64 / 4096;
                        for _ in 0..40 {
                            let len = rng.gen_range(1..7u64);
                            let offset = data.at + rng.gen_range(0..blocks - len) * 4096;
                            rng.fill_bytes(data.part(offset, len * 4096));
                            let new = data.part(offset, len * 4096).to_vec();
                            data.ld.write_at(offset, &new).unwrap();
                        }
                    }
                    assert!(pool.scrub_ld(id).unwrap().mismatches.is_empty());
                    for _ in 0..tolerance {
                        let gone = pool.find_ld(id).unwrap().members;
                        let gone = gone.iter().find(|m| !pool.is_lost(m)).unwrap().pd;
                        pool.mark_pd_failed(gone).unwrap();
                        data.assert_intact(&pool);
                        assert!(!pool.discard_in_ld(id, &[(data.at, 60 * stripe)]).unwrap());
                    }
                });
            }
        });
    }

    #[test]
    fn only_whole_stripes_of_the_ld_are_taken() {
        let dir = TempDir::new().unwrap();
        let pool = make_pool(&dir);
        let id = pool.create_ld(LdSpec::raid6(4, 1, 1, 0)).unwrap();
        let end = 4 * USER;
        let stripe = 4 * 4096;
        let discard = |offset, len| pool.discard_in_ld(id, &[(0, stripe), (offset, len)]);
        for (offset, len) in [(4096, stripe), (stripe, 4096), (end, stripe), (u64::MAX - 1, 2)] {
            assert!(discard(offset, len).is_err(), "{len} at {offset}");
        }
        assert!(discard(end - stripe, stripe).unwrap());
        assert!(discard(0, 0).unwrap());
        assert!(pool.discard_in_ld(LdId::new_v4(), &[(0, stripe)]).is_err());
    }

    #[test]
    fn a_stripe_is_in_one_set_of_its_row() {
        let layout = Layout { strip: 4096, stripe: 8192, row_size: 3, row_stripes: 30, rows: 2 };
        let sets_of = |first: u64, stripes: u64| {
            let mut out = Vec::new();
            layout.sets_of(first * 8192, stripes * 8192, &mut out).unwrap();
            out.into_iter().map(|r| (r.set_idx, r.stripes)).collect::<Vec<_>>()
        };
        assert_eq!(sets_of(4, 1), [(1, (1, 2))]);
        assert_eq!(sets_of(4, 4), [(0, (2, 3)), (1, (1, 3)), (2, (1, 2))]);
        assert_eq!(sets_of(29, 2), [(2, (9, 10)), (3, (0, 1))]);
        let all = [(0, (0, 10)), (1, (0, 10)), (2, (0, 10)), (3, (0, 10)), (4, (0, 10)), (5, (0, 10))];
        assert_eq!(sets_of(0, 60), all);
    }

    /// The parity of a stripe that is only half discarded is wrong.
    #[test]
    fn after_an_error_the_parity_is_computed_from_all_of_the_data() {
        let dir = TempDir::new().unwrap();
        let pool = make_pool(&dir);
        let id = pool.create_ld(LdSpec::raid6(5, 1, 2, 0)).unwrap();
        let stripe = stripe_of(&pool, id);
        let mut data = Data::write(&pool, id, stripe);
        let members = pool.find_ld(id).unwrap().members;
        let pds: Vec<_> = members[..3].iter().map(|m| pool.pd(m.pd).unwrap()).collect();
        let writable = std::fs::OpenOptions::new().read(true).write(true).open(pds[0].path());
        make_read_only(&pds[0]);
        let at = data.at + 10 * stripe;
        pool.discard_in_ld(id, &[(at, 4 * stripe)]).unwrap_err();
        assert!(!pool.discard_in_ld(id, &[(at, 4 * stripe)]).unwrap(), "asked again");
        // The disk is back. Of the stripe it kept what the others have not.
        // SAFETY: as in `make_read_only`.
        assert!(unsafe { libc::dup2(writable.unwrap().as_raw_fd(), pds[0].raw_fd()) } >= 0);
        let mut now = vec![0; 4 * stripe as usize];
        data.ld.read_at(at, &mut now).unwrap();
        data.part(at, 4 * stripe).copy_from_slice(&now);
        for i in 0..4 {
            let offset = at + i * stripe + 4096;
            data.part(offset, 4096).fill(9);
            data.ld.write_at(offset, &[9; 4096]).unwrap();
        }
        for pd in &pds[1..] {
            pool.mark_pd_failed(pd.pd_id()).unwrap();
            data.assert_intact(&pool);
        }
    }

    #[test]
    fn it_waits_until_a_rebuild_is_over() {
        let dir = TempDir::new().unwrap();
        let pool = make_pool(&dir);
        let id = pool.create_ld(LdSpec::raid6(3, 1, 2, 0)).unwrap();
        let stripe = stripe_of(&pool, id);
        let mut data = Data::write(&pool, id, stripe);
        let gone = pool.find_ld(id).unwrap().members[0].pd;
        pool.mark_pd_failed(gone).unwrap();
        let discard = || pool.discard_in_ld(id, &[(data.at, 20 * stripe)]).unwrap();
        assert!(!discard());
        std::thread::scope(|s| {
            let rebuild = s.spawn(|| pool.rebuild_ld(id).unwrap());
            while !rebuild.is_finished() && !discard() {}
            rebuild.join().unwrap();
        });
        assert!(discard());
        data.part(data.at, 20 * stripe).fill(0);
        data.assert_intact(&pool);
        assert!(pool.scrub_ld(id).unwrap().mismatches.is_empty());
    }

    #[test]
    fn a_disk_that_was_not_tried_is_not_asked() {
        let dir = TempDir::new().unwrap();
        let pool = make_pool(&dir);
        let id = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
        assert!(pool.discard_in_ld(id, &[(0, MIB)]).unwrap());
        drop(pool);
        let devices = (0..7).map(|i| device(&dir, &format!("pd{i}"))).collect();
        let pool = Pool::open(devices).unwrap();
        assert!(!pool.discard_in_ld(id, &[(0, MIB)]).unwrap());
        pool.discard_unused(|| true);
        assert!(pool.discard_in_ld(id, &[(0, MIB)]).unwrap());
    }
}
