//! A crash in the middle of writes to a RAID5/6 LD, and what the next open makes of it.
//!
//! `CRASH_SEED=<n>` begins with another seed, `CRASH_ROUNDS=<n>` crashes so many times.

use std::collections::{BTreeMap, BTreeSet};
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use parking_lot::Mutex;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, RngCore, SeedableRng};
use tempfile::TempDir;

use crate::error::{ChunkletError, ChunkletResult};
use crate::io::{IoBackend, RawDevice, StripRead, StripWrite};
use crate::ld::descriptor::LdDescriptor;
use crate::ld::intent::SLOTS;
use crate::ld::{compute_strip_bytes, LdRaid5, LdRaid6, LogicalDisk};
use crate::pd::{crash_point, PhysicalDisk};
use crate::pool::resync::parity_to_write;
use crate::pool::{LdSpec, Pool, PoolConfig, ResyncReport};
use crate::types::{LdId, PdId, RaidLevel};

const BLOCK: usize = 4096;
const SECTOR: usize = 512;
const PD_SIZE: u64 = 10 << 30;
const ROWS: usize = 2;
/// That are written to, at the start of each row.
const STRIPES: usize = 24;
const WRITERS: usize = 4;

/// Writes the strips of a batch in any order. After some of them the power is off: the one
/// before is cut short, and whoever does IO from then on is gone, as after a crash. The writers
/// have to call [`crash_point::before_each`] for the commits of the pool's lists.
struct PowerCut {
    inner: Arc<dyn IoBackend>,
    /// How many writes are left.
    state: Mutex<(StdRng, usize)>,
    /// These PDs fail all writes of data.
    broken: Mutex<BTreeSet<PdId>>,
    /// `broken` from when so few writes are left.
    breaks: (usize, BTreeSet<PdId>),
    is_off: AtomicBool,
}

struct PowerIsOff;

impl PowerCut {
    fn install(pool: &Pool, seed: u64, writes: usize) -> Arc<Self> {
        Self::install_with(pool, seed, writes, (0, BTreeSet::new()))
    }

    fn install_with(
        pool: &Pool,
        seed: u64,
        writes: usize,
        breaks: (usize, BTreeSet<PdId>),
    ) -> Arc<Self> {
        let pds: Vec<_> = pool.state.read().pds.values().cloned().collect();
        let this = Arc::new(Self {
            inner: pds[0].backend(),
            state: Mutex::new((StdRng::seed_from_u64(seed), writes)),
            broken: Mutex::default(),
            breaks,
            is_off: AtomicBool::new(false),
        });
        pds.iter().for_each(|pd| pd.set_backend(this.clone()));
        this
    }

    fn check(&self) {
        if self.is_off.load(Ordering::SeqCst) {
            resume_unwind(Box::new(PowerIsOff));
        }
    }

    /// The power can go off before this one too, most of all when it is about a broken disk.
    fn commit(&self) {
        self.check();
        let (rng, left) = &mut *self.state.lock();
        *left = left.saturating_sub(1);
        if *left == 0 || !self.broken.lock().is_empty() && rng.gen_bool(0.1) {
            self.is_off.store(true, Ordering::SeqCst);
            self.check();
        }
    }

    fn write(&self, op: &StripWrite<'_>) -> ChunkletResult<()> {
        self.check();
        if !self.breaks.1.is_empty() && self.state.lock().1 <= self.breaks.0 {
            self.broken.lock().extend(&self.breaks.1);
        }
        if self.broken.lock().contains(&op.pd.pd_id()) {
            return Err(ChunkletError::Io(std::io::Error::other("broken")));
        }
        let len = {
            let (rng, left) = &mut *self.state.lock();
            *left = left.saturating_sub(1);
            match *left {
                0 => rng.gen_range(0..=op.data.len() / SECTOR) * SECTOR,
                _ => op.data.len(),
            }
        };
        let is_last = self.state.lock().1 == 0;
        if is_last && self.is_off.swap(true, Ordering::SeqCst) {
            self.check();
        }
        if len > 0 {
            let op = StripWrite { data: &op.data[..len], ..op.clone() };
            self.inner.submit_writes_detailed(&[op]).remove(0)?;
        }
        self.check();
        Ok(())
    }
}

impl IoBackend for PowerCut {
    fn name(&self) -> &'static str {
        "power-cut"
    }

    fn submit_reads(&self, ops: &mut [StripRead<'_>]) -> ChunkletResult<()> {
        self.check();
        self.inner.submit_reads(ops)
    }

    fn submit_writes_detailed(&self, ops: &[StripWrite<'_>]) -> Vec<ChunkletResult<()>> {
        let mut order: Vec<usize> = (0..ops.len()).collect();
        order.shuffle(&mut self.state.lock().0);
        let mut results: Vec<_> = ops.iter().map(|_| Ok(())).collect();
        for i in order {
            results[i] = self.write(&ops[i]);
        }
        results
    }
}

struct TestPool {
    paths: BTreeMap<PdId, PathBuf>,
    pool: Arc<Pool>,
    ld: LdId,
    desc: LdDescriptor,
    strip: usize,
    /// Data strips of a stripe.
    k: usize,
    /// What the stripes hold, those of the second row after those of the first.
    data: Vec<u8>,
    _dir: TempDir,
}

fn make_pool(pds: usize, spec: LdSpec, intents: bool) -> TestPool {
    let dir = TempDir::new().unwrap();
    let paths: Vec<_> = (0..pds).map(|i| dir.path().join(format!("pd{i}"))).collect();
    let raws = paths.iter().map(|path| RawDevice::open_or_create(path, PD_SIZE).unwrap());
    let config = PoolConfig { spare_pct: 0, ..Default::default() };
    let pool = Pool::create(raws.collect(), config).unwrap();
    pool.set_write_intents(intents);
    let ld = pool.create_ld(spec).unwrap();
    let desc = pool.find_ld(ld).unwrap();
    let k = desc.set_size as usize - desc.raid_level.tolerance(desc.set_size as usize);
    let strip = compute_strip_bytes(desc.strip_size_log2).unwrap() as usize;
    let mut data = vec![0; ROWS * STRIPES * k * strip];
    StdRng::seed_from_u64(1).fill_bytes(&mut data);
    let paths = pool.state.read().pds.values().map(|pd| (pd.pd_id(), pd.path().into())).collect();
    let mut this = TestPool { paths, pool, ld, desc, strip, k, data, _dir: dir };
    let half = this.data.len() / ROWS;
    for row in 0..ROWS {
        let ld = this.pool.open_ld(ld).unwrap();
        ld.write_at(this.offset(row * half), &this.data[row * half..][..half]).unwrap();
    }
    // The disks were not told to flush, so the records of these writes count until then.
    this.reopen(&[]);
    this
}

impl TestPool {
    fn stripe(&self) -> usize {
        self.k * self.strip
    }

    /// Of a byte of `data` in the LD.
    fn offset(&self, at: usize) -> u64 {
        let row_len = self.data.len() / ROWS;
        let row_bytes = self.pool.open_ld(self.ld).unwrap().capacity_bytes() / ROWS as u64;
        (at / row_len) as u64 * row_bytes + (at % row_len) as u64
    }

    fn reopen(&mut self, without: &[PdId]) -> ResyncReport {
        // The devices are locked by the old one.
        drop(std::mem::replace(&mut self.pool, tiny_pool()));
        let there = self.paths.iter().filter(|(pd_id, _)| !without.contains(pd_id));
        let raws = there.map(|(_, path)| RawDevice::open(path).unwrap()).collect();
        self.pool = match without.is_empty() {
            true => Pool::open(raws),
            false => Pool::open_with_missing(raws),
        }
        .unwrap();
        self.pool.recovered_writes()
    }

    fn read(&self) -> Vec<u8> {
        let ld = self.pool.open_ld(self.ld).unwrap();
        let mut got = vec![0; self.data.len()];
        self.read_from(&*ld, &mut got);
        got
    }

    fn read_from(&self, ld: &dyn LogicalDisk, got: &mut [u8]) {
        let half = got.len() / ROWS;
        for (row, got) in got.chunks_mut(half).enumerate() {
            ld.read_at(self.offset(row * half), got).unwrap();
        }
    }

    /// The members of a stripe as they are on the disks.
    fn strips(&self, set: usize, stripe: usize) -> Vec<Vec<u8>> {
        let n = self.desc.set_size as usize;
        let read = |m: &crate::types::LdMember| {
            let mut strip = vec![0; self.strip];
            let pd = self.pool.pd(m.pd).unwrap();
            pd.read_chunklet_user(m.chunklet_index, (stripe * self.strip) as u64, &mut strip)
                .unwrap();
            strip
        };
        self.pool.find_ld(self.ld).unwrap().members[set * n..][..n].iter().map(read).collect()
    }

    /// Stripes with parity that is not that of their data.
    fn misfits(&self) -> Vec<(usize, usize)> {
        let all = (0..ROWS).flat_map(|set| (0..STRIPES).map(move |stripe| (set, stripe)));
        let fits = |(set, stripe): &(usize, usize)| {
            let strips = self.strips(*set, *stripe);
            let strips: Vec<_> = strips.iter().map(|strip| Some(&strip[..])).collect();
            parity_to_write(self.desc.raid_level, &strips).unwrap().unwrap().is_empty()
        };
        all.filter(|at| !fits(at)).collect()
    }

    /// The data is what it should be when any disks fail that the LD can do without.
    fn assert_survives_the_loss_of_disks(&self, rng: &mut StdRng, what: &str) {
        let mut pds: BTreeMap<PdId, Arc<PhysicalDisk>> = self.pool.state.read().pds.clone();
        let tolerance = self.desc.raid_level.tolerance(self.desc.set_size as usize);
        let set: Vec<_> = self.desc.members.iter().map(|m| m.pd).collect();
        for pd in set.choose_multiple(rng, tolerance) {
            pds.remove(pd);
        }
        let mut got = vec![0; self.data.len()];
        match self.desc.raid_level {
            RaidLevel::Raid5 => {
                self.read_from(&LdRaid5::open(self.desc.clone(), &pds).unwrap(), &mut got)
            }
            _ => self.read_from(&LdRaid6::open(self.desc.clone(), &pds).unwrap(), &mut got),
        }
        let wrong = got.chunks(BLOCK).zip(self.data.chunks(BLOCK)).position(|(a, b)| a != b);
        assert_eq!(wrong, None, "{what}: block with other data");
    }

    /// Writes from several threads until the power is off. What they may have written of the
    /// blocks whose write was not done. `broken` fail shortly before.
    fn write_until_the_power_is_off(
        &mut self,
        rng: &mut StdRng,
        broken: BTreeSet<PdId>,
    ) -> BTreeMap<usize, Vec<u8>> {
        let writes = rng.gen_range(1..600);
        let breaks = (rng.gen_range(1..20), broken);
        let disks = PowerCut::install_with(&self.pool, rng.gen(), writes, breaks);
        let seeds: Vec<u64> = (0..WRITERS).map(|_| rng.gen()).collect();
        let this = &*self;
        let done: Vec<_> = std::thread::scope(|s| {
            let writers: Vec<_> = seeds
                .into_iter()
                .enumerate()
                .map(|(i, seed)| {
                    let disks = disks.clone();
                    s.spawn(move || {
                        crash_point::before_each(move || disks.commit());
                        this.write_as(i, seed)
                    })
                })
                .collect();
            writers.into_iter().map(|w| w.join().unwrap()).collect()
        });
        let mut unknown = BTreeMap::new();
        for (written, not_done) in done {
            for (block, data) in written {
                self.data[block * BLOCK..][..BLOCK].copy_from_slice(&data);
            }
            unknown.extend(not_done);
        }
        unknown
    }

    /// One of the writers. Every third stripe belongs to one of them, the others to all.
    #[allow(clippy::type_complexity)]
    fn write_as(&self, me: usize, seed: u64) -> (BTreeMap<usize, Vec<u8>>, BTreeMap<usize, Vec<u8>>) {
        let mut rng = StdRng::seed_from_u64(seed);
        let ld = self.pool.open_ld(self.ld).unwrap();
        let in_stripe = self.stripe() / BLOCK;
        let is_mine = |block: &usize| match block / in_stripe {
            stripe if stripe % 3 == 0 => stripe / 3 % WRITERS == me,
            _ => block % WRITERS == me,
        };
        let mine: Vec<usize> = (0..self.data.len() / BLOCK).filter(is_mine).collect();
        let row_blocks = self.data.len() / BLOCK / ROWS;
        let mut written = BTreeMap::new();
        loop {
            let mut now = BTreeMap::new();
            for _ in 0..rng.gen_range(1..6) {
                let first = rng.gen_range(0..mine.len());
                for block in mine.iter().skip(first).take(rng.gen_range(1..2 * in_stripe)) {
                    let mut data = vec![0; BLOCK];
                    rng.fill_bytes(&mut data);
                    now.insert(*block, data);
                }
            }
            let mut ops: Vec<(usize, Vec<u8>)> = Vec::new();
            for (block, data) in &now {
                match ops.last_mut() {
                    Some((first, all))
                        if *first + all.len() / BLOCK == *block && block % row_blocks != 0 =>
                    {
                        all.extend(data)
                    }
                    _ => ops.push((*block, data.clone())),
                }
            }
            let ops: Vec<_> =
                ops.iter().map(|(first, all)| (self.offset(first * BLOCK), &all[..])).collect();
            let one_by_one = rng.gen_bool(0.3);
            let write = AssertUnwindSafe(|| match one_by_one {
                true => ops.iter().try_for_each(|(at, data)| ld.write_at(*at, data)),
                false => ld.write_many_at(&ops),
            });
            match catch_unwind(write) {
                Ok(result) => result.unwrap(),
                Err(e) if e.is::<PowerIsOff>() => return (written, now),
                Err(e) => resume_unwind(e),
            }
            written.extend(now);
        }
    }

    /// Every sector of `got` is what it was before the crash, or in `unknown`.
    fn check_data(&self, got: &[u8], unknown: &BTreeMap<usize, Vec<u8>>, skip: &dyn Fn(usize) -> bool, what: &str) {
        for (i, sector) in got.chunks(SECTOR).enumerate() {
            let (block, at) = (i * SECTOR / BLOCK, i * SECTOR % BLOCK);
            let new = unknown.get(&block).is_some_and(|data| data[at..][..SECTOR] == *sector);
            let old = self.data[i * SECTOR..][..SECTOR] == *sector;
            assert!(new || old || skip(block), "{what}: block {block} has other data");
        }
    }
}

/// Takes the place of a pool that is being reopened.
fn tiny_pool() -> Arc<Pool> {
    thread_local! {
        static TINY: (TempDir, Arc<Pool>) = {
            let dir = TempDir::new().unwrap();
            let raw = RawDevice::open_or_create(&dir.path().join("pd"), PD_SIZE).unwrap();
            let pool = Pool::create(vec![raw], PoolConfig::default()).unwrap();
            (dir, pool)
        };
    }
    TINY.with(|(_, pool)| pool.clone())
}

fn setting(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| value.parse().unwrap())
}

/// Crash again and again. Without `intents` that ends once parity does not fit. Returns whether
/// it did, how often it was on disk already that disks missed writes, and how many stripes nobody
/// could repair while disks were away.
fn crash_often(seed: u64, spec: LdSpec, intents: bool) -> (bool, u64, u64) {
    let mut rng = StdRng::seed_from_u64(seed);
    let make = || make_pool(spec.set_size as usize + 1, spec.clone(), intents);
    let mut t = make();
    let mut left_out = 0;
    let mut unreliable = 0;
    for round in 0..setting("CRASH_ROUNDS", 25) {
        let what = format!("seed {seed} round {round}");
        t.pool.set_write_intents(intents);
        let tolerance = t.desc.raid_level.tolerance(t.desc.set_size as usize);
        let pds: Vec<PdId> = t.paths.keys().copied().collect();
        let some_pds = |rng: &mut StdRng| -> Vec<PdId> {
            let n = rng.gen_range(1..=tolerance);
            pds.choose_multiple(rng, n).copied().collect()
        };
        let broken = if intents && rng.gen_bool(0.5) { some_pds(&mut rng) } else { vec![] };
        let unknown = t.write_until_the_power_is_off(&mut rng, broken.iter().copied().collect());
        // Stripes that nobody can repair, on disks that are not there or have old data.
        let may_be_wrong = |t: &TestPool, block: usize| {
            let torn = t.pool.state.read().ld_runtime[&t.ld].faults.torn.all();
            let (stripe, pos) = (block * BLOCK / t.stripe(), block * BLOCK % t.stripe() / t.strip);
            let (set, stripe) = (stripe / STRIPES, stripe % STRIPES);
            let member = &t.desc.members[set * t.desc.set_size as usize + pos];
            t.pool.is_lost(member) && torn.contains(&((set as u64) << 32 | stripe as u64))
        };
        if intents && broken.is_empty() && rng.gen_bool(0.4) {
            // First without some disks. Nothing is written then.
            let away = some_pds(&mut rng);
            let found = t.reopen(&away);
            assert_eq!(found.unreliable, t.pool.unreliable_stripes() as u64, "{what}");
            unreliable += found.unreliable;
            let skip = |block: usize| may_be_wrong(&t, block);
            t.check_data(&t.read(), &unknown, &skip, &format!("{what}, disks away"));
            let again = t.reopen(&away);
            assert_eq!((again.unreliable, again.repaired), (found.unreliable, 0), "{what}");
        }
        let found = t.reopen(&[]);
        if !t.pool.failed_pds().is_empty() {
            // It is on disk that they missed writes.
            assert!(t.pool.failed_pds().iter().all(|pd| broken.contains(pd)), "{what}");
            let skip = |block: usize| may_be_wrong(&t, block);
            t.check_data(&t.read(), &unknown, &skip, &format!("{what}, disks failed"));
            assert_eq!(found.unreliable, t.pool.unreliable_stripes() as u64, "{what}");
            left_out += 1;
            t = make();
            continue;
        }
        assert_eq!((found.unreliable, found.recheck), (0, 0), "{what}");
        assert_eq!(t.pool.unreliable_stripes(), 0, "{what}");
        assert_eq!(t.pool.faults.intents.kept(), 0, "{what}");
        let got = t.read();
        t.check_data(&got, &unknown, &|_| false, &what);
        t.data = got;
        let misfits = t.misfits();
        if !intents && !misfits.is_empty() {
            return (false, left_out, unreliable);
        }
        assert_eq!(misfits, [], "{what}");
        t.assert_survives_the_loss_of_disks(&mut rng, &what);
    }
    (true, left_out, unreliable)
}

fn specs() -> [LdSpec; 4] {
    let rows = ROWS as u16;
    [
        LdSpec::raid5(3, 1, rows, 0),
        LdSpec::raid5(4, 1, rows, 14),
        LdSpec::raid6(4, 1, rows, 0),
        LdSpec::raid6(3, 1, rows, 14),
    ]
}

#[test]
fn parity_fits_after_a_crash_in_the_middle_of_writes() {
    let seed = setting("CRASH_SEED", 1);
    let (left_out, unreliable) = std::thread::scope(|s| {
        let crash = |(i, spec)| s.spawn(move || crash_often(seed * 100 + i as u64, spec, true));
        let all: Vec<_> = specs().into_iter().enumerate().map(crash).collect();
        let all = all.into_iter().map(|one| one.join().unwrap());
        all.fold((0, 0), |sum, one| (sum.0 + one.1, sum.1 + one.2))
    });
    // That it comes to these cases at all. With any other seed it may not.
    let usual = std::env::var_os("CRASH_SEED").is_none();
    assert!(!usual || left_out > 0 && unreliable > 0, "{left_out} left out, {unreliable} unreliable");
}

/// That the test above can fail.
#[test]
fn without_the_records_it_does_not() {
    std::thread::scope(|s| {
        for (i, spec) in specs().into_iter().enumerate() {
            s.spawn(move || assert!(!crash_often(i as u64, spec, false).0));
        }
    });
}

impl TestPool {
    /// A write to stripe 5 of the second set that only got to these members.
    fn half_write(&self, members: &[usize]) {
        let (set, stripe) = (1, 5);
        let runtime = self.pool.state.read().ld_runtime[&self.ld].clone();
        let pds = self.pool.pds_of_set(&self.desc, set);
        let key = (set as u64) << 32 | stripe as u64;
        let mut strips = self.strips(set, stripe);
        std::mem::forget(runtime.faults.intents.begin(&self.desc, pds, &[key]).unwrap());
        strips[1].fill(0xAB);
        let there: Vec<_> = strips.iter().map(|strip| Some(&strip[..])).collect();
        for (pos, parity) in parity_to_write(self.desc.raid_level, &there).unwrap().unwrap() {
            if members.contains(&pos) {
                self.write_strip(set, pos, stripe, parity.as_slice());
            }
        }
        if members.contains(&1) {
            self.write_strip(set, 1, stripe, &strips[1]);
        }
    }

    fn write_strip(&self, set: usize, pos: usize, stripe: usize, data: &[u8]) {
        let m = self.desc.members[set * self.desc.set_size as usize + pos];
        let off = (stripe * self.strip) as u64;
        self.pool.pd(m.pd).unwrap().write_chunklet_user(m.chunklet_index, off, data).unwrap();
    }

    fn pd_of(&self, pos: usize) -> PdId {
        self.desc.members[self.desc.set_size as usize + pos].pd
    }
}

fn raid6() -> TestPool {
    make_pool(7, LdSpec::raid6(4, 1, ROWS as u16, 0), true)
}

fn counts(report: ResyncReport) -> (u64, u64, u64) {
    (report.repaired, report.recheck, report.unreliable)
}

#[test]
fn what_can_be_said_of_a_stripe_depends_on_the_members_that_are_there() {
    // The members that were written, those that are missing then, and what is found.
    let cases: [(&[usize], &[usize], (u64, u64, u64)); 9] = [
        (&[1], &[], (1, 0, 0)),
        (&[1, 4], &[], (1, 0, 0)),
        (&[], &[], (0, 0, 0)),
        // P is missing: the data is there, and Q is made to fit.
        (&[1], &[4], (1, 1, 0)),
        (&[1], &[4, 5], (0, 1, 0)),
        // Data is missing, and P and Q agree or not.
        (&[1, 4, 5], &[0], (0, 1, 0)),
        (&[], &[1], (0, 1, 0)),
        (&[1, 4], &[0], (0, 0, 1)),
        (&[1, 4, 5], &[0, 5], (0, 0, 1)),
    ];
    for (written, missing, want) in cases {
        let mut t = raid6();
        t.half_write(written);
        let what = format!("{written:?} written, {missing:?} missing");
        let away: Vec<_> = missing.iter().map(|pos| t.pd_of(*pos)).collect();
        assert_eq!(counts(t.reopen(&away)), want, "{what}");
        assert_eq!(t.pool.unreliable_stripes() as u64, want.2, "{what}");
        assert_eq!(t.pool.faults.intents.kept() as u64, want.1 + want.2, "{what}");
        // Once all are there it can be made good.
        let found = t.reopen(&[]);
        assert_eq!((found.recheck, found.unreliable), (0, 0), "{what}");
        assert_eq!((t.misfits(), t.pool.faults.intents.kept()), (vec![], 0), "{what}");
    }
}

/// Then the lost data is what the parity says, and the parity of the other data is good again.
#[test]
fn a_rebuild_ends_what_nobody_can_tell() {
    let mut t = raid6();
    t.half_write(&[1, 4]);
    let away = t.pd_of(0);
    assert_eq!(t.reopen(&[away]).unreliable, 1);
    let before = t.read();
    t.pool.rebuild_ld(t.ld).unwrap();
    assert_eq!((t.pool.unreliable_stripes(), t.pool.faults.intents.kept()), (0, 0));
    assert_eq!(t.misfits(), []);
    assert!(t.read() == before);
}

#[test]
fn a_failed_disk_that_is_good_again_makes_the_stripe_good() {
    for written in [&[1, 4][..], &[1, 4, 5], &[1]] {
        let mut t = raid6();
        t.half_write(written);
        let pd = t.pd_of(0);
        t.pool.mark_pd_failed(pd).unwrap();
        t.reopen(&[]);
        assert_eq!(t.pool.faults.intents.kept(), 1, "{written:?}");
        t.pool.clear_pd_failed(pd).unwrap();
        assert_eq!((t.misfits(), t.pool.faults.intents.kept()), (vec![], 0), "{written:?}");
    }
}

#[test]
fn a_write_that_too_many_disks_failed_is_repaired_once_they_work() {
    let t = raid6();
    let disks = PowerCut::install(&t.pool, 1, usize::MAX);
    let ld = t.pool.open_ld(t.ld).unwrap();
    disks.broken.lock().extend([t.pd_of(1), t.pd_of(4), t.pd_of(5)]);
    let at = t.offset(t.data.len() / 2 + 5 * t.stripe());
    ld.write_at(at, &vec![7; t.stripe()]).unwrap_err();
    assert_eq!((t.pool.unreliable_stripes(), t.pool.faults.intents.kept()), (1, 1));
    assert_eq!(t.misfits(), [(1, 5)]);
    disks.broken.lock().clear();
    let found = t.pool.resync();
    assert_eq!((found.checked, counts(found)), (1, (1, 0, 0)));
    assert_eq!((t.pool.unreliable_stripes(), t.pool.faults.intents.kept()), (0, 0));
    assert_eq!(t.misfits(), []);
    assert_eq!(t.pool.resync(), ResyncReport::default());
    // Another write makes it good too.
    disks.broken.lock().extend([t.pd_of(1), t.pd_of(4), t.pd_of(5)]);
    ld.write_at(at, &vec![8; t.stripe()]).unwrap_err();
    assert_eq!(t.pool.faults.intents.kept(), 1);
    disks.broken.lock().clear();
    ld.write_at(at, &vec![9; t.stripe()]).unwrap();
    assert_eq!((t.pool.unreliable_stripes(), t.pool.faults.intents.kept()), (0, 0));
    assert_eq!(t.misfits(), []);
}

/// To make the parity fit is wrong for a stripe that nobody was writing: if it does not fit, a
/// disk has something else than was written, and the parity is needed to repair that.
#[test]
fn after_a_proper_end_the_open_leaves_all_stripes_alone() {
    let mut t = raid6();
    let half = t.data.len() / 2;
    let write = |t: &mut TestPool, stripe: usize| {
        let at = half + stripe * t.stripe();
        t.data[at..][..BLOCK].fill(stripe as u8);
        t.pool.open_ld(t.ld).unwrap().write_at(t.offset(at), &t.data[at..][..BLOCK]).unwrap();
    };
    (3..9).for_each(|stripe| write(&mut t, stripe));
    t.pool.note_writes_done().unwrap();
    t.write_strip(1, 2, 5, &vec![0xEE; t.strip]);
    assert_eq!(t.reopen(&[]), ResyncReport::default());
    assert_eq!(t.misfits(), [(1, 5)]);
    // Only until the next write, and not what is known to be wrong.
    write(&mut t, 7);
    assert_eq!(t.reopen(&[]).checked, 1);
    let disks = PowerCut::install(&t.pool, 1, usize::MAX);
    disks.broken.lock().extend([t.pd_of(1), t.pd_of(4), t.pd_of(5)]);
    let at = t.offset(half + 8 * t.stripe());
    t.pool.open_ld(t.ld).unwrap().write_at(at, &vec![7; t.stripe()]).unwrap_err();
    disks.broken.lock().clear();
    t.pool.note_writes_done().unwrap();
    assert_eq!(t.reopen(&[]).checked, 1);
    assert_eq!(t.misfits(), [(1, 5)]);
}

#[test]
fn what_a_discard_was_given_is_looked_at_too() {
    let mut t = raid6();
    t.pool.discard_unused(|| true);
    let (at, len) = (t.offset(0), 9 * t.stripe());
    assert!(t.pool.discard_in_ld(t.ld, &[(at, len as u64)]).unwrap());
    t.data[..len].fill(0);
    // The last record counts, for nobody knows that it was done.
    assert_eq!(t.reopen(&[]).checked, 9);
    assert!(t.read() == t.data);
}

#[test]
fn records_of_an_ld_that_is_gone_are_forgotten() {
    let mut t = raid6();
    t.half_write(&[1]);
    t.pool.drop_ld(t.ld).unwrap();
    assert_eq!(t.reopen(&[]), ResyncReport::default());
    assert_eq!(t.pool.faults.intents.kept(), 0);
}

/// Then the disk would be back with what it had, and nothing would tell that it missed a write.
#[test]
fn a_crash_before_it_is_on_disk_who_missed_a_write() {
    for (commits, pos) in [(0, 1), (0, 4), (2, 1), (3, 5)] {
        let mut t = raid6();
        let disks = PowerCut::install(&t.pool, 1, usize::MAX);
        disks.broken.lock().insert(t.pd_of(pos));
        let at = t.offset(t.data.len() / 2 + 5 * t.stripe() + t.strip);
        let ld = t.pool.open_ld(t.ld).unwrap();
        let data = vec![7; BLOCK];
        assert!(crash_point::after(commits, || ld.write_at(at, &data).unwrap()));
        drop(ld);
        let what = format!("member {pos}, after {commits} commits");
        assert_eq!(t.pool.faults.intents.kept(), 1, "{what}");
        let found = t.reopen(&[]);
        assert_eq!((t.pool.failed_pds(), found.repaired), (vec![], 1), "{what}");
        assert_eq!((t.misfits(), t.pool.faults.intents.kept()), (vec![], 0), "{what}");
    }
}

/// As before, but the disk stays in use, because it has the last good copy of other data. Only
/// its member is marked, on the disk itself.
#[test]
fn a_crash_before_a_member_is_marked_that_missed_a_write() {
    let mut t = make_pool(6, LdSpec::raid5(3, 1, ROWS as u16, 0), true);
    let sets: Vec<Vec<PdId>> =
        t.desc.members.chunks(4).map(|set| set.iter().map(|m| m.pd).collect()).collect();
    let lost = *sets[0].iter().find(|pd| !sets[1].contains(pd)).unwrap();
    let pos = sets[1].iter().position(|pd| sets[0].contains(pd)).unwrap();
    t.pool.mark_pd_failed(lost).unwrap();
    let ld = t.pool.open_ld(t.ld).unwrap();
    let data = vec![7; t.stripe()];
    let at = t.offset(t.data.len() / 2 + 5 * t.stripe());
    // The first write notes `lost`, before anything else.
    ld.write_at(at, &data).unwrap();
    ld.flush().unwrap();
    assert_eq!(t.pool.faults.intents.kept(), 0);
    let disks = PowerCut::install(&t.pool, 1, usize::MAX);
    disks.broken.lock().insert(t.pd_of(pos));
    let data = vec![8; t.stripe()];
    assert!(crash_point::after(0, || ld.write_at(at, &data).unwrap()));
    drop(ld);
    assert_eq!(t.pool.faults.intents.kept(), 1);
    let found = t.reopen(&[]);
    assert_eq!((t.pool.failed_pds(), found.repaired), (vec![lost], 1));
    assert_eq!((t.misfits(), t.pool.faults.intents.kept()), (vec![], 0));
}

#[test]
fn a_write_that_left_out_a_disk_needs_no_record_once_that_is_on_disk() {
    let t = raid6();
    let disks = PowerCut::install(&t.pool, 1, usize::MAX);
    disks.broken.lock().insert(t.pd_of(1));
    let ld = t.pool.open_ld(t.ld).unwrap();
    for i in 0..5 {
        ld.write_at(t.offset(i * t.stripe()), &vec![7; BLOCK]).unwrap();
        assert_eq!(t.pool.faults.intents.kept(), 0);
        assert!(t.pool.state.read().ld_runtime[&t.ld].faults.recheck.is_empty());
    }
}

/// One stripe that fails again and again must not cost the record of another one.
#[test]
fn many_failed_writes_take_few_records() {
    let mut t = raid6();
    let disks = PowerCut::install(&t.pool, 1, usize::MAX);
    let ld = t.pool.open_ld(t.ld).unwrap();
    disks.broken.lock().extend([t.pd_of(1), t.pd_of(4), t.pd_of(5)]);
    let half = t.data.len() / 2;
    let write = |stripe: usize| {
        ld.write_at(t.offset(half + stripe * t.stripe()), &vec![7; t.stripe()]).unwrap_err()
    };
    write(5);
    (0..300).for_each(|_| drop(write(9)));
    assert!(t.pool.faults.intents.kept() <= 40);
    assert_eq!(t.misfits(), [(1, 5), (1, 9)]);
    drop(ld);
    let found = t.reopen(&[]);
    assert_eq!((found.repaired, t.misfits()), (2, vec![]));
}

/// `strip` is what a member of stripe 5 of the second set had before. Its disk loses what it
/// had in its cache.
fn lose_what_was_written(t: &TestPool, pos: usize, strip: &[u8]) {
    let member = &t.desc.members[t.desc.set_size as usize + pos];
    let pd = t.pool.pd(member.pd).unwrap();
    pd.write_chunklet_user(member.chunklet_index, (5 * t.strip) as u64, strip).unwrap();
}

/// Such a write needs no record for the disk any more, but the others can lose it as well.
#[test]
fn records_of_writes_that_left_out_a_disk_wait_for_a_flush_too() {
    let mut t = raid6();
    let disks = PowerCut::install(&t.pool, 1, usize::MAX);
    disks.broken.lock().insert(t.pd_of(5));
    let before = t.strips(1, 5);
    let ld = t.pool.open_ld(t.ld).unwrap();
    let half = t.data.len() / 2;
    for stripe in [3, 5, 7, 9] {
        ld.write_at(t.offset(half + stripe * t.stripe()), &vec![7; BLOCK]).unwrap();
    }
    assert_eq!(t.pool.faults.intents.kept(), 0);
    drop(ld);
    lose_what_was_written(&t, 4, &before[4]);
    let failed = t.pd_of(5);
    let found = t.reopen(&[]);
    assert_eq!((t.pool.failed_pds(), counts(found)), (vec![failed], (1, 4, 0)));
}

#[test]
fn a_disk_that_failed_to_flush_once_is_never_trusted_to_have_flushed() {
    let mut t = raid6();
    let bad = t.pd_of(2);
    let before = t.strips(1, 5);
    let ld = t.pool.open_ld(t.ld).unwrap();
    ld.write_at(t.offset(t.data.len() / 2 + 5 * t.stripe()), &vec![7; t.stripe()]).unwrap();
    t.pool.pd(bad).unwrap().lose_cache();
    let stripes: Vec<u64> = (0..STRIPES).map(|i| t.offset(i * t.stripe())).collect();
    let write = |ld: &dyn LogicalDisk, i: usize| ld.write_at(stripes[i % STRIPES], &vec![7; BLOCK]);
    // No record is let go for that.
    let failed = (0..SLOTS).find(|i| write(&*ld, *i).is_err());
    assert_eq!(failed, Some(SLOTS - SLOTS / 16 - 1));
    (0..2).for_each(|_| drop(ld.flush().unwrap_err()));
    let suspects = t.pool.suspect_events();
    assert!(suspects.try_iter().map(|s| s.pd_id).collect::<BTreeSet<_>>() == [bad].into());
    drop(ld);
    lose_what_was_written(&t, 2, &before[2]);
    let found = t.reopen(&[]);
    assert_eq!((found.repaired, t.misfits()), (1, vec![]));

    t.pool.pd(bad).unwrap().lose_cache();
    assert!(t.pool.isolate_pd(bad).unwrap());
    let ld = t.pool.open_ld(t.ld).unwrap();
    (0..2 * SLOTS).for_each(|i| write(&*ld, i).unwrap());
    ld.flush().unwrap();
    drop(ld);
    assert!(t.pool.clear_pd_failed(bad).is_err());
    // Nobody knows which of its data is old, and that is on disk.
    t.reopen(&[]);
    assert_eq!(t.pool.failed_pds(), [bad]);
    assert!(t.pool.clear_pd_failed(bad).is_err());
}

#[test]
fn failed_writes_to_many_lds_take_few_records_too() {
    let mut t = raid6();
    t.pool.set_keep_recovery_room(false);
    let more = (0..5).map(|_| t.pool.create_ld(LdSpec::raid6(4, 1, 1, 0)).unwrap());
    let lds: Vec<LdId> = [t.ld].into_iter().chain(more).collect();
    let disks = PowerCut::install(&t.pool, 1, usize::MAX);
    disks.broken.lock().extend(t.paths.keys().take(4));
    for ld in &lds {
        let ld = t.pool.open_ld(*ld).unwrap();
        for i in 0..30 {
            ld.write_at((2 * i * t.stripe()) as u64, &vec![7; t.stripe()]).unwrap_err();
        }
    }
    let torn = 30 * lds.len();
    assert_eq!(t.pool.unreliable_stripes(), torn);
    assert!(t.pool.faults.intents.kept() < 70, "{}", t.pool.faults.intents.kept());
    let found = t.reopen(&[]);
    assert_eq!((found.checked, t.pool.unreliable_stripes()), (torn as u64, 0));
}

#[test]
fn an_open_that_finds_all_slots_in_use_leaves_some_for_writes() {
    let mut t = raid6();
    let pds = t.pool.pds_of_set(&t.desc, 1);
    let taken = SLOTS as u64 - SLOTS as u64 / 16;
    for stripe in 0..taken {
        let intents = &t.pool.faults.intents;
        std::mem::forget(intents.begin(&t.desc, pds.clone(), &[1 << 32 | 2 * stripe]).unwrap());
    }
    drop(pds);
    let away = t.pd_of(1);
    let found = t.reopen(&[away]);
    assert_eq!((counts(found), t.pool.faults.intents.kept()), ((0, taken, 0), 1));
    let ld = t.pool.open_ld(t.ld).unwrap();
    (0..SLOTS).for_each(|_| ld.write_at(0, &vec![7; BLOCK]).unwrap());
}
