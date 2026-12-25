//! Discarding many short ranges, on several disks at the same time.
//!
//! What a discard costs a disk hardly depends on its length, but on how it comes: an NVMe
//! drive takes 0.2 ms for a command with one range, and 0.11 ms for each of many in one
//! command, next to which reads and writes are as fast as without (nvme-box, 2026-12-25).
//! The kernel puts those that io_uring submits together into one. Files do not take them
//! this way, nor do kernels before 6.12: then it is one system call after the other.

use std::cell::RefCell;
use std::io::ErrorKind;
use std::os::fd::AsRawFd;
use std::time::Duration;

use io_uring::{opcode, squeue, types, IoUring};

use super::RawDevice;
use crate::error::{ChunkletError, ChunkletResult};

/// Ranges in one command, which take 3.7 ms. More are hardly cheaper.
const RANGES: usize = 32;
const RING_ENTRIES: u32 = 1024;
const BLOCK_URING_CMD_DISCARD: u32 = 0x1200;

thread_local! {
    static RING: RefCell<Option<IoUring>> = const { RefCell::new(None) };
}

/// A disk with ranges (offset and length) that nobody needs.
pub(crate) struct ToDiscard<'a> {
    pub disk: &'a RawDevice,
    pub ranges: Vec<(u64, u64)>,
}

/// How far a disk is.
struct Progress {
    submitted: usize,
    in_flight: usize,
    result: ChunkletResult<()>,
}

/// Discard all of it, and return only when no disk works on it any more. A disk stops at its
/// first error, with some of its ranges undone.
pub(crate) fn discard_many(disks: &[ToDiscard<'_>]) -> Vec<ChunkletResult<()>> {
    let start = |_| Progress {
        submitted: 0,
        in_flight: 0,
        result: Ok(()),
    };
    let mut progress: Vec<Progress> = disks.iter().map(start).collect();
    RING.with_borrow_mut(|kept| {
        let Some(mut ring) = kept.take().or_else(|| IoUring::new(RING_ENTRIES).ok()) else {
            return one_by_one(disks, &mut progress);
        };
        // A ring with an error can have entries left that it would submit the next time.
        if submit_all(&mut ring, disks, &mut progress) {
            *kept = Some(ring);
        }
    });
    progress.into_iter().map(|p| p.result).collect()
}

fn one_by_one(disks: &[ToDiscard<'_>], progress: &mut [Progress]) {
    for (disk, p) in disks.iter().zip(progress) {
        p.result = disk.ranges.iter().try_for_each(|(offset, len)| disk.disk.discard(*offset, *len));
    }
}

/// Returns whether the ring is still good.
fn submit_all(ring: &mut IoUring, disks: &[ToDiscard<'_>], progress: &mut [Progress]) -> bool {
    loop {
        for (i, (disk, p)) in disks.iter().zip(&mut *progress).enumerate() {
            // One command at a time. The disk does not do two of them faster.
            let next = (p.submitted + RANGES).min(disk.ranges.len());
            let ranges = p.submitted..next;
            let room = {
                let queue = ring.submission();
                queue.capacity() - queue.len()
            };
            if p.in_flight > 0 || p.result.is_err() || ranges.len() > room {
                continue;
            }
            for range in ranges {
                let entry = discard_entry(disk.disk, disk.ranges[range])
                    .user_data((i as u64) << 32 | range as u64);
                // SAFETY: the kernel gets no memory of ours, and `disk` is borrowed.
                unsafe { ring.submission().push(&entry) }.expect("there is room");
                p.in_flight += 1;
            }
            p.submitted = next;
        }
        if progress.iter().all(|p| p.in_flight == 0) {
            return true;
        }
        if let Err(e) = ring.submit_and_wait(1) {
            if !matches!(e.kind(), ErrorKind::Interrupted | ErrorKind::ResourceBusy | ErrorKind::WouldBlock) {
                give_up(ring, disks, progress, &e);
                return false;
            }
            std::thread::sleep(Duration::from_micros(100));
        }
        reap(ring, disks, progress);
    }
}

fn reap(ring: &mut IoUring, disks: &[ToDiscard<'_>], progress: &mut [Progress]) {
    for done in ring.completion() {
        let (i, range) = ((done.user_data() >> 32) as usize, done.user_data() as u32 as usize);
        let (disk, p) = (&disks[i], &mut progress[i]);
        p.in_flight -= 1;
        let (offset, len) = disk.ranges[range];
        let result = match -done.result() {
            libc::EOPNOTSUPP | libc::EINVAL | libc::ENOTTY => disk.disk.discard(offset, len),
            errno if errno > 0 => Err(ChunkletError::Device {
                path: disk.disk.path().to_path_buf(),
                reason: format!(
                    "discard offset={offset} len={len}: {}",
                    std::io::Error::from_raw_os_error(errno)
                ),
            }),
            _ => Ok(()),
        };
        if p.result.is_ok() {
            p.result = result;
        }
    }
}

/// The ring takes nothing any more. A discard that comes after the caller has written there
/// again would be the end of that data, so wait for those that were submitted.
fn give_up(ring: &mut IoUring, disks: &[ToDiscard<'_>], progress: &mut [Progress], e: &std::io::Error) {
    let left: usize = progress.iter().map(|p| p.in_flight).sum();
    let never_submitted = ring.submission().len();
    while progress.iter().map(|p| p.in_flight).sum::<usize>() > never_submitted.min(left) {
        std::thread::sleep(Duration::from_millis(1));
        reap(ring, disks, progress);
    }
    for (disk, p) in disks.iter().zip(progress) {
        if p.in_flight > 0 || p.submitted < disk.ranges.len() {
            p.result = Err(ChunkletError::Device {
                path: disk.disk.path().to_path_buf(),
                reason: format!("discard: io_uring: {e}"),
            });
        }
    }
}

fn discard_entry(disk: &RawDevice, (offset, len): (u64, u64)) -> squeue::Entry {
    let mut cmd = [0; 16];
    cmd[..8].copy_from_slice(&len.to_ne_bytes());
    let fd = types::Fd(disk.as_raw_fd());
    let mut entry = opcode::UringCmd16::new(fd, BLOCK_URING_CMD_DISCARD).cmd(cmd).build();
    const { assert!(size_of::<squeue::Entry>() == 64) };
    // SAFETY: an entry is an `io_uring_sqe`, whose `addr` is at byte 16. The builder has no
    // way to set it.
    unsafe { (&raw mut entry).cast::<u64>().add(2).write(offset) };
    entry
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::MetadataExt;
    use std::path::PathBuf;

    /// With `CHUNKLET_DISCARD_DEVICES=/dev/loop1,/dev/loop2,/dev/loop3`, of 64 MiB each, it
    /// goes through io_uring.
    #[test]
    fn every_disk_gets_its_own_ranges() {
        const BLOCK: u64 = 64 << 10;
        let dir = tempfile::tempdir().unwrap();
        let mut paths: Vec<_> = (0..3).map(|i| dir.path().join(format!("pd{i}"))).collect();
        if let Ok(devices) = std::env::var("CHUNKLET_DISCARD_DEVICES") {
            paths = devices.split(',').map(Into::into).collect();
        }
        let open = |path: &PathBuf| match path.exists() {
            true => RawDevice::open(path).unwrap(),
            false => RawDevice::open_or_create(path, 64 << 20).unwrap(),
        };
        let disks: Vec<RawDevice> = paths.iter().map(open).collect();
        let data = vec![7; 64 << 20];
        disks.iter().for_each(|disk| disk.write_at(&data, 0).unwrap());
        // More than one command on the first, none on the last.
        let is_gone = |disk: u64, block: u64| disk < 2 && block % (disk + 2) == 1;
        let ranges = |disk| (0..1024).filter(move |b| is_gone(disk, *b)).map(|b| (b * BLOCK, BLOCK));
        let work = |i: usize| ToDiscard { disk: &disks[i], ranges: ranges(i as u64).collect() };
        for _ in 0..2 {
            let results = discard_many(&[work(0), work(1), work(2)]);
            assert!(results.iter().all(|r| r.is_ok()), "{results:?}");
        }
        for (i, path) in paths.iter().enumerate() {
            let now = std::fs::read(path).unwrap();
            for (b, block) in now.chunks(BLOCK as usize).enumerate() {
                let byte = if is_gone(i as u64, b as u64) { 0 } else { 7 };
                assert!(block.iter().all(|x| *x == byte), "block {b} of disk {i}");
            }
            let gone = ranges(i as u64).count() as u64 * BLOCK;
            let file = std::fs::metadata(path).unwrap();
            assert!(file.blocks() * 512 <= (64 << 20) - gone);
        }
        // The others go on.
        let beyond = ToDiscard { disk: &disks[1], ranges: vec![(64 << 20, BLOCK), (0, BLOCK)] };
        let results = discard_many(&[work(2), beyond, work(0)]);
        assert_eq!(results.iter().map(|r| r.is_ok()).collect::<Vec<_>>(), [true, false, true]);
    }
}
