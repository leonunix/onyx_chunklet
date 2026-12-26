//! Opening an existing pool.
//!
//! [`Pool::open`] wants every PD of the pool, [`Pool::open_with_missing`] only a
//! quorum of them. Either way the pool's lists come from the PDs as a whole
//! (`view::newest`), and a PD found with older ones has been away:
//!
//! - marked failed in the current lists: it missed what happened since. It stays
//!   failed and untouched, see [`Pool::returned_pds`];
//! - not marked: nothing was written without it, only a change of the lists did
//!   not reach it. It gets the current lists and is as good as the others;
//! - not in the lists at all: it was retired. It is left out.
//!
//! A PD whose bitmap misses a chunklet that is in use, and whose disk does not take
//! the correction, is failed. Or the open fails: [`Pool::open`] always,
//! [`Pool::open_with_missing`] if some data has no other good copy.
//!
//! # Concurrency
//!
//! Nobody else has the pool yet, so no lock is needed. The `flock` on every
//! device comes before the first read of a superblock.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::view::{self, BitmapEdits, RECORDED};
use super::{
    build_ld_runtime, cpg, forward_reconcile_bitmaps, fsck, lock_devices_exclusive,
    reclaim_orphan_migrating, validate_lock_group_overrides, LockGroupOverrides, PdHealth, Pool,
    PoolState,
};
use crate::error::{ChunkletError, ChunkletResult};
use crate::io::RawDevice;
use crate::ld::degrade::FaultReporter;
use crate::ld::descriptor::LdList;
use crate::pd::PhysicalDisk;
use crate::types::{PdId, PoolId};

impl Pool {
    /// Open an existing pool from the devices of all its PDs. A missing one is an
    /// error; [`Pool::open_with_missing`] accepts that.
    pub fn open(devices: Vec<RawDevice>) -> ChunkletResult<Arc<Self>> {
        Self::open_with_lock_group_overrides(devices, LockGroupOverrides::new())
    }

    /// [`Pool::open`] with per-LD lock-group-shift overrides. See
    /// [`LockGroupOverrides`] for why this is an open-time parameter and not a
    /// setter.
    pub fn open_with_lock_group_overrides(
        devices: Vec<RawDevice>,
        lock_group_overrides: LockGroupOverrides,
    ) -> ChunkletResult<Arc<Self>> {
        Self::open_inner(devices, lock_group_overrides, false)
    }

    /// Open an existing pool but tolerate missing PDs.
    ///
    /// Useful for degraded operation: pass in only the live device paths; the
    /// absent PDs are `Failed`. Reads to LD members on Failed PDs are routed
    /// through the LD's reconstruct path (Mirror copies, Raid5/6 parity); writes
    /// leave them out until `Pool::rebuild_ld` swaps the member onto a spare. The
    /// first such write marks the absent PDs failed on disk.
    ///
    /// More than half of the pool's PDs must be there, or this returns
    /// `PoolMismatch` (no quorum).
    pub fn open_with_missing(devices: Vec<RawDevice>) -> ChunkletResult<Arc<Self>> {
        Self::open_with_missing_and_lock_group_overrides(devices, LockGroupOverrides::new())
    }

    /// [`Pool::open_with_missing`] with per-LD lock-group-shift overrides. See
    /// [`LockGroupOverrides`].
    pub fn open_with_missing_and_lock_group_overrides(
        devices: Vec<RawDevice>,
        lock_group_overrides: LockGroupOverrides,
    ) -> ChunkletResult<Arc<Self>> {
        Self::open_inner(devices, lock_group_overrides, true)
    }

    fn open_inner(
        devices: Vec<RawDevice>,
        lock_group_overrides: LockGroupOverrides,
        allow_missing: bool,
    ) -> ChunkletResult<Arc<Self>> {
        validate_lock_group_overrides(&lock_group_overrides)?;
        if devices.is_empty() {
            return Err(ChunkletError::Config("open: no devices".into()));
        }
        // Claim the devices before reading their superblocks, so a second
        // opener (or a still-running engine) is rejected instead of ending up
        // with a duplicate in-memory pool that races on the on-disk manifest.
        lock_devices_exclusive(&devices)?;
        let mut opened = Vec::with_capacity(devices.len());
        for raw in devices {
            let path = raw.path().to_path_buf();
            match PhysicalDisk::open(raw) {
                Ok(pd) => opened.push(pd),
                Err(e @ ChunkletError::UnsupportedVersion { .. }) => return Err(e),
                Err(e) if allow_missing => {
                    tracing::warn!("{} counts as missing: {}", path.display(), e);
                }
                Err(e) => return Err(e),
            }
        }
        let pool_id = common_pool_id(&opened)?;
        let highest = opened.iter().map(|pd| pd.manifest_gen()).max().unwrap_or(0);
        let view = view::newest(&opened)
            .ok_or_else(|| ChunkletError::Config("open: no usable device".into()))?;

        let mut pds: BTreeMap<PdId, Arc<PhysicalDisk>> = BTreeMap::new();
        for pd in opened {
            if view.entry(pd.pd_id()).is_some() {
                pds.insert(pd.pd_id(), pd);
            } else {
                tracing::warn!(
                    "PD {} is no longer part of pool {}; leaving it out",
                    pd.pd_id(),
                    pool_id
                );
            }
        }
        let declared = view.pd_list.len();
        let all_there = pds.len() == declared;
        if !all_there && !allow_missing {
            return Err(ChunkletError::PoolMismatch(format!(
                "pool_pd_count={} but {} PDs opened",
                declared,
                pds.len()
            )));
        }
        if pds.len() < view::read_quorum(declared) {
            return Err(ChunkletError::PoolMismatch(format!(
                "open_with_missing: opened {} of {} PDs, need {} for quorum",
                pds.len(),
                declared,
                view::read_quorum(declared)
            )));
        }
        let pd_seq_to_id: BTreeMap<u32, PdId> =
            view.pd_list.iter().map(|e| (e.pd_seq, e.pd_id)).collect();
        if pd_seq_to_id.len() != declared {
            return Err(ChunkletError::PoolMismatch(
                "the PD list has a duplicate pd_seq".into(),
            ));
        }
        let ld_list = LdList::decode(&view.ld_list)?;
        let cpg_list = cpg::CpgList::decode(&view.cpg_list)?;

        let min_view_gen = if all_there {
            0
        } else {
            view::gen_past_away_pds(highest)
        };
        let mut returned = BTreeSet::new();
        let mut behind = false;
        for (pd_id, pd) in pds.iter().filter(|(_, pd)| !view.is_on(pd)) {
            if view.is_failed(*pd_id) {
                tracing::warn!("PD {} is back with old data; it stays failed", pd_id);
                pd.set_behind();
                returned.insert(*pd_id);
            } else {
                tracing::warn!("PD {} missed a change of the pool's lists", pd_id);
                behind = true;
            }
        }
        // Before the first commit to a single PD, which has to go on top of the
        // current lists.
        let mut converged = view::Written::default();
        if behind {
            let gen = (highest + 1).max(min_view_gen);
            let edits = BitmapEdits::new();
            let need = view::write_quorum(declared);
            converged = view::write_view(&pds, &view, gen, &edits, None, need);
            if let Some(e) = converged.error.take() {
                return Err(e);
            }
        }

        let (mut reconciled, mut fsck_reclaimed) = (0, 0);
        let mut broken = BTreeSet::new();
        for (pd_id, pd) in pds.iter().filter(|(pd_id, _)| !returned.contains(pd_id)) {
            let failed = view.is_failed(*pd_id);
            let pd = &BTreeMap::from([(*pd_id, pd.clone())]);
            match forward_reconcile_bitmaps(&ld_list, pd) {
                Ok(fixed) => reconciled += fixed,
                // Nothing is placed on a failed PD, so its bitmap can wait.
                Err(e) if e.is_device_fault() && failed => {
                    tracing::warn!("failed PD {} keeps its bitmap: {}", pd_id, e);
                }
                // On this one something would be, over what the bitmap misses.
                Err(e) if e.is_device_fault() && allow_missing => {
                    tracing::error!("PD {} is failed, its bitmap is wrong: {}", pd_id, e);
                    broken.insert(*pd_id);
                }
                Err(e) => return Err(e),
            }
            let reclaim = || {
                reclaim_orphan_migrating(&ld_list, pd)?;
                // Only with all PDs there, see fsck.rs. Reclaims
                // Used-but-unreferenced orphans (rebuilt-away members left on a
                // failed disk, drop_ld half-commits).
                match all_there {
                    true => fsck::reverse_reconcile_bitmaps(&ld_list, pd),
                    false => Ok(BTreeMap::new()),
                }
            };
            match reclaim() {
                Ok(reclaimed) => fsck_reclaimed += reclaimed.values().sum::<u32>() as usize,
                // Nobody uses them, that is all.
                Err(e) if e.is_device_fault() => {
                    tracing::warn!("PD {} keeps its orphan chunklets: {}", pd_id, e);
                }
                Err(e) => return Err(e),
            }
        }

        let is_failed = |pd_id: &PdId| {
            !pds.contains_key(pd_id) || view.is_failed(*pd_id) || broken.contains(pd_id)
        };
        let pd_health: BTreeMap<PdId, PdHealth> = view
            .pd_list
            .iter()
            .map(|e| match is_failed(&e.pd_id) {
                true => (e.pd_id, PdHealth::Failed),
                false => (e.pd_id, PdHealth::Healthy),
            })
            .collect();
        let (suspect_tx, suspect_rx) = crossbeam_channel::unbounded();
        let faults = FaultReporter::new(suspect_tx);
        let not_recorded = |e: &&crate::superblock::PoolPdEntry| {
            is_failed(&e.pd_id) && e.flags & RECORDED != RECORDED
        };
        let skipped = view.pd_list.iter().filter(not_recorded).map(|e| e.pd_id);
        faults.unrecorded.update(|pds| pds.extend(skipped));

        let state = PoolState {
            pds,
            returned,
            pd_seq_to_id,
            pd_list: view.pd_list,
            pd_health,
            draining: BTreeSet::new(),
            ld_runtime: build_ld_runtime(&ld_list, &faults, &lock_group_overrides),
            ld_list,
            next_ld: None,
            cpg_list,
            last_reconciliation_count: reconciled,
            last_fsck_reclaimed: fsck_reclaimed,
        };
        let pool = Self::assemble(
            pool_id,
            state,
            min_view_gen,
            faults,
            suspect_rx,
            lock_group_overrides,
        );
        for pd_id in broken {
            if !pool.can_lose(pd_id, &BTreeSet::new()) {
                return Err(ChunkletError::PoolMismatch(format!(
                    "PD {pd_id} takes no writes and holds the last good copy of some data"
                )));
            }
        }
        pool.suspect_failed_commits(&converged);
        pool.recover_writes();
        Ok(pool)
    }
}

/// The pool that all of `pds` belong to. One of another pool is an error, and so
/// is the same PD twice, which would count double for its copy of the lists.
fn common_pool_id(pds: &[Arc<PhysicalDisk>]) -> ChunkletResult<PoolId> {
    let mut counts: BTreeMap<PoolId, usize> = BTreeMap::new();
    for pd in pds {
        *counts.entry(pd.pool_id()).or_insert(0) += 1;
    }
    let pool_id = counts
        .into_iter()
        .find(|(_, count)| *count >= pds.len() / 2 + 1)
        .map(|(id, _)| id)
        .ok_or_else(|| ChunkletError::PoolMismatch("no pool_id majority".into()))?;
    let mut seen = BTreeSet::new();
    for pd in pds {
        if pd.pool_id() != pool_id {
            return Err(ChunkletError::PoolMismatch(format!(
                "PD {} declares pool {}, expected {}",
                pd.pd_id(),
                pd.pool_id(),
                pool_id
            )));
        }
        if !seen.insert(pd.pd_id()) {
            return Err(ChunkletError::PoolMismatch(format!(
                "two devices are PD {}",
                pd.pd_id()
            )));
        }
    }
    Ok(pool_id)
}
