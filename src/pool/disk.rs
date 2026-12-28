//! Disk lifecycle, spare management, and recovery orchestration.

use std::sync::Arc;

use crate::error::{ChunkletError, ChunkletResult};
use crate::pd::PhysicalDisk;
use crate::pool::view::{BitmapEdits, RECORDED};
use crate::pool::{PdHealth, Pool};
use crate::superblock::pool_pd_flags;
use crate::types::{ChunkletState, LdId, LdMember, PdId, RaidLevel};

#[derive(Clone, Debug)]
pub struct PdSpareRebalance {
    pub pd_id: PdId,
    pub wanted_spares: u32,
    pub spares_before: u32,
    pub spares_after: u32,
    pub free_before: u32,
    pub free_after: u32,
}

#[derive(Clone, Debug)]
pub struct SpareRebalanceReport {
    pub spare_pct: u8,
    pub pds: Vec<PdSpareRebalance>,
}

#[derive(Clone, Debug)]
pub struct LdRecoverReport {
    pub ld_id: LdId,
    pub scrub_mismatches: usize,
    pub scrub_marked_bad: usize,
    pub rebuilt_members: usize,
    pub skipped_rebuild: bool,
    pub error: Option<String>,
}

#[derive(Clone, Debug)]
pub struct AutoRecoverReport {
    pub attempted: usize,
    pub recovered: usize,
    pub failed: usize,
    pub lds: Vec<LdRecoverReport>,
}

impl Pool {
    /// Take a PD out of use: LD handles reopen without it. The pool's PDs record
    /// it before that; whether the PD itself can is not important, its disk may be
    /// gone.
    pub fn mark_pd_failed(&self, pd_id: PdId) -> ChunkletResult<()> {
        self.set_pd_failed_flag(pd_id, true)
    }

    /// [`Pool::mark_pd_failed`] for a PD that failed some IO and may still have
    /// its data. Leaves it in use, and returns `false`, while it holds the last
    /// good copy of any.
    pub fn isolate_pd(&self, pd_id: PdId) -> ChunkletResult<bool> {
        let _commit = self.manifest_lock.lock();
        let in_use = self.pd(pd_id).filter(|pd| !pd.is_out_of_date());
        let Some(pd) = in_use else {
            return self.set_failed_flag_locked(pd_id, true).map(|()| true);
        };
        if !self.faults.give_up(pd_id) {
            return Ok(false);
        }
        let marked = self.set_failed_flag_locked(pd_id, true);
        if marked.is_err() {
            self.faults.take_back(&pd);
        }
        marked.map(|()| true)
    }

    /// Undo [`Pool::mark_pd_failed`]. Only for a PD that has all data its LDs
    /// expect on it: once anything was written without it, rebuild its LDs and
    /// [`Pool::reintegrate_wipe`] it instead.
    pub fn clear_pd_failed(&self, pd_id: PdId) -> ChunkletResult<()> {
        self.set_pd_failed_flag(pd_id, false)?;
        self.resync();
        Ok(())
    }

    /// Whether a rebuild of the LD that `member` belongs to would replace it.
    pub fn is_lost(&self, member: &LdMember) -> bool {
        self.pd_unless_lost(member).is_none()
    }

    pub(super) fn pd_unless_lost(&self, member: &LdMember) -> Option<Arc<PhysicalDisk>> {
        let s = self.state.read();
        let healthy = s.pd_health.get(&member.pd) == Some(&PdHealth::Healthy);
        let pd = s.pds.get(&member.pd).filter(|_| healthy);
        pd.filter(|pd| pd.has_good_data(member.chunklet_index)).cloned()
    }

    pub fn rebalance_spares(&self, spare_pct: u8) -> ChunkletResult<SpareRebalanceReport> {
        if spare_pct > 100 {
            return Err(ChunkletError::Config(format!(
                "spare_pct must be <= 100, got {}",
                spare_pct
            )));
        }

        let _commit = self.manifest_lock.lock();
        let pds = {
            let s = self.state.read();
            let mut pds = s.pds.clone();
            pds.retain(|pd_id, _| s.pd_health.get(pd_id) != Some(&PdHealth::Failed));
            pds
        };
        let mut report = SpareRebalanceReport {
            spare_pct,
            pds: Vec::new(),
        };

        for (pd_id, pd) in &pds {
            let (_, bitmap, _) = pd.snapshot();
            let wanted = spare_count(bitmap.len(), spare_pct);
            let spare_before = bitmap.count(ChunkletState::Spare);
            let free_before = bitmap.count(ChunkletState::Free);
            let mut changed = false;
            let mut after_spare = spare_before;
            let mut after_free = free_before;

            if spare_before < wanted {
                let need = wanted - spare_before;
                if free_before < need {
                    return Err(ChunkletError::Config(format!(
                        "PD {} needs {} additional spare chunklets but has only {} free",
                        pd_id, need, free_before
                    )));
                }
                self.commit_on_pd(pd, |body, bitmap| {
                    body.spare_pct = spare_pct;
                    let mut converted = 0u32;
                    for idx in 0..bitmap.len() {
                        if converted == need {
                            break;
                        }
                        if bitmap.get(idx)? == ChunkletState::Free {
                            bitmap.set(idx, ChunkletState::Spare)?;
                            converted += 1;
                        }
                    }
                    Ok(())
                })?;
                changed = true;
                after_spare = wanted;
                after_free = free_before - need;
            } else if spare_before > wanted {
                let release = spare_before - wanted;
                self.commit_on_pd(pd, |body, bitmap| {
                    body.spare_pct = spare_pct;
                    let mut converted = 0u32;
                    for idx in (0..bitmap.len()).rev() {
                        if converted == release {
                            break;
                        }
                        if bitmap.get(idx)? == ChunkletState::Spare {
                            bitmap.set(idx, ChunkletState::Free)?;
                            converted += 1;
                        }
                    }
                    Ok(())
                })?;
                changed = true;
                after_spare = wanted;
                after_free = free_before + release;
            }

            if !changed {
                self.commit_on_pd(pd, |body, _bitmap| {
                    body.spare_pct = spare_pct;
                    Ok(())
                })?;
            }
            report.pds.push(PdSpareRebalance {
                pd_id: *pd_id,
                wanted_spares: wanted,
                spares_before: spare_before,
                spares_after: after_spare,
                free_before,
                free_after: after_free,
            });
        }
        Ok(report)
    }

    pub fn auto_recover(&self, scrub_first: bool) -> AutoRecoverReport {
        let ld_ids = self.recovery_order();

        let mut report = AutoRecoverReport {
            attempted: 0,
            recovered: 0,
            failed: 0,
            lds: Vec::new(),
        };
        for ld_id in ld_ids {
            let mut ld_report = LdRecoverReport {
                ld_id,
                scrub_mismatches: 0,
                scrub_marked_bad: 0,
                rebuilt_members: 0,
                skipped_rebuild: false,
                error: None,
            };

            if scrub_first {
                match self.scrub_ld(ld_id) {
                    Ok(scrub) => {
                        ld_report.scrub_mismatches = scrub.mismatches.len();
                        ld_report.scrub_marked_bad = scrub.marked_bad;
                    }
                    Err(e) => {
                        ld_report.error = Some(format!("scrub: {}", e));
                        report.failed += 1;
                        report.lds.push(ld_report);
                        continue;
                    }
                }
            }

            report.attempted += 1;
            match self.rebuild_ld(ld_id) {
                Ok(rebuild) => {
                    ld_report.rebuilt_members = rebuild.rebuilt_members;
                    ld_report.skipped_rebuild = rebuild.skipped;
                    if !rebuild.skipped || ld_report.scrub_marked_bad > 0 {
                        report.recovered += 1;
                    }
                }
                Err(e) => {
                    tracing::error!("LD {} stays without its lost members: {}", ld_id, e);
                    ld_report.error = Some(format!("rebuild: {}", e));
                    report.failed += 1;
                }
            }
            report.lds.push(ld_report);
        }
        report
    }

    /// The redundant LDs, those that can lose the fewest further members first. Of
    /// equal ones the quickest to rebuild is first: a large LD takes hours.
    pub(super) fn recovery_order(&self) -> Vec<LdId> {
        let lds = self.state.read().ld_list.lds.clone();
        let mut order: Vec<(usize, usize, LdId)> = lds
            .iter()
            .filter(|desc| !matches!(desc.raid_level, RaidLevel::Plain | RaidLevel::Raid0))
            .map(|desc| {
                let n = desc.set_size as usize;
                let sets = desc.members.chunks(n);
                let lost = sets.map(|set| set.iter().filter(|m| self.is_lost(m)).count());
                let (most, all) = lost.fold((0, 0), |(most, all), n| (most.max(n), all + n));
                (desc.raid_level.tolerance(n).saturating_sub(most), all, desc.id)
            })
            .collect();
        // Stable, so LDs that are alike stay in the order they were created.
        order.sort_by_key(|(can_lose, lost, _)| (*can_lose, *lost));
        order.into_iter().map(|(_, _, id)| id).collect()
    }

    fn set_pd_failed_flag(&self, pd_id: PdId, failed: bool) -> ChunkletResult<()> {
        let _commit = self.manifest_lock.lock();
        self.set_failed_flag_locked(pd_id, failed)
    }

    /// The caller holds `manifest_lock`.
    fn set_failed_flag_locked(&self, pd_id: PdId, failed: bool) -> ChunkletResult<()> {
        let affected = {
            let s = self.state.read();
            let known = s.pd_seq_to_id.values().any(|id| *id == pd_id);
            if !known {
                return Err(ChunkletError::Invariant(format!(
                    "PD {} not in pool",
                    pd_id
                )));
            }
            if !failed && !s.pds.contains_key(&pd_id) {
                return Err(ChunkletError::Invariant(format!(
                    "cannot clear failed mark on missing PD {}",
                    pd_id
                )));
            }
            let mut affected = s
                .ld_list
                .lds
                .iter()
                .filter(|desc| desc.members.iter().any(|m| m.pd == pd_id))
                .filter_map(|desc| {
                    s.ld_runtime
                        .get(&desc.id)
                        .cloned()
                        .map(|runtime| (desc.id, runtime))
                })
                .collect::<Vec<_>>();
            affected.sort_by_key(|(ld_id, _)| *ld_id);
            affected
        };
        let _io_guards = affected
            .iter()
            .map(|(_, runtime)| runtime.io_lock.write())
            .collect::<Vec<_>>();
        let mut view = self.current_view()?;
        let entry = view.pd_list.iter_mut().find(|e| e.pd_id == pd_id);
        let entry = entry.expect("checked above");
        let before = entry.flags;
        let lost_cache = self.pd(pd_id).is_some_and(|pd| pd.check_cache().is_err());
        if failed {
            entry.flags |= if lost_cache { RECORDED } else { pool_pd_flags::FAILED };
        } else {
            // An LD without redundancy takes no write that skips a member.
            let s = self.state.read();
            let has_strips = s.ld_list.lds.iter().any(|desc| {
                !matches!(desc.raid_level, RaidLevel::Plain | RaidLevel::Raid0)
                    && desc.members.iter().any(|m| m.pd == pd_id)
            });
            let missed = lost_cache
                || before & pool_pd_flags::MISSED_WRITES != 0
                || s.pds[&pd_id].is_out_of_date();
            if missed && has_strips {
                return Err(ChunkletError::Invariant(format!(
                    "PD {} missed writes, its data is out of date: rebuild its LDs first",
                    pd_id
                )));
            }
            entry.flags &= !RECORDED;
        }
        let now = entry.flags;
        if now != before || !failed {
            // To clear the mark the PD itself has to take it back.
            let must_land = (!failed).then_some(pd_id);
            self.commit_view(&view, &BitmapEdits::new(), must_land)?;
        }
        if !failed {
            // First: once it is not in there, `settle_rechecks` takes it for gone.
            affected.iter().for_each(|(_, runtime)| runtime.faults.distrust_rechecks());
        }
        self.faults.unrecorded.update(|unrecorded| {
            if !failed || now & RECORDED == RECORDED {
                // No write goes there any more, or it may.
                unrecorded.remove(&pd_id);
            } else {
                // Before any handle can write without it.
                unrecorded.insert(pd_id);
            }
        });
        let mut s = self.state.write();
        s.set_pd_list(view.pd_list);
        if !failed {
            s.returned.remove(&pd_id);
            s.pds[&pd_id].set_out_of_date(false);
        }
        s.pd_health.insert(
            pd_id,
            if failed {
                PdHealth::Failed
            } else {
                PdHealth::Healthy
            },
        );
        drop(s);
        for (_, runtime) in &affected {
            runtime.bump();
        }
        Ok(())
    }
}

fn spare_count(total: u32, spare_pct: u8) -> u32 {
    (((total as u64) * (spare_pct as u64) + 99) / 100) as u32
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::RawDevice;
    use crate::pool::{open_paths, PoolConfig};
    use crate::superblock::PoolPdEntry;
    use std::os::fd::AsRawFd;
    use std::path::PathBuf;
    use tempfile::TempDir;

    const PD_SIZE: u64 = 4 << 30;

    /// A pulled disk stays attached and every write to it fails. The pd_list
    /// updates that follow must still reach all the healthy PDs.
    #[test]
    fn pd_list_updates_get_past_a_dead_attached_pd() {
        let dir = TempDir::new().unwrap();
        let path = |i: usize| dir.path().join(format!("pd{i}"));
        let open = |i: usize| RawDevice::open_or_create(&path(i), PD_SIZE).unwrap();
        let pool = Pool::create((0..6).map(open).collect(), PoolConfig::default()).unwrap();
        // The lowest PdId is the PD that any map iteration reaches first.
        let ids: Vec<PdId> = pool.state.read().pds.keys().copied().collect();
        let dead = pool.pd(ids[0]).unwrap();
        let dead_seq = dead.info().pd_seq_in_pool;
        let read_only = std::fs::File::open(path(dead_seq as usize)).unwrap();
        // SAFETY: both descriptors are open, and `dead` owns the replaced one.
        assert!(unsafe { libc::dup2(read_only.as_raw_fd(), dead.raw_fd()) } >= 0);
        let healthy_lists = |pool: &Pool| -> Vec<Vec<PoolPdEntry>> {
            let s = pool.state.read();
            s.pds
                .iter()
                .filter(|(id, _)| s.pd_health[*id] == PdHealth::Healthy)
                .map(|(_, pd)| pd.snapshot().0.pd_list)
                .collect()
        };
        let mut want = healthy_lists(&pool)[0].clone();
        let mut check = |pool: &Pool, healthy: usize, change: &dyn Fn(&mut Vec<PoolPdEntry>)| {
            change(&mut want);
            assert_eq!(healthy_lists(pool), vec![want.clone(); healthy]);
        };
        let flag = |id: PdId, flag: u32| {
            move |list: &mut Vec<PoolPdEntry>| {
                list.iter_mut().find(|e| e.pd_id == id).unwrap().flags |= flag
            }
        };

        pool.mark_pd_failed(ids[0]).unwrap();
        check(&pool, 5, &flag(ids[0], pool_pd_flags::FAILED));
        let new = pool.admit(open(6), PoolConfig::default()).unwrap();
        check(&pool, 6, &|list| {
            list.push(PoolPdEntry {
                pd_id: new,
                pd_seq: 6,
                flags: 0,
            })
        });
        pool.mark_pd_failed(ids[1]).unwrap();
        check(&pool, 5, &flag(ids[1], pool_pd_flags::FAILED));
        pool.drain_pd(ids[2]).unwrap();
        check(&pool, 5, &flag(ids[2], pool_pd_flags::DRAINED));
        // A failed mark is only cleared once the PD itself can record it.
        pool.clear_pd_failed(ids[0]).unwrap_err();
        assert_eq!(pool.pd_health(ids[0]), Some(PdHealth::Failed));
        drop((dead, pool));

        let paths: Vec<PathBuf> = (0..7).filter(|i| *i != dead_seq as usize).map(path).collect();
        let pool = Pool::open_with_missing(open_paths(&paths).unwrap()).unwrap();
        let mut failed = pool.failed_pds();
        failed.sort();
        assert_eq!(failed, ids[..2]);
        assert_eq!(pool.pd_health(new), Some(PdHealth::Healthy));
        pool.retire_failed_pd(ids[0]).unwrap();
        drop(pool);
        Pool::open(open_paths(&paths).unwrap()).unwrap();
    }
}
