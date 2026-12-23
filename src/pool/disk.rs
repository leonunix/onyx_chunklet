//! Disk lifecycle, spare management, and recovery orchestration.

use crate::error::{ChunkletError, ChunkletResult};
use crate::pool::{PdHealth, Pool};
use crate::superblock::pool_pd_flags;
use crate::types::{ChunkletState, LdId, PdId, RaidLevel};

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
    pub fn mark_pd_failed(&self, pd_id: PdId) -> ChunkletResult<()> {
        self.set_pd_failed_flag(pd_id, true)
    }

    pub fn clear_pd_failed(&self, pd_id: PdId) -> ChunkletResult<()> {
        self.set_pd_failed_flag(pd_id, false)
    }

    pub fn rebalance_spares(&self, spare_pct: u8) -> ChunkletResult<SpareRebalanceReport> {
        if spare_pct > 100 {
            return Err(ChunkletError::Config(format!(
                "spare_pct must be <= 100, got {}",
                spare_pct
            )));
        }

        let _commit = self.manifest_lock.lock();
        let pds = self.state.read().pds.clone();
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
                pd.commit_manifest(|body, bitmap| {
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
                pd.commit_manifest(|body, bitmap| {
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
                pd.commit_manifest(|body, _bitmap| {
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
        let ld_ids: Vec<LdId> = self
            .state
            .read()
            .ld_list
            .lds
            .iter()
            .filter(|desc| !matches!(desc.raid_level, RaidLevel::Plain | RaidLevel::Raid0))
            .map(|desc| desc.id)
            .collect();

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
                    ld_report.error = Some(format!("rebuild: {}", e));
                    report.failed += 1;
                }
            }
            report.lds.push(ld_report);
        }
        report
    }

    fn set_pd_failed_flag(&self, pd_id: PdId, failed: bool) -> ChunkletResult<()> {
        let _commit = self.manifest_lock.lock();
        let (mut pd_list, affected, mut best_effort) = {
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
            (s.pd_list.clone(), affected, s.failed_pds())
        };
        let _io_guards = affected
            .iter()
            .map(|(_, runtime)| runtime.io_lock.write())
            .collect::<Vec<_>>();
        for entry in &mut pd_list {
            if entry.pd_id == pd_id {
                if failed {
                    entry.flags |= pool_pd_flags::FAILED;
                } else {
                    entry.flags &= !pool_pd_flags::FAILED;
                }
            }
        }
        // When *failing* a PD, the target's own device may be physically gone
        // (disk pulled) — its superblock write EIOs. The FAILED flag recorded on
        // the healthy PDs is the authoritative record a later `open` /
        // `open_with_missing` reads. Clearing a failed mark still requires the
        // target's own commit to land.
        if failed {
            best_effort.insert(pd_id);
        } else {
            best_effort.remove(&pd_id);
        }
        self.commit_pd_list(&pd_list, &best_effort)?;
        let mut s = self.state.write();
        s.set_pd_list(pd_list);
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
