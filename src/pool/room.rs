//! Room to recover: whether the members of any one disk still find a place on the others.
//!
//! `spare_pct` does not tell. It is a share of each disk, while what a rebuild needs is a
//! share of what is on the disk that failed, and it needs that on disks which are not in the
//! same set. A pool of ten disks that is 90 % full has 5 % of spares and cannot replace any
//! disk. So an allocation is planned first, then each disk is taken away on paper, and the
//! allocation is refused if anything is left without a place.
//!
//! A set that is as wide as the pool cannot go anywhere, however empty the disks are. It
//! waits for a new disk ([`Pool::add_disk`]) and does not count here.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;

use crate::allocator::{plan_alloc, AllocRequest};
use crate::error::{ChunkletError, ChunkletResult};
use crate::ld::descriptor::LdDescriptor;
use crate::pool::ld_ops::{role_pattern_for, LdSpec};
use crate::pool::placement::{share_out, SetGroup, Waiting};
use crate::pool::Pool;
use crate::types::{LdId, LdMember, PdId, RaidLevel};

/// See [`Pool::recovery_room`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RecoveryRoom {
    /// The disk that most members would have no place of if it failed now, and how many.
    pub short: Option<(PdId, usize)>,
    /// There are sets with a member on every disk. They need a new one after any failure.
    pub needs_new_disk: bool,
}

/// What the disks have to give, and what the LDs would ask for.
pub(super) struct Room {
    /// Chunklets of the PDs that members may move to, spare ones included.
    free: BTreeMap<PdId, usize>,
    lds: Vec<LdDescriptor>,
    draining: BTreeSet<PdId>,
}

/// Sets that have members on the same PDs, and equally many to replace.
#[derive(Eq, Ord, PartialEq, PartialOrd)]
struct Alike {
    /// Of the members that stay.
    stay: Vec<PdId>,
    /// Members to replace: those without good data and those on PDs that are drained.
    lost: usize,
    /// Members that may lose their data on top of those that did.
    can_lose: usize,
}

impl Pool {
    /// Keep `create_ld` and `extend_ld` from filling the pool so far that a rebuild would
    /// not find room after any one disk failed. On from the start.
    pub fn set_keep_recovery_room(&self, keep: bool) {
        self.keep_recovery_room.store(keep, Ordering::Relaxed);
    }

    /// Whether any one disk could be replaced if it failed now, or after the rebuild that
    /// runs.
    pub fn recovery_room(&self) -> ChunkletResult<RecoveryRoom> {
        Ok(self.room()?.left(|m| self.is_lost(m)))
    }

    pub(super) fn room(&self) -> ChunkletResult<Room> {
        let (pds, mut lds, runtimes, draining) = {
            let s = self.state.read();
            let failed = s.failed_pds();
            let healthy = s.pds.iter().filter(|(pd_id, _)| !failed.contains(pd_id));
            let pds = healthy.map(|(pd_id, pd)| (*pd_id, pd.clone())).collect();
            (pds, s.ld_list.lds.clone(), s.ld_runtime.clone(), s.draining.clone())
        };
        let mut free = crate::pool::collect_free_indices_per_pd(&pds, true)?;
        free.retain(|pd_id, _| !draining.contains(pd_id));
        let mut free: BTreeMap<PdId, usize> =
            free.into_iter().map(|(pd_id, idxs)| (pd_id, idxs.len())).collect();
        // Members that are being moved have their new place already.
        for ld in &mut lds {
            let moving = runtimes.get(&ld.id).and_then(|runtime| runtime.rebuild.read().clone());
            let sets = moving.iter().flat_map(|progress| &progress.targets_by_set).enumerate();
            for (set_idx, sr) in sets {
                for shadow in sr.iter().flat_map(|sr| &sr.shadows) {
                    let index = set_idx * ld.set_size as usize + shadow.pos_in_set;
                    let m = &mut ld.members[index];
                    let new = (shadow.pd.pd_id(), shadow.chunklet_index);
                    if (m.pd, m.chunklet_index) != new {
                        free.entry(m.pd).and_modify(|n| *n += 1);
                        (m.pd, m.chunklet_index) = new;
                    }
                }
            }
        }
        Ok(Room {
            free,
            lds,
            draining,
        })
    }

    /// Whether a disk that fails could be replaced as well as now if the LD was like `desc`.
    pub(super) fn keeps_recovery_room(&self, desc: &LdDescriptor) -> ChunkletResult<bool> {
        if !self.keep_recovery_room.load(Ordering::Relaxed) {
            return Ok(true);
        }
        let room = self.room()?;
        let homeless = |room: &Room| room.left(|m| self.is_lost(m)).short.map_or(0, |(_, n)| n);
        let after = homeless(&room.with(desc));
        Ok(after == 0 || after <= homeless(&room))
    }

    /// How many rows a new LD like `spec` can have: what [`Pool::create_ld`] would still
    /// accept. `spec.num_rows` does not count.
    pub fn rows_that_fit(&self, spec: LdSpec) -> ChunkletResult<u16> {
        let _commit = self.manifest_lock.lock();
        let free: usize = self.room()?.free.values().sum();
        let per_row = (spec.set_size as usize * spec.row_size as usize).max(1);
        let most = (free / per_row).min(u16::MAX as usize) as u16;
        let empty = spec.without_rows(LdId::new_v4());
        let try_rows = self.rows_planner(&empty)?;
        Ok(match try_rows(most) {
            Ok(_) => most,
            Err(_) => most_rows(most, try_rows),
        })
    }

    /// `base` with `rows` more rows on free chunklets, if that leaves enough room. The
    /// caller holds `manifest_lock`.
    pub(super) fn plan_rows(&self, base: &LdDescriptor, rows: u16) -> ChunkletResult<LdDescriptor> {
        let try_rows = self.rows_planner(base)?;
        let err = match try_rows(rows) {
            Err(e) if rows > 0 && self.keep_recovery_room.load(Ordering::Relaxed) => e,
            done => return done,
        };
        Err(match (most_rows(rows, try_rows), err) {
            (0, ChunkletError::NoRoom(why)) => {
                ChunkletError::NoRoom(format!("{why}. There is no room for even one, add a disk"))
            }
            (0, e) => e,
            (n, ChunkletError::NoRoom(why)) => {
                ChunkletError::NoRoom(format!("{why}. There is room for {n} rows"))
            }
            (n, e) => ChunkletError::NoRoom(format!("{e}. There is room for {n} rows")),
        })
    }

    /// Plans `base` with that many more rows, or tells why it cannot have them.
    fn rows_planner<'a>(
        &'a self,
        base: &'a LdDescriptor,
    ) -> ChunkletResult<impl Fn(u16) -> ChunkletResult<LdDescriptor> + 'a> {
        let views = self.snapshot_free_views()?;
        let keep_room = self.keep_recovery_room.load(Ordering::Relaxed);
        let room = keep_room.then(|| self.room()).transpose()?;
        Ok(move |rows: u16| {
            let num_rows = base.num_rows.checked_add(rows).ok_or_else(|| {
                ChunkletError::Invariant(format!("{} + {rows} rows overflow", base.num_rows))
            })?;
            let sets = base.row_size as usize * rows as usize;
            let request = AllocRequest {
                set_size: base.set_size,
                row_size: base.row_size,
                num_rows: rows,
                role_assignments: role_pattern_for(base.raid_level, base.set_size).repeat(sets),
                ha_domain: base.ha_domain,
            };
            let mut desc = base.clone();
            desc.num_rows = num_rows;
            desc.members.extend(plan_alloc(&request, views.clone())?.members);
            let left = room.as_ref().map(|room| room.with(&desc).left(|m| self.is_lost(m)));
            match left.and_then(|left| left.short) {
                None => Ok(desc),
                Some((pd_id, homeless)) => Err(ChunkletError::NoRoom(format!(
                    "with {rows} more rows the pool could not replace a disk that fails: \
                     {homeless} chunklets of PD {pd_id} would find no place on the others"
                ))),
            }
        })
    }
}

/// The most rows below `too_many` that `try_rows` can plan.
fn most_rows(mut too_many: u16, try_rows: impl Fn(u16) -> ChunkletResult<LdDescriptor>) -> u16 {
    let mut fits = 0;
    while fits + 1 < too_many {
        let n = fits + (too_many - fits) / 2;
        match try_rows(n) {
            Ok(_) => fits = n,
            Err(_) => too_many = n,
        }
    }
    fits
}

impl Room {
    /// If the LD, which may be new, was like `desc`.
    pub fn with(&self, desc: &LdDescriptor) -> Self {
        let mut free = self.free.clone();
        let before = self.lds.iter().find(|ld| ld.id == desc.id);
        let before = before.map_or(&[][..], |ld| &ld.members);
        for (index, new) in desc.members.iter().enumerate() {
            let old = before.get(index);
            if old.is_some_and(|old| (old.pd, old.chunklet_index) == (new.pd, new.chunklet_index)) {
                continue;
            }
            free.entry(new.pd).and_modify(|n| *n = n.saturating_sub(1));
            if let Some(old) = old {
                free.entry(old.pd).and_modify(|n| *n += 1);
            }
        }
        let others = self.lds.iter().filter(|ld| ld.id != desc.id);
        Self {
            free,
            lds: others.chain([desc]).cloned().collect(),
            draining: self.draining.clone(),
        }
    }

    /// The sets of all LDs but `except` that have members to replace.
    pub fn waiting(
        &self,
        except: Option<LdId>,
        is_lost: impl Fn(&LdMember) -> bool,
    ) -> Vec<Waiting> {
        let sets = self.alike(except, is_lost).into_iter().filter(|(set, _)| set.lost > 0);
        let waiting = |(set, sets): (Alike, usize)| Waiting {
            stay: set.stay,
            lost: set.lost,
            urgent: set.can_lose == 0,
            sets,
        };
        sets.map(waiting).collect()
    }

    /// Members to replace that there is no place for now.
    pub fn homeless(&self, is_lost: impl Fn(&LdMember) -> bool) -> usize {
        let waiting = self.waiting(None, is_lost);
        let group = |w: &Waiting| SetGroup {
            lost: w.lost,
            ..w.group(self.free.keys())
        };
        let groups: Vec<SetGroup> = waiting.iter().map(group).collect();
        let room: Vec<usize> = self.free.values().copied().collect();
        share_out(&groups, &room).1
    }

    /// How many sets there are of each kind. Those that are destroyed cannot be rebuilt
    /// and need no room.
    fn alike(
        &self,
        except: Option<LdId>,
        is_lost: impl Fn(&LdMember) -> bool,
    ) -> BTreeMap<Alike, usize> {
        let mut alike: BTreeMap<Alike, usize> = BTreeMap::new();
        let counts = |ld: &&LdDescriptor| {
            !matches!(ld.raid_level, RaidLevel::Plain | RaidLevel::Raid0) && Some(ld.id) != except
        };
        for ld in self.lds.iter().filter(counts) {
            let tolerance = ld.raid_level.tolerance(ld.set_size as usize);
            for set in ld.members.chunks(ld.set_size as usize) {
                let no_data = set.iter().filter(|m| is_lost(m)).count();
                let Some(can_lose) = tolerance.checked_sub(no_data) else { continue };
                let stays = |m: &&LdMember| !is_lost(m) && !self.draining.contains(&m.pd);
                let mut stay: Vec<PdId> = set.iter().filter(stays).map(|m| m.pd).collect();
                stay.sort();
                let lost = set.len() - stay.len();
                let set = Alike {
                    stay,
                    lost,
                    can_lose,
                };
                *alike.entry(set).or_default() += 1;
            }
        }
        alike
    }

    pub fn left(&self, is_lost: impl Fn(&LdMember) -> bool) -> RecoveryRoom {
        let alike = self.alike(None, is_lost);
        let room: Vec<usize> = self.free.values().copied().collect();
        let may_fail: BTreeSet<PdId> = alike.keys().flat_map(|set| &set.stay).copied().collect();
        let mut left = RecoveryRoom::default();
        for pd in may_fail {
            let mut groups: BTreeMap<(Vec<usize>, usize), usize> = BTreeMap::new();
            for (set, n) in &alike {
                let is_hit = set.stay.contains(&pd);
                let lost = set.lost + is_hit as usize;
                if lost == 0 || (is_hit && set.can_lose == 0) {
                    continue;
                }
                let others = self.free.keys().enumerate();
                let free = others.filter(|(_, other)| **other != pd && !set.stay.contains(other));
                let choice: Vec<usize> = free.map(|(i, _)| i).collect();
                left.needs_new_disk |= choice.len() < lost;
                let lost = lost.min(choice.len());
                *groups.entry((choice, lost)).or_default() += n;
            }
            let groups: Vec<SetGroup> = groups
                .into_iter()
                .map(|((pds, lost), n)| SetGroup {
                    pds,
                    lost,
                    urgent: false,
                    sets: (0..n).collect(),
                })
                .collect();
            let (_, homeless) = share_out(&groups, &room);
            if homeless > left.short.map_or(0, |(_, n)| n) {
                left.short = Some((pd, homeless));
            }
        }
        left
    }
}
