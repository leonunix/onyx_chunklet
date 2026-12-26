use std::fmt;

use uuid::Uuid;

/// 4 KiB block size (PD-level addressing unit).
pub const BLOCK_SIZE: u64 = 4096;

/// Default chunklet size: 1 GiB. Locked by spec.
pub const CHUNKLET_SIZE_LOG2: u8 = 30;
pub const CHUNKLET_SIZE: u64 = 1 << CHUNKLET_SIZE_LOG2;

/// Reserved head/tail region per PD (128 MiB each).
///
/// Sized generously ONCE and never changed again: chunklet `i` lives at
/// `PD_RESERVED_BYTES + i*CHUNKLET_SIZE`, so shrinking/growing this constant
/// would relocate every already-allocated chunklet (= data migration). 128 MiB
/// holds the 2×32 MiB superblock COW pair + 2×256 KiB bitmap COW pair with
/// ~63 MiB of slack for future on-disk metadata — so metadata growth stays
/// inside the reserved region and never disturbs chunklet addressing.
pub const PD_RESERVED_BYTES: u64 = 128 << 20;

/// Reserved on-disk capacity per superblock slot: 32 MiB. The manifest body
/// (pd_list + LD descriptors + cpg_list) may grow up to this bound, so an LD's
/// descriptor never hits a capacity wall — even fully fragmented after many
/// rebuilds. Writes are LENGTH-AWARE (`SuperblockSlot::encode` emits only the
/// used, block-aligned prefix), so a normal commit still writes ~4 KiB, not
/// 32 MiB — no write amplification.
pub const SUPERBLOCK_SLOT_CAPACITY: u64 = 32 << 20;

/// Slot offsets within the head/tail reserved region.
pub const SUPERBLOCK_SLOT_A_OFFSET: u64 = 0;
pub const SUPERBLOCK_SLOT_B_OFFSET: u64 = SUPERBLOCK_SLOT_CAPACITY; // 32 MiB
pub const BITMAP_SLOT_A_OFFSET: u64 = 2 * SUPERBLOCK_SLOT_CAPACITY; // 64 MiB
pub const BITMAP_SLOT_B_OFFSET: u64 = BITMAP_SLOT_A_OFFSET + BITMAP_SLOT_BYTES;

/// Where a PD keeps records of the writes that run, see `ld::intent`. Only in the head. In
/// pools of older versions nothing is there, and those versions leave it alone, so this needed
/// no new [`SUPERBLOCK_VERSION`].
pub const WRITE_INTENT_OFFSET: u64 = 96 << 20;
pub const WRITE_INTENT_BYTES: u64 = 8 << 20;

/// Bitmap region size per slot: 256 KiB. Supports up to 256 Ki chunklets = 256 TiB per PD.
pub const BITMAP_SLOT_BYTES: u64 = 256 * 1024;

/// Maximum number of chunklets per PD (limited by bitmap slot size, 1 byte / chunklet).
pub const MAX_CHUNKLETS_PER_PD: u32 = (BITMAP_SLOT_BYTES) as u32;

/// Per-chunklet header: 4 KiB at the start of every chunklet.
pub const CHUNKLET_HEADER_BYTES: u64 = 4096;

/// On-disk superblock format version. Bumped on any layout change.
///
/// v4: LD descriptor length is u32 (`ld/descriptor.rs`), so a fragmented LD may
/// use the whole slot instead of 64 KiB.
///
/// v3: 32 MiB superblock slot capacity (`SUPERBLOCK_SLOT_CAPACITY`) inside a
/// 128 MiB reserved region, with LENGTH-AWARE slot encoding (CRC follows the
/// body; only the used block-aligned prefix is written). Removes the 4028-byte
/// manifest wall (LD `num_rows` was capped ~13) and gives fault-rebuild /
/// large-pool headroom. v2: per-position RLE extent descriptors in a single
/// 4 KiB slot. v1: explicit per-chunklet members. Older pools are hard-rejected
/// — recreate the pool (Phase 0-7 policy: no on-disk migration).
pub const SUPERBLOCK_VERSION: u32 = 4;

/// Magic for chunklet superblock: ASCII "ONYXCHK1".
pub const SUPERBLOCK_MAGIC: &[u8; 8] = b"ONYXCHK1";

macro_rules! uuid_newtype {
    ($name:ident, $tag:literal) => {
        #[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash)]
        pub struct $name(pub Uuid);

        impl $name {
            pub fn new_v4() -> Self {
                Self(Uuid::new_v4())
            }

            pub fn nil() -> Self {
                Self(Uuid::nil())
            }

            pub fn from_bytes(bytes: [u8; 16]) -> Self {
                Self(Uuid::from_bytes(bytes))
            }

            pub fn to_bytes(self) -> [u8; 16] {
                *self.0.as_bytes()
            }

            pub fn is_nil(self) -> bool {
                self.0.is_nil()
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}({})", $tag, self.0)
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}", self.0)
            }
        }
    };
}

uuid_newtype!(PoolId, "Pool");
uuid_newtype!(PdId, "Pd");
uuid_newtype!(LdId, "Ld");
uuid_newtype!(CpgId, "Cpg");

/// Chunklet identity within a PD: (pd_id, index).
/// `index` is the chunklet ordinal on the PD, 0 = first chunklet.
#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Debug)]
pub struct ChunkletId {
    pub pd: PdId,
    pub index: u32,
}

impl ChunkletId {
    pub fn new(pd: PdId, index: u32) -> Self {
        Self { pd, index }
    }

    /// Byte offset of this chunklet within its PD.
    pub fn pd_offset_bytes(self) -> u64 {
        PD_RESERVED_BYTES + (self.index as u64) * CHUNKLET_SIZE
    }

    /// Byte offset of the user-data region (after the chunklet header).
    pub fn user_offset_bytes(self) -> u64 {
        self.pd_offset_bytes() + CHUNKLET_HEADER_BYTES
    }

    /// Bytes available for user data within this chunklet.
    pub fn user_capacity_bytes() -> u64 {
        CHUNKLET_SIZE - CHUNKLET_HEADER_BYTES
    }
}

impl fmt::Display for ChunkletId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}#{}", self.pd, self.index)
    }
}

/// State of a chunklet, encoded as 1 byte in the bitmap.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
#[repr(u8)]
pub enum ChunkletState {
    Free = 0,
    Used = 1,
    Spare = 2,
    Bad = 3,
    Migrating = 4,
}

impl ChunkletState {
    pub fn from_byte(b: u8) -> crate::ChunkletResult<Self> {
        match b {
            0 => Ok(Self::Free),
            1 => Ok(Self::Used),
            2 => Ok(Self::Spare),
            3 => Ok(Self::Bad),
            4 => Ok(Self::Migrating),
            other => Err(crate::ChunkletError::Format(format!(
                "unknown chunklet state byte: {}",
                other
            ))),
        }
    }
}

/// Placement/failure domain used by the allocator.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum HaDomain {
    /// One member per PD (default; works for all single-host NVMe pools).
    Pd,
    /// NUMA-local row placement: every row is allocated from one NUMA node.
    /// This avoids cross-socket stripes on dual-socket NVMe hosts.
    Numa,
    /// One member per PCIe switch. Not implemented yet.
    PcieSwitch,
}

impl HaDomain {
    pub fn is_supported(self) -> bool {
        matches!(self, HaDomain::Pd | HaDomain::Numa)
    }

    pub fn from_u8(b: u8) -> ChunkletResult<Self> {
        match b {
            0 => Ok(Self::Pd),
            1 => Ok(Self::Numa),
            2 => Ok(Self::PcieSwitch),
            other => Err(crate::ChunkletError::Format(format!(
                "unknown HaDomain byte: {}",
                other
            ))),
        }
    }
}

use crate::ChunkletResult;

/// RAID level supported by an LD. Phase numbers indicate when each lands.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
#[repr(u8)]
pub enum RaidLevel {
    /// Linear concat (P1). No redundancy, no striping; offset → single chunklet.
    Plain = 0,
    /// Mirror with N copies (P2). N=2 is RAID-1; combined with stripe rows = RAID-10.
    Mirror = 1,
    /// RAID-5: N data + 1 parity (P3).
    Raid5 = 2,
    /// RAID-6: N data + P + Q (P4).
    Raid6 = 3,
    /// RAID-0: striping, no redundancy (P3). Each row stripes across `row_size`
    /// chunklets at `strip_size_log2` granularity. Distinct from Plain (which
    /// is linear concat, single chunklet at a time).
    Raid0 = 4,
}

impl RaidLevel {
    pub fn from_u8(b: u8) -> ChunkletResult<Self> {
        match b {
            0 => Ok(Self::Plain),
            1 => Ok(Self::Mirror),
            2 => Ok(Self::Raid5),
            3 => Ok(Self::Raid6),
            4 => Ok(Self::Raid0),
            other => Err(crate::ChunkletError::Format(format!(
                "unknown RaidLevel byte: {}",
                other
            ))),
        }
    }

    /// Members that a set of `set_size` can lose and still have all its data.
    pub fn tolerance(self, set_size: usize) -> usize {
        match self {
            Self::Plain | Self::Raid0 => 0,
            Self::Mirror => set_size.saturating_sub(1),
            Self::Raid5 => 1,
            Self::Raid6 => 2,
        }
    }
}

/// Role of a chunklet within an LD's RAID set.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
#[repr(u8)]
pub enum LdRole {
    Data = 0,
    ParityP = 1,
    ParityQ = 2,
    /// Reserved for future spare-promotion records.
    Spare = 3,
}

impl LdRole {
    pub fn from_u8(b: u8) -> ChunkletResult<Self> {
        match b {
            0 => Ok(Self::Data),
            1 => Ok(Self::ParityP),
            2 => Ok(Self::ParityQ),
            3 => Ok(Self::Spare),
            other => Err(crate::ChunkletError::Format(format!(
                "unknown LdRole byte: {}",
                other
            ))),
        }
    }
}

/// One chunklet member of an LD: which PD, which chunklet on that PD, what
/// role it plays, and the rebuild generation counter.
///
/// `generation` increments each time this member is rebuilt onto a fresh
/// chunklet. The same value is stamped into the chunklet header at rebuild
/// time, so a crash mid-rebuild leaves a header generation that mismatches
/// the descriptor — the discrepancy is logged at open time. Stored in one
/// of the previously-reserved bytes of the on-disk member encoding (no
/// SUPERBLOCK_VERSION bump). Wrap-around at 256 is theoretical; same
/// (PD, chunklet_index) being rebuilt 256 times without intermediate drop
/// is not realistic.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub struct LdMember {
    pub pd: PdId,
    pub chunklet_index: u32,
    pub role: LdRole,
    pub generation: u8,
}
