use std::path::PathBuf;

use thiserror::Error;

pub type ChunkletResult<T> = Result<T, ChunkletError>;

#[derive(Debug, Error)]
pub enum ChunkletError {
    #[error("device {path}: {reason}")]
    Device { path: PathBuf, reason: String },

    #[error("io: {0}")]
    Io(#[from] std::io::Error),

    #[error("config: {0}")]
    Config(String),

    #[error("on-disk format: {0}")]
    Format(String),

    #[error("crc mismatch in {what}: stored={stored:08x} computed={computed:08x}")]
    Crc {
        what: String,
        stored: u32,
        computed: u32,
    },

    #[error("no valid superblock on {path}")]
    NoValidSuperblock { path: PathBuf },

    #[error(
        "{path} has superblock version {found}, this build reads only version {supported}; \
         there is no on-disk migration: recreate the pool or use the build that wrote it"
    )]
    UnsupportedVersion {
        path: PathBuf,
        found: u32,
        supported: u32,
    },

    #[error("pool device {path} is held by another process (flock LOCK_EX failed)")]
    PoolLocked { path: PathBuf },

    #[error("pool inconsistency: {0}")]
    PoolMismatch(String),

    #[error("not enough free chunklets on PD {pd:?}: need {need}, have {have}")]
    NoSpace {
        pd: crate::types::PdId,
        need: u32,
        have: u32,
    },

    #[error("invariant violated: {0}")]
    Invariant(String),

    #[error("unsupported: {0}")]
    Unsupported(String),

    #[error("{raid:?} set {set_idx}: {failed} failed members exceeds redundancy budget {budget}")]
    WriteRedundancyExceeded {
        raid: crate::types::RaidLevel,
        set_idx: usize,
        failed: usize,
        budget: usize,
    },
}

impl ChunkletError {
    /// True if a device failed an IO, as opposed to a request that is wrong on
    /// any device.
    pub(crate) fn is_device_fault(&self) -> bool {
        matches!(self, Self::Device { .. } | Self::Io(_))
    }
}
