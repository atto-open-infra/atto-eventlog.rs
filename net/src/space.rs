//! How much room a node's disk has left. All nodes store the same, so without a limit
//! they would all stop in the middle of a write at about the same time.
use crate::config::Config;
use std::path::PathBuf;

/// Kept free unless `node.conf` says otherwise: 5% of the disk, within these limits.
/// The lower one covers what SQLite needs for a moment, and what is written between
/// two measurements.
const LEAST: u64 = 64 << 20;
const MOST: u64 = 1 << 30;

#[derive(Clone)]
pub(crate) struct Space {
    dir: PathBuf,
    reserve: Option<u64>,
}

impl Space {
    pub(crate) fn new(config: &Config) -> Self {
        Self {
            dir: config.dir.clone(),
            reserve: config.reserve,
        }
    }

    pub(crate) fn free(&self) -> Option<u64> {
        measure(&self.dir).map(|(free, _)| free)
    }

    /// Whether the reserve would still be there with this much more on the disk.
    pub(crate) fn room(&self, bytes: u64) -> Option<bool> {
        let (free, total) = measure(&self.dir)?;
        Some(free.saturating_sub(bytes) >= self.reserve(total))
    }

    /// Whether less than the reserve is left. `None` if the system does not say.
    pub(crate) fn low(&self) -> Option<bool> {
        let (free, total) = measure(&self.dir)?;
        Some(free < self.reserve(total))
    }

    fn reserve(&self, total: u64) -> u64 {
        self.reserve.unwrap_or((total / 20).clamp(LEAST, MOST))
    }
}

/// Bytes that this process can still use, and bytes of the whole disk.
#[cfg(unix)]
fn measure(dir: &std::path::Path) -> Option<(u64, u64)> {
    let disk = rustix::fs::statvfs(dir).ok()?;
    let bytes = |blocks: u64| blocks.saturating_mul(disk.f_frsize);
    Some((bytes(disk.f_bavail), bytes(disk.f_blocks)))
}

#[cfg(not(unix))]
fn measure(_: &std::path::Path) -> Option<(u64, u64)> {
    None
}
