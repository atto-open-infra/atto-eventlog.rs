//! Giving the free space in a journal back to the disk, while its node is stopped.
use crate::node::PIECE;
use crate::Config;
use atto_eventlog::{Error, Replica};
use atto_eventlog_raft::JOURNAL;
use std::path::Path;

/// Compress the old commands of the node in `dir` and make its journal smaller.
pub fn shrink(dir: &Path) -> Result<String, String> {
    let config = Config::read(dir)?;
    let file = dir.join(JOURNAL);
    // The newest changes can still be in the file next to it, which is gone afterwards.
    let newest = dir.join(format!("{JOURNAL}-wal"));
    let size = || {
        let data = std::fs::metadata(&file).map_err(|e| format!("{}: {e}", file.display()))?;
        let newest = std::fs::metadata(&newest).map_or(0, |data| data.len());
        Ok::<_, String>(data.len() + newest)
    };
    // Opening a journal that is not there would create one.
    let before = size()?;
    let done =
        Replica::open(&file, &config.group).and_then(|replica| replica.shrink(config.keep, PIECE));
    done.map_err(|error| match error {
        Error::Storage(why) => {
            format!("nothing is lost, but it was not made smaller: {why}. Is the node stopped, and the disk not full?")
        }
        other => other.to_string(),
    })?;
    Ok(format!("before {before} bytes\nnow {} bytes\n", size()?))
}
