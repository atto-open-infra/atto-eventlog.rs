//! Saving the history of a group to a file, and starting a new group from it.
//! Both work on a node's directory. No certificate gives access to this over the
//! network, because a backup holds the data of all tenants.
use crate::Config;
use atto_eventlog::backup::{save, Backup};
use atto_eventlog_raft::{Error, JOURNAL};
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, BufWriter, Write};
use std::path::Path;

fn told(backup: &Backup) -> String {
    let digest: String = backup.digest.iter().map(|b| format!("{b:02x}")).collect();
    let Backup { group, index, .. } = backup;
    format!("group {group}\nindex {index}\ndigest {digest}\n")
}

/// Copy the history of the node in `dir`, which may be running, to a new file.
pub fn backup(dir: &Path, file: &Path) -> Result<String, String> {
    let text = |e: std::io::Error| format!("{}: {e}", file.display());
    if file.exists() {
        return Err(format!("{} exists already", file.display()));
    }
    let mut part = file.as_os_str().to_owned();
    part.push(".part");
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut out = BufWriter::new(options.open(&part).map_err(text)?);
    let saved = match save(&dir.join(JOURNAL), &mut out) {
        Ok(saved) => saved,
        Err(error) => {
            let _ = fs::remove_file(&part);
            return Err(format!("no backup: {error}"));
        }
    };
    out.flush().map_err(text)?;
    out.get_ref().sync_all().map_err(text)?;
    fs::rename(&part, file).map_err(text)?;
    let parent = file.parent().filter(|dir| !dir.as_os_str().is_empty());
    let parent = File::open(parent.unwrap_or(Path::new("."))).and_then(|dir| dir.sync_all());
    parent.map_err(text)?;
    Ok(told(&saved))
}

/// Give the node in `dir`, which never ran, the history in `file`. `number` counts
/// the restores of this group.
pub fn restore(dir: &Path, file: &Path, number: &str) -> Result<String, String> {
    let number = number
        .parse()
        .map_err(|_| format!("not a number: {number}"))?;
    let config = Config::read(dir)?;
    let mut input = File::open(file)
        .map(BufReader::new)
        .map_err(|e| format!("{}: {e}", file.display()))?;
    let restored = atto_eventlog_raft::restore(config.id, dir, &config.group, number, &mut input)
        .map_err(|error| match error {
        Error::Journal(why) => why.to_string(),
        other => format!("{other:?}"),
    })?;
    Ok(format!(
        "{}goes on at {}\nThis must be the same on all five nodes. Restore all five before you start one.\n",
        told(&restored.backup),
        restored.index
    ))
}
