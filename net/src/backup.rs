//! Saving the history of a group to a file, and starting a new group from it.
//! Both work on a node's directory. No certificate gives access to this over the
//! network, because a backup holds the data of all tenants.
use crate::Config;
use atto_eventlog::backup::{save, Backup};
use atto_eventlog_raft::{Error, JOURNAL};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::Path;
use std::process::{Command, Stdio};

fn told(backup: &Backup) -> String {
    let digest: String = backup.digest.iter().map(|b| format!("{b:02x}")).collect();
    let Backup { group, index, .. } = backup;
    format!("group {group}\nindex {index}\ndigest {digest}\n")
}

/// Copy the history of the node in `dir`, which may be running, to a new file.
pub fn backup(dir: &Path, file: &Path) -> Result<String, String> {
    if file.exists() {
        return Err(format!("{} exists already", file.display()));
    }
    let config = Config::read(dir)?;
    let mut part = file.as_os_str().to_owned();
    part.push(".part");
    let part = Path::new(&part);
    let saved = copy(&config, part, &mut io::sink())
        .and_then(|saved| finish(part, file).map(|()| saved))
        .inspect_err(|_| drop(fs::remove_file(part)))?;
    Ok(told(&saved))
}

/// Write the history to `part`, through the program in `node.conf` if there is one.
/// `also` gets what the program gets.
pub(crate) fn copy(config: &Config, part: &Path, also: &mut dyn Write) -> Result<Backup, String> {
    let text = |e: io::Error| format!("{}: {e}", part.display());
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let file = options.open(part).map_err(text)?;
    let journal = config.dir.join(JOURNAL);
    let mut pour = |out: &mut dyn Write| {
        let mut out = BufWriter::with_capacity(1 << 16, Both(out, also));
        let saved = save(&journal, &mut out).map_err(|e| format!("no backup: {e}"))?;
        out.flush().map_err(text)?;
        Ok(saved)
    };
    let saved = match config.backup_through.split_first() {
        None => pour(&mut &file),
        Some((program, words)) => {
            let out = file.try_clone().map_err(text)?;
            let mut child = Command::new(program)
                .args(words)
                .stdin(Stdio::piped())
                .stdout(out)
                .spawn()
                .map_err(|e| format!("{program}: {e}"))?;
            // The program goes on until its input is closed.
            let saved = child.stdin.take().map(|mut input| pour(&mut input));
            let status = child.wait().map_err(|e| format!("{program}: {e}"))?;
            match status.success() {
                true => saved.unwrap_or(Err(format!("{program} has no input"))),
                // This is why it took no more input.
                false => Err(format!("no backup: {program} failed, {status}")),
            }
        }
    }?;
    file.sync_all().map_err(text)?;
    Ok(saved)
}

/// Give a complete file its name. It is there after a power loss too.
pub(crate) fn finish(part: &Path, file: &Path) -> Result<(), String> {
    let text = |e: io::Error| format!("{}: {e}", file.display());
    fs::rename(part, file).map_err(text)?;
    let parent = file.parent().filter(|dir| !dir.as_os_str().is_empty());
    let parent = File::open(parent.unwrap_or(Path::new("."))).and_then(|dir| dir.sync_all());
    parent.map_err(text)
}

struct Both<'a>(&'a mut dyn Write, &'a mut dyn Write);

impl Write for Both<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.write_all(bytes)?;
        self.1.write_all(bytes)?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()?;
        self.1.flush()
    }
}

/// Give the node in `dir`, which never ran, the history in `file`, or from the
/// standard input if that is `-`. `number` counts the restores of this group.
pub fn restore(dir: &Path, file: &Path, number: &str) -> Result<String, String> {
    let number = number
        .parse()
        .map_err(|_| format!("not a number: {number}"))?;
    let config = Config::read(dir)?;
    let input: Box<dyn Read> = match file == Path::new("-") {
        true => Box::new(io::stdin()),
        false => Box::new(File::open(file).map_err(|e| format!("{}: {e}", file.display()))?),
    };
    let mut input = BufReader::new(input);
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
