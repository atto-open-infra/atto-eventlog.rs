//! One node's `node.conf`. Certificate files are DER and sit next to it.
use crate::Schedule;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Lines are `word value...`. `#` starts a comment.
///
/// ```text
/// node 1
/// group accounts
/// peers 10.0.0.1:7000           # where this node listens for the others
/// clients 10.0.0.1:7001         # where it listens for clients
/// peer 2 10.0.0.2:7000 node-2.der  # a second certificate may follow
/// tenant acme acme.der          # clients with this certificate act for acme
/// admin admin.der               # may add and remove nodes, optional
/// keep 4096                     # Raft log entries to hold, optional
/// metrics /var/lib/node_exporter/atto.prom  # where to write numbers, optional
/// backup /backups 24 7          # a directory, hours between two, how many to keep, optional
/// backup_through age -r age1... # a program that encrypts backups, optional
/// reserve 1024                  # MB to keep free on the disk, optional
/// lease 5000                    # ms before a silent owner can be replaced, optional
/// ```
/// Another node: its ID, address and certificates. It can have two while it changes
/// from one to the other.
pub type Listed = (u64, String, Vec<Vec<u8>>);

#[derive(Clone)]
pub struct Config {
    pub id: u64,
    pub group: String,
    pub dir: PathBuf,
    pub peer_address: String,
    pub client_address: String,
    /// The other nodes. Those that are added later are in the journal. A line here
    /// comes before what the journal says.
    pub peers: Vec<Listed>,
    pub tenants: Vec<(String, Vec<u8>)>,
    pub admins: Vec<Vec<u8>>,
    pub keep: u64,
    /// Bytes. `None` is the default, see `space`.
    pub reserve: Option<u64>,
    pub lease: Duration,
    /// A file that is replaced every ten seconds.
    pub metrics: Option<PathBuf>,
    pub backup: Option<Schedule>,
    /// A program and its arguments. It changes a backup on its way to the file.
    pub backup_through: Vec<String>,
    pub ca: Vec<u8>,
    pub cert: Vec<u8>,
    pub key: Vec<u8>,
}

impl Config {
    /// What a running node cannot take over from `new`.
    pub(crate) fn fixed(&self, new: &Self) -> Vec<&'static str> {
        let same = [
            ("node", self.id == new.id),
            ("group", self.group == new.group),
            ("peers", self.peer_address == new.peer_address),
            ("clients", self.client_address == new.client_address),
            ("keep", self.keep == new.keep),
            ("reserve", self.reserve == new.reserve),
            ("lease", self.lease == new.lease),
            ("metrics", self.metrics == new.metrics),
            ("backup", self.backup == new.backup),
            ("backup_through", self.backup_through == new.backup_through),
            ("ca.der", self.ca == new.ca),
        ];
        let changed = same.into_iter().filter(|(_, same)| !same);
        changed.map(|(name, _)| name).collect()
    }

    pub fn read(dir: &Path) -> Result<Self, String> {
        let file = |name: &str| {
            let path = dir.join(name);
            fs::read(&path).map_err(|e| format!("{}: {e}", path.display()))
        };
        let text = String::from_utf8(file("node.conf")?).map_err(|e| e.to_string())?;
        let (mut id, mut group, mut peer_address, mut client_address) = (None, None, None, None);
        let (mut keep, mut lease, mut reserve) = (None, None, None);
        let (mut metrics, mut backup, mut backup_through) = (None, None, vec![]);
        let (mut peers, mut tenants, mut admins) = (vec![], vec![], vec![]);
        for line in text.lines() {
            let line = line.split('#').next().unwrap_or_default();
            let words: Vec<&str> = line.split_whitespace().collect();
            let once = |slot: &mut Option<String>, value: &str| match slot.replace(value.into()) {
                None => Ok(()),
                Some(_) => Err(format!("repeated: {line}")),
            };
            match words[..] {
                [] => {}
                ["node", value] => once(&mut id, value)?,
                ["group", value] => once(&mut group, value)?,
                ["peers", value] => once(&mut peer_address, value)?,
                ["clients", value] => once(&mut client_address, value)?,
                ["keep", value] => once(&mut keep, value)?,
                ["metrics", value] => once(&mut metrics, value)?,
                ["backup", to, hours, keep] if backup.is_none() => {
                    let count = |word: &str| match word.parse() {
                        Ok(count @ 1..=1_000_000) => Ok(count),
                        _ => Err(format!("bad number: {line}")),
                    };
                    backup = Some(Schedule {
                        dir: dir.join(to),
                        every: count(hours)? * 3600,
                        keep: count(keep)? as usize,
                    });
                }
                ["backup_through", ref through @ ..]
                    if !through.is_empty() && backup_through.is_empty() =>
                {
                    backup_through = through.iter().map(|word| word.to_string()).collect();
                }
                ["reserve", value] => once(&mut reserve, value)?,
                ["lease", value] => once(&mut lease, value)?,
                ["peer", peer, address, ref certs @ ..] if (1..=2).contains(&certs.len()) => {
                    let peer = peer.parse().map_err(|_| format!("bad ID: {line}"))?;
                    let certs: Result<_, _> = certs.iter().map(|cert| file(cert)).collect();
                    peers.push((peer, address.into(), certs?));
                }
                ["tenant", tenant, cert] => tenants.push((tenant.into(), file(cert)?)),
                ["admin", cert] => admins.push(file(cert)?),
                _ => return Err(format!("cannot read: {line}")),
            }
        }
        let need = |value: Option<String>, name| value.ok_or(format!("missing: {name}"));
        let id: u64 = need(id, "node")?.parse().map_err(|_| "bad node ID")?;
        let mut ids: Vec<u64> = peers.iter().map(|(peer, ..)| *peer).collect();
        ids.push(id);
        ids.sort();
        if ids[0] == 0 || ids.windows(2).any(|two| two[0] == two[1]) {
            return Err("every node needs its own ID, from 1".into());
        }
        // The first five start the group, so each must know the others. A later
        // node needs those that are there when it joins.
        let first = (1..=5).all(|one| ids.contains(&one));
        if (id <= 5 && !first) || ids.len() < 3 {
            return Err("too few peers".into());
        }
        let number = |value: Option<String>, name, default| match value.map(|v| v.parse()) {
            None => Ok(default),
            Some(Ok(value @ 1..)) => Ok(value),
            Some(_) => Err(format!("bad {name}")),
        };
        Ok(Self {
            id,
            group: need(group, "group")?,
            dir: dir.into(),
            peer_address: need(peer_address, "peers")?,
            client_address: need(client_address, "clients")?,
            peers,
            tenants,
            admins,
            keep: number(keep, "keep", 4096)?,
            metrics: metrics.map(|file| dir.join(file)),
            backup,
            backup_through,
            reserve: match reserve {
                None => None,
                some => Some(number(some, "reserve", 0)?.saturating_mul(1 << 20)),
            },
            lease: Duration::from_millis(number(lease, "lease", 5000)?),
            ca: file("ca.der")?,
            cert: file("cert.der")?,
            key: file("key.der")?,
        })
    }
}
