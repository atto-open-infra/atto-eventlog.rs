//! What an operator does to the group. The directory holds `admin.conf` with
//! one line `member ID ADDRESS` for each node, where it listens for clients,
//! and `ca.der`, `cert.der` and `key.der`.
use crate::{Client, Error, Identity, Member};
use atto_eventlog::Peer;
use std::fs;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(60);

fn client(dir: &Path) -> Result<Client, String> {
    let file = |name: &str| {
        let path = dir.join(name);
        fs::read(&path).map_err(|e| format!("{}: {e}", path.display()))
    };
    let text = String::from_utf8(file("admin.conf")?).map_err(|e| e.to_string())?;
    let mut members = vec![];
    for line in text.lines() {
        let line = line.split('#').next().unwrap_or_default();
        let bad = || format!("cannot read: {line}");
        match line.split_whitespace().collect::<Vec<_>>()[..] {
            [] => {}
            ["member", id, address] => members.push(Member {
                id: id.parse().map_err(|_| bad())?,
                address: address.into(),
            }),
            _ => return Err(bad()),
        }
    }
    if members.is_empty() {
        return Err("needs a member".into());
    }
    let identity = Identity {
        ca: file("ca.der")?,
        cert: file("cert.der")?,
        key: file("key.der")?,
    };
    Ok(Client::new(members, identity))
}

fn told(error: Error) -> String {
    match error {
        Error::Refused(why) => why.to_string(),
        Error::Unknown => "no answer. Show the members, then send it again".into(),
        Error::Unavailable => "no node accepted it".into(),
        Error::Forbidden => "this certificate may not do that".into(),
        Error::Outdated(nodes) => format!(
            "nodes {nodes:?} do not know this command or do not answer. Update or start them. \
             If one is gone for good, end with: lost ID"
        ),
        other => format!("{other:?}"),
    }
}

/// One line for each thing there is to know about the group.
pub fn show(dir: &Path) -> Result<String, String> {
    let group = client(dir)?.group().map_err(told)?;
    let state = if group.complete {
        "complete"
    } else {
        "changing"
    };
    let mut out = format!(
        "{state}\nvoters {:?}\nwanted {:?}\n",
        group.voters, group.wanted
    );
    for Peer {
        id, peers, clients, ..
    } in &group.added
    {
        out += &format!("added {id} peers {peers} clients {clients}\n");
    }
    Ok(out)
}

/// `words` are `add ID PEERS CLIENTS CERTIFICATE`, `remove ID`, or both, and
/// `lost ID...` for other nodes that are gone for good. This waits until the group has changed, for up to a minute.
pub fn change(dir: &Path, words: &[String]) -> Result<String, String> {
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    let number = |id: &str| id.parse().map_err(|_| format!("not an ID: {id}"));
    let (words, lost) = match words.iter().position(|word| *word == "lost") {
        Some(at) if at + 1 < words.len() => (&words[..at], &words[at + 1..]),
        Some(_) => return Err("lost needs an ID".into()),
        None => (&words[..], &[][..]),
    };
    let lost = lost.iter().map(|id| number(id));
    let lost: Vec<u64> = lost.collect::<Result<_, _>>()?;
    let (add, remove) = match *words {
        ["add", id, peers, clients, cert] => (Some((id, peers, clients, cert)), None),
        ["add", id, peers, clients, cert, "remove", old]
        | ["remove", old, "add", id, peers, clients, cert] => {
            (Some((id, peers, clients, cert)), Some(number(old)?))
        }
        ["remove", old] => (None, Some(number(old)?)),
        _ => return Err("say: add ID PEERS CLIENTS CERTIFICATE, remove ID, or both".into()),
    };
    let add = match add {
        None => None,
        Some((id, peers, clients, cert)) => Some(Peer {
            id: number(id)?,
            peers: peers.into(),
            clients: clients.into(),
            cert: fs::read(cert).map_err(|e| format!("{cert}: {e}"))?,
        }),
    };
    let mut client = client(dir)?;
    client
        .change_despite(add.as_ref(), remove, &lost)
        .map_err(told)?;
    let end = Instant::now() + WAIT;
    while !client.group().is_ok_and(|group| group.complete) {
        if Instant::now() >= end {
            return Err("accepted but not complete. It goes on once the new node is up".into());
        }
        thread::sleep(Duration::from_millis(200));
    }
    show(dir)
}
