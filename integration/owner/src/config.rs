//! `owner.conf`. The directory also holds `ca.der`, `cert.der` and `key.der`.
use atto_eventlog::{Key, StreamId};
use atto_eventlog_net::{Client, Identity, Member, Stream};
use std::{fs, path::Path};

/// Lines are `word value...`. `#` starts a comment.
///
/// ```text
/// member 1 10.0.0.1:7001              # a journal node, where it listens for clients
/// stream alice acme bank account 42   # name in the program, then the stream's
///                                     # tenant, namespace, type and integer key
/// ```
pub fn read(dir: &Path) -> Result<Vec<(String, Stream)>, String> {
    let file = |name: &str| {
        let path = dir.join(name);
        fs::read(&path).map_err(|e| format!("{}: {e}", path.display()))
    };
    let text = String::from_utf8(file("owner.conf")?).map_err(|e| e.to_string())?;
    let (mut members, mut streams) = (vec![], vec![]);
    for line in text.lines() {
        let line = line.split('#').next().unwrap_or_default();
        let bad = || format!("cannot read: {line}");
        match line.split_whitespace().collect::<Vec<_>>()[..] {
            [] => {}
            ["member", id, address] => members.push(Member {
                id: id.parse().map_err(|_| bad())?,
                address: address.into(),
            }),
            ["stream", name, tenant, namespace, kind, key] => {
                let key = Key::Int(key.parse().map_err(|_| bad())?);
                let id = StreamId::new(tenant, namespace, kind, key).map_err(|_| bad())?;
                if streams.iter().any(|(n, i)| n == name || *i == id) {
                    return Err(format!("repeated: {line}"));
                }
                streams.push((name.to_string(), id));
            }
            _ => return Err(bad()),
        }
    }
    if members.is_empty() || streams.is_empty() {
        return Err("needs a member and a stream".into());
    }
    let identity = Identity {
        ca: file("ca.der")?,
        cert: file("cert.der")?,
        key: file("key.der")?,
    };
    let open = |id| Stream::new(Client::new(members.clone(), identity.clone()), id);
    Ok(streams.into_iter().map(|(n, id)| (n, open(id))).collect())
}
