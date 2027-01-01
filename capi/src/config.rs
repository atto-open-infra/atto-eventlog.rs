//! `journal.conf`. The directory also holds `ca.der`, `cert.der` and `key.der`.
use atto_eventlog_net::{Client, Identity, Member};
use std::{fs, path::Path, time::Duration};

/// Lines are `word value...`. `#` starts a comment.
///
/// ```text
/// tenant acme                  # the name that the nodes have for cert.der
/// member 1 10.0.0.1:7001       # a journal node, where it listens for clients
/// patience 30000               # milliseconds that one call may take, optional
/// ```
pub fn read(dir: &Path) -> Result<(String, Client), String> {
    let file = |name: &str| {
        let path = dir.join(name);
        fs::read(&path).map_err(|e| format!("{}: {e}", path.display()))
    };
    let text = String::from_utf8(file("journal.conf")?).map_err(|e| e.to_string())?;
    let (mut tenant, mut members, mut patience) = (None, vec![], None);
    for line in text.lines() {
        let line = line.split('#').next().unwrap_or_default();
        let bad = || format!("cannot read: {line}");
        match line.split_whitespace().collect::<Vec<_>>()[..] {
            [] => {}
            ["tenant", name] if tenant.is_none() => tenant = Some(name.to_string()),
            ["member", id, address] => members.push(Member {
                id: id.parse().map_err(|_| bad())?,
                address: address.into(),
            }),
            ["patience", time] if patience.is_none() => {
                patience = Some(Duration::from_millis(time.parse().map_err(|_| bad())?));
            }
            _ => return Err(bad()),
        }
    }
    let tenant = tenant.ok_or("needs a tenant")?;
    if members.is_empty() {
        return Err("needs a member".into());
    }
    let identity = Identity {
        ca: file("ca.der")?,
        cert: file("cert.der")?,
        key: file("key.der")?,
    };
    let mut client = Client::new(members, identity);
    if let Some(patience) = patience {
        client.patience = patience;
    }
    Ok((tenant, client))
}
