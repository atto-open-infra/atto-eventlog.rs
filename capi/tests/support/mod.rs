//! Five nodes, and directories with `journal.conf` for programs that use them.
#![allow(dead_code)]
#[path = "../../../net/tests/support/mod.rs"]
pub mod nodes;
pub mod owners;
pub mod transfers;

use atto_eventlog_net::{Identity, Member};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::Child;

pub const TENANT: &str = "acme";

/// The exit code, or `None` if the test killed it. A program that crashes ends with another signal.
pub fn code(child: &mut Child) -> Option<i32> {
    let status = child.wait().unwrap();
    assert!(matches!(status.signal(), None | Some(9)), "{status}");
    status.code()
}

pub fn directory(cluster: &nodes::Cluster, tenant: &str, name: &str) -> PathBuf {
    let dir = cluster.root.path().join(name);
    configure(&dir, tenant, &cluster.members, &cluster.identity(tenant));
    dir
}

pub fn configure(dir: &Path, tenant: &str, members: &[Member], me: &Identity) {
    std::fs::create_dir_all(dir).unwrap();
    let mut conf = format!("tenant {tenant} # as in node.conf\n");
    for member in members {
        conf += &format!("member {} {}\n", member.id, member.address);
    }
    let files: [(&str, &[u8]); 4] = [
        ("journal.conf", conf.as_bytes()),
        ("ca.der", &me.ca),
        ("cert.der", &me.cert),
        ("key.der", &me.key),
    ];
    for (file, bytes) in files {
        std::fs::write(dir.join(file), bytes).unwrap();
    }
}
