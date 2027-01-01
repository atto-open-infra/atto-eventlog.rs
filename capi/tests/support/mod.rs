//! Five nodes, and directories with `journal.conf` for programs that use them.
#![allow(dead_code)]
#[path = "../../../net/tests/support/mod.rs"]
pub mod nodes;

use std::path::PathBuf;

pub const TENANT: &str = "acme";

pub fn directory(cluster: &nodes::Cluster, tenant: &str, name: &str) -> PathBuf {
    let dir = cluster.root.path().join(name);
    std::fs::create_dir_all(&dir).unwrap();
    let mut conf = format!("tenant {tenant} # as in node.conf\n");
    for member in &cluster.members {
        conf += &format!("member {} {}\n", member.id, member.address);
    }
    let me = cluster.identity(tenant);
    let files: [(&str, &[u8]); 4] = [
        ("journal.conf", conf.as_bytes()),
        ("ca.der", &me.ca),
        ("cert.der", &me.cert),
        ("key.der", &me.key),
    ];
    for (file, bytes) in files {
        std::fs::write(dir.join(file), bytes).unwrap();
    }
    dir
}
