//! Five nodes and two owners that share nothing but a slow network, on one Linux
//! computer. Each has its own network address and cable, and each node its own disk.
//! Power and cables are cut at random. Needs root, and the host from build.sh:
//!
//! ```sh
//! export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER="sudo env ATTO_ACTOR_HOST=$HOST"
//! cargo test --test machines -- --ignored --test-threads 1
//! ```
//!
//! A killed process keeps what the kernel has buffered. Here a disk first fails every
//! request, and is unmounted before it works again, so what was only buffered is lost.
//! ATTO_NODE_PRELOAD names a library for the nodes. With one that makes `fsync` do
//! nothing, `power_and_cables_are_cut` must fail.
#![cfg(target_os = "linux")]
mod support;

use atto_eventlog_net::{Client, Identity, Member};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};
use support::nodes::Authority;
use support::owners::{balance, host, number, Accounts, Owner, Random};
use support::{configure, TENANT};

/// Not a test by itself: the others run this binary again as a node.
#[test]
fn node_process() {
    support::nodes::node_process();
}

const OWNER: u64 = 6;
const STANDBY: u64 = 7;
const SECOND: Duration = Duration::from_secs(1);

fn sh(line: &str) -> String {
    let words: Vec<&str> = line.split_whitespace().collect();
    let output = Command::new(words[0]).args(&words[1..]).output().unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{line}: {error}");
    String::from_utf8(output.stdout).unwrap().trim().into()
}

/// For cleaning up, where most things are gone already.
fn attempt(line: &str) {
    let words: Vec<&str> = line.split_whitespace().collect();
    let _ = Command::new(words[0]).args(&words[1..]).output();
}

struct Disk {
    name: String,
    source: String,
    sectors: String,
    mount: PathBuf,
}

impl Disk {
    fn new(root: &std::path::Path, id: u64) -> Self {
        let image = root.join(format!("{id}.img"));
        sh(&format!("truncate -s 256M {}", image.display()));
        let source = sh(&format!("losetup --find --show {}", image.display()));
        let sectors = sh(&format!("blockdev --getsz {source}"));
        let mount = root.join(id.to_string());
        std::fs::create_dir(&mount).unwrap();
        let name = format!("atto-disk-{id}");
        let disk = Self {
            name,
            source,
            sectors,
            mount,
        };
        let table = disk.table(true);
        let mut create = Command::new("dmsetup");
        let create = create.args(["create", &disk.name, "--table", &table]);
        assert!(create.status().unwrap().success());
        sh(&format!("mkfs.ext4 -q /dev/mapper/{}", disk.name));
        disk.plug_in();
        disk
    }
    fn table(&self, works: bool) -> String {
        match works {
            true => format!("0 {} linear {} 0", self.sectors, self.source),
            false => format!("0 {} error", self.sectors),
        }
    }
    /// Later requests work, or all fail. Nothing is flushed.
    fn set(&self, works: bool) {
        sh(&format!(
            "dmsetup suspend --noflush --nolockfs {}",
            self.name
        ));
        let mut load = Command::new("dmsetup");
        let load = load.args(["load", &self.name, "--table", &self.table(works)]);
        assert!(load.status().unwrap().success());
        sh(&format!("dmsetup resume {}", self.name));
    }
    fn plug_in(&self) {
        sh(&format!(
            "mount /dev/mapper/{} {}",
            self.name,
            self.mount.display()
        ));
    }
}

impl Drop for Disk {
    fn drop(&mut self) {
        attempt(&format!("umount {}", self.mount.display()));
        attempt(&format!("dmsetup remove --retry {}", self.name));
        attempt(&format!("losetup -d {}", self.source));
    }
}

/// For `nsenter`, which changes nothing but the network. `ip netns exec` would also
/// give the process its own view of the mounted disks.
fn network(id: u64) -> String {
    format!("--net=/run/netns/atto-{id}")
}

/// Cables to one switch. The switch has its own network, so that no firewall rule of
/// this computer applies.
struct Network;

impl Network {
    fn new() -> Self {
        Self::remove();
        let network = Self;
        sh("ip netns add atto-switch");
        sh("ip -n atto-switch link add switch type bridge");
        sh("ip -n atto-switch link set switch up");
        // This computer itself, which checks the journal at the end.
        sh("ip link add atto-here type veth peer name p254 netns atto-switch");
        sh("ip -n atto-switch link set p254 master switch up");
        sh("ip addr add 10.77.0.254/24 dev atto-here");
        sh("ip link set atto-here up");
        for id in 1..=STANDBY {
            let inside = format!("-n atto-{id}");
            sh(&format!("ip netns add atto-{id}"));
            sh(&format!(
                "ip {inside} link add eth0 type veth peer name p{id} netns atto-switch"
            ));
            sh(&format!(
                "ip -n atto-switch link set p{id} master switch up"
            ));
            sh(&format!("ip {inside} addr add 10.77.0.{id}/24 dev eth0"));
            sh(&format!("ip {inside} link set eth0 up"));
            sh(&format!("ip {inside} link set lo up"));
            // About what two data centres of one city have, there and back.
            sh(&format!(
                "tc {inside} qdisc add dev eth0 root netem delay 2ms 1ms"
            ));
        }
        network
    }
    fn cable(&self, id: u64, works: bool) {
        let state = if works { "up" } else { "down" };
        sh(&format!("ip -n atto-switch link set p{id} {state}"));
    }
    fn remove() {
        for name in (1..=STANDBY).map(|id| id.to_string()) {
            attempt(&format!("ip netns del atto-{name}"));
        }
        attempt("ip netns del atto-switch");
        attempt("ip link del atto-here");
    }
}

impl Drop for Network {
    fn drop(&mut self) {
        Self::remove();
    }
}

struct Machines {
    nodes: Vec<Option<Child>>,
    disks: Vec<Disk>,
    network: Network,
    members: Vec<Member>,
    me: Identity,
    root: tempfile::TempDir,
}

impl Drop for Machines {
    fn drop(&mut self) {
        for node in self.nodes.iter_mut().flatten() {
            let _ = node.kill();
            let _ = node.wait();
        }
        if thread::panicking() {
            for disk in &self.disks {
                let log = std::fs::read_to_string(disk.mount.join("log"));
                eprintln!("--- {}\n{}", disk.name, log.unwrap_or_default());
            }
        }
    }
}

impl Machines {
    fn new(lease: u64) -> Self {
        let root = tempfile::tempdir().unwrap();
        let network = Network::new();
        let disks: Vec<_> = (1..=5).map(|id| Disk::new(root.path(), id)).collect();
        let authority = Authority::new();
        let nodes: Vec<_> = (1..=5)
            .map(|id| authority.issue(&format!("node-{id}")))
            .collect();
        let me = authority.issue(TENANT);
        for (disk, id) in disks.iter().zip(1..) {
            let mut conf = format!(
                "node {id}\ngroup accounts\nkeep 1000\nlease {lease}\ntenant {TENANT} me.der\n\
                 peers 10.77.0.{id}:7000\nclients 10.77.0.{id}:7001\n"
            );
            let write = |name: &str, bytes: &[u8]| {
                std::fs::write(disk.mount.join(name), bytes).unwrap();
            };
            for (peer, identity) in (1..).zip(&nodes) {
                write(&format!("node-{peer}.der"), &identity.cert);
                if peer != id {
                    conf += &format!("peer {peer} 10.77.0.{peer}:7000 node-{peer}.der\n");
                }
            }
            write("node.conf", conf.as_bytes());
            write("ca.der", &nodes[id - 1].ca);
            write("cert.der", &nodes[id - 1].cert);
            write("key.der", &nodes[id - 1].key);
            write("me.der", &me.cert);
            // An operator would check this before the first start.
            sh(&format!("sync -f {}", disk.mount.display()));
        }
        let member = |id| Member {
            id,
            address: format!("10.77.0.{id}:7001"),
        };
        let mut machines = Self {
            nodes: (1..=5).map(|_| None).collect(),
            disks,
            network,
            members: (1..=5).map(member).collect(),
            me,
            root,
        };
        (1..=5).for_each(|id| machines.start(id));
        machines
    }

    fn start(&mut self, id: u64) {
        let dir = &self.disks[id as usize - 1].mount;
        let mut options = std::fs::File::options();
        let log = options.create(true).append(true).open(dir.join("log"));
        let mut command = Command::new("nsenter");
        command
            .arg(network(id))
            .arg(std::env::current_exe().unwrap())
            .args(["node_process", "--exact", "--nocapture"])
            .env("ATTO_EVENTLOG_NODE", dir)
            .stdout(Stdio::null())
            .stderr(log.unwrap());
        if let Ok(library) = std::env::var("ATTO_NODE_PRELOAD") {
            command.env("LD_PRELOAD", library);
        }
        self.nodes[id as usize - 1] = Some(command.spawn().unwrap());
    }

    /// Cut the power of these nodes at the same time, and start them again.
    fn cut_power(&mut self, ids: &[u64], random: &mut Random) {
        let waits: Vec<_> = ids.iter().map(|_| random.below(30)).collect();
        thread::scope(|scope| {
            for ((node, disk), id) in self.nodes.iter_mut().zip(&self.disks).zip(1..) {
                let Some(at) = ids.iter().position(|one| *one == id) else {
                    continue;
                };
                let wait = Duration::from_millis(waits[at]);
                scope.spawn(move || {
                    disk.set(false);
                    // The node notices that its disk is gone, or has no time for it.
                    thread::sleep(wait);
                    let mut node = node.take().unwrap();
                    node.kill().unwrap();
                    node.wait().unwrap();
                    sh(&format!("umount {}", disk.mount.display()));
                    disk.set(true);
                    disk.plug_in();
                });
            }
        });
        ids.iter().for_each(|id| self.start(*id));
    }

    fn owner(&self, at: u64, accounts: usize) -> Owner {
        Owner::start_in(&["nsenter", &network(at)], &self.dir(), accounts)
    }

    fn dir(&self) -> PathBuf {
        let dir = self.root.path().join("owner");
        configure(&dir, TENANT, &self.members, &self.me);
        dir
    }

    fn client(&self) -> Client {
        Client::new(self.members.clone(), self.me.clone())
    }
}

/// Some different nodes.
fn some(random: &mut Random, count: usize) -> Vec<u64> {
    let mut ids: Vec<u64> = (1..=5).collect();
    while ids.len() > count {
        ids.remove(random.below(ids.len() as u64) as usize);
    }
    ids
}

#[test]
#[ignore = "needs root on Linux"]
fn power_and_cables_are_cut() {
    const ACCOUNTS: usize = 8;
    host();
    let seed = number("ATTO_CHAOS_SEED", 1);
    println!("seed {seed}");
    let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut machines = Machines::new(1000);
    let mut accounts = Accounts::default();
    let (mut power, mut all, mut cables, mut owners) = (0, 0, 0, 0);
    let begin = Instant::now();
    let end = begin + Duration::from_secs(number("ATTO_CHAOS_SECONDS", 40));
    while Instant::now() < end {
        let owner = machines.owner(OWNER, ACCOUNTS);
        let first = owner.line(60 * SECOND);
        accounts.hear(&first.expect("the owner says nothing"));
        for _ in 0..4 {
            accounts.listen(&owner, Duration::from_millis(300 + random.below(1200)));
            let fault = random.below(5);
            let ids = some(&mut random, [1, 2, 5, 1, 2][fault as usize]);
            if fault < 3 {
                machines.cut_power(&ids, &mut random);
                power += ids.len();
                all += (ids.len() == 5) as u64;
                continue;
            }
            ids.iter().for_each(|id| machines.network.cable(*id, false));
            accounts.listen(&owner, Duration::from_millis(random.below(2000)));
            ids.iter().for_each(|id| machines.network.cable(*id, true));
            cables += ids.len();
        }
        accounts.listen(&owner, Duration::from_millis(random.below(1000)));
        accounts.kill(owner);
        owners += 1;
    }
    let time = begin.elapsed().as_secs();
    let effects = accounts.check(|| machines.client(), &machines.dir());
    println!(
        "{} acknowledged commands in {time} s, {} stored without a reply, {effects} effects",
        accounts.acknowledged, accounts.stored_only
    );
    println!("power cut {power} times, {all} times for all five nodes at once, {cables} cables pulled, {owners} owners killed");
    assert!(accounts.acknowledged > 100 && all > 0, "nothing was tested");
}

#[test]
#[ignore = "needs root on Linux"]
fn a_standby_takes_over_when_the_cable_of_the_owner_is_pulled() {
    host();
    let machines = Machines::new(2000);
    let mut accounts = Accounts::default();
    let old = machines.owner(OWNER, 3);
    while accounts.acknowledged < 30 {
        accounts.hear(&old.line(60 * SECOND).expect("the owner says nothing"));
    }
    let new = machines.owner(STANDBY, 3);
    accounts.listen(&old, 4 * SECOND);
    assert!(new.line(SECOND / 10).is_none());

    machines.network.cable(OWNER, false);
    let cut = Instant::now();
    while let Some(line) = old.line(SECOND / 10) {
        accounts.hear(&line);
    }
    let (before, mut opened) = (accounts.acknowledged, BTreeMap::new());
    while accounts.acknowledged < before + 30 {
        let line = new.line(60 * SECOND).expect("the standby says nothing");
        if opened.is_empty() {
            println!("the standby took over after {:?}", cut.elapsed());
        }
        accounts.hear(&line);
        opened.entry(line.name).or_insert(line.commands);
    }
    machines.network.cable(OWNER, true);
    let mut lost = 0;
    while lost < 3 {
        let line = old.line(60 * SECOND).expect("the old owner says nothing");
        if line.kind == "lost" {
            lost += 1;
            continue;
        }
        // The nodes stored this one before the standby came.
        assert!(
            line.kind == "ack" && line.commands <= opened[&line.name],
            "{line:?}"
        );
        assert_eq!(line.balance, balance(line.commands));
    }
    drop(old);
    accounts.kill(new);
    accounts.check(|| machines.client(), &machines.dir());
}
