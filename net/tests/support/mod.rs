//! Real processes that talk over TLS on this machine, five at first. Each
//! directed link between two of these goes through a relay that the test can cut.
//! A test binary runs itself again as a node, so it needs a `node_process` test.
#![allow(dead_code)]
pub mod bank;
pub mod faults;

use atto_eventlog::{Append, Event, Key, Peer, StreamId};
use atto_eventlog_net::{Client, Config, Identity, Member, Stream};
use rcgen::{BasicConstraints, Certificate, CertificateParams, IsCa, KeyPair};
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

const NODE: &str = "ATTO_EVENTLOG_NODE";

/// Call this from a test named `node_process` in the root of the test file.
pub fn node_process() {
    if let Ok(dir) = std::env::var(NODE) {
        let end = Instant::now() + Duration::from_secs(5);
        loop {
            let config = Config::read(dir.as_ref()).unwrap();
            let why = atto_eventlog_net::serve(config);
            // A process that another test starts just now has a copy of every
            // socket here, until it becomes another program.
            if why.contains("Address already in use") && Instant::now() < end {
                eprintln!("its port is taken, trying again");
                thread::sleep(Duration::from_millis(20));
                continue;
            }
            eprintln!("stopped: {why}");
            std::process::exit(1);
        }
    }
}

pub fn stream(tenant: &str, key: i64) -> StreamId {
    StreamId::new(tenant, "bank", "account", Key::Int(key)).unwrap()
}

/// Append one event whose payload, request and receipt are the operation ID.
pub fn add(
    stream: &mut Stream,
    epoch: i64,
    expected: i64,
    operation: &str,
) -> Result<atto_eventlog::Appended, atto_eventlog_net::Error> {
    let event = Event {
        kind: 1,
        schema: 1,
        payload: operation.as_bytes().to_vec(),
    };
    stream.append(&Append {
        epoch,
        expected,
        operation,
        request: operation.as_bytes(),
        events: &[event],
        receipt: operation.as_bytes(),
        outbox: &[],
    })
}

pub type Results = Vec<Result<atto_eventlog::Appended, atto_eventlog_net::Error>>;

/// Append `count` events at once, each as a command of its own. Their names go on
/// from the head.
pub fn add_each(stream: &mut Stream, epoch: i64, head: i64, count: i64) -> Results {
    let names: Vec<String> = (head..head + count).map(|n| format!("op{n}")).collect();
    let event = |name: &String| Event {
        kind: 1,
        schema: 1,
        payload: name.as_bytes().to_vec(),
    };
    let events: Vec<[Event; 1]> = names.iter().map(|name| [event(name)]).collect();
    let one = |(expected, (name, events))| {
        let name: &String = name;
        let events: &[Event; 1] = events;
        Append {
            epoch,
            expected,
            operation: name,
            request: name.as_bytes(),
            events,
            receipt: name.as_bytes(),
            outbox: &[],
        }
    };
    let all: Vec<Append> = (head..).zip(names.iter().zip(&events)).map(one).collect();
    stream.append_each(&all).unwrap()
}

/// Every payload of a stream, oldest first.
pub fn payloads(stream: &mut Stream) -> Vec<String> {
    let (mut all, mut after) = (vec![], 0);
    loop {
        let page = stream.read(after, 100).unwrap();
        let Some(last) = page.last() else { return all };
        after = last.sequence;
        all.extend(
            page.into_iter()
                .map(|r| String::from_utf8(r.event.payload).unwrap()),
        );
    }
}

pub struct Authority(Certificate, KeyPair);

impl Authority {
    pub fn new() -> Self {
        let mut params = CertificateParams::new(vec![]).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        Self(params.self_signed(&key).unwrap(), key)
    }
    pub fn issue(&self, name: &str) -> Identity {
        let key = KeyPair::generate().unwrap();
        let params = CertificateParams::new(vec![name.into()]).unwrap();
        let cert = params.signed_by(&key, &self.0, &self.1).unwrap();
        Identity {
            ca: self.0.der().to_vec(),
            cert: cert.der().to_vec(),
            key: key.serialize_der(),
        }
    }
}

/// Copies bytes between two addresses until it is cut. It gives its port back at the end: a
/// test that starts many groups would otherwise use all of them.
struct Relay {
    address: String,
    ended: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
    open: Arc<AtomicBool>,
    live: Arc<Mutex<Vec<TcpStream>>>,
}

impl Relay {
    fn new(socket: TcpListener, to: String) -> Self {
        let mut relay = Self {
            address: socket.local_addr().unwrap().to_string(),
            ended: Arc::default(),
            thread: None,
            open: Arc::new(AtomicBool::new(true)),
            live: Arc::default(),
        };
        let (open, live) = (relay.open.clone(), relay.live.clone());
        let ended = relay.ended.clone();
        relay.thread = Some(thread::spawn(move || {
            for near in socket.incoming().flatten() {
                if ended.load(Ordering::Acquire) {
                    return;
                }
                let Ok(far) = TcpStream::connect(&to) else {
                    continue;
                };
                let mut live = live.lock().unwrap();
                if !open.load(Ordering::Acquire) {
                    continue;
                }
                for (from, to) in [(&near, &far), (&far, &near)] {
                    let (mut from, mut to) = (from.try_clone().unwrap(), to.try_clone().unwrap());
                    thread::spawn(move || {
                        let _ = std::io::copy(&mut from, &mut to);
                        let _ = to.shutdown(Shutdown::Both);
                    });
                }
                live.extend([near, far]);
            }
        }));
        relay
    }
    fn set(&self, open: bool) {
        let mut live = self.live.lock().unwrap();
        self.open.store(open, Ordering::Release);
        if !open {
            for socket in live.drain(..) {
                let _ = socket.shutdown(Shutdown::Both);
            }
        }
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.ended.store(true, Ordering::Release);
        self.set(false);
        // So that the thread looks.
        if TcpStream::connect(&self.address).is_ok() {
            let _ = self.thread.take().unwrap().join();
        }
    }
}

pub struct Cluster {
    pub root: tempfile::TempDir,
    pub authority: Authority,
    pub members: Vec<Member>,
    pub peer_addresses: Vec<String>,
    pub certificates: Vec<Vec<u8>>,
    /// The lines that are the same in every `node.conf`.
    common: String,
    tenants: Vec<(String, Identity)>,
    admin: Identity,
    nodes: Vec<Option<Child>>,
    relays: Vec<(u64, u64, Relay)>,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for child in self.nodes.iter_mut().flatten() {
            let _ = child.kill();
            let _ = child.wait();
        }
        if thread::panicking() {
            for id in 1..=self.nodes.len() as u64 {
                eprintln!("--- node {id}\n{}", self.log(id));
            }
        }
    }
}

impl Cluster {
    pub fn new(tenants: &[&str], keep: u64) -> Self {
        Self::with_lease(tenants, keep, 300)
    }

    /// `lease` is in milliseconds.
    pub fn with_lease(tenants: &[&str], keep: u64, lease: u64) -> Self {
        let root = tempfile::tempdir().unwrap();
        let authority = Authority::new();
        let nodes: Vec<Identity> = (1..=5)
            .map(|id| authority.issue(&format!("node-{id}")))
            .collect();
        let tenants: Vec<_> = tenants
            .iter()
            .map(|name| (name.to_string(), authority.issue(name)))
            .collect();
        let admin = authority.issue("admin");
        let mut common = format!("group accounts\nkeep {keep}\nlease {lease}\nadmin admin.der\n");
        for (name, _) in &tenants {
            common += &format!("tenant {name} {name}.der\n");
        }
        // Held until every port is chosen, so that no two are the same.
        let (held, ports): (Vec<_>, Vec<_>) = (0..10).map(|_| port()).unzip();
        let mut relays = vec![];
        let mut configs = vec![];
        for id in 1..=5u64 {
            let at = id as usize - 1;
            let mut text = format!(
                "node {id}\npeers {}\nclients {}\n{common}",
                ports[at],
                ports[at + 5]
            );
            for peer in (1..=5u64).filter(|peer| *peer != id) {
                let (socket, address) = port();
                relays.push((
                    id,
                    peer,
                    Relay::new(socket, ports[peer as usize - 1].clone()),
                ));
                text += &format!("peer {peer} {address} node-{peer}.der\n");
            }
            configs.push(text);
        }
        for (at, text) in configs.iter().enumerate() {
            let dir = root.path().join((at + 1).to_string());
            std::fs::create_dir(&dir).unwrap();
            let write = |name: &str, bytes: &[u8]| std::fs::write(dir.join(name), bytes).unwrap();
            write("node.conf", text.as_bytes());
            write("ca.der", &nodes[at].ca);
            write("cert.der", &nodes[at].cert);
            write("key.der", &nodes[at].key);
            for (peer, identity) in nodes.iter().enumerate() {
                write(&format!("node-{}.der", peer + 1), &identity.cert);
            }
            write("admin.der", &admin.cert);
            for (name, identity) in &tenants {
                write(&format!("{name}.der"), &identity.cert);
            }
        }
        drop(held);
        let member = |id| Member {
            id,
            address: ports[id as usize + 4].clone(),
        };
        let mut cluster = Self {
            root,
            authority,
            members: (1..=5).map(member).collect(),
            peer_addresses: ports[..5].to_vec(),
            certificates: nodes.iter().map(|node| node.cert.clone()).collect(),
            common,
            admin,
            tenants,
            nodes: (0..5).map(|_| None).collect(),
            relays,
        };
        (1..=5).for_each(|id| cluster.start(id));
        // On a busy machine this takes longer than a leader waits for an answer.
        (1..=5).for_each(|id| cluster.reaches(id, 0));
        cluster
    }

    /// Start one more node with an empty directory, which knows `peers`. It is not
    /// in the group yet. Its links cannot be cut.
    pub fn create(&mut self, peers: &[u64]) -> Peer {
        let id = self.nodes.len() as u64 + 1;
        let identity = self.authority.issue(&format!("node-{id}"));
        let ((_one, listen), (_two, clients)) = (port(), port());
        let mut text = format!(
            "node {id}\npeers {listen}\nclients {clients}\n{}",
            self.common
        );
        let dir = self.dir(id);
        std::fs::create_dir(&dir).unwrap();
        let write = |name: &str, bytes: &[u8]| std::fs::write(dir.join(name), bytes).unwrap();
        for peer in peers {
            let at = *peer as usize - 1;
            text += &format!("peer {peer} {} node-{peer}.der\n", self.peer_addresses[at]);
            write(&format!("node-{peer}.der"), &self.certificates[at]);
        }
        write("node.conf", text.as_bytes());
        write("ca.der", &identity.ca);
        write("cert.der", &identity.cert);
        write("key.der", &identity.key);
        write("admin.der", &self.admin.cert);
        for (name, tenant) in &self.tenants {
            write(&format!("{name}.der"), &tenant.cert);
        }
        let address = clients.clone();
        self.members.push(Member { id, address });
        self.peer_addresses.push(listen.clone());
        self.certificates.push(identity.cert.clone());
        self.nodes.push(None);
        drop((_one, _two));
        self.start(id);
        Peer {
            id,
            peers: listen,
            clients,
            cert: identity.cert,
        }
    }

    pub fn admin(&self) -> Client {
        Client::new(self.members.clone(), self.admin.clone())
    }

    /// A directory for the operator's commands.
    pub fn operator(&self) -> PathBuf {
        let dir = self.root.path().join("operator");
        std::fs::create_dir(&dir).unwrap();
        let lines = self.members.iter().take(5);
        let text: String = lines
            .map(|one| format!("member {} {}\n", one.id, one.address))
            .collect();
        std::fs::write(dir.join("admin.conf"), text).unwrap();
        std::fs::write(dir.join("ca.der"), &self.admin.ca).unwrap();
        std::fs::write(dir.join("cert.der"), &self.admin.cert).unwrap();
        std::fs::write(dir.join("key.der"), &self.admin.key).unwrap();
        dir
    }

    /// Wait until the group is exactly this, and all of it agrees.
    pub fn becomes(&self, ids: &[u64]) {
        let mut admin = self.admin();
        let mut last = None;
        let end = Instant::now() + Duration::from_secs(60);
        while Instant::now() < end {
            let group = admin.group();
            if matches!(&group, Ok(group) if group.complete && group.voters == ids) {
                return;
            }
            last = Some(group.map(|group| (group.voters, group.wanted, group.complete)));
            thread::sleep(Duration::from_millis(50));
        }
        for one in &self.members {
            let mut client = Client::new(vec![one.clone()], self.admin.clone());
            client.follow = None;
            eprintln!("node {}: {:?}", one.id, client.status());
        }
        panic!("the group is not {ids:?}. The last answer was {last:?}");
    }

    pub fn dir(&self, id: u64) -> PathBuf {
        self.root.path().join(id.to_string())
    }

    pub fn log(&self, id: u64) -> String {
        std::fs::read_to_string(self.dir(id).join("log")).unwrap_or_default()
    }

    fn open_log(&self, id: u64) -> std::fs::File {
        let path = self.dir(id).join("log");
        let mut options = std::fs::File::options();
        options.create(true).append(true).open(path).unwrap()
    }

    pub fn start(&mut self, id: u64) {
        let log = self.open_log(id);
        let mut program = Command::new(std::env::current_exe().unwrap());
        program.args(["node_process", "--exact", "--nocapture"]);
        self.run(id, program.env(NODE, self.dir(id)), log);
    }

    /// Start an older version, which does not know about administrators.
    pub fn start_old(&mut self, id: u64, program: &str) {
        let conf = self.dir(id).join("node.conf");
        let text = std::fs::read_to_string(&conf).unwrap();
        std::fs::write(conf, text.replace("admin admin.der\n", "")).unwrap();
        let log = self.open_log(id);
        self.run(id, Command::new(program).arg(self.dir(id)), log);
    }

    /// Stop an older version and start this one in its place.
    pub fn update(&mut self, id: u64) {
        let conf = self.dir(id).join("node.conf");
        let text = std::fs::read_to_string(&conf).unwrap();
        std::fs::write(conf, text + "admin admin.der\n").unwrap();
        if self.running(id) {
            self.kill(id);
        }
        self.start(id);
    }

    fn run(&mut self, id: u64, program: &mut Command, log: std::fs::File) {
        let child = program.stdout(Stdio::null()).stderr(log).spawn().unwrap();
        self.nodes[id as usize - 1] = Some(child);
    }

    /// Stop the process at once, with no chance to finish anything.
    pub fn kill(&mut self, id: u64) {
        let mut child = self.nodes[id as usize - 1].take().unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
    }

    /// `STOP` freezes the process where it is, `CONT` lets it go on.
    pub fn signal(&self, id: u64, name: &str) {
        let pid = self.nodes[id as usize - 1].as_ref().unwrap().id();
        let status = Command::new("kill")
            .args([format!("-{name}"), pid.to_string()])
            .status();
        assert!(status.unwrap().success());
    }

    pub fn running(&mut self, id: u64) -> bool {
        let node = self.nodes[id as usize - 1].as_mut();
        node.is_some_and(|child| child.try_wait().unwrap().is_none())
    }

    /// Cut or restore every link between the two groups, in both directions.
    pub fn split(&self, some: &[u64], open: bool) {
        for (from, to, relay) in &self.relays {
            if some.contains(from) != some.contains(to) {
                relay.set(open);
            }
        }
    }

    pub fn identity(&self, tenant: &str) -> Identity {
        let found = self.tenants.iter().find(|(name, _)| name == tenant);
        found.unwrap().1.clone()
    }

    pub fn client(&self, tenant: &str) -> Client {
        Client::new(self.members.clone(), self.identity(tenant))
    }

    /// A client that talks to one node only.
    pub fn client_of(&self, tenant: &str, id: u64) -> Client {
        let member = self.members[id as usize - 1].clone();
        let mut client = Client::new(vec![member], self.identity(tenant));
        client.follow = None;
        client
    }

    pub fn stream(&self, tenant: &str, key: i64) -> Stream {
        Stream::new(self.client(tenant), stream(tenant, key))
    }

    /// The leader among `nodes`, once there is one.
    pub fn leader(&self, nodes: &[u64]) -> u64 {
        let tenant = self.tenants[0].0.clone();
        eventually("a leader", || {
            nodes.iter().copied().find(|id| {
                let status = self.client_of(&tenant, *id).status();
                status.is_some_and(|(_, status)| status.leader)
            })
        })
    }

    /// Wait until this node has applied `index`.
    pub fn reaches(&self, id: u64, index: u64) {
        self.reaches_as(&self.tenants[0].1, id, index);
    }

    /// The same as a client with this certificate.
    pub fn reaches_as(&self, identity: &Identity, id: u64, index: u64) {
        let member = self.members[id as usize - 1].clone();
        let mut client = Client::new(vec![member], identity.clone());
        client.follow = None;
        eventually(&format!("node {id} at {index}"), || {
            let (_, status) = client.status()?;
            (status.applied >= index).then_some(())
        })
    }
}

/// Lets the owners end, also when something else in the test has failed.
pub struct Stop<'a>(pub &'a AtomicBool);

impl Drop for Stop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

pub fn eventually<T>(what: &str, mut check: impl FnMut() -> Option<T>) -> T {
    let end = Instant::now() + Duration::from_secs(60);
    while Instant::now() < end {
        if let Some(found) = check() {
            return found;
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!("timed out waiting for {what}");
}

/// Not one that the system picks. It gives those to outgoing connections too, and
/// then a node that was stopped for a moment could not have its port back.
fn port() -> (TcpListener, String) {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    static BLOCK: OnceLock<TcpListener> = OnceLock::new();
    let open = |port: u32| TcpListener::bind(("127.0.0.1", port as u16)).ok();
    // Test programs that run at the same time have 1,000 ports each. Whoever holds
    // the first one of a block has the block.
    let block = BLOCK.get_or_init(|| {
        let free = (10..32).find_map(|block| open(block * 1000));
        free.expect("no block of ports is free")
    });
    let first = u32::from(block.local_addr().unwrap().port()) + 1;
    let mut next = (0..999).map(|_| first + NEXT.fetch_add(1, Ordering::Relaxed) % 999);
    let socket = next.find_map(open).expect("no port is free");
    let address = socket.local_addr().unwrap().to_string();
    (socket, address)
}

/// Send raw bytes over TCP and report whether the other side closed.
pub fn refuses_plain_text(address: &str) -> bool {
    let mut socket = eventually("a node", || TcpStream::connect(address).ok());
    socket
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let _ = socket.write_all(b"GET / HTTP/1.1\r\n\r\n");
    let mut rest = vec![];
    // A TLS alert is allowed. An answer is not.
    let _ = socket.read_to_end(&mut rest);
    rest.first().is_none_or(|kind| *kind == 21)
}
