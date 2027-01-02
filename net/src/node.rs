//! One node: a single thread owns the Raft voter and the journal, and every
//! connection talks to it through one queue.
use crate::config::{Config, Listed};
use crate::leases::Leases;
use crate::metrics::{self, Counts, Now};
use crate::notes::{refusal, Notes};
use crate::peers::{self, Stream};
use crate::reload;
use crate::schedule;
use crate::space::Space;
use crate::wire::{
    is_refusal, read_frame, write_frame, Group, Request, Response, Status, MAX_EACH,
    MAX_EACH_BYTES, MAX_FRAME,
};
use atto_eventlog::{command, Error as JournalError, Outcome, StreamId};
use atto_eventlog_raft::{Error as NodeError, Members, Message, Node, Step, JOURNAL, MAX_COMMAND};
use atto_transport::Listener;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::TcpListener;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{sync_channel, RecvTimeoutError, SyncSender};
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::{Duration, Instant};

pub(crate) const TICK: Duration = Duration::from_millis(100);
/// Commands that wait for a majority. More are refused with `Busy`.
const MAX_PENDING: usize = 1024;
/// Events handled between two disk syncs.
const BATCH: usize = 512;
const MAX_PEER_CONNECTIONS: usize = 32;
const MAX_CLIENT_CONNECTIONS: usize = 1024;
const COMMIT_WAIT: Duration = Duration::from_secs(5);
const CLIENT_IDLE: Duration = Duration::from_secs(60);
/// Ticks between two looks for a request to reload.
const LOOK: u32 = 3;
/// Ticks between two looks at the disk space of all nodes.
const MEASURE: u32 = 20;
/// Ticks between two times that the numbers for operators are written.
const REPORT: u32 = 100;
const DOWNLOAD_PAUSE: Duration = Duration::from_secs(1);
/// How long the leader believes what a node said about its version.
const BELIEVE: Duration = Duration::from_secs(5);
/// How long a command waits for the nodes to say that they can read it. One that
/// says nothing may just be starting.
const ASK: Duration = Duration::from_secs(3);
/// Commands that are compressed together.
pub(crate) const PIECE: u32 = 256;
/// Time for that in one tick, while nothing else happens.
const PACKING: Duration = Duration::from_millis(10);
const ASK_AGAIN: Duration = Duration::from_millis(200);
/// A change with its list of lost nodes.
const MAX_REQUEST: usize = MAX_EACH_BYTES + 64;

/// Log indexes and their commands.
pub(crate) type Page = Vec<(u64, Vec<u8>)>;

pub(crate) enum Event {
    /// The sender of a snapshot message waits to hear if it was stored.
    Peer(u64, Box<Message>, Option<SyncSender<bool>>),
    SnapshotSent(u64, bool),
    /// Messages to a peer were lost. The flag says if one held a snapshot.
    Lost(u64, bool),
    /// A peer wants the commands after one index, up to another.
    History(u64, u64, u64, SyncSender<Page>),
    Downloaded(u64, Box<Message>, io::Result<()>),
    /// From the client with this number.
    Client(u64, Request, SyncSender<Response>),
    /// The `command::LEVEL` of a node, or 0 if it did not say.
    Level(u64, u32),
    /// Several commands of one client, and where the answer to each goes.
    Each(u64, Vec<Vec<u8>>, Vec<SyncSender<Response>>),
    /// Whether a node has almost no disk space left, if it said so.
    Low(u64, Option<bool>),
    /// A reload with this mark changes this node's own certificate. Whether it can.
    Checked(String, Box<Config>, Result<(), String>),
}

/// A command that no one proposed yet, because other nodes may not know it.
struct Asking {
    who: u64,
    request: Request,
    reply: SyncSender<Response>,
    until: Instant,
}

/// Nodes that may not be able to read a command.
struct Unsure {
    /// These did not say.
    silent: Vec<u64>,
    lacking: Vec<u64>,
}

struct Waiting {
    term: u64,
    until: Instant,
    reply: SyncSender<Response>,
    /// The stream that this command takes, if it is one that does.
    takes: Option<Vec<u8>>,
}

/// Whom a certificate stands for.
#[derive(Clone, PartialEq)]
enum Role {
    Tenant(String),
    Admin,
    Node(u64),
}

type Certificates = Vec<(Role, Vec<u8>)>;

fn clients_of(config: &Config) -> Certificates {
    let tenants = config.tenants.iter();
    let tenants = tenants.map(|(name, cert)| (Role::Tenant(name.clone()), cert.clone()));
    let admins = config.admins.iter().map(|cert| (Role::Admin, cert.clone()));
    tenants.chain(admins).collect()
}

fn nodes_of(peers: &[Listed]) -> Certificates {
    let one = |(id, _, certs): &Listed| {
        let id = *id;
        certs.clone().into_iter().map(move |c| (Role::Node(id), c))
    };
    peers.iter().flat_map(one).collect()
}

/// Each certificate and its role have a number that is never given to others. So
/// a connection cannot get a role that was listed after it was made.
#[derive(Default)]
struct Callers {
    last: u64,
    all: BTreeMap<u64, (Role, Vec<u8>)>,
}

impl Callers {
    /// These instead. Those that were here keep their numbers.
    fn next(&self, callers: Certificates) -> Self {
        let mut next = Self {
            last: self.last,
            all: BTreeMap::new(),
        };
        for one in callers {
            let id = match self.all.iter().find(|(_, old)| **old == one) {
                Some((id, _)) => *id,
                None => {
                    next.last += 1;
                    next.last
                }
            };
            next.all.insert(id, one);
        }
        next
    }

    fn listener(&self, config: &Config) -> Result<Listener, String> {
        if self.all.is_empty() {
            return Err("needs a tenant or an admin".into());
        }
        let certs = self.all.iter().map(|(id, (_, cert))| (*id, cert.clone()));
        listener(config, certs.collect())
    }
}

type Roles = Arc<RwLock<Callers>>;

fn role(callers: &Roles, who: u64) -> Option<Role> {
    let callers = callers.read().expect("the lock is never held in a panic");
    callers.all.get(&who).map(|(role, _)| role.clone())
}

/// Replaced as a whole when other nodes may connect.
type Door = Arc<RwLock<Arc<Listener>>>;

struct Server {
    /// `peers` are the nodes that this one talks to now.
    config: Config,
    /// The peers in the configuration file.
    listed: Vec<Listed>,
    nodes: Roles,
    door: Door,
    clients: Roles,
    client_door: Door,
    ticks: u32,
    /// Whether this node leads and the last change is complete.
    complete: bool,
    /// The group when `meet` last looked.
    group: Option<Members>,
    node: Node,
    events: SyncSender<Event>,
    links: BTreeMap<u64, SyncSender<Message>>,
    /// By the log index where each command will be, if it commits.
    waiting: BTreeMap<u64, Waiting>,
    leases: Leases,
    downloading: bool,
    download_after: Instant,
    /// The `command::LEVEL` of other nodes, and when they said so. 0 if they did not.
    levels: BTreeMap<u64, (u32, Instant)>,
    /// The nodes that are being asked now.
    asked: BTreeSet<u64>,
    asking: Vec<Asking>,
    space: Space,
    /// Nodes with almost no disk space, until they say something else.
    low: BTreeSet<u64>,
    /// The nodes that are being asked about that now.
    measured: BTreeSet<u64>,
    /// A new certificate is being checked.
    checking: bool,
    /// The time of the last tested backup, if this node makes any.
    backed_up: Option<Arc<AtomicU64>>,
    counts: Counts,
    /// For what may come up with every message.
    notes: Notes,
}

/// Run one node. It returns only when it must stop, with the reason. Start the
/// process again to recover. Both of its files must still be there.
pub fn serve(config: Config) -> String {
    match start(config).and_then(|(mut server, events)| loop {
        server.turn(&events)?;
    }) {
        Ok(never) => never,
        Err(error) => error,
    }
}

type Started = (Server, std::sync::mpsc::Receiver<Event>);

fn start(mut config: Config) -> Result<Started, String> {
    let text = |e: &dyn std::fmt::Display| e.to_string();
    let node =
        Node::open(config.id, &config.dir, &config.group).map_err(|e| format!("open: {e:?}"))?;
    let (events, queue) = sync_channel(4096);

    let nodes = Callers::default().next(nodes_of(&config.peers));
    let door: Door = Arc::new(RwLock::new(Arc::new(nodes.listener(&config)?)));
    let nodes: Roles = Arc::new(RwLock::new(nodes));
    let clients = Callers::default().next(clients_of(&config));
    let client_door: Door = Arc::new(RwLock::new(Arc::new(clients.listener(&config)?)));
    let clients: Roles = Arc::new(RwLock::new(clients));

    let socket = TcpListener::bind(&config.peer_address).map_err(|e| text(&e))?;
    let (to_node, space, roles) = (events.clone(), Space::new(&config), nodes.clone());
    accept(
        "node",
        socket,
        door.clone(),
        MAX_PEER_CONNECTIONS,
        move |who, io| {
            let who = || match role(&roles, who) {
                Some(Role::Node(id)) => Some(id),
                _ => None,
            };
            let _ = peers::serve(who, io, &to_node, &space);
        },
    );
    let socket = TcpListener::bind(&config.client_address).map_err(|e| text(&e))?;
    let (to_node, roles) = (events.clone(), clients.clone());
    accept(
        "client",
        socket,
        client_door.clone(),
        MAX_CLIENT_CONNECTIONS,
        move |who, io| {
            let _ = serve_client(who, &roles, io, &to_node);
        },
    );
    let mut server = Server {
        links: BTreeMap::new(),
        listed: std::mem::take(&mut config.peers),
        nodes,
        door,
        clients,
        client_door,
        ticks: 0,
        complete: false,
        group: None,
        leases: Leases::new(config.lease),
        backed_up: schedule::start(&config),
        space: Space::new(&config),
        low: BTreeSet::new(),
        measured: BTreeSet::new(),
        checking: false,
        config,
        node,
        events,
        waiting: BTreeMap::new(),
        downloading: false,
        download_after: Instant::now(),
        levels: BTreeMap::new(),
        asked: BTreeSet::new(),
        asking: vec![],
        counts: Counts::default(),
        notes: Notes::default(),
    };
    server.meet()?;
    Ok((server, queue))
}

fn listener(config: &Config, allowed: Vec<(u64, Vec<u8>)>) -> Result<Listener, String> {
    let (ca, cert, key) = (config.ca.clone(), config.cert.clone(), config.key.clone());
    Listener::with_peers(ca, cert, key, allowed).map_err(|e| e.to_string())
}

/// Give each authenticated connection its own thread, up to `limit`.
fn accept(
    what: &'static str,
    socket: TcpListener,
    tls: Door,
    limit: usize,
    serve: impl Fn(u64, Box<dyn Stream>) + Send + Sync + 'static,
) {
    let shared = Arc::new((tls, serve, AtomicUsize::new(0), Notes::default()));
    thread::spawn(move || {
        for connection in socket.incoming() {
            let Ok(connection) = connection else {
                thread::sleep(TICK);
                continue;
            };
            if shared.2.load(Ordering::Acquire) >= limit {
                let line = format!("refused a {what}: {limit} connections are open");
                shared.3.say(line);
                continue;
            }
            shared.2.fetch_add(1, Ordering::AcqRel);
            let mine = shared.clone();
            let spawned = thread::Builder::new().spawn(move || {
                let (tls, serve, open, notes) = &*mine;
                let from = connection.peer_addr().map(|from| from.ip());
                let tls = tls
                    .read()
                    .expect("the lock is never held in a panic")
                    .clone();
                match tls.identify(connection) {
                    Ok((peer, stream)) => {
                        if stream.sock.set_read_timeout(Some(CLIENT_IDLE)).is_ok() {
                            serve(peer, Box::new(stream));
                        }
                    }
                    Err(why) => {
                        if let (Ok(from), Some(why)) = (from, refusal(&*why)) {
                            notes.say(format!("refused a {what} at {from}: {why}"));
                        }
                    }
                }
                open.fetch_sub(1, Ordering::AcqRel);
            });
            if spawned.is_err() {
                shared.2.fetch_sub(1, Ordering::AcqRel);
            }
        }
    });
}

fn serve_client(
    who: u64,
    clients: &Roles,
    mut io: impl Stream,
    events: &SyncSender<Event>,
) -> io::Result<()> {
    loop {
        let bytes = read_frame(&mut io, MAX_REQUEST)?;
        // Its certificate may have been withdrawn since the last request.
        let Some(role) = role(clients, who) else {
            let bytes = Response::Forbidden.encode();
            return write_frame(&mut io, &bytes.ok_or(io::ErrorKind::InvalidData)?);
        };
        let response = match Request::decode(&bytes).filter(|r| allowed(&role, r)) {
            None => Response::Forbidden,
            Some(Request::SubmitEach(commands)) => {
                let (replies, answers): (Vec<_>, Vec<_>) =
                    commands.iter().map(|_| sync_channel(1)).unzip();
                match events.try_send(Event::Each(who, commands, replies)) {
                    Err(_) => Response::Busy,
                    Ok(()) => {
                        let all = answers.iter();
                        let all = all.map(|one| one.recv().unwrap_or(Response::Unknown));
                        Response::Each(all.collect())
                    }
                }
            }
            Some(request) => {
                let (reply, response) = sync_channel(1);
                match events.try_send(Event::Client(who, request, reply)) {
                    Err(_) => Response::Busy,
                    // A dropped reply says nothing about the command.
                    Ok(()) => response.recv().unwrap_or(Response::Unknown),
                }
            }
        };
        let bytes = response.encode().ok_or(io::ErrorKind::InvalidData)?;
        write_frame(&mut io, &bytes)?;
    }
}

/// Streams in one answer to `Waiting`.
const MAX_WAITING: u32 = 256;

/// The certificate names the tenant. Nothing in the message can change it.
fn allowed(role: &Role, request: &Request) -> bool {
    let tenant = match (role, request) {
        (_, Request::Status | Request::Members { .. }) => return true,
        (Role::Admin, Request::Change { command, .. }) => {
            return command.len() <= MAX_COMMAND && command::changes(command).is_some()
        }
        (Role::Admin, _) | (_, Request::Change { .. }) => return false,
        (Role::Node(_), _) => return false,
        (Role::Tenant(tenant), _) => tenant,
    };
    let stream = match request {
        Request::Waiting {
            tenant: asked,
            after,
            ..
        } => {
            let after = StreamId::decode(after);
            return asked == tenant && after.is_none_or(|one| one.tenant() == tenant);
        }
        Request::SubmitEach(all) => {
            let good = |bytes: &Vec<u8>| {
                let stream = command::check(bytes).filter(|_| bytes.len() <= MAX_COMMAND);
                command::is_plain(bytes) && stream.is_some_and(|one| one.tenant() == tenant)
            };
            return (1..=MAX_EACH).contains(&all.len()) && all.iter().all(good);
        }
        Request::Submit(bytes) if bytes.len() > MAX_COMMAND => None,
        Request::Submit(bytes) => command::check(bytes),
        Request::Read { stream, .. }
        | Request::Pending { stream, .. }
        | Request::Renew { stream, .. }
        | Request::Release { stream, .. }
        | Request::InDoubt { stream, .. }
        | Request::Decision { stream, .. }
        | Request::Snapshot { stream, .. } => StreamId::decode(stream),
        Request::Status | Request::Members { .. } | Request::Change { .. } => None,
    };
    stream.is_some_and(|stream| stream.tenant() == tenant)
}

impl Server {
    /// Handle what has arrived, then sync once and answer.
    fn turn(&mut self, events: &std::sync::mpsc::Receiver<Event>) -> Result<(), String> {
        let mut next = Instant::now() + TICK;
        loop {
            let mut wait = next.saturating_duration_since(Instant::now());
            for _ in 0..BATCH {
                match events.recv_timeout(wait) {
                    Ok(event) => self.handle(event)?,
                    Err(RecvTimeoutError::Timeout) => break,
                    Err(RecvTimeoutError::Disconnected) => return Err("no listener".into()),
                }
                wait = Duration::ZERO;
            }
            let ticks = Instant::now() >= next;
            if ticks {
                // One tick even after a long pause, so that a node which was
                // suspended hears from the others before it calls an election.
                self.node.tick();
                next = Instant::now() + TICK;
                self.ask_again()?;
                self.ticks = self.ticks.wrapping_add(1);
                if self.ticks.is_multiple_of(LOOK) {
                    self.reload();
                }
                if self.ticks.is_multiple_of(REPORT) {
                    self.report();
                }
                if self.ticks.is_multiple_of(MEASURE) {
                    self.measure();
                }
            }
            self.advance()?;
            if ticks {
                let start = Instant::now();
                while self.node.pack(self.config.keep, PIECE).map_err(fatal)?
                    && start.elapsed() < PACKING
                {}
                self.complete = match self.node.steer() {
                    Ok(complete) => complete,
                    // There is too much on its way. Try again.
                    Err(NodeError::Consensus(_)) => false,
                    Err(error) => return Err(fatal(error)),
                };
            }
        }
    }

    fn advance(&mut self) -> Result<(), String> {
        for message in self.node.flush().map_err(fatal)? {
            let (to, snapshot) = (message.to, message.has_snapshot());
            let link = self.links.get(&to);
            if link.is_none_or(|link| link.try_send(message).is_err()) {
                self.lost(to, snapshot);
            }
        }
        let mut changed = false;
        for applied in self.node.apply().map_err(fatal)? {
            changed |= matches!(applied.outcome, Outcome::MembersChanged);
            self.counts.applied += 1;
            if let Some(waiting) = self.waiting.remove(&applied.at.index) {
                let own = waiting.term == applied.at.term;
                if let (true, Some(stream), Outcome::Acquired { epoch, .. }) =
                    (own, &waiting.takes, &applied.outcome)
                {
                    self.leases.hold(stream, *epoch);
                }
                if own {
                    let left = waiting.until.saturating_duration_since(Instant::now());
                    self.counts.committed(COMMIT_WAIT.saturating_sub(left));
                }
                let response = match own {
                    true => Response::Applied {
                        index: applied.at.index,
                        outcome: applied.outcome,
                    },
                    false => Response::NotLeader,
                };
                let _ = waiting.reply.try_send(response);
            }
        }
        // A committed entry without a command took the place of these.
        let done = self.node.replica().applied();
        let later = self.waiting.split_off(&(done + 1));
        for waiting in std::mem::replace(&mut self.waiting, later).into_values() {
            let _ = waiting.reply.try_send(Response::NotLeader);
        }
        let now = Instant::now();
        self.waiting.retain(|_, waiting| {
            let keep = now < waiting.until;
            if !keep {
                self.counts.unknown += 1;
                let _ = waiting.reply.try_send(Response::Unknown);
            }
            keep
        });
        self.leases.prune();
        self.node.compact(self.config.keep).map_err(fatal)?;
        self.complete &= !changed && self.node.leader();
        if changed || self.group.as_ref() != Some(&self.node.members()) {
            self.meet()?;
        }
        Ok(())
    }

    /// Look how much room the disks have, those of the others only if this node leads.
    fn measure(&mut self) {
        let own = self.space.low();
        self.hear(self.config.id, own);
        if own == Some(true) {
            let line = "this disk has almost no space left. Make room, or replace this node";
            self.notes.say(line.into());
        }
        if !self.node.leader() {
            return;
        }
        for id in self.node.members().voters {
            if id != self.config.id && self.measured.insert(id) {
                let (config, events) = (self.config.clone(), self.events.clone());
                thread::spawn(move || {
                    let low = peers::low(&config, id).ok();
                    let _ = events.send(Event::Low(id, low));
                });
            }
        }
    }

    /// Write the numbers for operators. A node goes on without them.
    fn report(&mut self) {
        let Some(file) = &self.config.metrics else {
            return;
        };
        let size = |name: &str| {
            let data = std::fs::metadata(self.config.dir.join(name));
            data.map(|data| data.len()).ok()
        };
        // Its write-ahead log belongs to it.
        let journal = size(JOURNAL).map(|n| n + size(&format!("{JOURNAL}-wal")).unwrap_or(0));
        let now = Now {
            node: self.config.id,
            group: &self.config.group,
            leader: self.node.leader(),
            term: self.node.term(),
            applied: self.node.replica().applied(),
            log_start: self.node.compacted(),
            voters: self.node.members().voters.len(),
            waiting: self.waiting.len(),
            journal,
            free: self.space.free(),
            low: self.space.low(),
            backup: self.backed_up.as_ref().map(|at| at.load(Ordering::Acquire)),
        };
        if let Err(why) = metrics::write(file, &self.counts.text(&now)) {
            let line = format!("cannot write {}: {why}", file.display());
            self.notes.say(line);
        }
    }

    /// A node that does not answer may have stopped because of its full disk.
    fn hear(&mut self, id: u64, low: Option<bool>) {
        match low {
            Some(true) => drop(self.low.insert(id)),
            Some(false) => drop(self.low.remove(&id)),
            None => {}
        }
    }

    /// The nodes without room, if the others are no majority.
    fn full(&self) -> Option<Vec<u64>> {
        let voters = self.node.members().voters;
        let low = voters.iter().filter(|id| self.low.contains(id));
        let low: Vec<u64> = low.copied().collect();
        (voters.len() - low.len() <= voters.len() / 2).then_some(low)
    }

    /// Take over clients, peers and certificates, if the operator asks for it.
    fn reload(&mut self) {
        let dir = self.config.dir.clone();
        let Some(mark) = reload::asked(&dir) else {
            return;
        };
        let new = match Config::read(&dir) {
            _ if self.checking => Err("the last reload is not done yet".into()),
            Ok(new) if (&new.cert, &new.key) != (&self.config.cert, &self.config.key) => {
                // The others are asked elsewhere, because that takes time.
                let asked = self.peers(&new.peers).map(|peers| Config {
                    peers,
                    ..new.clone()
                });
                asked.map(|asked| {
                    self.checking = true;
                    let (old, events) = (self.config.clone(), self.events.clone());
                    let mark = mark.clone();
                    thread::spawn(move || {
                        let good = peers::check_certificate(&old, &asked);
                        let _ = events.send(Event::Checked(mark, Box::new(new), good));
                    });
                    None
                })
            }
            other => other.map(Some),
        };
        match new {
            Ok(None) => {}
            Ok(Some(new)) => self.finish(&mark, Ok(new)),
            Err(why) => self.finish(&mark, Err(why)),
        }
    }

    fn finish(&mut self, mark: &str, new: Result<Config, String>) {
        let dir = self.config.dir.clone();
        let result = new.and_then(|new| self.take(new));
        let line = result
            .as_ref()
            .map_or_else(|why| &why[..], |done| &done[..]);
        eprintln!("reload: {}", line.trim_end());
        reload::answer(&dir, mark, &result);
    }

    /// All of it, or nothing and the reason.
    fn take(&mut self, new: Config) -> Result<String, String> {
        let fixed = self.config.fixed(&new);
        if !fixed.is_empty() {
            return Err(format!(
                "only tenants, admins, peers and the node's own certificate can change while \
                 the node runs. Also changed: {}",
                fixed.join(", ")
            ));
        }
        let peers = self.peers(&new.peers)?;
        let (group, journal) = (self.node.members(), self.node.replica().members());
        let gone = journal.map_err(|e| fatal(e.into()))?.gone;
        let here = |id: u64| id == new.id || peers.iter().any(|(peer, ..)| *peer == id);
        let missing = |id: &&u64| !gone.contains(id) && !here(**id);
        if let Some(id) = group.voters.iter().find(missing) {
            return Err(format!("node {id} is in the group and needs a peer line"));
        }
        let mut certs = nodes_of(&peers);
        if certs.iter().any(|(_, cert)| *cert == new.cert) {
            return Err("another node has the certificate of this one".into());
        }
        certs.push((Role::Node(new.id), new.cert.clone()));
        let is_node = |cert| certs.iter().any(|(_, node)| node == cert);
        if clients_of(&new).iter().any(|(_, cert)| is_node(cert)) {
            return Err("a client has the certificate of a node".into());
        }
        let poisoned = "a thread failed";
        let (next, added, gone) = {
            let now = self.clients.read().map_err(|_| poisoned)?;
            let next = now.next(clients_of(&new));
            let news = next.all.keys().filter(|id| !now.all.contains_key(id));
            let gone = now.all.keys().filter(|id| !next.all.contains_key(id));
            let (added, gone) = (news.count(), gone.count());
            (next, added, gone)
        };
        let door = Arc::new(next.listener(&new)?);
        let nodes = self
            .nodes
            .read()
            .map_err(|_| poisoned)?
            .next(nodes_of(&peers));
        let node_door = Arc::new(nodes.listener(&new)?);
        // Nothing can fail from here on.
        let all = next.all.len();
        *self.clients.write().map_err(|_| poisoned)? = next;
        *self.client_door.write().map_err(|_| poisoned)? = door;
        *self.nodes.write().map_err(|_| poisoned)? = nodes;
        *self.door.write().map_err(|_| poisoned)? = node_door;
        let mut told = format!("clients {all}, added {added}, withdrawn {gone}\n");
        if (&new.cert, &new.key) != (&self.config.cert, &self.config.key) {
            // So that every connection begins again with the new one.
            self.links.clear();
            told.push_str("this node has a new certificate\n");
        }
        (self.config.tenants, self.config.admins) = (new.tenants, new.admins);
        (self.config.cert, self.config.key) = (new.cert, new.key);
        self.listed = new.peers;
        let changed = self.connect_to(peers);
        if !changed.is_empty() {
            let ids: Vec<_> = changed.iter().map(u64::to_string).collect();
            told.push_str(&format!("peers that changed: {}\n", ids.join(" ")));
        }
        Ok(told)
    }

    /// Send to these nodes and to no others from now on. Returns those that are new,
    /// gone or different.
    fn connect_to(&mut self, peers: Vec<Listed>) -> Vec<u64> {
        let old = std::mem::replace(&mut self.config.peers, peers);
        let now = &self.config.peers;
        let differ = old.iter().filter(|one| !now.contains(one));
        let differ = differ.chain(now.iter().filter(|one| !old.contains(one)));
        let differ: BTreeSet<u64> = differ.map(|(id, ..)| *id).collect();
        // Without its sender, a link ends.
        self.links.retain(|id, _| !differ.contains(id));
        for (id, ..) in now {
            self.links
                .entry(*id)
                .or_insert_with(|| peers::link(self.config.clone(), *id, self.events.clone()));
        }
        differ.into_iter().collect()
    }

    /// The nodes that are in the group or will be, if the configuration has these.
    fn peers(&mut self, listed: &[Listed]) -> Result<Vec<Listed>, String> {
        let journal = self.node.replica().members();
        let journal = journal.map_err(|e| fatal(e.into()))?;
        let group = self.node.members();
        let mut peers = listed.to_vec();
        for peer in journal.added.values() {
            if peers.iter().all(|(id, ..)| *id != peer.id) {
                peers.push((peer.id, peer.peers.clone(), vec![peer.cert.clone()]));
            }
        }
        // One that must go is still needed until the group has changed.
        let own = self.config.id;
        peers.retain(|(id, ..)| *id != own && (group.contains(*id) || !journal.gone.contains(id)));
        Ok(peers)
    }

    /// Connect to the nodes that are in the group or will be, and to no others.
    fn meet(&mut self) -> Result<(), String> {
        let peers = self.peers(&self.listed.clone())?;
        let journal = self.node.replica().members();
        let journal = journal.map_err(|e| fatal(e.into()))?;
        let (own, group) = (self.config.id, self.node.members());
        if journal.gone.contains(&own) && self.group.as_ref() != Some(&group) {
            eprintln!("node {own} is being removed. Stop it once the change is complete");
        }
        self.group = Some(group);
        if peers == self.config.peers {
            return Ok(());
        }
        // The lock must be free again below.
        let nodes = {
            let now = self.nodes.read().map_err(|e| e.to_string())?;
            now.next(nodes_of(&peers))
        };
        match nodes.listener(&self.config) {
            Ok(tls) => {
                *self.nodes.write().map_err(|e| e.to_string())? = nodes;
                *self.door.write().map_err(|e| e.to_string())? = Arc::new(tls);
            }
            // The leader checks this before it accepts a change.
            Err(why) => eprintln!("the old peers may still connect, no new ones: {why}"),
        }
        self.connect_to(peers);
        Ok(())
    }

    fn lost(&mut self, to: u64, snapshot: bool) {
        self.node.unreachable(to);
        if snapshot {
            self.node.snapshot_sent(to, false);
        }
    }

    fn handle(&mut self, event: Event) -> Result<(), String> {
        match event {
            // It was removed, and its connection is still open.
            Event::Peer(from, _, reply) if !self.links.contains_key(&from) => answer(reply, false),
            Event::History(from, ..) if !self.links.contains_key(&from) => {}
            Event::Peer(from, message, reply) => match self.node.step(from, *message) {
                Ok(Step::Done) => answer(reply, true),
                Ok(Step::NeedsHistory(message)) => {
                    answer(reply, false);
                    self.download(from, message);
                }
                Err(NodeError::Consensus(why)) => {
                    let line = format!("ignored a message from node {from}: {why}");
                    self.notes.say(line);
                    answer(reply, false);
                }
                Err(NodeError::OtherRestore { theirs, ours }) => {
                    self.notes.say(format!(
                        "node {from} is from another group: it comes from restore {theirs} and \
                         this node from {ours}, where 0 is none. Replace the one that is wrong"
                    ));
                    answer(reply, false);
                }
                Err(error) => return Err(fatal(error)),
            },
            Event::Checked(mark, new, good) => {
                self.checking = false;
                self.finish(&mark, good.map(|()| *new));
            }
            Event::SnapshotSent(to, stored) => self.node.snapshot_sent(to, stored),
            Event::Lost(to, snapshot) => self.lost(to, snapshot),
            Event::History(_, after, through, reply) => {
                match self.node.replica().history(after, through) {
                    Ok(page) => drop(reply.try_send(page)),
                    Err(JournalError::Gap { .. }) => {}
                    Err(error) => return Err(fatal(error.into())),
                }
            }
            Event::Downloaded(from, message, result) => {
                self.downloading = false;
                self.download_after = Instant::now() + DOWNLOAD_PAUSE;
                if let Err(why) = result {
                    eprintln!("history from node {from}: {why}");
                    return Ok(());
                }
                return self.install(from, *message);
            }
            Event::Level(from, level) => {
                self.asked.remove(&from);
                self.levels.insert(from, (level, Instant::now()));
                self.ask_again()?;
            }
            Event::Low(id, low) => {
                self.measured.remove(&id);
                self.hear(id, low);
            }
            Event::Each(who, commands, replies) => return self.each(who, commands, &replies),
            Event::Client(who, request, reply) => {
                let until = Instant::now() + ASK;
                self.client(Asking {
                    who,
                    request,
                    reply,
                    until,
                })?;
            }
        }
        Ok(())
    }

    /// Fetch what this node lacks. Raft offers the snapshot again and again
    /// until the node has it, so all but the first offer are ignored.
    fn download(&mut self, from: u64, message: Message) {
        if self.downloading || Instant::now() < self.download_after {
            return;
        }
        self.downloading = true;
        let after = self.node.replica().applied();
        let through = message.get_snapshot().get_metadata().index;
        let (config, events) = (self.config.clone(), self.events.clone());
        thread::spawn(move || {
            let result = peers::download(&config, from, after, through);
            let _ = events.send(Event::Downloaded(from, Box::new(message), result));
        });
    }

    fn install(&mut self, from: u64, message: Message) -> Result<(), String> {
        let mut next = peers::downloaded(&self.config).map_err(|e| e.to_string())?;
        let bad = |_| JournalError::HistoryMismatch;
        match self.node.install(from, message, |_, _| next().map_err(bad)) {
            Ok(()) => {
                // Their entries may be among those just copied, or not.
                for waiting in std::mem::take(&mut self.waiting).into_values() {
                    let _ = waiting.reply.try_send(Response::Unknown);
                }
                self.meet()?;
            }
            Err(error @ NodeError::Journal(JournalError::Storage(_)))
            | Err(error @ NodeError::Journal(JournalError::OutcomeUnknown(_))) => {
                return Err(fatal(error))
            }
            // Nothing changed. The next offer starts over.
            Err(error) => eprintln!("history from node {from} refused: {error:?}"),
        }
        Ok(())
    }

    fn epoch(&mut self, stream: &[u8]) -> Result<i64, String> {
        let stream = StreamId::decode(stream).ok_or("unchecked request")?;
        self.node
            .replica()
            .epoch(&stream)
            .map_err(|e| fatal(e.into()))
    }

    fn is_node(&self, cert: &[u8]) -> bool {
        let nodes = self.listed.iter().chain(&self.config.peers);
        cert == self.config.cert || nodes.flat_map(|(.., all)| all).any(|c| c == cert)
    }

    /// Two with the same certificate could not be told apart.
    fn known(&self, cert: &[u8]) -> bool {
        let config = &self.config;
        let mut clients = config.tenants.iter().map(|(_, c)| c).chain(&config.admins);
        self.is_node(cert) || clients.any(|c| c == cert)
    }

    fn ask_again(&mut self) -> Result<(), String> {
        let all = std::mem::take(&mut self.asking);
        all.into_iter().try_for_each(|one| self.client(one))
    }

    /// Propose these one after another. The one after a command that was not proposed
    /// may depend on it, so it is not proposed either.
    fn each(
        &mut self,
        who: u64,
        commands: Vec<Vec<u8>>,
        replies: &[SyncSender<Response>],
    ) -> Result<(), String> {
        let gone = role(&self.clients, who).is_none();
        let mut stopped = false;
        for (command, reply) in commands.into_iter().zip(replies) {
            let response = match (gone, stopped) {
                (true, _) => Some(Response::Forbidden),
                (_, true) => Some(Response::Busy),
                _ => self.request(Request::Submit(command), reply)?,
            };
            if let Some(response) = response {
                stopped = true;
                let _ = reply.try_send(response);
            }
        }
        Ok(())
    }

    /// Answer a request, or let it wait until the nodes have said what they know.
    fn client(&mut self, one: Asking) -> Result<(), String> {
        // Withdrawn while this waited.
        if role(&self.clients, one.who).is_none() {
            let _ = one.reply.try_send(Response::Forbidden);
            return Ok(());
        }
        let response = match self.unreadable(&one.request)? {
            None => self.request(one.request, &one.reply)?,
            Some(_) if self.asking.len() >= MAX_PENDING => Some(Response::Busy),
            Some(Unsure { silent, lacking }) => {
                if !silent.is_empty() && Instant::now() < one.until {
                    self.asking.push(one);
                    return Ok(());
                }
                let mut nodes = [silent, lacking].concat();
                nodes.sort();
                Some(Response::Outdated(nodes))
            }
        };
        if let Some(response) = response {
            let _ = one.reply.try_send(response);
        }
        Ok(())
    }

    /// `None` if all nodes can read this command. Once the group has used a level,
    /// that is settled for good: a node that cannot read it does not get this far.
    fn unreadable(&mut self, request: &Request) -> Result<Option<Unsure>, String> {
        let (command, lost) = match request {
            Request::Submit(command) => (command, &[][..]),
            Request::Change { command, lost } => (command, &lost[..]),
            _ => return Ok(None),
        };
        let needed = command::level(command).ok_or("unchecked request")?;
        if !self.node.leader() || needed <= self.node.replica().level() {
            return Ok(None);
        }
        let wanted = self.node.replica().members();
        let mut all = wanted.map_err(|e| fatal(e.into()))?.wanted;
        let now = self.node.members();
        all.extend(now.voters.iter().chain(&now.outgoing).chain(&now.learners));
        // The one that goes is often gone already.
        let goes = command::changes(command).and_then(|(_, remove)| remove);
        all.retain(|id| *id != self.config.id && Some(*id) != goes && !lost.contains(id));
        let (mut silent, mut lacking) = (vec![], vec![]);
        for id in all {
            let (level, age) = match self.levels.get(&id) {
                Some((level, at)) => (*level, at.elapsed()),
                None => (0, Duration::MAX),
            };
            if level > 0 && age < BELIEVE {
                if level < needed {
                    lacking.push(id);
                }
                continue;
            }
            silent.push(id);
            if age >= ASK_AGAIN && self.asked.insert(id) {
                let (config, events) = (self.config.clone(), self.events.clone());
                thread::spawn(move || {
                    let level = peers::level(&config, id).unwrap_or(0);
                    let _ = events.send(Event::Level(id, level));
                });
            }
        }
        let all_can = silent.is_empty() && lacking.is_empty();
        Ok((!all_can).then_some(Unsure { silent, lacking }))
    }

    fn propose(
        &mut self,
        command: Vec<u8>,
        takes: Option<Vec<u8>>,
        reply: &SyncSender<Response>,
    ) -> Option<Response> {
        let Ok(ticket) = self.node.propose(command) else {
            return Some(Response::Busy);
        };
        let waiting = Waiting {
            term: ticket.term,
            until: Instant::now() + COMMIT_WAIT,
            reply: reply.clone(),
            takes,
        };
        if let Some(replaced) = self.waiting.insert(ticket.index, waiting) {
            // This node led before, lost its place in the log, and
            // leads again. The old entry is gone from its own log only.
            let _ = replaced.reply.try_send(Response::Unknown);
        }
        None
    }

    /// `None` if the answer comes later, when the command is applied.
    fn request(
        &mut self,
        request: Request,
        reply: &SyncSender<Response>,
    ) -> Result<Option<Response>, String> {
        let applied = self.node.replica().applied();
        if self.node.leader() {
            self.leases.lead(self.node.term());
        }
        let read = match request {
            // `each` takes these apart.
            Request::SubmitEach(_) => return Ok(Some(Response::Forbidden)),
            Request::Submit(_) | Request::Change { .. } if !self.node.leader() => {
                return Ok(Some(Response::NotLeader))
            }
            Request::Submit(_) | Request::Change { .. } if self.waiting.len() >= MAX_PENDING => {
                self.counts.busy += 1;
                return Ok(Some(Response::Busy));
            }
            Request::Submit(command) => {
                // A change of members is not stopped: it may bring a node with room.
                if let Some(nodes) = self.full().filter(|_| !command::finishes(&command)) {
                    self.counts.full += 1;
                    return Ok(Some(Response::Full(nodes)));
                }
                let takes = command::takes(&command).map(|stream| stream.encode());
                if let Some(stream) = &takes {
                    let epoch = self.epoch(stream)?;
                    if !self.leases.free(stream, epoch) {
                        return Ok(Some(Response::Held));
                    }
                }
                return Ok(self.propose(command, takes, reply));
            }
            Request::Change { command, .. } => {
                let (add, _) = command::changes(&command).ok_or("unchecked request")?;
                let members = self.node.replica().members();
                let members = members.map_err(|e| fatal(e.into()))?;
                // Sent again, it is the same node.
                let again = add
                    .as_ref()
                    .is_some_and(|p| members.added.get(&p.id) == Some(p));
                if add.is_some_and(|peer| !again && self.known(&peer.cert)) {
                    return Ok(Some(Response::Refused(JournalError::Members)));
                }
                return Ok(self.propose(command, None, reply));
            }
            Request::Status => {
                return Ok(Some(Response::Status(Status {
                    leader: self.node.leader(),
                    applied,
                    compacted: self.node.compacted(),
                })))
            }
            Request::Renew { .. }
            | Request::Release { .. }
            | Request::Members { complete: true, .. }
                if !self.node.leader() =>
            {
                return Ok(Some(Response::NotLeader))
            }
            Request::Read { seen, .. }
            | Request::Pending { seen, .. }
            | Request::Renew { seen, .. }
            | Request::Release { seen, .. }
            | Request::InDoubt { seen, .. }
            | Request::Waiting { seen, .. }
            | Request::Decision { seen, .. }
            | Request::Snapshot { seen, .. }
            | Request::Members { seen, .. }
                if seen > applied =>
            {
                return Ok(Some(Response::Behind))
            }
            Request::Renew { stream, epoch, .. } | Request::Release { stream, epoch, .. }
                if self.epoch(&stream)? != epoch =>
            {
                let current = self.epoch(&stream)?;
                Err(JournalError::StaleEpoch { current })
            }
            Request::Renew { stream, epoch, .. } => {
                self.leases.hold(&stream, epoch);
                let left = self.leases.length().as_millis() as u64;
                return Ok(Some(Response::Renewed(left)));
            }
            Request::Members { .. } => {
                let (voters, complete) = (self.node.members().voters, self.complete);
                self.node.replica().members().map(|journal| {
                    Response::Members(Group {
                        voters: voters.into_iter().collect(),
                        wanted: journal.wanted.into_iter().collect(),
                        complete,
                        added: journal.added.into_values().collect(),
                    })
                })
            }
            Request::InDoubt { stream, .. } => {
                let stream = StreamId::decode(&stream).ok_or("unchecked request")?;
                let found = self.node.replica().in_doubt(&stream);
                found.map(Response::InDoubt)
            }
            Request::Waiting {
                tenant,
                after,
                limit,
                ..
            } => {
                let after = StreamId::decode(&after);
                let limit = limit.min(MAX_WAITING);
                let found = self.node.replica().waiting(&tenant, after.as_ref(), limit);
                found.map(|all| Response::Waiting(all.iter().map(StreamId::encode).collect()))
            }
            Request::Decision { stream, id, .. } => {
                let home = StreamId::decode(&stream).ok_or("unchecked request")?;
                let found = self.node.replica().decision(&home, &id);
                found.map(Response::Decision)
            }
            Request::Snapshot { stream, .. } => {
                let stream = StreamId::decode(&stream).ok_or("unchecked request")?;
                let replica = self.node.replica();
                replica.snapshot(&stream).map(Response::Snapshot)
            }
            Request::Release { stream, epoch, .. } => {
                self.leases.release(&stream, epoch);
                return Ok(Some(Response::Renewed(0)));
            }
            Request::Read {
                stream,
                after,
                limit,
                ..
            } => {
                let stream = StreamId::decode(&stream).ok_or("unchecked request")?;
                let replica = self.node.replica();
                replica.read(&stream, after, limit).map(|mut events| {
                    fit(&mut events, |e| e.event.payload.len() + 28);
                    Response::Events(events)
                })
            }
            Request::Pending {
                stream,
                epoch,
                limit,
                skip,
                ..
            } => {
                let stream = StreamId::decode(&stream).ok_or("unchecked request")?;
                let pending = self
                    .node
                    .replica()
                    .pending_after(&stream, epoch, skip, limit);
                pending.map(|mut effects| {
                    fit(&mut effects, |e| e.operation.len() + e.payload.len() + 16);
                    Response::Effects(effects)
                })
            }
        };
        match read {
            Ok(response) => Ok(Some(response)),
            Err(refusal) if is_refusal(&refusal) => Ok(Some(Response::Refused(refusal))),
            Err(error) => Err(fatal(error.into())),
        }
    }
}

/// Keep as many items as fit in one frame. One item always fits.
fn fit<T>(items: &mut Vec<T>, size: impl Fn(&T) -> usize) {
    let mut room = MAX_FRAME - 2;
    let fitting = items.iter().take_while(|item| {
        let left = room.checked_sub(size(item));
        room = left.unwrap_or(0);
        left.is_some()
    });
    let count = fitting.count();
    items.truncate(count);
}

fn answer(reply: Option<SyncSender<bool>>, stored: bool) {
    if let Some(reply) = reply {
        let _ = reply.try_send(stored);
    }
}

fn fatal(error: NodeError) -> String {
    format!("{error:?}")
}
