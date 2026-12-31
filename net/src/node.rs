//! One node: a single thread owns the Raft voter and the journal, and every
//! connection talks to it through one queue.
use crate::config::Config;
use crate::leases::Leases;
use crate::peers::{self, Stream};
use crate::wire::{is_refusal, read_frame, write_frame, Request, Response, Status, MAX_FRAME};
use atto_eventlog::{command, Error as JournalError, Outcome, StreamId};
use atto_eventlog_raft::{Error as NodeError, Message, Node, Step, MAX_COMMAND};
use atto_transport::Listener;
use std::collections::BTreeMap;
use std::io;
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{sync_channel, RecvTimeoutError, SyncSender};
use std::sync::Arc;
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
const DOWNLOAD_PAUSE: Duration = Duration::from_secs(1);

/// Log indexes and their commands.
pub(crate) type Page = Vec<(u64, Vec<u8>)>;

pub(crate) enum Event {
    /// The sender of a snapshot message waits to hear if it was stored.
    Peer(u64, Box<Message>, Option<SyncSender<bool>>),
    SnapshotSent(u64, bool),
    /// Messages to a peer were lost. The flag says if one held a snapshot.
    Lost(u64, bool),
    History(u64, u64, SyncSender<Page>),
    Downloaded(u64, Box<Message>, io::Result<()>),
    Client(Request, SyncSender<Response>),
}

struct Waiting {
    term: u64,
    until: Instant,
    reply: SyncSender<Response>,
    /// The stream that this command takes, if it is one that does.
    takes: Option<Vec<u8>>,
}

struct Server {
    config: Config,
    node: Node,
    events: SyncSender<Event>,
    links: BTreeMap<u64, SyncSender<Message>>,
    /// By the log index where each command will be, if it commits.
    waiting: BTreeMap<u64, Waiting>,
    leases: Leases,
    downloading: bool,
    download_after: Instant,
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

fn start(config: Config) -> Result<Started, String> {
    let text = |e: &dyn std::fmt::Display| e.to_string();
    let node =
        Node::open(config.id, &config.dir, &config.group).map_err(|e| format!("open: {e:?}"))?;
    let (events, queue) = sync_channel(4096);

    let listener = |allowed| {
        let (ca, cert, key) = (config.ca.clone(), config.cert.clone(), config.key.clone());
        Listener::with_peers(ca, cert, key, allowed).map_err(|e| text(&e))
    };
    let nodes = config.peers.iter().map(|(id, _, c)| (*id, c.clone()));
    let nodes = listener(nodes.collect())?;
    let tenants = (1u64..).zip(config.tenants.iter().map(|(_, cert)| cert.clone()));
    let clients = listener(tenants.collect())?;

    let socket = TcpListener::bind(&config.peer_address).map_err(|e| text(&e))?;
    let to_node = events.clone();
    accept(socket, nodes, MAX_PEER_CONNECTIONS, move |from, io| {
        let _ = peers::serve(from, io, &to_node);
    });
    let socket = TcpListener::bind(&config.client_address).map_err(|e| text(&e))?;
    let (to_node, names) = (events.clone(), config.tenants.clone());
    accept(socket, clients, MAX_CLIENT_CONNECTIONS, move |who, io| {
        let _ = serve_client(&names[who as usize - 1].0, io, &to_node);
    });
    let links = config.peers.iter().map(|(id, ..)| {
        let link = peers::link(config.clone(), *id, events.clone());
        (*id, link)
    });
    let server = Server {
        links: links.collect(),
        leases: Leases::new(config.lease),
        config,
        node,
        events,
        waiting: BTreeMap::new(),
        downloading: false,
        download_after: Instant::now(),
    };
    Ok((server, queue))
}

/// Give each authenticated connection its own thread, up to `limit`.
fn accept(
    socket: TcpListener,
    tls: Listener,
    limit: usize,
    serve: impl Fn(u64, Box<dyn Stream>) + Send + Sync + 'static,
) {
    let shared = Arc::new((tls, serve, AtomicUsize::new(0)));
    thread::spawn(move || {
        for connection in socket.incoming() {
            let Ok(connection) = connection else {
                thread::sleep(TICK);
                continue;
            };
            if shared.2.load(Ordering::Acquire) >= limit {
                continue;
            }
            shared.2.fetch_add(1, Ordering::AcqRel);
            let mine = shared.clone();
            let spawned = thread::Builder::new().spawn(move || {
                let (tls, serve, open) = &*mine;
                if let Ok((peer, stream)) = tls.identify(connection) {
                    if stream.sock.set_read_timeout(Some(CLIENT_IDLE)).is_ok() {
                        serve(peer, Box::new(stream));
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

fn serve_client(tenant: &str, mut io: impl Stream, events: &SyncSender<Event>) -> io::Result<()> {
    loop {
        let bytes = read_frame(&mut io, MAX_COMMAND + 2)?;
        let response = match Request::decode(&bytes).filter(|r| allowed(tenant, r)) {
            None => Response::Forbidden,
            Some(request) => {
                let (reply, response) = sync_channel(1);
                match events.try_send(Event::Client(request, reply)) {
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

/// The certificate names the tenant. Nothing in the message can change it.
fn allowed(tenant: &str, request: &Request) -> bool {
    let stream = match request {
        Request::Submit(bytes) if bytes.len() > MAX_COMMAND => None,
        Request::Submit(bytes) => command::check(bytes),
        Request::Read { stream, .. }
        | Request::Pending { stream, .. }
        | Request::Renew { stream, .. }
        | Request::Release { stream, .. }
        | Request::Snapshot { stream, .. } => StreamId::decode(stream),
        Request::Status => return true,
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
            if Instant::now() >= next {
                // One tick even after a long pause, so that a node which was
                // suspended hears from the others before it calls an election.
                self.node.tick();
                next = Instant::now() + TICK;
            }
            self.advance()?;
        }
    }

    fn advance(&mut self) -> Result<(), String> {
        for message in self.node.flush().map_err(fatal)? {
            let (to, snapshot) = (message.to, message.has_snapshot());
            if self.links[&to].try_send(message).is_err() {
                self.lost(to, snapshot);
            }
        }
        for applied in self.node.apply().map_err(fatal)? {
            if let Some(waiting) = self.waiting.remove(&applied.at.index) {
                let own = waiting.term == applied.at.term;
                if let (true, Some(stream), Outcome::Acquired { epoch, .. }) =
                    (own, &waiting.takes, &applied.outcome)
                {
                    self.leases.hold(stream, *epoch);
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
                let _ = waiting.reply.try_send(Response::Unknown);
            }
            keep
        });
        self.leases.prune();
        self.node.compact(self.config.keep).map_err(fatal)?;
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
            Event::Peer(from, message, reply) => match self.node.step(from, *message) {
                Ok(Step::Done) => answer(reply, true),
                Ok(Step::NeedsHistory(message)) => {
                    answer(reply, false);
                    self.download(from, message);
                }
                Err(NodeError::Consensus(why)) => {
                    eprintln!("ignored a message from node {from}: {why}");
                    answer(reply, false);
                }
                Err(error) => return Err(fatal(error)),
            },
            Event::SnapshotSent(to, stored) => self.node.snapshot_sent(to, stored),
            Event::Lost(to, snapshot) => self.lost(to, snapshot),
            Event::History(after, through, reply) => {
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
            Event::Client(request, reply) => {
                if let Some(response) = self.request(request, &reply)? {
                    let _ = reply.try_send(response);
                }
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
            Request::Submit(_) if !self.node.leader() => return Ok(Some(Response::NotLeader)),
            Request::Submit(_) if self.waiting.len() >= MAX_PENDING => {
                return Ok(Some(Response::Busy))
            }
            Request::Submit(command) => {
                let takes = command::takes(&command).map(|stream| stream.encode());
                if let Some(stream) = &takes {
                    let epoch = self.epoch(stream)?;
                    if !self.leases.free(stream, epoch) {
                        return Ok(Some(Response::Held));
                    }
                }
                let Ok(ticket) = self.node.propose(command) else {
                    return Ok(Some(Response::Busy));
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
                return Ok(None);
            }
            Request::Status => {
                return Ok(Some(Response::Status(Status {
                    leader: self.node.leader(),
                    applied,
                    compacted: self.node.compacted(),
                })))
            }
            Request::Renew { .. } | Request::Release { .. } if !self.node.leader() => {
                return Ok(Some(Response::NotLeader))
            }
            Request::Read { seen, .. }
            | Request::Pending { seen, .. }
            | Request::Renew { seen, .. }
            | Request::Release { seen, .. }
            | Request::Snapshot { seen, .. }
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
                ..
            } => {
                let stream = StreamId::decode(&stream).ok_or("unchecked request")?;
                let replica = self.node.replica();
                replica.pending(&stream, epoch, limit).map(|mut effects| {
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
