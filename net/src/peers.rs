//! Connections between nodes. The node that has something to send connects.
//! Raft messages may be lost, but every loss is reported to the node.
use crate::config::Config;
use crate::node::{Event, Page, TICK};
use crate::notes::Notes;
use crate::space::Space;
use crate::wire::{decode_history, encode_history, read_frame, write_frame, MAX_FRAME};
use atto_eventlog::command;
use atto_eventlog_raft::Message;
use atto_transport::Listener;
use protobuf::Message as _;
use std::collections::BTreeSet;
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::net::{TcpListener, ToSocketAddrs};
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender};
use std::thread;
use std::time::{Duration, Instant};

const MAX_MESSAGE: usize = 128 * 1024;
/// How long a node may take to store a snapshot message.
const PATIENCE: Duration = Duration::from_secs(30);
/// Followers rarely talk to each other until the leader dies. Then their first
/// messages are votes, which must not go into a connection that died unseen.
const KEEP_ALIVE: Duration = Duration::from_secs(5);
/// For the answers of all nodes about a new certificate.
const CHECK: Duration = Duration::from_secs(8);
/// No Raft message starts with a zero byte.
const NOTHING: &[u8] = &[0];

pub(crate) trait Stream: Read + Write + Send {}
impl<T: Read + Write + Send> Stream for T {}

/// The name that every certificate of a node must carry.
pub(crate) fn node_name(id: u64) -> String {
    format!("node-{id}")
}

fn connect(config: &Config, to: u64, purpose: u8) -> io::Result<Box<dyn Stream>> {
    let (_, address, pins) = config
        .peers
        .iter()
        .find(|(peer, ..)| *peer == to)
        .ok_or(io::ErrorKind::NotFound)?;
    let mut last = io::Error::from(io::ErrorKind::NotFound);
    for address in address.to_socket_addrs()? {
        let (ca, cert, key) = (config.ca.clone(), config.cert.clone(), config.key.clone());
        match atto_transport::connect(address, node_name(to), ca, cert, key) {
            Ok(mut stream) => {
                let leaf = stream.conn.peer_certificates().and_then(|c| c.first());
                if !leaf.is_some_and(|leaf| pins.iter().any(|pin| pin == leaf.as_ref())) {
                    return Err(io::Error::other(
                        "its certificate is not the one listed here",
                    ));
                }
                stream.sock.set_read_timeout(Some(PATIENCE))?;
                stream.write_all(&[purpose])?;
                return Ok(Box::new(stream));
            }
            Err(error) => last = io::Error::other(error.to_string()),
        }
    }
    Err(last)
}

/// Start sending to one peer. The channel never blocks the node: when it is
/// full, the node reports the message as lost.
pub(crate) fn link(config: Config, to: u64, events: SyncSender<Event>) -> SyncSender<Message> {
    let (tx, rx) = sync_channel(256);
    thread::spawn(move || send_all(&config, to, &rx, &events));
    tx
}

fn send_all(config: &Config, to: u64, rx: &Receiver<Message>, events: &SyncSender<Event>) {
    let notes = Notes::default();
    let open = || {
        connect(config, to, b'R')
            .map_err(|why| notes.say(format!("cannot connect to node {to}: {why}")))
            .ok()
    };
    let mut session: Option<Box<dyn Stream>> = None;
    loop {
        let message = match rx.recv_timeout(KEEP_ALIVE) {
            Ok(message) => message,
            Err(RecvTimeoutError::Timeout) => {
                session = session.take().or_else(open).and_then(|mut io| {
                    let sent = write_frame(&mut io, NOTHING);
                    sent.is_ok().then_some(io)
                });
                continue;
            }
            Err(RecvTimeoutError::Disconnected) => return,
        };
        let snapshot = message.has_snapshot();
        if session.is_none() {
            session = open();
        }
        let sent = match &mut session {
            Some(io) => send(io, &message),
            None => Err(io::ErrorKind::NotConnected.into()),
        };
        let event = match sent {
            Ok(true) if !snapshot => continue,
            Ok(stored) => Event::SnapshotSent(to, stored),
            Err(_) => {
                session = None;
                // The rest is as old as this one. Raft will say it again.
                let lost = rx.try_iter().fold(snapshot, |s, m| s | m.has_snapshot());
                if events.send(Event::Lost(to, lost)).is_err() {
                    return;
                }
                thread::sleep(TICK);
                continue;
            }
        };
        if events.send(event).is_err() {
            return;
        }
    }
}

/// True unless the peer answered that it could not store a snapshot message.
fn send(io: &mut Box<dyn Stream>, message: &Message) -> io::Result<bool> {
    let bytes = message.write_to_bytes().map_err(io::Error::other)?;
    write_frame(io, &bytes)?;
    if !message.has_snapshot() {
        return Ok(true);
    }
    let mut answer = [0];
    io.read_exact(&mut answer)?;
    match answer {
        [0] => Ok(false),
        [1] => Ok(true),
        _ => Err(io::ErrorKind::InvalidData.into()),
    }
}

/// Find out before a change of this node's own certificate whether the others would
/// still talk to it.
pub(crate) fn check_certificate(old: &Config, new: &Config) -> Result<(), String> {
    // Both ends with the new one. This finds a wrong key, name or authority.
    let text = |e: Box<dyn std::error::Error + Send + Sync>| format!("cert.der: {e}");
    let (ca, cert, key) = (new.ca.clone(), new.cert.clone(), new.key.clone());
    let own = vec![(1, cert.clone())];
    let door = Listener::with_peers(ca.clone(), cert.clone(), key.clone(), own).map_err(text)?;
    let socket = TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
    let address = socket.local_addr().map_err(|e| e.to_string())?;
    let other = thread::spawn(move || {
        door.identify(socket.accept()?.0)
            .map(|_| ())
            .map_err(io::Error::other)
    });
    atto_transport::connect(address, node_name(new.id), ca, cert, key).map_err(text)?;
    let other = other.join().map_err(|_| "cert.der: a thread failed")?;
    other.map_err(|e| format!("cert.der: {e}"))?;

    let (say, said) = sync_channel(2 * new.peers.len());
    for (id, ..) in &new.peers {
        // With the peers of the new configuration in both cases.
        let mut before = new.clone();
        (before.cert, before.key) = (old.cert.clone(), old.key.clone());
        for (config, fresh) in [(before, false), (new.clone(), true)] {
            let (id, say) = (*id, say.clone());
            thread::spawn(move || say.send((id, fresh, level(&config, id).is_ok())));
        }
    }
    drop(say);
    let (mut with_old, mut with_new) = (BTreeSet::new(), BTreeSet::new());
    let end = Instant::now() + CHECK;
    while let Ok((id, fresh, yes)) =
        said.recv_timeout(end.saturating_duration_since(Instant::now()))
    {
        match (yes, fresh) {
            (true, true) => drop(with_new.insert(id)),
            (true, false) => drop(with_old.insert(id)),
            _ => {}
        }
    }
    // One that is down says nothing about it.
    match with_old.difference(&with_new).next() {
        None => Ok(()),
        Some(id) => Err(format!(
            "node {id} does not accept the new certificate. List it there first, next to the old one"
        )),
    }
}

/// Serve one connection from an authenticated peer until it closes. `who` is the node
/// that it comes from, or `None` once its certificate is not listed any more.
pub(crate) fn serve(
    who: impl Fn() -> Option<u64>,
    mut io: impl Stream,
    events: &SyncSender<Event>,
    space: &Space,
) -> io::Result<()> {
    let gone = |_| io::Error::from(io::ErrorKind::BrokenPipe);
    let who = || who().ok_or(io::Error::from(io::ErrorKind::PermissionDenied));
    let mut purpose = [0];
    io.read_exact(&mut purpose)?;
    who()?;
    match purpose {
        [b'R'] => loop {
            let bytes = read_frame(&mut io, MAX_MESSAGE)?;
            if bytes == NOTHING {
                continue;
            }
            let message = Message::parse_from_bytes(&bytes).map_err(io::Error::other)?;
            let from = who()?;
            if !message.has_snapshot() {
                events
                    .send(Event::Peer(from, Box::new(message), None))
                    .map_err(gone)?;
                continue;
            }
            let (reply, answer) = sync_channel(1);
            events
                .send(Event::Peer(from, Box::new(message), Some(reply)))
                .map_err(gone)?;
            let stored = answer.recv().unwrap_or(false);
            io.write_all(&[stored as u8])?;
            io.flush()?;
        },
        [b'H'] => loop {
            let mut range = [0; 16];
            io.read_exact(&mut range)?;
            let from = who()?;
            let (reply, page) = sync_channel(1);
            let [after, through] = [&range[..8], &range[8..]]
                .map(|half| u64::from_be_bytes(half.try_into().expect("8 bytes")));
            events
                .send(Event::History(from, after, through, reply))
                .map_err(gone)?;
            // The node drops `reply` if it does not have this history itself.
            let page = page.recv().map_err(|_| io::ErrorKind::NotFound)?;
            write_frame(&mut io, &encode_history(&page))?;
        },
        [b'V'] => {
            io.write_all(&command::LEVEL.to_be_bytes())?;
            io.flush()
        }
        [b'F'] => {
            let low = space.low().ok_or(io::ErrorKind::Unsupported)?;
            io.write_all(&[low as u8])?;
            io.flush()
        }
        _ => Err(io::ErrorKind::InvalidData.into()),
    }
}

/// The `command::LEVEL` of another node. One from before this question closes
/// the connection, like one that is not there.
pub(crate) fn level(config: &Config, to: u64) -> io::Result<u32> {
    let mut io = connect(config, to, b'V')?;
    io.flush()?;
    let mut level = [0; 4];
    io.read_exact(&mut level)?;
    Ok(u32::from_be_bytes(level))
}

/// Whether another node has almost no disk space left. One from before this question
/// does not answer.
pub(crate) fn low(config: &Config, to: u64) -> io::Result<bool> {
    let mut io = connect(config, to, b'F')?;
    io.flush()?;
    let mut low = [0];
    io.read_exact(&mut low)?;
    Ok(low != [0])
}

const SPOOL: &str = "history.part";
/// 256 commands of 4,096 bytes, and their frames.
const MAX_PAGE: usize = MAX_FRAME + 256 * 12 + 1;

/// Copy commands `after..=through` from a peer to a file. This may take long,
/// so it runs outside the node, which keeps answering Raft in the meantime.
pub(crate) fn download(config: &Config, from: u64, after: u64, through: u64) -> io::Result<()> {
    let mut io = connect(config, from, b'H')?;
    let mut file = BufWriter::new(File::create(config.dir.join(SPOOL))?);
    let mut last = after;
    loop {
        let mut range = last.to_be_bytes().to_vec();
        range.extend(through.to_be_bytes());
        io.write_all(&range)?;
        io.flush()?;
        let bytes = read_frame(&mut io, MAX_PAGE)?;
        let page = decode_history(&bytes).ok_or(io::ErrorKind::InvalidData)?;
        write_frame(&mut file, &bytes)?;
        match page.last() {
            None => return Ok(()),
            Some((index, _)) if *index > last => last = *index,
            _ => return Err(io::ErrorKind::InvalidData.into()),
        }
    }
}

/// The downloaded pages, in order. Nothing here is trusted: the journal checks
/// all of it against the digest that Raft committed.
pub(crate) fn downloaded(config: &Config) -> io::Result<impl FnMut() -> io::Result<Page>> {
    let mut file = BufReader::new(File::open(config.dir.join(SPOOL))?);
    Ok(move || {
        let bytes = read_frame(&mut file, MAX_PAGE)?;
        decode_history(&bytes).ok_or_else(|| io::ErrorKind::InvalidData.into())
    })
}
