//! Who may take a stream away from its owner. Only the leader decides, and it
//! keeps this in memory: renewals in the log would stay there forever.
//!
//! This is a courtesy between owners and never a permission to write. An owner
//! whose lease ended can still append until another one takes the stream, and
//! from then on the journal refuses its epoch.
use atto_leases::{Guard, Lease};
use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::time::{Duration, Instant};

pub(crate) struct Leases {
    term: u64,
    since: Instant,
    length: Duration,
    /// By stream. The guard's owner is the epoch.
    held: BTreeMap<Vec<u8>, (Lease, Guard)>,
}

impl Leases {
    pub fn new(length: Duration) -> Self {
        Self {
            term: 0,
            since: Instant::now(),
            length,
            held: BTreeMap::new(),
        }
    }

    pub fn length(&self) -> Duration {
        self.length
    }

    /// Call this as the leader of `term` before anything else. A new leader
    /// does not know what the last one granted, so it starts over.
    pub fn lead(&mut self, term: u64) {
        if self.term != term {
            self.term = term;
            self.since = Instant::now();
            self.held.clear();
        }
    }

    /// Whether another owner may take the stream, which is now at `epoch`.
    pub fn free(&mut self, stream: &[u8], epoch: i64) -> bool {
        let now = self.now();
        match self.held.get_mut(stream) {
            Some((lease, guard)) => lease.validate(guard, now).is_err(),
            // Its owner may have a lease from the last leader.
            None => epoch == 0 || self.since.elapsed() >= self.length,
        }
    }

    /// Start or extend the lease of the owner with `epoch`.
    pub fn hold(&mut self, stream: &[u8], epoch: i64) {
        let (now, length) = (self.now(), millis(self.length));
        let Some(owner) = u64::try_from(epoch).ok().and_then(NonZeroU64::new) else {
            return;
        };
        if let Some((lease, guard)) = self.held.get_mut(stream) {
            if guard.owner() == owner && lease.renew(guard, now, length).is_ok() {
                return;
            }
        }
        // The journal has already decided that this is the owner.
        let mut lease = Lease::new(NonZeroU64::MIN, NonZeroU64::MIN);
        if let Ok(guard) = lease.acquire(owner, now, length, false) {
            self.held.insert(stream.to_vec(), (lease, guard));
        }
    }

    /// The owner with `epoch` is done, so the next one need not wait.
    pub fn release(&mut self, stream: &[u8], epoch: i64) {
        self.hold(stream, epoch);
        let now = self.now();
        if let Some((lease, guard)) = self.held.get_mut(stream) {
            let _ = lease.release(guard, now);
        }
    }

    /// Forget what no longer matters. Without an entry a stream is free.
    pub fn prune(&mut self) {
        if self.since.elapsed() >= self.length {
            let now = self.now();
            self.held
                .retain(|_, (lease, guard)| lease.validate(guard, now).is_ok());
        }
    }

    fn now(&self) -> u64 {
        millis(self.since.elapsed())
    }
}

fn millis(time: Duration) -> u64 {
    u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LENGTH: Duration = Duration::from_secs(60);
    const HALF: Duration = Duration::from_secs(36);

    impl Leases {
        /// Time passes without waiting, so a slow computer cannot change the result.
        fn pass(&mut self, time: Duration) {
            self.since -= time;
        }
    }

    fn leader() -> Leases {
        let mut leases = Leases::new(LENGTH);
        leases.lead(1);
        leases
    }

    #[test]
    fn a_stream_is_free_once_its_owner_is_silent() {
        let mut leases = leader();
        assert!(leases.free(b"a", 0));
        leases.hold(b"a", 7);
        assert!(!leases.free(b"a", 7));
        leases.pass(HALF);
        leases.hold(b"a", 7);
        leases.pass(HALF);
        assert!(!leases.free(b"a", 7));
        leases.pass(HALF);
        assert!(leases.free(b"a", 7));
        leases.prune();
        assert!(leases.held.is_empty() && leases.free(b"a", 7));
    }

    #[test]
    fn a_new_leader_waits_for_owners_it_has_not_heard_from() {
        let mut leases = leader();
        leases.hold(b"a", 7);
        leases.release(b"a", 7);
        assert!(leases.free(b"a", 7));
        leases.lead(1);
        assert!(leases.free(b"a", 7));
        leases.lead(2);
        assert!(!leases.free(b"a", 7));
        assert!(leases.free(b"never owned", 0));
        // It can still be told that the owner is done.
        leases.release(b"a", 7);
        leases.prune();
        assert!(leases.free(b"a", 7) && !leases.free(b"b", 8));
        leases.pass(LENGTH);
        assert!(leases.free(b"b", 8));
    }

    #[test]
    fn a_new_owner_replaces_the_lease_of_the_old_one() {
        let mut leases = leader();
        leases.hold(b"a", 7);
        leases.hold(b"a", 9);
        assert!(!leases.free(b"a", 9));
        leases.release(b"a", 9);
        assert!(leases.free(b"a", 9));
    }
}
