//! Journal replicas as separate processes, five at first, and a client for them.
//! Every connection uses TLS 1.3 with a pinned certificate on both sides.
//! The rules are in README.md.

mod admin;
mod backup;
mod client;
mod config;
mod leases;
mod metrics;
mod node;
mod notes;
mod peers;
mod reload;
mod schedule;
mod shrink;
mod space;
pub mod wire;

pub use admin::{change, show};
pub use backup::{backup, restore};
pub use client::{Applied, Client, Error, Identity, Member, Stream};
pub use config::{Config, Listed};
pub use node::serve;
pub use reload::reload;
pub use schedule::Schedule;
pub use shrink::shrink;
