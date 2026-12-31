//! Five journal replicas as separate processes, and a client for them.
//! Every connection uses TLS 1.3 with a pinned certificate on both sides.
//! The rules are in README.md.

mod client;
mod config;
mod leases;
mod node;
mod peers;
pub mod wire;

pub use client::{Applied, Client, Error, Identity, Member, Stream};
pub use config::Config;
pub use node::serve;
