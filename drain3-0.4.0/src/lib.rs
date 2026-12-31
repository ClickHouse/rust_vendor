#![forbid(unsafe_code)]
#![warn(missing_docs)]

//! Fast log template mining with the Drain algorithm.
//!
//! A from-scratch Rust implementation of [logpai/Drain3]: same algorithm,
//! same parameters, same clusters and templates (verified line by line on
//! the 16 Loghub-2k datasets), with zero-copy parameter extraction, regex
//! masking that remembers the original values, LRU cluster eviction and
//! snapshots.
//!
//! [logpai/Drain3]: https://github.com/logpai/Drain3
//!
//! ```
//! use drain3::{Config, Drain, MaskingInstruction};
//!
//! let mut drain = Drain::new(Config {
//!     masking: vec![MaskingInstruction::new(r"\d+\.\d+\.\d+\.\d+", "<IP>")],
//!     ..Config::default()
//! })?;
//!
//! for line in [
//!     "user alice logged in from 10.0.0.1 after 3 attempts",
//!     "user bob logged in from 10.0.0.7 after 1 attempts",
//! ] {
//!     drain.train(line);
//! }
//!
//! let parsed = drain.parse("user carol logged in from 10.9.8.7 after 2 attempts").unwrap();
//! let cluster = drain.cluster(parsed.cluster_id).unwrap();
//! assert_eq!(cluster.template(), "user <*> logged in from <IP> after <*> attempts");
//!
//! let values: Vec<&str> = parsed.params.iter().map(|p| p.value).collect();
//! assert_eq!(values, ["carol", "10.9.8.7", "2"]);
//! assert_eq!(parsed.params[1].mask, Some(0)); // came from masking rule 0
//! # Ok::<(), drain3::Error>(())
//! ```
//!
//! # Features
//!
//! - `serde`: `Serialize`/`Deserialize` for [`Drain`] (via [`Snapshot`]) and [`Config`].

mod config;
mod drain;
mod intern;
mod mask;
mod snapshot;
mod tokenize;

pub use config::{Config, Error, MaskingInstruction, Search};
pub use drain::{Change, Cluster, ClusterId, Drain, Param, Parsed, Trained};
pub use snapshot::{Snapshot, SnapshotCluster, SnapshotNode, SNAPSHOT_VERSION};

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
