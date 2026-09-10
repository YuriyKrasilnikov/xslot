//! # xslot
//!
//! Latest-value primitives for shared state between threads. Reads clone the
//! current object without consuming it; writes replace prior state. This is not
//! a reliable-delivery channel or a global snapshot API.
//!
//! - [`safe::link`] and [`fast::link`] are bidirectional 1:1 links.
//! - [`safe::hub`] and [`fast::hub`] compose `N` independent links into one
//!   center plus `N` peers. A hub has `2N` slots and no broadcast operation.
//! - [`rcu::broadcast`] is one writer with many readers.
//! - [`rcu::mesh`] composes one broadcast per publisher. Its endpoints retain
//!   stable construction IDs and readers for every other publisher.
//!
//! `safe` handles are `Send + Sync` with `Send` payloads. `fast` and `rcu`
//! handles are `Send` but not `Sync` with their required payload bounds. The
//! respective modules document callback, panic, and reentry behavior; clone
//! and drop callbacks are not bounded by the protocol operations around them.
//!
//! ## Links and hubs
//!
//! ```rust
//! use xslot::fast;
//!
//! let (hub, peers) = fast::hub::<u64, &'static str>(2);
//! hub.peer(0).unwrap().send(4);
//! assert_eq!(peers[0].recv(), Some(4));
//! assert_eq!(peers[1].recv(), None);
//! assert!(hub.peer(2).is_none());
//! ```
//!
//! A missing hub peer is an invalid index. A present peer returning `None`
//! from `recv` has an empty slot. Hub membership is fixed for the returned
//! handles.
//!
//! ## Broadcast and mesh
//!
//! ```rust
//! use xslot::rcu;
//!
//! let endpoints = rcu::mesh::<Option<u64>>(2);
//! endpoints[0].writer().send(Some(12));
//! assert_eq!(endpoints[1].reader(0).unwrap().recv(), Some(Some(12)));
//! assert!(endpoints[1].reader(1).is_none());
//! ```
//!
//! A mesh has `N` independent broadcasts and `N * (N - 1)` readers. It has no
//! self-reader, dynamic membership, disconnect signal, reliable delivery, or
//! all-peer atomic snapshot. `rcu::broadcast` already supplies the one-writer
//! star-shaped mechanism. SAFE broadcast is not implemented; ring and funnel
//! APIs require future one-way-role work and are not exported here.

pub mod fast;
pub mod rcu;
pub mod safe;
