//! # xslot — Cross-Slot
//!
//! A family of inter-thread latest-value primitives.
//!
//! [`safe::link`] and [`fast::link`] are bidirectional two-slot links; their
//! `hub` functions compose indexed sets of those links. Each endpoint owns one
//! slot, writes only to it, and reads the other slot by
//! cloning its stored object. [`rcu::broadcast`] is a one-writer, many-reader
//! broadcast slot. Reads do not consume or replace the current object;
//! effects, sharing, and cost of `T::clone()` are defined by `T`.
//! In `safe`, a write or clear publishes its completed slot state before it
//! drops a displaced value. `Clone` still runs under the source slot mutex, so
//! same-slot callbacks can block or panic and callbacks holding different slot
//! locks can form a cross-thread wait cycle. A Clone panic may poison that
//! source mutex under `std::sync::Mutex`'s advisory behavior; whenever a lock
//! reports poison, xslot panics rather than recovering the guard. A displaced destructor runs after the
//! writer releases the mutex, so its panic alone does not poison the slot.
//! In `fast`, nested `recv` or `has_data` on the same endpoint panics before
//! changing reader ownership; a direct `Clone` panic propagates after the read
//! guard restores that local state. Its writers publish before dropping a
//! displaced value, so that destructor may reenter or panic after publication.
//! In `rcu`, an outer `recv` clears its hazard and active state on every exit,
//! including a direct `Clone` panic. A nested read returns `None` for an empty
//! current state, may clone only the outer protected address, and panics rather
//! than replacing that protection for a different non-null current address;
//! it preserves the outer hazard. Writer `send` and `clear` commit before
//! retired-value cleanup, whose callbacks may reenter or panic.
//!
//! ## Principle for link backends
//!
//! ```text
//!   Endpoint A                    Endpoint B
//!  ┌──────────┐                 ┌──────────┐
//!  │ tx: SlotA │ ──── read ──── │ rx: SlotA │
//!  │ rx: SlotB │ ──── read ──── │ tx: SlotB │
//!  └──────────┘                 └──────────┘
//!       │                             │
//!    writes A                     writes B
//!    reads  B                     reads  A
//! ```
//!
//! ## Modes
//!
//! - **`safe`** — `Mutex<Option<T>>`, fully safe Rust baseline
//! - **`fast`** — lock-free triple buffer for 1:1 links
//! - **`rcu`** — SPMC broadcast with atomic publication and hazard pointers
//!
//! | Backend | Topology | Handle mobility |
//! |---|---|---|
//! | `safe` | bidirectional 1:1 links and indexed hubs | `Send + Sync` with `Send` payloads; otherwise local |
//! | `fast` | bidirectional 1:1 links and indexed hubs | `Send` but not `Sync` with `Send` payloads; otherwise local |
//! | `rcu` | broadcast and peer-addressed mesh | `T: Send + Sync`; handles are `Send` but not `Sync` |
//!
//! ## Usage
//!
//! ```rust
//! use xslot::safe;
//!
//! let (a, b) = safe::link::<String, u64>();
//!
//! std::thread::spawn(move || {
//!     b.send(42u64);
//!     if let Some(msg) = b.recv() {
//!         println!("B received: {msg}");
//!     }
//! });
//!
//! a.send("hello".into());
//! if let Some(val) = a.recv() {
//!     println!("A received: {val}");
//! }
//! ```
//!
//! ```rust
//! use xslot::rcu;
//!
//! let (writer, readers) = rcu::broadcast::<u64>(1);
//! writer.send(42);
//! assert_eq!(readers[0].recv(), Some(42));
//! ```
//!
//! ## Indexed hubs
//!
//! [`safe::hub`] and [`fast::hub`] compose `N` independent links into one
//! center and `N` peers, with `2N` slots. `Hub::peer` returns `None` for an
//! invalid index; a valid peer's `recv` returns `None` when its opposite slot
//! is empty.
//!
//! ```rust
//! use xslot::fast;
//!
//! let (center, peers) = fast::hub::<u64, &'static str>(2);
//! center.peer(0).unwrap().send(4);
//! assert_eq!(peers[0].recv(), Some(4));
//! assert!(center.peer(2).is_none());
//! ```
//!
//! `rcu::broadcast` remains the current one-writer star-shaped mechanism.
//!
//! ## Mesh
//!
//! [`rcu::mesh`] returns endpoints with stable construction IDs. Each endpoint
//! owns its writer and reader handles; [`rcu::MeshEndpoint::reader`] borrows a
//! retained reader for another ID and returns `None` for self or an invalid ID.
//!
//! ```rust
//! use xslot::rcu;
//!
//! let endpoints = rcu::mesh::<u64>(2);
//! endpoints[0].writer().send(7);
//! assert_eq!(endpoints[1].reader(0).unwrap().recv(), Some(7));
//! assert!(endpoints[1].reader(1).is_none());
//! ```
//!
//! Ring and funnel APIs are future concepts.

pub mod fast;
pub mod rcu;
pub mod safe;
