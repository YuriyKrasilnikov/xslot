//! # xslot — Cross-Slot
//!
//! A family of inter-thread latest-value primitives.
//!
//! [`safe::link`] and [`fast::link`] are bidirectional two-slot links: each
//! endpoint owns one slot, writes only to it, and reads the other slot by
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
//! | `safe` | bidirectional 1:1 | `Send + Sync` with `Send` payloads; otherwise local |
//! | `fast` | bidirectional 1:1 | `Send` but not `Sync` with `Send` payloads; otherwise local |
//! | `rcu` | one writer, many readers | `T: Send + Sync`; writer and readers are `Send` but not `Sync` |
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
//! ## Current and future topologies
//!
//! | Mode | Topology | Description |
//! |------|----------|-------------|
//! | `link` | 1:1 | Two endpoints, cross-connected (current) |
//! | `broadcast` | one writer, many readers | `rcu::broadcast` (current) |
//! | `hub` | 1:N | One center, N clients (orchestration) |
//! | `mesh` | N:M | Everyone sees everyone (choreography) |
//! | `star` | 1:N broadcast | Center writes, all read |
//! | `ring` | N chain | Each reads from the previous |

pub mod fast;
pub mod rcu;
pub mod safe;
