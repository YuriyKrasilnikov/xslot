//! # xslot — Cross-Slot
//!
//! A bidirectional inter-thread communication primitive.
//!
//! Each side **owns its slot**, writes only to it,
//! and **reads the other side's slot** without mutating foreign data.
//!
//! ## Principle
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
//! ## Two modes
//!
//! - **`safe`** — `Mutex<Option<T>>`, fully safe Rust, ~15-25ns
//! - **`fast`** — `AtomicBool` + `UnsafeCell`, ~2-5ns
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
//! ## Roadmap
//!
//! | Mode | Topology | Description |
//! |------|----------|-------------|
//! | `link` | 1:1 | Two endpoints, cross-connected (current) |
//! | `hub` | 1:N | One center, N clients (orchestration) |
//! | `mesh` | N:M | Everyone sees everyone (choreography) |
//! | `star` | 1:N broadcast | Center writes, all read |
//! | `ring` | N chain | Each reads from the previous |

pub mod fast;
pub mod safe;
