//! # Safe mode
//!
//! `Mutex<Option<T>>` — fully safe Rust.
//!
//! No unsafe. When both payload types are `Send`, [`Endpoint`] is `Send + Sync`.
//! Endpoints with non-`Send` payloads remain usable locally but cannot move to
//! another thread.
//! Every operation panics when its slot mutex reports poison. `T::clone()`
//! runs under the source slot mutex during `recv`, so its panic may poison that
//! mutex under `std::sync::Mutex`'s advisory poisoning behavior. When a later
//! lock reports poison, xslot propagates it by panicking rather than recovering
//! the guard. A
//! displaced value is dropped after its writer releases the mutex, so a panic
//! from that destructor alone does not poison the slot.

use std::sync::{Arc, Mutex};

mod hub;
pub use hub::Hub;

// ─── Slot ───────────────────────────────────────────────

struct Slot<T> {
    data: Mutex<Option<T>>,
}

impl<T> Slot<T> {
    const fn new() -> Self {
        Self {
            data: Mutex::new(None),
        }
    }

    fn put(&self, value: T) {
        let displaced = {
            let mut data = self.data.lock().expect("slot mutex poisoned");
            data.replace(value)
        };
        drop(displaced);
    }

    fn peek(&self) -> Option<T>
    where
        T: Clone,
    {
        self.data.lock().expect("slot mutex poisoned").clone()
    }

    fn clear(&self) {
        let displaced = {
            let mut data = self.data.lock().expect("slot mutex poisoned");
            data.take()
        };
        drop(displaced);
    }
}

// ─── Endpoint ───────────────────────────────────────────

/// One side of a bidirectional link.
///
/// - `tx` — my slot, I write
/// - `rx` — the other side's slot, I clone from its stored object
pub struct Endpoint<TSend, TRecv> {
    tx: Arc<Slot<TSend>>,
    rx: Arc<Slot<TRecv>>,
}

impl<TSend, TRecv> Endpoint<TSend, TRecv> {
    /// Write to own slot.
    ///
    /// The new value is published before a displaced value is dropped. A
    /// destructor may therefore run user code after the slot mutex is released,
    /// and may publish a newer value before this method returns.
    ///
    /// # Panics
    ///
    /// Panics if this slot mutex is already poisoned. A panic from the
    /// displaced value's destructor propagates after publication, but does not
    /// by itself poison this mutex.
    pub fn send(&self, value: TSend) {
        self.tx.put(value);
    }

    /// Read the other side's slot by cloning its stored object.
    ///
    /// This does not consume or replace that object. Effects, sharing, and
    /// cost of `TRecv::clone()` are defined by `TRecv`. Cloning runs while the
    /// source slot mutex is held, so recursive same-slot callbacks can block or
    /// panic according to `Mutex` semantics. Callbacks holding different slot
    /// locks can also form a cross-thread wait cycle.
    ///
    /// # Panics
    ///
    /// Panics if `TRecv::clone()` panics or if the source slot mutex already
    /// reports poison. `Clone` runs under that mutex and its panic may poison
    /// it according to `std::sync::Mutex`'s advisory behavior; whenever a lock
    /// reports poison, xslot panics rather than recovering the guard.
    #[must_use]
    pub fn recv(&self) -> Option<TRecv>
    where
        TRecv: Clone,
    {
        self.rx.peek()
    }

    /// Clear own slot.
    ///
    /// Clearing publishes the empty state before dropping a displaced value.
    /// That destructor runs after the slot mutex is released and may publish a
    /// newer value before this method returns.
    ///
    /// # Panics
    ///
    /// Panics if this slot mutex is already poisoned. A panic from the
    /// displaced value's destructor propagates after the empty state is
    /// published, but does not by itself poison this mutex.
    pub fn clear(&self) {
        self.tx.clear();
    }

    /// Is there data in the other side's slot?
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned.
    #[must_use]
    pub fn has_data(&self) -> bool {
        self.rx.data.lock().expect("slot mutex poisoned").is_some()
    }
}

// ─── link: create a 1:1 pair ────────────────────────────

/// Create a bidirectional 1:1 link.
///
/// Returns two endpoints — each writes to its own slot
/// and reads the other's.
///
/// ```rust
/// use xslot::safe;
///
/// let (a, b) = safe::link::<String, u64>();
///
/// a.send("hello".into());
/// b.send(42);
///
/// assert_eq!(a.recv(), Some(42));
/// assert_eq!(b.recv(), Some("hello".into()));
/// ```
#[must_use]
pub fn link<A, B>() -> (Endpoint<A, B>, Endpoint<B, A>) {
    let slot_a = Arc::new(Slot::new());
    let slot_b = Arc::new(Slot::new());

    let ep1 = Endpoint {
        tx: slot_a.clone(),
        rx: slot_b.clone(),
    };
    let ep2 = Endpoint {
        tx: slot_b,
        rx: slot_a,
    };

    (ep1, ep2)
}

/// Create a center endpoint and exactly `peers` independent peer endpoints.
///
/// The returned [`Hub`] retains the center endpoint for each peer at the same
/// index. Each pair is an ordinary [`link`]: `hub.peer(i)` writes `A` values
/// that only `peers[i]` can read, while `peers[i]` writes `B` values that only
/// `hub.peer(i)` can read. There is no broadcast operation or cross-peer
/// snapshot.
///
/// `hub(0)` is empty. With one peer it is one ordinary bidirectional link.
/// `Hub::peer` returning `None` means an invalid index; a valid peer whose
/// `recv` returns `None` has an empty slot.
///
/// Construction creates no `A` or `B` values, so it invokes no payload
/// callbacks. Already-created endpoints remain RAII-owned if construction
/// unwinds. No destructor execution is promised when an allocation failure
/// or panic aborts the process.
///
/// ```rust
/// use xslot::safe;
///
/// let (hub, peers) = safe::hub::<u64, &'static str>(2);
/// hub.peer(1).expect("valid peer").send(7);
/// assert_eq!(peers[1].recv(), Some(7));
/// assert_eq!(peers[0].recv(), None);
/// ```
///
/// Safe hubs inherit `Send + Sync` when both payload types are `Send`.
///
/// ```rust
/// fn require_send_sync<T: Send + Sync>() {}
/// require_send_sync::<xslot::safe::Hub<u64, u64>>();
/// ```
#[must_use]
pub fn hub<A, B>(peers: usize) -> (Hub<A, B>, Vec<Endpoint<B, A>>) {
    let mut center = Vec::with_capacity(peers);
    let mut leaves = Vec::with_capacity(peers);
    for _ in 0..peers {
        let (center_endpoint, peer_endpoint) = link();
        center.push(center_endpoint);
        leaves.push(peer_endpoint);
    }
    (Hub::new(center), leaves)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn basic_send_recv() {
        let (a, b) = link::<String, u64>();

        a.send("hello".into());
        b.send(42);

        assert_eq!(a.recv(), Some(42));
        assert_eq!(b.recv(), Some("hello".into()));
    }

    #[test]
    fn empty_recv_returns_none() {
        let (a, _b) = link::<String, u64>();
        assert_eq!(a.recv(), None);
    }

    #[test]
    fn clear_own_slot() {
        let (a, b) = link::<String, u64>();

        a.send("data".into());
        assert_eq!(b.recv(), Some("data".into()));

        a.clear();
        assert_eq!(b.recv(), None);
    }

    #[test]
    fn overwrite_slot() {
        let (a, b) = link::<String, u64>();

        a.send("first".into());
        a.send("second".into());

        assert_eq!(b.recv(), Some("second".into()));
    }

    #[test]
    fn cross_thread() {
        let (a, b) = link::<String, u64>();

        let handle = thread::spawn(move || {
            b.send(42);
            loop {
                if let Some(msg) = b.recv() {
                    return msg;
                }
                thread::yield_now();
            }
        });

        loop {
            if let Some(val) = a.recv() {
                assert_eq!(val, 42);
                break;
            }
            thread::yield_now();
        }

        a.send("response".into());
        let result = handle.join().unwrap();
        assert_eq!(result, "response");
    }

    #[test]
    fn has_data_flag() {
        let (a, b) = link::<String, u64>();

        assert!(!a.has_data());
        b.send(10);
        assert!(a.has_data());
        b.clear();
        assert!(!a.has_data());
    }

    #[test]
    fn multiple_reads_same_value() {
        let (a, b) = link::<String, u64>();

        b.send(99);
        assert_eq!(a.recv(), Some(99));
        assert_eq!(a.recv(), Some(99)); // clone, does not consume
        assert_eq!(a.recv(), Some(99));
    }
}
