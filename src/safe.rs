//! # Safe mode
//!
//! `Mutex<Option<T>>` — fully safe Rust.
//!
//! - `send()` — ~15-25ns (uncontended mutex lock/unlock)
//! - `recv()` — ~15-25ns (clone from the other side's slot)
//! - `clear()` — ~15-25ns (clear own slot)
//!
//! No unsafe. The compiler verifies Send+Sync automatically.

use std::sync::{Arc, Mutex};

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
        *self.data.lock().expect("slot mutex poisoned") = Some(value);
    }

    fn peek(&self) -> Option<T>
    where
        T: Clone,
    {
        self.data.lock().expect("slot mutex poisoned").clone()
    }

    fn clear(&self) {
        *self.data.lock().expect("slot mutex poisoned") = None;
    }
}

// ─── Endpoint ───────────────────────────────────────────

/// One side of a bidirectional link.
///
/// - `tx` — my slot, I write
/// - `rx` — the other side's slot, I read (without mutation)
pub struct Endpoint<TSend, TRecv> {
    tx: Arc<Slot<TSend>>,
    rx: Arc<Slot<TRecv>>,
}

impl<TSend, TRecv> Endpoint<TSend, TRecv> {
    /// Write to own slot. ~15-25ns.
    pub fn send(&self, value: TSend) {
        self.tx.put(value);
    }

    /// Read the other side's slot (clone, no mutation). ~15-25ns.
    #[must_use]
    pub fn recv(&self) -> Option<TRecv>
    where
        TRecv: Clone,
    {
        self.rx.peek()
    }

    /// Clear own slot. ~15-25ns.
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
