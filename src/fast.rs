//! # Fast mode
//!
//! Triple-buffered lock-free slots.
//!
//! Three buffers per slot with atomic index swapping. The writer and
//! reader each hold a private buffer index; a third buffer sits in an
//! atomic shared position. The writer writes to its private buffer,
//! then atomically swaps it into the shared position. The reader
//! atomically swaps the shared position into its private buffer, then
//! clones. Writer and reader never touch the same buffer at the same
//! time.
//!
//! - `send()` — ~11ns (write + atomic swap)
//! - `recv()` (new data) — ~23ns (atomic swap + clone)
//! - `recv()` (repeat read) — ~1ns (atomic load + clone)
//! - `clear()` — ~11ns (write + atomic swap)
//!
//! ## Safety
//!
//! Each endpoint must be used from a single thread. This is enforced
//! at compile time: [`Endpoint`] is `Send` but not `Sync`.

use std::cell::Cell;

use crate::primitive::cell::UnsafeCell;
use crate::primitive::sync::Arc;
use crate::primitive::sync::atomic::{AtomicU8, Ordering};

// ─── Slot (triple-buffered) ─────────────────────────────

/// High bit: writer has published new data.
const DIRTY: u8 = 0x80;

struct Slot<T> {
    bufs: [UnsafeCell<Option<T>>; 3],
    /// Low bits = buffer index (0, 1, or 2).
    /// High bit (`DIRTY`) = writer has published new data.
    shared: AtomicU8,
}

// SAFETY:
// Triple-buffer protocol guarantees that writer and reader never
// access the same UnsafeCell concurrently:
// - Writer only touches bufs[tx_idx] (its private buffer)
// - Reader only touches bufs[rx_idx] (its private buffer)
// - The third buffer sits in `shared`, accessed only via atomic swap
// - After a swap, the caller gets a buffer that no other thread holds
unsafe impl<T: Send> Sync for Slot<T> {}
unsafe impl<T: Send> Send for Slot<T> {}

impl<T> Slot<T> {
    #[cfg(not(loom))]
    const fn new() -> Self {
        Self {
            bufs: [
                UnsafeCell::new(None),
                UnsafeCell::new(None),
                UnsafeCell::new(None),
            ],
            shared: AtomicU8::new(1), // writer=0, shared=1, reader=2
        }
    }

    #[cfg(loom)]
    fn new() -> Self {
        Self {
            bufs: [
                UnsafeCell::new(None),
                UnsafeCell::new(None),
                UnsafeCell::new(None),
            ],
            shared: AtomicU8::new(1),
        }
    }

    /// Writer publishes a value.
    ///
    /// Writes to the private buffer, then swaps it into the shared
    /// position with the dirty flag set.
    fn put(&self, value: T, local: &Cell<u8>) {
        let idx = local.get() as usize;
        // SAFETY: sole writer — only the tx owner touches this buffer
        self.bufs[idx].with_mut(|ptr| unsafe { *ptr = Some(value) });
        // AcqRel: Release our data so the reader sees it,
        // Acquire the buffer the reader returned so we can reuse it.
        let old = self.shared.swap(local.get() | DIRTY, Ordering::AcqRel);
        local.set(old & !DIRTY);
    }

    /// Reader clones the latest value.
    ///
    /// If the dirty flag is set, swaps to pick up the latest buffer.
    /// Otherwise reads from the already-held private buffer.
    fn peek(&self, local: &Cell<u8>) -> Option<T>
    where
        T: Clone,
    {
        let s = self.shared.load(Ordering::Acquire);
        if s & DIRTY != 0 {
            // AcqRel: acquire the writer's data, release our old buffer
            let old = self.shared.swap(local.get(), Ordering::AcqRel);
            local.set(old & !DIRTY);
        }
        let idx = local.get() as usize;
        // SAFETY: sole reader — only the rx owner touches this buffer
        self.bufs[idx].with(|ptr| unsafe { (*ptr).clone() })
    }

    /// Writer clears own slot.
    fn clear(&self, local: &Cell<u8>) {
        let idx = local.get() as usize;
        // SAFETY: sole writer
        self.bufs[idx].with_mut(|ptr| unsafe { *ptr = None });
        // AcqRel: same reasoning as put().
        let old = self.shared.swap(local.get() | DIRTY, Ordering::AcqRel);
        local.set(old & !DIRTY);
    }

    /// Check if there's readable data.
    ///
    /// Swaps if new data is available (same as peek but without clone).
    fn is_set(&self, local: &Cell<u8>) -> bool {
        let s = self.shared.load(Ordering::Acquire);
        if s & DIRTY != 0 {
            let old = self.shared.swap(local.get(), Ordering::AcqRel);
            local.set(old & !DIRTY);
        }
        let idx = local.get() as usize;
        // SAFETY: sole reader
        self.bufs[idx].with(|ptr| unsafe { (*ptr).is_some() })
    }
}

// ─── Endpoint ───────────────────────────────────────────

/// One side of a bidirectional link (fast mode).
///
/// - `tx` — my slot, I write
/// - `rx` — the other side's slot, I read (clone, no mutation)
///
/// `Send` but not `Sync`: each endpoint must live on one thread.
pub struct Endpoint<TSend, TRecv> {
    tx: Arc<Slot<TSend>>,
    tx_idx: Cell<u8>,
    rx: Arc<Slot<TRecv>>,
    rx_idx: Cell<u8>,
}

impl<TSend, TRecv> Endpoint<TSend, TRecv> {
    /// Write to own slot. ~11ns.
    pub fn send(&self, value: TSend) {
        self.tx.put(value, &self.tx_idx);
    }

    /// Read the other side's slot (clone, no mutation).
    /// ~1ns on repeat read, ~23ns when new data arrives.
    #[must_use]
    pub fn recv(&self) -> Option<TRecv>
    where
        TRecv: Clone,
    {
        self.rx.peek(&self.rx_idx)
    }

    /// Clear own slot. ~11ns.
    pub fn clear(&self) {
        self.tx.clear(&self.tx_idx);
    }

    /// Is there data in the other side's slot?
    #[must_use]
    pub fn has_data(&self) -> bool {
        self.rx.is_set(&self.rx_idx)
    }
}

// ─── link: create a 1:1 pair ────────────────────────────

/// Create a bidirectional 1:1 link (fast mode).
///
/// ```rust
/// use xslot::fast;
///
/// let (a, b) = fast::link::<String, u64>();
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
        tx_idx: Cell::new(0),
        rx: slot_b.clone(),
        rx_idx: Cell::new(2),
    };
    let ep2 = Endpoint {
        tx: slot_b,
        tx_idx: Cell::new(0),
        rx: slot_a,
        rx_idx: Cell::new(2),
    };

    (ep1, ep2)
}

#[cfg(all(test, not(loom)))]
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
        assert_eq!(a.recv(), Some(99));
        assert_eq!(a.recv(), Some(99));
    }

    #[test]
    fn stress_cross_thread() {
        let (a, b) = link::<u64, u64>();

        let handle = thread::spawn(move || {
            for i in 0..10_000 {
                b.send(i);
            }
            b.send(u64::MAX); // completion signal
        });

        loop {
            if let Some(val) = a.recv()
                && val == u64::MAX
            {
                break;
            }
            thread::yield_now();
        }

        handle.join().unwrap();
    }
}
