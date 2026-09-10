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
//! `send` and `clear` publish through one atomic swap. `recv` and
//! `has_data` may perform the read-side ownership exchange before observing
//! the current value. Benchmark numbers are intentionally not part of this
//! public contract.
//! Bounded protocol work does not bound arbitrary user `Clone` or `Drop`
//! callback duration.
//!
//! ## Safety
//!
//! With `Send` payloads, [`Endpoint`] is `Send` but not `Sync`: it can move to
//! another thread but cannot be shared for concurrent use. Endpoints with
//! non-`Send` payloads remain usable locally.
//! Reentrant `recv` or `has_data` calls on the same endpoint panic before
//! changing reader ownership.
//! `send` and `clear` publish the new state before dropping any displaced
//! value, so a panic from that destructor does not roll the publication back.

use core::cell::UnsafeCell;
use std::cell::Cell;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

mod hub;
pub use hub::Hub;

// ─── Reentry guard ──────────────────────────────────────

struct ReadGuard<'a> {
    active: &'a Cell<bool>,
}

impl<'a> ReadGuard<'a> {
    fn enter(active: &'a Cell<bool>) -> Self {
        assert!(
            !active.replace(true),
            "xslot fast endpoint read operation reentered"
        );
        Self { active }
    }
}

impl Drop for ReadGuard<'_> {
    fn drop(&mut self) {
        self.active.set(false);
    }
}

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
// - A read-frame guard prevents nested recv/has_data from returning a buffer
//   while an outer Clone still holds a reference into it.
// - Writer Drop of displaced values runs only after publication and local-index
//   update, outside the UnsafeCell mutation.
unsafe impl<T: Send> Sync for Slot<T> {}
unsafe impl<T: Send> Send for Slot<T> {}

impl<T> Slot<T> {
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

    /// Writer publishes a value.
    ///
    /// Writes to the private buffer, then swaps it into the shared
    /// position with the dirty flag set.
    fn put(&self, value: T, local: &Cell<u8>) {
        let idx_word = local.get();
        let idx = idx_word as usize;
        // SAFETY: sole writer — only the tx owner touches this buffer.
        // Move the old value out before publication so user Drop runs after
        // the slot state and local writer index are consistent.
        let displaced = unsafe {
            let buf = &mut *self.bufs[idx].get();
            let displaced = buf.take();
            *buf = Some(value);
            displaced
        };
        // AcqRel: Release our data so the reader sees it,
        // Acquire the buffer the reader returned so we can reuse it.
        let old = self.shared.swap(idx_word | DIRTY, Ordering::AcqRel);
        local.set(old & !DIRTY);
        drop(displaced);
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
        unsafe { (*self.bufs[idx].get()).clone() }
    }

    /// Writer clears own slot.
    fn clear(&self, local: &Cell<u8>) {
        let idx_word = local.get();
        let idx = idx_word as usize;
        // SAFETY: sole writer. See put(): user Drop is delayed until after
        // publication and local-index update.
        let displaced = unsafe { (&mut *self.bufs[idx].get()).take() };
        // AcqRel: same reasoning as put().
        let old = self.shared.swap(idx_word | DIRTY, Ordering::AcqRel);
        local.set(old & !DIRTY);
        drop(displaced);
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
        unsafe { (*self.bufs[idx].get()).is_some() }
    }
}

// ─── Endpoint ───────────────────────────────────────────

/// One side of a bidirectional link (fast mode).
///
/// - `tx` — my slot, I write
/// - `rx` — the other side's slot, I read by cloning; dirty reads update reader-local ownership
///
/// With `Send` payloads this type is `Send` but not `Sync`. It can move to a
/// thread, but it cannot be shared for concurrent use; non-`Send` payloads
/// keep the endpoint local.
///
/// ```compile_fail
/// fn require_sync<T: Sync>(_: &T) {}
///
/// let (a, _) = xslot::fast::link::<u64, u64>();
/// require_sync(&a);
/// ```
pub struct Endpoint<TSend, TRecv> {
    tx: Arc<Slot<TSend>>,
    tx_idx: Cell<u8>,
    rx: Arc<Slot<TRecv>>,
    rx_idx: Cell<u8>,
    rx_reading: Cell<bool>,
}

impl<TSend, TRecv> Endpoint<TSend, TRecv> {
    /// Write to own slot.
    ///
    /// If this write displaces a value previously held by this endpoint, that
    /// value is dropped after the new value has been published and after the
    /// endpoint's writer-local state has been updated. A reentrant `send` or
    /// `clear` from that destructor observes the updated state, and a later
    /// nested publication can become the state observed by the peer.
    ///
    /// # Panics
    ///
    /// If the displaced value's `Drop` panics, this method may panic after the
    /// new value has become visible to the peer. No rollback is promised.
    pub fn send(&self, value: TSend) {
        self.tx.put(value, &self.tx_idx);
    }

    /// Read the other side's slot by cloning the last published value.
    ///
    /// This does not consume or replace the peer's stored object, but invokes
    /// `TRecv::clone()` to produce the result. Effects, sharing, and cost of
    /// that clone are defined by `TRecv`. This may also update this endpoint's
    /// reader-local buffer index when a new publication is pending.
    ///
    /// # Panics
    ///
    /// Panics if `TRecv::clone()` panics, or if called reentrantly on the same
    /// endpoint while another `recv` or `has_data` call is still active. A
    /// direct `Clone` panic propagates after the read guard restores the local
    /// reentry state.
    #[must_use]
    pub fn recv(&self) -> Option<TRecv>
    where
        TRecv: Clone,
    {
        let _guard = ReadGuard::enter(&self.rx_reading);
        self.rx.peek(&self.rx_idx)
    }

    /// Clear own slot.
    ///
    /// If this clear displaces a value previously held by this endpoint, that
    /// value is dropped after `None` has been published and after the endpoint's
    /// writer-local state has been updated. A reentrant `send` or `clear` from
    /// that destructor observes the updated state, and a later nested
    /// publication can become the state observed by the peer.
    ///
    /// # Panics
    ///
    /// If the displaced value's `Drop` panics, this method may panic after the
    /// clear has become visible to the peer. No rollback is promised.
    pub fn clear(&self) {
        self.tx.clear(&self.tx_idx);
    }

    /// Is there data in the other side's slot?
    ///
    /// This may update this endpoint's reader-local buffer index when a new
    /// publication is pending.
    ///
    /// # Panics
    ///
    /// Panics if called reentrantly on the same endpoint while another
    /// `recv` or `has_data` call is still active.
    #[must_use]
    pub fn has_data(&self) -> bool {
        let _guard = ReadGuard::enter(&self.rx_reading);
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
        rx_reading: Cell::new(false),
    };
    let ep2 = Endpoint {
        tx: slot_b,
        tx_idx: Cell::new(0),
        rx: slot_a,
        rx_idx: Cell::new(2),
        rx_reading: Cell::new(false),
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
/// use xslot::fast;
///
/// let (hub, peers) = fast::hub::<u64, &'static str>(2);
/// hub.peer(1).expect("valid peer").send(7);
/// assert_eq!(peers[1].recv(), Some(7));
/// assert_eq!(peers[0].recv(), None);
/// ```
///
/// Fast hubs inherit `Send` but not `Sync` when both payload types are `Send`.
///
/// ```compile_fail
/// fn require_sync<T: Sync>(_: &T) {}
/// let (hub, _) = xslot::fast::hub::<u64, u64>(1);
/// require_sync(&hub);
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
