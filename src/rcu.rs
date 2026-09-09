//! # RCU (Read-Copy-Update) broadcast slot
//!
//! SPMC slot: one writer and multiple concurrent readers. Publication and
//! reader protection use atomic pointer operations; readers announce a hazard
//! before cloning, so the writer defers freeing until no reader holds a
//! reference. `send` and `clear` can also allocate, retry, scan retired
//! entries, and run user callbacks, so this module makes no whole-method time
//! or lock-free progress promise.
//!
//! ## Safety
//!
//! - [`broadcast`] requires `T: Send + Sync` because multiple readers share
//!   `&T` for cloning
//! - Each reader must use a unique `reader_id`
//! - Writer and reader handles are `Send` but not `Sync`, so each handle can
//!   move between threads but cannot be shared for concurrent use

use std::cell::Cell;
use std::marker::PhantomData;
use std::ptr;

use core::cell::UnsafeCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicPtr, Ordering};

// ─── Slot ───────────────────────────────────────────────

struct Slot<T> {
    /// Current published value (heap-allocated or null).
    current: AtomicPtr<T>,
    /// Per-reader hazard pointers. Each reader stores the pointer
    /// it is about to clone, preventing the writer from freeing it.
    hazards: Box<[AtomicPtr<T>]>,
    /// Old values waiting to be freed. Writer-only access.
    ///
    /// Each entry owns one logical `Box<T>` even when several zero-sized
    /// values happen to have the same address.
    garbage: UnsafeCell<Vec<Retired<T>>>,
}

/// The private owner for an original removed from `current`.
///
/// It is moved out of `garbage` before user `Drop` runs.  Reconstructing the
/// box is therefore possible only after the owner has been removed from every
/// writer-visible collection.
struct Retired<T>(*mut T);

impl<T> Retired<T> {
    /// # Safety
    ///
    /// `ptr` must be the unique result of `Box::into_raw` for one `T`.
    const unsafe fn new(ptr: *mut T) -> Self {
        Self(ptr)
    }

    const fn ptr(&self) -> *mut T {
        self.0
    }
}

impl<T> Drop for Retired<T> {
    fn drop(&mut self) {
        // SAFETY: Retired is move-only and is created only from a unique
        // Box::into_raw result. It is dropped only after collection has
        // removed it from garbage, or while Slot has exclusive final teardown.
        unsafe { drop(Box::from_raw(self.0)) };
    }
}

// SAFETY: Retired has the same cross-thread transfer requirement as the Box
// whose unique ownership it represents. Slot itself additionally requires
// Sync because readers can borrow T while cloning.
unsafe impl<T: Send> Send for Retired<T> {}

// SAFETY:
// - current: publication and outer-reader validation use SeqCst; has_data
//   observes only non-null with Acquire and does not dereference
// - hazards[i]: announcement, validation, and writer scans use SeqCst; the
//   outer ReadFrame clears after its last read with Release
// - garbage: accessed only by writer (sole owner)
// - T: Send + Sync — readers share &T across threads for cloning
unsafe impl<T: Send + Sync> Send for Slot<T> {}
unsafe impl<T: Send + Sync> Sync for Slot<T> {}

impl<T> Slot<T> {
    fn new(reader_count: usize) -> Self {
        let hazards = (0..reader_count)
            .map(|_| AtomicPtr::new(ptr::null_mut()))
            .collect::<Vec<_>>()
            .into_boxed_slice();

        Self {
            current: AtomicPtr::new(ptr::null_mut()),
            hazards,
            garbage: UnsafeCell::new(Vec::new()),
        }
    }

    /// Writer publishes a value.
    ///
    /// Allocates a new `Box<T>`, swaps it in, defers freeing the old
    /// value until no reader holds a hazard to it.
    fn put(&self, value: T) {
        // Allocation is outside any borrow of the writer-owned garbage. Its
        // allocator may reenter this writer.
        let value = Box::new(value);
        self.publish(value);
        self.try_collect();
    }

    /// Reader clones the current value using hazard-pointer protocol.
    ///
    /// 1. Load current pointer
    /// 2. Announce it in hazards (so writer won't free it)
    /// 3. Re-check current (if changed, retry)
    /// 4. Clone the value
    /// 5. Clear hazard
    fn peek_outer(&self, reader_id: usize) -> Option<T>
    where
        T: Clone,
    {
        let ptr = loop {
            let ptr = self.current.load(Ordering::SeqCst);
            if ptr.is_null() {
                return None;
            }
            // Announce: "I am about to read this pointer"
            self.hazards[reader_id].store(ptr, Ordering::SeqCst);
            // Re-check: did the writer swap while we were announcing?
            // SeqCst protocol operations guarantee a total order:
            //   - If writer's swap precedes reader's re-check in S →
            //     reader sees new pointer, retries (never touches old ptr)
            //   - If reader's hazard store precedes writer's scan in S →
            //     writer sees hazard, keeps the pointer alive
            let ptr2 = self.current.load(Ordering::SeqCst);
            if ptr == ptr2 {
                // Use ptr2: it has fresh provenance from the re-check load.
                // If the allocator reused the same address (ABA), ptr carries
                // stale provenance from a freed allocation, while ptr2 carries
                // the provenance of the live allocation currently in `current`.
                break ptr2;
            }
        };
        // SAFETY:
        // - ptr is not null (checked above)
        // - ptr is valid: writer checks hazards before freeing,
        //   and our hazard points to ptr
        // - T: Sync allows multiple readers to hold &T concurrently
        let val = unsafe { (*ptr).clone() };
        Some(val)
    }

    /// Clone through the outer frame's existing protection.
    fn peek_nested(&self, reader_id: usize) -> Option<T>
    where
        T: Clone,
    {
        let ptr = self.current.load(Ordering::SeqCst);
        if ptr.is_null() {
            return None;
        }

        assert!(
            self.hazards[reader_id].load(Ordering::SeqCst) == ptr,
            "nested recv would replace the active reader hazard"
        );

        // SAFETY: the fresh current load matches the still-active outer
        // hazard. The nested frame never changes that hazard or owns cleanup.
        Some(unsafe { (*ptr).clone() })
    }

    /// Writer clears the slot (publishes null).
    fn clear(&self) {
        self.publish_null();
        self.try_collect();
    }

    /// Check if there is a published value.
    ///
    /// No hazard needed — just an atomic load, no dereference.
    fn is_set(&self) -> bool {
        !self.current.load(Ordering::Acquire).is_null()
    }

    /// Ensure that an old current can be inserted without allocating after the
    /// publication swap. Allocation and empty-buffer deallocation happen with
    /// no live garbage borrow; both can reenter the writer.
    fn reserve_retired_slot(&self) {
        loop {
            let (len, capacity) = unsafe {
                let garbage = &*self.garbage.get();
                (garbage.len(), garbage.capacity())
            };
            if len < capacity {
                return;
            }

            let required = len.checked_add(1).expect("retired value capacity overflow");
            let mut replacement = Vec::with_capacity(required);

            unsafe {
                let garbage = &mut *self.garbage.get();
                if garbage.len() < replacement.capacity() {
                    std::mem::swap(garbage, &mut replacement);
                    let count = replacement.len();
                    let old_entries = replacement.as_ptr();
                    let new_entries = garbage.as_mut_ptr();
                    // SAFETY: after the swap, `replacement` owns exactly
                    // `count` initialized Retired<T> entries and `garbage` is
                    // empty with strictly more than `count` spare slots. The
                    // two Vec buffers are distinct live allocations when
                    // `count > 0`; their pointers are aligned and valid for
                    // the copied ranges. When `count == 0`, the old Vec may
                    // instead have an aligned dangling pointer; no bytes are
                    // accessed, so range validity and nonoverlap are vacuous.
                    // Clearing the source length transfers its cleanup duties
                    // to this adjacent raw copy, and setting the destination
                    // length publishes the same owners in their original
                    // order. No allocation, callback, or fallible operation
                    // intervenes.
                    replacement.set_len(0);
                    ptr::copy_nonoverlapping(old_entries, new_entries, count);
                    garbage.set_len(count);
                }
            }

            // `replacement` now owns an empty old buffer, if one was swapped.
            // Drop it after the garbage borrow ends, then recheck because its
            // allocator may have reentered and changed the slot.
            drop(replacement);
        }
    }

    fn publish(&self, value: Box<T>) {
        let mut value = Some(value);
        loop {
            if !self.current.load(Ordering::SeqCst).is_null() {
                self.reserve_retired_slot();
            }

            let committed = unsafe {
                let garbage = &mut *self.garbage.get();
                if !self.current.load(Ordering::SeqCst).is_null()
                    && garbage.len() == garbage.capacity()
                {
                    false
                } else {
                    // No allocation, callback, or fallible operation occurs
                    // between this swap and insertion of the returned owner.
                    let value = value.take().expect("publication value is still owned");
                    let old = self.current.swap(Box::into_raw(value), Ordering::SeqCst);
                    if !old.is_null() {
                        garbage.push(Retired::new(old));
                    }
                    true
                }
            };
            if committed {
                return;
            }
        }
    }

    fn publish_null(&self) {
        loop {
            if !self.current.load(Ordering::SeqCst).is_null() {
                self.reserve_retired_slot();
            }

            let committed = unsafe {
                let garbage = &mut *self.garbage.get();
                if !self.current.load(Ordering::SeqCst).is_null()
                    && garbage.len() == garbage.capacity()
                {
                    false
                } else {
                    // See publish(): the pending old owner is inserted in the
                    // same non-fallible region as the swap.
                    let old = self.current.swap(ptr::null_mut(), Ordering::SeqCst);
                    if !old.is_null() {
                        garbage.push(Retired::new(old));
                    }
                    true
                }
            };
            if committed {
                return;
            }
        }
    }

    /// Writer scans garbage and frees entries that no reader references.
    ///
    /// Publication, reader announcement, validation, and collection scans use
    /// `SeqCst`, creating a total order (S) across `peek_outer()` and
    /// `peek_nested()`. After the last read, `ReadFrame` cleanup uses
    /// `Release`; `has_data` uses `Acquire` only to observe work and neither
    /// changes a hazard nor dereferences a payload. This is the standard
    /// Maged Michael (2004) hazard pointer protocol.
    fn try_collect(&self) {
        loop {
            // SAFETY: sole writer. The selected owner is removed before its
            // Drop; no borrow into `garbage` survives a user callback.
            let retired = unsafe {
                let garbage = &mut *self.garbage.get();
                garbage
                    .iter()
                    .position(|owner| {
                        !self
                            .hazards
                            .iter()
                            .any(|hazard| hazard.load(Ordering::SeqCst) == owner.ptr())
                    })
                    .map(|index| garbage.remove(index))
            };

            match retired {
                Some(owner) => drop(owner),
                None => return,
            }
        }
    }
}

impl<T> Drop for Slot<T> {
    fn drop(&mut self) {
        // Establish complete local ownership before invoking user Drop. If the
        // current or a retired destructor panics, Rust drops the remaining
        // local owners during unwinding.
        let retired = std::mem::take(self.garbage.get_mut());
        let ptr = std::mem::replace(self.current.get_mut(), ptr::null_mut());
        let current = (!ptr.is_null()).then(|| unsafe { Retired::new(ptr) });
        drop(current);
        drop(retired);
    }
}

// ─── Handles ────────────────────────────────────────────

/// Writer handle for an RCU broadcast slot.
///
/// `broadcast` requires `T: Send + Sync`. This handle is `Send` but not
/// `Sync`, so it can move between threads but cannot be shared concurrently.
pub struct Writer<T> {
    slot: Arc<Slot<T>>,
    _not_sync: PhantomData<Cell<()>>,
}

impl<T: Send + Sync> Writer<T> {
    /// Publish a value as the current slot state. A later publication can
    /// supersede it before any particular reader observes it.
    ///
    /// Publication commits before retired values are collected. Their
    /// destructors may reenter this writer or panic; a committed publication
    /// is not rolled back by that later cleanup. Reentrant publications define
    /// the resulting current value, so an outer `send` does not promise that
    /// its input remains current after its callbacks run.
    pub fn send(&self, value: T) {
        self.slot.put(value);
    }

    /// Clear the slot by publishing an empty current state. A later
    /// publication can supersede that state before any particular reader
    /// observes it.
    ///
    /// Like [`Self::send`], this commits before retired-value cleanup. There
    /// is no global destruction order across reader activity, callbacks, or
    /// unwinding.
    pub fn clear(&self) {
        self.slot.clear();
    }

    /// Is there a published value?
    #[must_use]
    pub fn has_data(&self) -> bool {
        self.slot.is_set()
    }
}

/// Reader handle for an RCU broadcast slot.
///
/// `broadcast` requires `T: Send + Sync`. This handle is `Send` but not
/// `Sync`, so it can move between threads but cannot be shared concurrently.
pub struct Reader<T> {
    slot: Arc<Slot<T>>,
    id: usize,
    /// Set only by the outermost recv on this handle. The handle is !Sync, so
    /// same-thread callback reentry is the only way it can already be set.
    active: Cell<bool>,
    _not_sync: PhantomData<Cell<()>>,
}

struct ReadFrame<'a, T> {
    reader: &'a Reader<T>,
}

impl<T> Drop for ReadFrame<'_, T> {
    fn drop(&mut self) {
        self.reader.slot.hazards[self.reader.id].store(ptr::null_mut(), Ordering::Release);
        self.reader.active.set(false);
    }
}

impl<T: Send + Sync> Reader<T> {
    /// Clone the current stored object from the slot.
    ///
    /// This does not consume or replace that object. Effects, sharing, and
    /// cost of `T::clone()` are defined by `T`.
    ///
    /// A direct `T::clone()` panic propagates. For an outer call, its read
    /// frame clears the hazard and resets the local active flag on every exit,
    /// including unwinding. A reentrant call on the same reader returns `None`
    /// for a fresh empty observation. It may clone a non-empty current value
    /// only when that pointer is already covered by the active outer hazard; a
    /// different non-null current panics rather than replacing that protection.
    /// Nested calls preserve the enclosing hazard and never release it.
    #[must_use]
    pub fn recv(&self) -> Option<T>
    where
        T: Clone,
    {
        if self.active.replace(true) {
            return self.slot.peek_nested(self.id);
        }

        let _frame = ReadFrame { reader: self };
        self.slot.peek_outer(self.id)
    }

    /// Is there a published value?
    #[must_use]
    pub fn has_data(&self) -> bool {
        self.slot.is_set()
    }
}

// ─── broadcast: create a 1:N set ────────────────────────

/// Create a broadcast slot: one writer, N readers.
///
/// ```rust
/// use xslot::rcu;
///
/// let (writer, readers) = rcu::broadcast::<u64>(3);
///
/// writer.send(42);
///
/// assert_eq!(readers[0].recv(), Some(42));
/// assert_eq!(readers[1].recv(), Some(42));
/// assert_eq!(readers[2].recv(), Some(42));
/// ```
#[must_use]
pub fn broadcast<T: Send + Sync>(reader_count: usize) -> (Writer<T>, Vec<Reader<T>>) {
    let slot = Arc::new(Slot::new(reader_count));

    let writer = Writer {
        slot: Arc::clone(&slot),
        _not_sync: PhantomData,
    };

    let readers = (0..reader_count)
        .map(|id| Reader {
            slot: Arc::clone(&slot),
            id,
            active: Cell::new(false),
            _not_sync: PhantomData,
        })
        .collect();

    (writer, readers)
}

// ─── mesh: fixed peer-addressed broadcasts ─────────────

/// One participant in a fixed RCU mesh.
///
/// Each participant owns one [`Writer`] and one [`Reader`] for every other
/// participant's broadcast. Its [`Self::id`] is assigned during construction
/// and does not depend on this value's position in the returned `Vec`.
///
/// Like its contained handles, this type is `Send` but not `Sync` when
/// `T: Send + Sync`: a participant may move to another thread, but it may not
/// be shared for concurrent use.
///
/// ```compile_fail
/// fn require_sync<T: Sync>(_: &T) {}
///
/// let endpoints = xslot::rcu::mesh::<u64>(1);
/// require_sync(&endpoints[0]);
/// ```
pub struct MeshEndpoint<T> {
    id: usize,
    participant_count: usize,
    writer: Writer<T>,
    readers: Vec<(usize, Reader<T>)>,
}

impl<T: Send + Sync> MeshEndpoint<T> {
    /// Return this participant's stable construction identity.
    #[must_use]
    pub const fn id(&self) -> usize {
        self.id
    }

    /// Return the fixed number of mesh participants.
    #[must_use]
    pub const fn participant_count(&self) -> usize {
        self.participant_count
    }

    /// Borrow this participant's publication handle.
    #[must_use]
    pub const fn writer(&self) -> &Writer<T> {
        &self.writer
    }

    /// Borrow this participant's reader for `peer`.
    ///
    /// `None` means that `peer` is this participant or is outside the fixed
    /// mesh. A returned reader's [`Reader::recv`] result independently
    /// distinguishes an empty peer slot from a published `Some(None)` value.
    #[must_use]
    pub fn reader(&self, peer: usize) -> Option<&Reader<T>> {
        self.readers
            .iter()
            .find_map(|(id, reader)| (*id == peer).then_some(reader))
    }
}

/// Create a fixed, peer-addressed mesh of independent RCU broadcasts.
///
/// Each participant receives one writer and one reader for each other
/// participant. There are `N * (N - 1)` readers in total and no self-reader.
/// The outer `Vec` may be reordered without changing [`MeshEndpoint::id`] or
/// the peer identities accepted by [`MeshEndpoint::reader`].
///
/// `N == 0` returns no endpoints. `N == 1` returns one endpoint with a writer
/// and no readers. Construction publishes no payloads. Membership is fixed for
/// the lifetime of the returned handles; this API provides neither disconnect
/// nor a global snapshot.
///
/// # Panics
///
/// May panic if an allocation capacity overflows or an internal
/// reader-assignment invariant is violated.
#[must_use]
pub fn mesh<T: Send + Sync>(participant_count: usize) -> Vec<MeshEndpoint<T>> {
    let mut writers = Vec::with_capacity(participant_count);
    let mut readers_by_source = Vec::with_capacity(participant_count);

    for _source_id in 0..participant_count {
        let (writer, readers) = broadcast(participant_count.saturating_sub(1));
        writers.push(Some(writer));
        readers_by_source.push(readers.into_iter().map(Some).collect::<Vec<_>>());
    }

    (0..participant_count)
        .map(|receiver_id| {
            let readers = (0..participant_count)
                .filter(|&source_id| source_id != receiver_id)
                .map(|source_id| {
                    let reader_index = if receiver_id < source_id {
                        receiver_id
                    } else {
                        receiver_id - 1
                    };
                    let reader = readers_by_source[source_id][reader_index]
                        .take()
                        .expect("each mesh reader is assigned to one participant");
                    (source_id, reader)
                })
                .collect();

            MeshEndpoint {
                id: receiver_id,
                participant_count,
                writer: writers[receiver_id]
                    .take()
                    .expect("each mesh writer is assigned to its participant"),
                readers,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::rc::Rc;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::thread;

    #[test]
    fn basic_send_recv() {
        let (w, readers) = broadcast::<u64>(3);

        w.send(42);
        assert_eq!(readers[0].recv(), Some(42));
        assert_eq!(readers[1].recv(), Some(42));
        assert_eq!(readers[2].recv(), Some(42));
    }

    #[test]
    fn empty_returns_none() {
        let (_w, readers) = broadcast::<u64>(2);
        assert_eq!(readers[0].recv(), None);
        assert_eq!(readers[1].recv(), None);
    }

    #[test]
    fn overwrite() {
        let (w, readers) = broadcast::<u64>(2);

        w.send(1);
        w.send(2);
        w.send(3);

        assert_eq!(readers[0].recv(), Some(3));
        assert_eq!(readers[1].recv(), Some(3));
    }

    #[test]
    fn clear_slot() {
        let (w, readers) = broadcast::<String>(2);

        w.send("hello".into());
        assert_eq!(readers[0].recv(), Some("hello".into()));

        w.clear();
        assert_eq!(readers[0].recv(), None);
        assert_eq!(readers[1].recv(), None);
    }

    #[test]
    fn has_data_flag() {
        let (w, readers) = broadcast::<u64>(2);

        assert!(!w.has_data());
        assert!(!readers[0].has_data());

        w.send(10);
        assert!(w.has_data());
        assert!(readers[0].has_data());

        w.clear();
        assert!(!w.has_data());
        assert!(!readers[1].has_data());
    }

    #[test]
    fn multiple_reads_same_value() {
        let (w, readers) = broadcast::<u64>(1);

        w.send(99);
        assert_eq!(readers[0].recv(), Some(99));
        assert_eq!(readers[0].recv(), Some(99));
        assert_eq!(readers[0].recv(), Some(99));
    }

    #[test]
    fn cross_thread_single_reader() {
        let (w, readers) = broadcast::<String>(1);
        let r = readers.into_iter().next().unwrap();

        let handle = thread::spawn(move || {
            loop {
                if let Some(val) = r.recv() {
                    return val;
                }
                thread::yield_now();
            }
        });

        w.send("hello".into());
        let result = handle.join().unwrap();
        assert_eq!(result, "hello");
    }

    #[test]
    fn cross_thread_multi_reader() {
        let (w, readers) = broadcast::<u64>(4);

        let handles: Vec<_> = readers
            .into_iter()
            .map(|r| {
                thread::spawn(move || {
                    loop {
                        if let Some(val) = r.recv() {
                            return val;
                        }
                        thread::yield_now();
                    }
                })
            })
            .collect();

        w.send(42);

        for h in handles {
            assert_eq!(h.join().unwrap(), 42);
        }
    }

    #[test]
    fn stress_writer_vs_readers() {
        let (w, readers) = broadcast::<u64>(4);

        let reader_handles: Vec<_> = readers
            .into_iter()
            .map(|r| {
                thread::spawn(move || {
                    loop {
                        if let Some(val) = r.recv()
                            && val == u64::MAX
                        {
                            return;
                        }
                        thread::yield_now();
                    }
                })
            })
            .collect();

        for i in 0..10_000 {
            w.send(i);
        }
        w.send(u64::MAX); // completion signal

        for h in reader_handles {
            h.join().unwrap();
        }
    }

    #[test]
    fn stress_string_values() {
        let (w, readers) = broadcast::<String>(3);

        let reader_handles: Vec<_> = readers
            .into_iter()
            .map(|r| {
                thread::spawn(move || {
                    loop {
                        if let Some(val) = r.recv()
                            && val == "DONE"
                        {
                            return;
                        }
                        thread::yield_now();
                    }
                })
            })
            .collect();

        for i in 0..1_000 {
            w.send(format!("msg-{i}"));
        }
        w.send("DONE".into());

        for h in reader_handles {
            h.join().unwrap();
        }
    }

    #[test]
    fn nested_recv_only_reuses_the_outer_hazard() {
        let (writer, readers) = broadcast::<u64>(1);
        let reader = &readers[0];
        writer.send(1);

        let first = reader.slot.current.load(Ordering::SeqCst);
        reader.active.set(true);
        reader.slot.hazards[reader.id].store(first, Ordering::SeqCst);
        assert_eq!(reader.recv(), Some(1));
        assert_eq!(reader.slot.hazards[reader.id].load(Ordering::SeqCst), first);
        assert!(reader.active.get());

        writer.send(2);
        assert!(catch_unwind(AssertUnwindSafe(|| reader.recv())).is_err());
        assert_eq!(reader.slot.hazards[reader.id].load(Ordering::SeqCst), first);
        assert!(reader.active.get());

        reader.slot.hazards[reader.id].store(ptr::null_mut(), Ordering::Release);
        reader.active.set(false);
        assert_eq!(reader.recv(), Some(2));
    }

    struct PanicClone {
        panic_once: Arc<AtomicBool>,
    }

    impl Clone for PanicClone {
        fn clone(&self) -> Self {
            assert!(
                !self.panic_once.swap(false, Ordering::SeqCst),
                "intentional clone panic"
            );
            Self {
                panic_once: Arc::clone(&self.panic_once),
            }
        }
    }

    #[test]
    fn outer_recv_clears_hazard_after_clone_panic() {
        let (writer, readers) = broadcast::<PanicClone>(1);
        let reader = &readers[0];
        writer.send(PanicClone {
            panic_once: Arc::new(AtomicBool::new(true)),
        });

        assert!(catch_unwind(AssertUnwindSafe(|| reader.recv())).is_err());
        assert!(
            reader.slot.hazards[reader.id]
                .load(Ordering::SeqCst)
                .is_null()
        );
        assert!(!reader.active.get());
        assert!(reader.recv().is_some());
    }

    struct CountedDrop {
        drops: Arc<AtomicUsize>,
        panic_once: Arc<AtomicBool>,
    }

    impl Drop for CountedDrop {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
            assert!(
                !self.panic_once.swap(false, Ordering::SeqCst),
                "intentional drop panic"
            );
        }
    }

    #[test]
    fn writer_panic_consumes_the_detached_owner() {
        let drops = Arc::new(AtomicUsize::new(0));
        let panic_once = Arc::new(AtomicBool::new(true));
        let (writer, _readers) = broadcast::<CountedDrop>(1);
        writer.send(CountedDrop {
            drops: Arc::clone(&drops),
            panic_once: Arc::clone(&panic_once),
        });
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                writer.send(CountedDrop {
                    drops: Arc::clone(&drops),
                    panic_once: Arc::clone(&panic_once),
                });
            }))
            .is_err()
        );

        writer.clear();
        drop(writer);
        assert_eq!(drops.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn final_cleanup_keeps_retired_suffix_after_current_panic() {
        let drops = Arc::new(AtomicUsize::new(0));
        let panic_once = Arc::new(AtomicBool::new(false));
        let slot = Slot::new(2);

        slot.put(CountedDrop {
            drops: Arc::clone(&drops),
            panic_once: Arc::clone(&panic_once),
        });
        let first = slot.current.load(Ordering::SeqCst);
        slot.hazards[0].store(first, Ordering::SeqCst);
        slot.put(CountedDrop {
            drops: Arc::clone(&drops),
            panic_once: Arc::clone(&panic_once),
        });
        let second = slot.current.load(Ordering::SeqCst);
        slot.hazards[1].store(second, Ordering::SeqCst);
        panic_once.store(true, Ordering::SeqCst);
        slot.put(CountedDrop {
            drops: Arc::clone(&drops),
            panic_once: Arc::clone(&panic_once),
        });

        assert!(catch_unwind(AssertUnwindSafe(|| drop(slot))).is_err());
        assert_eq!(drops.load(Ordering::SeqCst), 3);
    }

    struct HeapOriginal {
        id: usize,
        original: bool,
        drops: Arc<AtomicUsize>,
    }

    impl Clone for HeapOriginal {
        fn clone(&self) -> Self {
            Self {
                id: self.id,
                original: false,
                drops: Arc::clone(&self.drops),
            }
        }
    }

    impl Drop for HeapOriginal {
        fn drop(&mut self) {
            if self.original {
                self.drops.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    fn two_readers_release_in_order(first: usize) {
        let drops = Arc::new(AtomicUsize::new(0));
        let slot = Slot::new(2);
        slot.put(HeapOriginal {
            id: 7,
            original: true,
            drops: Arc::clone(&drops),
        });

        let original = slot.current.load(Ordering::SeqCst);
        // These are the two paused Clone frames. Their separate results prove
        // that both readers observed the one protected heap original.
        let left = unsafe { (*original).clone() };
        let right = unsafe { (*original).clone() };
        assert_eq!((left.id, right.id), (7, 7));
        slot.hazards[0].store(original, Ordering::SeqCst);
        slot.hazards[1].store(original, Ordering::SeqCst);
        slot.put(HeapOriginal {
            id: 8,
            original: true,
            drops: Arc::clone(&drops),
        });

        slot.hazards[first].store(ptr::null_mut(), Ordering::Release);
        slot.try_collect();
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        slot.hazards[1 - first].store(ptr::null_mut(), Ordering::Release);
        slot.try_collect();
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        drop(left);
        drop(right);
    }

    #[test]
    fn two_readers_keep_one_retired_heap_original_alive_in_both_release_orders() {
        two_readers_release_in_order(0);
        two_readers_release_in_order(1);
    }

    struct FinalValue {
        id: usize,
        panic: bool,
        drops: Arc<Mutex<Vec<usize>>>,
    }

    impl Drop for FinalValue {
        fn drop(&mut self) {
            self.drops
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(self.id);
            assert!(!self.panic, "intentional retired panic");
        }
    }

    #[test]
    fn final_cleanup_keeps_later_retired_suffix_after_retired_panic() {
        let drops = Arc::new(Mutex::new(Vec::new()));
        let slot = Slot::new(2);
        slot.put(FinalValue {
            id: 1,
            panic: true,
            drops: Arc::clone(&drops),
        });
        let first = slot.current.load(Ordering::SeqCst);
        slot.hazards[0].store(first, Ordering::SeqCst);
        slot.put(FinalValue {
            id: 2,
            panic: false,
            drops: Arc::clone(&drops),
        });
        let second = slot.current.load(Ordering::SeqCst);
        slot.hazards[1].store(second, Ordering::SeqCst);
        slot.put(FinalValue {
            id: 3,
            panic: false,
            drops: Arc::clone(&drops),
        });
        slot.hazards[0].store(ptr::null_mut(), Ordering::Release);
        slot.hazards[1].store(ptr::null_mut(), Ordering::Release);

        assert!(catch_unwind(AssertUnwindSafe(|| drop(slot))).is_err());
        assert_eq!(*drops.lock().unwrap(), vec![3, 1, 2]);
    }

    static ZST_DROPS: AtomicUsize = AtomicUsize::new(0);
    static ZST_TEST_LOCK: Mutex<()> = Mutex::new(());

    struct CountedZst;

    impl Drop for CountedZst {
        fn drop(&mut self) {
            ZST_DROPS.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn zst_publications_remain_distinct_owners_for_collection_and_final_cleanup() {
        let _serial = ZST_TEST_LOCK.lock().unwrap();
        ZST_DROPS.store(0, Ordering::SeqCst);
        let slot = Slot::new(1);
        slot.put(CountedZst);
        let protected = slot.current.load(Ordering::SeqCst);
        slot.hazards[0].store(protected, Ordering::SeqCst);
        slot.put(CountedZst);
        slot.put(CountedZst);
        assert_eq!(ZST_DROPS.load(Ordering::SeqCst), 0);
        slot.hazards[0].store(ptr::null_mut(), Ordering::Release);
        slot.try_collect();
        assert_eq!(ZST_DROPS.load(Ordering::SeqCst), 2);
        drop(slot);
        assert_eq!(ZST_DROPS.load(Ordering::SeqCst), 3);

        ZST_DROPS.store(0, Ordering::SeqCst);
        let slot = Slot::new(1);
        slot.put(CountedZst);
        let protected = slot.current.load(Ordering::SeqCst);
        slot.hazards[0].store(protected, Ordering::SeqCst);
        slot.put(CountedZst);
        slot.put(CountedZst);
        slot.hazards[0].store(ptr::null_mut(), Ordering::Release);
        drop(slot);
        assert_eq!(ZST_DROPS.load(Ordering::SeqCst), 3);
    }

    #[derive(Clone, Copy)]
    enum MixKind {
        RefusalA,
        RefusalX,
        SuccessA,
        SuccessX,
        Plain,
    }

    struct MixValue(MixKind);

    struct MixContext {
        writer: Rc<Writer<MixValue>>,
        active: Rc<Reader<MixValue>>,
        held: Rc<Reader<MixValue>>,
    }

    type MixHandles = (
        Rc<Writer<MixValue>>,
        Rc<Reader<MixValue>>,
        Rc<Reader<MixValue>>,
    );

    thread_local! {
        static MIX_CONTEXT: RefCell<Option<MixContext>> = const { RefCell::new(None) };
    }

    fn mix_context() -> MixHandles {
        MIX_CONTEXT.with(|context| {
            let context = context.borrow();
            let context = context.as_ref().expect("mix context installed");
            (
                Rc::clone(&context.writer),
                Rc::clone(&context.active),
                Rc::clone(&context.held),
            )
        })
    }

    impl Clone for MixValue {
        fn clone(&self) -> Self {
            match self.0 {
                MixKind::RefusalA => {
                    let (writer, _active, held) = mix_context();
                    writer.send(Self(MixKind::Plain));
                    held.slot.hazards[held.id].store(ptr::null_mut(), Ordering::Release);
                    writer.slot.try_collect();
                }
                MixKind::SuccessA => {
                    let (writer, active, held) = mix_context();
                    writer.clear();
                    assert_eq!(active.recv().map(|value| value.0 as u8), None);
                    held.slot.hazards[held.id].store(ptr::null_mut(), Ordering::Release);
                    writer.slot.try_collect();
                }
                MixKind::RefusalX | MixKind::SuccessX | MixKind::Plain => {}
            }
            Self(self.0)
        }
    }

    impl Drop for MixValue {
        fn drop(&mut self) {
            match self.0 {
                MixKind::RefusalX => {
                    let (_writer, active, _held) = mix_context();
                    let _ = active.recv();
                }
                MixKind::SuccessX => {
                    let (writer, active, _held) = mix_context();
                    assert!(active.recv().is_none());
                    writer.send(Self(MixKind::Plain));
                }
                MixKind::RefusalA | MixKind::SuccessA | MixKind::Plain => {}
            }
        }
    }

    fn install_mix_context(
        writer: Rc<Writer<MixValue>>,
        active: Rc<Reader<MixValue>>,
        held: Rc<Reader<MixValue>>,
    ) {
        MIX_CONTEXT.with(|context| {
            *context.borrow_mut() = Some(MixContext {
                writer,
                active,
                held,
            });
        });
    }

    fn clear_mix_context() {
        MIX_CONTEXT.with(|context| {
            context.borrow_mut().take();
        });
    }

    #[test]
    fn clone_writer_drop_reader_refusal_preserves_committed_publication() {
        let (writer, mut readers) = broadcast::<MixValue>(2);
        let writer = Rc::new(writer);
        let active = Rc::new(readers.remove(0));
        let held = Rc::new(readers.remove(0));
        install_mix_context(Rc::clone(&writer), Rc::clone(&active), Rc::clone(&held));

        writer.send(MixValue(MixKind::RefusalX));
        let retired = held.slot.current.load(Ordering::SeqCst);
        held.slot.hazards[held.id].store(retired, Ordering::SeqCst);
        writer.send(MixValue(MixKind::RefusalA));

        assert!(catch_unwind(AssertUnwindSafe(|| active.recv())).is_err());
        assert!(
            active.slot.hazards[active.id]
                .load(Ordering::SeqCst)
                .is_null()
        );
        assert!(!active.active.get());
        assert!(writer.has_data());
        assert!(active.recv().is_some());

        clear_mix_context();
    }

    #[test]
    fn clone_writer_and_drop_reader_writer_succeed_on_empty_nested_observation() {
        let (writer, mut readers) = broadcast::<MixValue>(2);
        let writer = Rc::new(writer);
        let active = Rc::new(readers.remove(0));
        let held = Rc::new(readers.remove(0));
        install_mix_context(Rc::clone(&writer), Rc::clone(&active), Rc::clone(&held));

        writer.send(MixValue(MixKind::SuccessX));
        let retired = held.slot.current.load(Ordering::SeqCst);
        held.slot.hazards[held.id].store(retired, Ordering::SeqCst);
        writer.send(MixValue(MixKind::SuccessA));

        assert!(active.recv().is_some());
        assert!(
            active.slot.hazards[active.id]
                .load(Ordering::SeqCst)
                .is_null()
        );
        assert!(writer.has_data());
        assert!(active.recv().is_some());

        clear_mix_context();
    }
}
