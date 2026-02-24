//! # RCU (Read-Copy-Update) broadcast slot
//!
//! Lock-free SPMC slot: single writer, multiple concurrent readers.
//! Writers allocate on the heap and atomically swap the pointer.
//! Readers announce a hazard pointer before cloning, so the writer
//! defers freeing until no reader holds a reference.
//!
//! ## Performance
//!
//! - `put()` — ~30-60ns (alloc + atomic swap + garbage collect)
//! - `peek()` — ~10-25ns (hazard announce + atomic loads + clone)
//! - `clear()` — ~30-60ns (atomic swap + garbage collect)
//!
//! ## Safety
//!
//! - `T: Send + Sync` required (multiple readers share `&T` for cloning)
//! - Each reader must use a unique `reader_id`
//! - Writer and reader sides must each be used from a single thread
//!   (enforced by `!Sync` on handles via `Cell`)

use std::cell::Cell;
use std::marker::PhantomData;
use std::ptr;

use crate::primitive::cell::UnsafeCell;
use crate::primitive::sync::Arc;
use crate::primitive::sync::atomic::{AtomicPtr, Ordering};

// ─── Slot ───────────────────────────────────────────────

struct Slot<T> {
    /// Current published value (heap-allocated or null).
    current: AtomicPtr<T>,
    /// Per-reader hazard pointers. Each reader stores the pointer
    /// it is about to clone, preventing the writer from freeing it.
    hazards: Box<[AtomicPtr<T>]>,
    /// Old values waiting to be freed. Writer-only access.
    garbage: UnsafeCell<Vec<*mut T>>,
}

// SAFETY:
// - current: accessed via SeqCst atomics only
// - hazards[i]: written by reader i (SeqCst), read by writer (SeqCst)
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
        let new_ptr = Box::into_raw(Box::new(value));
        let old_ptr = self.current.swap(new_ptr, Ordering::SeqCst);
        if !old_ptr.is_null() {
            // SAFETY: sole writer — only we touch the garbage list
            self.garbage.with_mut(|g| unsafe { (*g).push(old_ptr) });
        }
        self.try_collect();
    }

    /// Reader clones the current value using hazard-pointer protocol.
    ///
    /// 1. Load current pointer
    /// 2. Announce it in hazards (so writer won't free it)
    /// 3. Re-check current (if changed, retry)
    /// 4. Clone the value
    /// 5. Clear hazard
    fn peek(&self, reader_id: usize) -> Option<T>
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
            // SeqCst on all operations guarantees a total order:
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
        // Clear hazard: "I am done reading"
        self.hazards[reader_id].store(ptr::null_mut(), Ordering::Release);
        Some(val)
    }

    /// Writer clears the slot (publishes null).
    fn clear(&self) {
        let old_ptr = self.current.swap(ptr::null_mut(), Ordering::SeqCst);
        if !old_ptr.is_null() {
            // SAFETY: sole writer
            self.garbage.with_mut(|g| unsafe { (*g).push(old_ptr) });
        }
        self.try_collect();
    }

    /// Check if there is a published value.
    ///
    /// No hazard needed — just an atomic load, no dereference.
    fn is_set(&self) -> bool {
        !self.current.load(Ordering::Acquire).is_null()
    }

    /// Writer scans garbage and frees entries that no reader references.
    ///
    /// All atomic operations use `SeqCst`, creating a total order (S) with
    /// the reader's operations in `peek()`. This is the standard Maged
    /// Michael (2004) hazard pointer protocol.
    fn try_collect(&self) {
        // SAFETY: sole writer — only we access the garbage list
        self.garbage.with_mut(|g| {
            let garbage = unsafe { &mut *g };
            garbage.retain(|&ptr| {
                for hazard in &*self.hazards {
                    if hazard.load(Ordering::SeqCst) == ptr {
                        return true; // a reader might be using this — keep it
                    }
                }
                // No reader holds a hazard to this ptr — safe to free.
                // SAFETY: ptr was created by Box::into_raw in put().
                unsafe { drop(Box::from_raw(ptr)) };
                false
            });
        });
    }
}

impl<T> Drop for Slot<T> {
    fn drop(&mut self) {
        // Free current value.
        // load() instead of get_mut(): loom's AtomicPtr lacks get_mut().
        // In Drop with &mut self, exclusive access is guaranteed.
        let ptr = self.current.load(Ordering::SeqCst);
        if !ptr.is_null() {
            unsafe { drop(Box::from_raw(ptr)) };
        }
        // Free all deferred garbage.
        // with_mut() instead of get_mut(): loom's UnsafeCell::get_mut()
        // returns MutPtr guard, not &mut T.
        self.garbage.with_mut(|g| {
            for &ptr in unsafe { &*g } {
                unsafe { drop(Box::from_raw(ptr)) };
            }
        });
    }
}

// ─── Handles ────────────────────────────────────────────

/// Writer handle for an RCU broadcast slot.
///
/// `Send` but not `Sync` — must be used from a single thread.
pub struct Writer<T> {
    slot: Arc<Slot<T>>,
    _not_sync: PhantomData<Cell<()>>,
}

impl<T: Send + Sync> Writer<T> {
    /// Publish a value. All readers will see it on next `peek()`.
    pub fn send(&self, value: T) {
        self.slot.put(value);
    }

    /// Clear the slot. Readers will see `None` on next `peek()`.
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
/// `Send` but not `Sync` — must be used from a single thread.
pub struct Reader<T> {
    slot: Arc<Slot<T>>,
    id: usize,
    _not_sync: PhantomData<Cell<()>>,
}

impl<T: Send + Sync> Reader<T> {
    /// Clone the current value from the slot.
    #[must_use]
    pub fn recv(&self) -> Option<T>
    where
        T: Clone,
    {
        self.slot.peek(self.id)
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
            _not_sync: PhantomData,
        })
        .collect();

    (writer, readers)
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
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
}
