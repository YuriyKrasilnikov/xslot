//! FAST callback lifecycle coverage.
//!
//! These tests exercise Clone and Drop callbacks across reads, publications,
//! clearing, reentry, and retained payload cleanup. The paused-Clone case uses
//! barriers to hold a callback boundary deterministically.

use std::cell::{Cell, RefCell};
use std::rc::{Rc, Weak};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use xslot::fast;

struct Tick(Cell<u64>);

impl Clone for Tick {
    fn clone(&self) -> Self {
        let n = self.0.get();
        self.0.set(n + 1);
        Self(Cell::new(n))
    }
}

#[test]
fn clone_can_mutate_the_stored_payload_without_another_send() {
    let (writer, reader) = fast::link::<Tick, ()>();
    writer.send(Tick(Cell::new(7)));
    assert_eq!(reader.recv().expect("first read").0.get(), 7);
    assert_eq!(reader.recv().expect("second read").0.get(), 8);
}

struct PauseState {
    entered: Barrier,
    resume: Barrier,
    armed: AtomicBool,
    original_drops: Vec<AtomicUsize>,
}

// Cell deliberately makes this payload !Sync. It is automatically Send;
// no caller-side unsafe impl is necessary.
struct HeapValue {
    id: usize,
    data: Vec<usize>,
    reads: Cell<usize>,
    original: bool,
    state: Arc<PauseState>,
}

impl HeapValue {
    fn new(id: usize, state: &Arc<PauseState>) -> Self {
        Self {
            id,
            data: vec![id; 32],
            reads: Cell::new(0),
            original: true,
            state: Arc::clone(state),
        }
    }
}

impl Clone for HeapValue {
    fn clone(&self) -> Self {
        if self.id == 1 && self.state.armed.swap(false, Ordering::SeqCst) {
            self.state.entered.wait();
            self.state.resume.wait();
        }
        assert!(self.data.iter().all(|&v| v == self.id));
        self.reads.set(self.reads.get() + 1);
        Self {
            id: self.id,
            data: self.data.clone(),
            reads: Cell::new(0),
            original: false,
            state: Arc::clone(&self.state),
        }
    }
}

impl Drop for HeapValue {
    fn drop(&mut self) {
        if self.original {
            self.state.original_drops[self.id].fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[test]
fn paused_cross_thread_clone_pins_heap_payload_through_send_and_clear() {
    const LAST: usize = 64;
    let state = Arc::new(PauseState {
        entered: Barrier::new(2),
        resume: Barrier::new(2),
        armed: AtomicBool::new(true),
        original_drops: (0..=LAST).map(|_| AtomicUsize::new(0)).collect(),
    });
    let (writer, reader) = fast::link::<HeapValue, ()>();
    writer.send(HeapValue::new(1, &state));
    let worker = std::thread::spawn(move || {
        assert_eq!(reader.recv().expect("paused original").id, 1);
        assert_eq!(reader.recv().expect("latest publication").id, LAST);
    });
    state.entered.wait();
    writer.clear();
    for id in 2..=LAST {
        writer.send(HeapValue::new(id, &state));
        if id < LAST && id % 3 == 0 {
            writer.clear();
        }
    }
    // Read-side Clone has not returned: writer must not destroy its source.
    let early_drop_count = state.original_drops[1].load(Ordering::SeqCst);
    state.resume.wait();
    worker.join().expect("reader thread");
    assert_eq!(early_drop_count, 0);
    drop(writer);
    for id in 1..=LAST {
        assert_eq!(state.original_drops[id].load(Ordering::SeqCst), 1);
    }
}

struct RecursiveState {
    endpoint: RefCell<Weak<fast::Endpoint<RecursiveValue, ()>>>,
    next: Cell<usize>,
    enabled: Cell<bool>,
    drops: Vec<Cell<usize>>,
}

struct RecursiveValue {
    id: usize,
    original: bool,
    state: Rc<RecursiveState>,
}

impl Clone for RecursiveValue {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            original: false,
            state: Rc::clone(&self.state),
        }
    }
}

impl Drop for RecursiveValue {
    fn drop(&mut self) {
        if !self.original {
            return;
        }
        self.state.drops[self.id].set(self.state.drops[self.id].get() + 1);
        let next = self.state.next.get();
        if !self.state.enabled.get() || next >= self.state.drops.len() {
            return;
        }
        self.state.next.set(next + 1);
        let endpoint = self
            .state
            .endpoint
            .borrow()
            .upgrade()
            .expect("live endpoint");
        endpoint.send(Self {
            id: next,
            original: true,
            state: Rc::clone(&self.state),
        });
    }
}

#[test]
fn writer_drop_reentry_deeper_than_one_frame_preserves_exact_ownership() {
    const LAST: usize = 32;
    let (writer, reader) = fast::link::<RecursiveValue, ()>();
    let writer = Rc::new(writer);
    let state = Rc::new(RecursiveState {
        endpoint: RefCell::new(Rc::downgrade(&writer)),
        next: Cell::new(4),
        enabled: Cell::new(true),
        drops: (0..=LAST).map(|_| Cell::new(0)).collect(),
    });
    for id in 1..=3 {
        writer.send(RecursiveValue {
            id,
            original: true,
            state: Rc::clone(&state),
        });
    }
    state.enabled.set(false);
    assert_eq!(state.next.get(), LAST + 1);
    assert_eq!(reader.recv().expect("deepest nested publication").id, LAST);
    drop(reader);
    drop(writer);
    for id in 1..=LAST {
        assert_eq!(state.drops[id].get(), 1);
    }
}
