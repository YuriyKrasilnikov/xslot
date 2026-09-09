use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

use xslot::rcu;

thread_local! {
    static READER_INDEX: Cell<usize> = const { Cell::new(usize::MAX) };
}

struct FrameControl {
    entered: Sender<usize>,
    released: Mutex<[bool; 2]>,
    release_ready: Condvar,
    next_clone: AtomicUsize,
}

impl FrameControl {
    fn release(&self, reader_index: usize) {
        {
            let mut released = self.released.lock().expect("release state is not poisoned");
            assert!(!released[reader_index], "reader frame released twice");
            released[reader_index] = true;
        }
        self.release_ready.notify_all();
    }

    fn wait_for_release(&self, reader_index: usize) {
        let released = self.released.lock().expect("release state is not poisoned");
        drop(
            self.release_ready
                .wait_while(released, |released| !released[reader_index])
                .expect("release state is not poisoned"),
        );
    }
}

#[derive(Debug, PartialEq, Eq)]
struct CloneResult {
    original_id: usize,
    clone_number: usize,
}

struct HeapPayload {
    original_id: usize,
    is_original: bool,
    original_drops: Arc<Mutex<Vec<usize>>>,
    clone_drops: Arc<AtomicUsize>,
    frames: Arc<FrameControl>,
    result: Option<CloneResult>,
}

impl HeapPayload {
    fn original(
        original_id: usize,
        original_drops: &Arc<Mutex<Vec<usize>>>,
        clone_drops: &Arc<AtomicUsize>,
        frames: &Arc<FrameControl>,
    ) -> Self {
        Self {
            original_id,
            is_original: true,
            original_drops: Arc::clone(original_drops),
            clone_drops: Arc::clone(clone_drops),
            frames: Arc::clone(frames),
            result: None,
        }
    }
}

impl Clone for HeapPayload {
    fn clone(&self) -> Self {
        let reader_index = READER_INDEX.with(Cell::get);
        assert!(reader_index < 2, "clone must run in a reader thread");
        let clone_number = self.frames.next_clone.fetch_add(1, Ordering::SeqCst);
        self.frames
            .entered
            .send(reader_index)
            .expect("coordinator still waits for the public clone frame");
        self.frames.wait_for_release(reader_index);

        Self {
            original_id: self.original_id,
            is_original: false,
            original_drops: Arc::clone(&self.original_drops),
            clone_drops: Arc::clone(&self.clone_drops),
            frames: Arc::clone(&self.frames),
            result: Some(CloneResult {
                original_id: self.original_id,
                clone_number,
            }),
        }
    }
}

impl Drop for HeapPayload {
    fn drop(&mut self) {
        if self.is_original {
            self.original_drops
                .lock()
                .expect("original-drop log is not poisoned")
                .push(self.original_id);
        } else {
            self.clone_drops.fetch_add(1, Ordering::SeqCst);
        }
    }
}

fn recv_result(receiver: &Receiver<(usize, HeapPayload)>) -> (usize, HeapPayload) {
    receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("released public Reader::recv frame must complete")
}

fn expect_original_drops(original_drops: &Arc<Mutex<Vec<usize>>>, expected: &[usize]) {
    let mut actual = original_drops
        .lock()
        .expect("original-drop log is not poisoned")
        .clone();
    actual.sort_unstable();
    assert_eq!(actual, expected);
}

fn simultaneous_public_frames_release_in_order(first: usize) {
    let (entered_tx, entered_rx) = mpsc::channel();
    let frames = Arc::new(FrameControl {
        entered: entered_tx,
        released: Mutex::new([false; 2]),
        release_ready: Condvar::new(),
        next_clone: AtomicUsize::new(0),
    });
    let original_drops = Arc::new(Mutex::new(Vec::new()));
    let clone_drops = Arc::new(AtomicUsize::new(0));
    let (writer, mut readers) = rcu::broadcast(2);

    writer.send(HeapPayload::original(
        10,
        &original_drops,
        &clone_drops,
        &frames,
    ));

    let (result_tx, result_rx) = mpsc::channel();
    let mut joins = Vec::new();
    for reader_index in 0..2 {
        let reader = readers.remove(0);
        let result_tx = result_tx.clone();
        joins.push(thread::spawn(move || {
            READER_INDEX.with(|index| index.set(reader_index));
            let value = reader.recv().expect("A is published");
            result_tx
                .send((reader_index, value))
                .expect("coordinator receives the clone result");
        }));
    }
    drop(result_tx);

    let entered_first = entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("first public clone frame starts");
    let entered_second = entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("second public clone frame starts");
    assert_ne!(entered_first, entered_second);

    writer.send(HeapPayload::original(
        20,
        &original_drops,
        &clone_drops,
        &frames,
    ));
    assert!(
        original_drops
            .lock()
            .expect("original-drop log is not poisoned")
            .is_empty()
    );

    frames.release(first);
    let (released_reader, first_clone) = recv_result(&result_rx);
    assert_eq!(released_reader, first);
    assert_eq!(
        first_clone
            .result
            .as_ref()
            .expect("returned clone result")
            .original_id,
        10
    );

    // clear both retires B and runs collection while the other real recv frame
    // still holds A's public hazard. A must remain alive.
    writer.clear();
    expect_original_drops(&original_drops, &[20]);

    let second = 1 - first;
    frames.release(second);
    let (released_reader, second_clone) = recv_result(&result_rx);
    assert_eq!(released_reader, second);
    assert_eq!(
        second_clone
            .result
            .as_ref()
            .expect("returned clone result")
            .original_id,
        10
    );

    // send invokes collection after the second actual read frame exits.
    writer.send(HeapPayload::original(
        30,
        &original_drops,
        &clone_drops,
        &frames,
    ));
    expect_original_drops(&original_drops, &[10, 20]);

    let first_result = first_clone.result.as_ref().expect("returned clone result");
    let second_result = second_clone.result.as_ref().expect("returned clone result");
    assert_ne!(first_result.clone_number, second_result.clone_number);
    assert_eq!(first_result.original_id, second_result.original_id);

    drop(first_clone);
    drop(second_clone);
    assert_eq!(clone_drops.load(Ordering::SeqCst), 2);

    writer.clear();
    expect_original_drops(&original_drops, &[10, 20, 30]);
    drop(writer);
    for join in joins {
        join.join().expect("reader thread does not panic");
    }
}

#[test]
fn public_reader_frames_keep_retired_heap_original_alive_in_both_release_orders() {
    simultaneous_public_frames_release_in_order(0);
    simultaneous_public_frames_release_in_order(1);
}
