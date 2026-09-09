use std::{
    cell::{Cell, RefCell},
    panic::{AssertUnwindSafe, catch_unwind},
    rc::{Rc, Weak},
    sync::{Arc, Barrier},
    thread,
};

use xslot::safe::{self, Endpoint};

type LocalReceiver = Endpoint<(), DropValue>;

struct DropValue {
    name: &'static str,
    on_drop: Option<Rc<dyn Fn()>>,
}

impl DropValue {
    fn plain(name: &'static str) -> Self {
        Self {
            name,
            on_drop: None,
        }
    }
}

impl Clone for DropValue {
    fn clone(&self) -> Self {
        Self::plain(self.name)
    }
}

impl Drop for DropValue {
    fn drop(&mut self) {
        if let Some(callback) = &self.on_drop {
            callback();
        }
    }
}

fn callback_value(name: &'static str, callback: Rc<dyn Fn()>) -> DropValue {
    DropValue {
        name,
        on_drop: Some(callback),
    }
}

#[test]
fn displaced_drop_can_send_and_later_nested_send_wins() {
    let (sender, receiver) = safe::link::<DropValue, ()>();
    let sender = Rc::new(sender);
    let sender_weak = Rc::downgrade(&sender);
    let drops = Rc::new(Cell::new(0));
    let callback_drops = Rc::clone(&drops);
    let callback = Rc::new(move || {
        callback_drops.set(callback_drops.get() + 1);
        if let Some(sender) = sender_weak.upgrade() {
            sender.send(DropValue::plain("nested"));
        }
    });

    sender.send(callback_value("original", callback));
    sender.send(DropValue::plain("outer"));

    assert_eq!(drops.get(), 1);
    assert_eq!(receiver.recv().map(|value| value.name), Some("nested"));
}

#[test]
fn deeper_finite_nested_publication_survives_outer_return() {
    let (sender, receiver) = safe::link::<DropValue, ()>();
    let sender = Rc::new(sender);
    let first_sender = Rc::downgrade(&sender);
    let first_callback: Rc<dyn Fn()> = Rc::new(move || {
        if let Some(sender) = first_sender.upgrade() {
            sender.send(DropValue::plain("deepest"));
        }
    });
    let original_sender = Rc::downgrade(&sender);
    let original_callback = Rc::new(move || {
        if let Some(sender) = original_sender.upgrade() {
            sender.send(callback_value("first nested", Rc::clone(&first_callback)));
            sender.send(DropValue::plain("second nested"));
        }
    });

    sender.send(callback_value("original", original_callback));
    sender.send(DropValue::plain("outer"));

    assert_eq!(receiver.recv().map(|value| value.name), Some("deepest"));
}

#[test]
fn displaced_drop_can_clear() {
    let (sender, receiver) = safe::link::<DropValue, ()>();
    let sender = Rc::new(sender);
    let sender_weak = Rc::downgrade(&sender);
    let callback = Rc::new(move || {
        if let Some(sender) = sender_weak.upgrade() {
            sender.clear();
        }
    });

    sender.send(callback_value("original", callback));
    sender.send(DropValue::plain("outer"));

    assert!(!receiver.has_data());
    assert_eq!(receiver.recv().map(|value| value.name), None);
}

#[test]
fn outer_clear_publishes_empty_then_nested_send_survives() {
    let (sender, receiver) = safe::link::<DropValue, ()>();
    let sender = Rc::new(sender);
    let receiver = Rc::new(receiver);
    let sender_weak = Rc::downgrade(&sender);
    let receiver_weak: Weak<LocalReceiver> = Rc::downgrade(&receiver);
    let original_drops = Rc::new(Cell::new(0));
    let callback_drops = Rc::clone(&original_drops);
    let callback = Rc::new(move || {
        callback_drops.set(callback_drops.get() + 1);
        let receiver = receiver_weak.upgrade().expect("peer remains alive");
        assert!(!receiver.has_data());
        assert_eq!(receiver.recv().map(|value| value.name), None);
        if let Some(sender) = sender_weak.upgrade() {
            sender.send(DropValue::plain("nested after clear"));
        }
    });

    sender.send(callback_value("original", callback));
    sender.clear();

    assert_eq!(original_drops.get(), 1);
    assert_eq!(
        receiver.recv().map(|value| value.name),
        Some("nested after clear")
    );
}

#[test]
fn displaced_drop_peer_observes_completed_publication() {
    let (sender, receiver) = safe::link::<DropValue, ()>();
    let receiver = Rc::new(receiver);
    let receiver_weak: Weak<LocalReceiver> = Rc::downgrade(&receiver);
    let observed = Rc::new(RefCell::new(None));
    let callback_observed = Rc::clone(&observed);
    let callback = Rc::new(move || {
        let receiver = receiver_weak.upgrade().expect("peer remains alive");
        assert!(receiver.has_data());
        *callback_observed.borrow_mut() = receiver.recv().map(|value| value.name);
    });

    sender.send(callback_value("original", callback));
    sender.send(DropValue::plain("published"));

    assert_eq!(*observed.borrow(), Some("published"));
}

#[test]
fn displaced_panic_leaves_published_value_and_mutex_usable() {
    let (sender, receiver) = safe::link::<DropValue, ()>();
    sender.send(callback_value("original", Rc::new(|| panic!("drop panic"))));

    assert!(
        catch_unwind(AssertUnwindSafe(
            || sender.send(DropValue::plain("published"))
        ))
        .is_err()
    );
    assert_eq!(receiver.recv().map(|value| value.name), Some("published"));

    sender.clear();
    assert!(!receiver.has_data());
}

#[test]
fn clear_displaced_panic_leaves_mutex_usable() {
    let (sender, receiver) = safe::link::<DropValue, ()>();
    sender.send(callback_value("original", Rc::new(|| panic!("drop panic"))));

    assert!(catch_unwind(AssertUnwindSafe(|| sender.clear())).is_err());
    assert!(!receiver.has_data());

    sender.send(DropValue::plain("continued"));
    assert_eq!(receiver.recv().map(|value| value.name), Some("continued"));
}

struct ClonePanics {
    entries: Rc<Cell<usize>>,
}

impl Clone for ClonePanics {
    fn clone(&self) -> Self {
        self.entries.set(self.entries.get() + 1);
        panic!("clone panic")
    }
}

#[test]
fn clone_panic_still_reports_mutex_poison() {
    let (reader, writer) = safe::link::<(), ClonePanics>();
    let entries = Rc::new(Cell::new(0));
    writer.send(ClonePanics {
        entries: Rc::clone(&entries),
    });

    assert!(catch_unwind(AssertUnwindSafe(|| reader.recv())).is_err());
    assert_eq!(entries.get(), 1);
    assert!(catch_unwind(AssertUnwindSafe(|| reader.has_data())).is_err());
    assert_eq!(entries.get(), 1);
}

struct SendNotSync(Cell<usize>);

impl Clone for SendNotSync {
    fn clone(&self) -> Self {
        Self(Cell::new(self.0.get()))
    }
}

#[test]
fn shared_endpoints_accept_send_not_sync_payloads_concurrently() {
    let (left, right) = safe::link::<SendNotSync, SendNotSync>();
    let left = Arc::new(left);
    let right = Arc::new(right);
    let barrier = Arc::new(Barrier::new(2));

    let left_thread = {
        let left = Arc::clone(&left);
        let barrier = Arc::clone(&barrier);
        thread::spawn(move || {
            barrier.wait();
            for value in 0..128 {
                left.send(SendNotSync(Cell::new(value)));
                let _ = left.recv();
            }
        })
    };
    let right_thread = {
        let right = Arc::clone(&right);
        let barrier = Arc::clone(&barrier);
        thread::spawn(move || {
            barrier.wait();
            for value in 0..128 {
                right.send(SendNotSync(Cell::new(value)));
                let _ = right.recv();
            }
        })
    };

    left_thread.join().expect("left thread completes");
    right_thread.join().expect("right thread completes");
    assert!(left.recv().is_some());
    assert!(right.recv().is_some());
}
