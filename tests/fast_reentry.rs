use std::cell::{Cell, RefCell};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;

use xslot::fast;

struct ReentrantReadState {
    fired: Cell<bool>,
    refusals: Cell<u32>,
    action: RefCell<Option<Box<dyn Fn()>>>,
}

struct ReentrantRead {
    id: u64,
    state: Rc<ReentrantReadState>,
}

impl Clone for ReentrantRead {
    fn clone(&self) -> Self {
        if !self.state.fired.replace(true) {
            let action = self.state.action.borrow();
            action.as_ref().expect("action")();
        }
        Self {
            id: self.id,
            state: self.state.clone(),
        }
    }
}

fn reentrant_read(id: u64, state: &Rc<ReentrantReadState>) -> ReentrantRead {
    ReentrantRead {
        id,
        state: state.clone(),
    }
}

#[test]
fn fast_refuses_reentrant_reads_without_losing_later_writes() {
    let (reader, writer) = fast::link::<u64, ReentrantRead>();
    let reader = Rc::new(reader);
    let writer = Rc::new(writer);
    let state = Rc::new(ReentrantReadState {
        fired: Cell::new(false),
        refusals: Cell::new(0),
        action: RefCell::new(None),
    });

    let action_reader = reader.clone();
    let action_writer = writer.clone();
    let action_state = state.clone();
    *state.action.borrow_mut() = Some(Box::new(move || {
        action_writer.send(reentrant_read(20, &action_state));

        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                let _ = action_reader.recv();
            }))
            .is_err()
        );
        action_state.refusals.set(action_state.refusals.get() + 1);

        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                let _ = action_reader.has_data();
            }))
            .is_err()
        );
        action_state.refusals.set(action_state.refusals.get() + 1);

        action_writer.send(reentrant_read(21, &action_state));
        action_writer.send(reentrant_read(22, &action_state));
    }));

    writer.send(reentrant_read(1, &state));
    assert_eq!(reader.recv().map(|value| value.id), Some(1));
    assert_eq!(state.refusals.get(), 2);

    assert!(reader.has_data());
    assert_eq!(reader.recv().map(|value| value.id), Some(22));

    writer.send(reentrant_read(30, &state));
    assert!(reader.has_data());
    assert_eq!(reader.recv().map(|value| value.id), Some(30));

    *state.action.borrow_mut() = None;
}

struct PanicClone {
    id: u64,
    armed: Rc<Cell<bool>>,
}

impl Clone for PanicClone {
    fn clone(&self) -> Self {
        assert!(!self.armed.replace(false), "Clone panic");
        Self {
            id: self.id,
            armed: self.armed.clone(),
        }
    }
}

fn panic_clone(id: u64, armed: &Rc<Cell<bool>>) -> PanicClone {
    PanicClone {
        id,
        armed: armed.clone(),
    }
}

#[test]
fn fast_read_guard_recovers_after_outer_recv_unwind() {
    let (reader, writer) = fast::link::<u64, PanicClone>();
    let armed = Rc::new(Cell::new(true));
    let unarmed = Rc::new(Cell::new(false));

    writer.send(panic_clone(1, &armed));
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _ = reader.recv();
        }))
        .is_err()
    );
    assert!(!armed.get());
    assert!(reader.has_data());

    writer.send(panic_clone(2, &unarmed));
    assert!(reader.has_data());
    assert_eq!(reader.recv().map(|value| value.id), Some(2));
}

#[derive(Copy, Clone)]
enum DropAction {
    SendThenClear,
    ClearThenSend,
}

#[derive(Copy, Clone)]
enum OuterWrite {
    Send,
    Clear,
}

struct ReentrantDropState {
    active: Cell<bool>,
    enabled: Cell<bool>,
    action: DropAction,
    endpoint: RefCell<Option<Rc<fast::Endpoint<ReentrantDrop, u64>>>>,
    actions: Cell<u32>,
}

struct ReentrantDrop {
    id: u64,
    state: Rc<ReentrantDropState>,
}

impl Clone for ReentrantDrop {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            state: self.state.clone(),
        }
    }
}

impl Drop for ReentrantDrop {
    fn drop(&mut self) {
        if !self.state.enabled.get() || self.state.active.replace(true) {
            return;
        }

        self.state.actions.set(self.state.actions.get() + 1);
        let endpoint = self
            .state
            .endpoint
            .borrow()
            .as_ref()
            .expect("endpoint")
            .clone();

        match self.state.action {
            DropAction::SendThenClear => {
                endpoint.send(value(100, &self.state));
                endpoint.clear();
            }
            DropAction::ClearThenSend => {
                endpoint.clear();
                endpoint.send(value(200, &self.state));
            }
        }
        self.state.active.set(false);
    }
}

fn value(id: u64, state: &Rc<ReentrantDropState>) -> ReentrantDrop {
    ReentrantDrop {
        id,
        state: state.clone(),
    }
}

fn run_reentrant_drop(action: DropAction, outer: OuterWrite) -> Option<u64> {
    let (writer, reader) = fast::link::<ReentrantDrop, u64>();
    let writer = Rc::new(writer);
    let state = Rc::new(ReentrantDropState {
        active: Cell::new(false),
        enabled: Cell::new(true),
        action,
        endpoint: RefCell::new(Some(writer.clone())),
        actions: Cell::new(0),
    });

    writer.send(value(1, &state));
    writer.send(value(2, &state));
    match outer {
        OuterWrite::Send => writer.send(value(3, &state)),
        OuterWrite::Clear => writer.clear(),
    }

    assert!(state.actions.get() >= 1);
    state.enabled.set(false);
    *state.endpoint.borrow_mut() = None;

    reader.recv().map(|value| value.id)
}

#[test]
fn fast_drop_reentry_allows_nested_clear_to_win() {
    assert_eq!(
        run_reentrant_drop(DropAction::SendThenClear, OuterWrite::Send),
        None
    );
}

#[test]
fn fast_drop_reentry_allows_nested_send_to_win() {
    assert_eq!(
        run_reentrant_drop(DropAction::ClearThenSend, OuterWrite::Send),
        Some(200)
    );
}

#[test]
fn fast_outer_clear_drop_reentry_allows_nested_clear_to_win() {
    assert_eq!(
        run_reentrant_drop(DropAction::SendThenClear, OuterWrite::Clear),
        None
    );
}

#[test]
fn fast_outer_clear_drop_reentry_allows_nested_send_to_win() {
    assert_eq!(
        run_reentrant_drop(DropAction::ClearThenSend, OuterWrite::Clear),
        Some(200)
    );
}

struct PanicDrop {
    id: u64,
    armed: Rc<Cell<bool>>,
}

impl Clone for PanicDrop {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            armed: self.armed.clone(),
        }
    }
}

impl Drop for PanicDrop {
    fn drop(&mut self) {
        assert!(!self.armed.replace(false), "fast displaced Drop panic");
    }
}

fn panic_value(id: u64, armed: &Rc<Cell<bool>>) -> PanicDrop {
    PanicDrop {
        id,
        armed: armed.clone(),
    }
}

#[test]
fn fast_drop_panic_happens_after_publication_and_writer_recovers() {
    let (writer, reader) = fast::link::<PanicDrop, u64>();
    let armed = Rc::new(Cell::new(true));
    let unarmed = Rc::new(Cell::new(false));

    writer.send(panic_value(1, &armed));
    writer.send(panic_value(2, &unarmed));
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            writer.send(panic_value(3, &unarmed));
        }))
        .is_err()
    );

    assert!(!armed.get());
    assert_eq!(reader.recv().map(|value| value.id), Some(3));

    writer.send(panic_value(4, &unarmed));
    assert_eq!(reader.recv().map(|value| value.id), Some(4));
}

#[test]
fn fast_clear_drop_panic_happens_after_publication_and_writer_recovers() {
    let (writer, reader) = fast::link::<PanicDrop, u64>();
    let armed = Rc::new(Cell::new(true));
    let unarmed = Rc::new(Cell::new(false));

    writer.send(panic_value(1, &armed));
    writer.send(panic_value(2, &unarmed));
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            writer.clear();
        }))
        .is_err()
    );

    assert!(!armed.get());
    assert!(!reader.has_data());
    assert_eq!(reader.recv().map(|value| value.id), None);

    writer.send(panic_value(4, &unarmed));
    assert_eq!(reader.recv().map(|value| value.id), Some(4));
}

struct SendNotSync(Cell<u64>);

unsafe impl Send for SendNotSync {}

impl Clone for SendNotSync {
    fn clone(&self) -> Self {
        Self(Cell::new(self.0.get()))
    }
}

const fn assert_send<T: Send>() {}

#[test]
fn fast_endpoint_remains_send_for_send_not_sync_payloads() {
    assert_send::<fast::Endpoint<SendNotSync, SendNotSync>>();

    let (a, b) = fast::link::<SendNotSync, SendNotSync>();
    a.send(SendNotSync(Cell::new(1)));
    b.send(SendNotSync(Cell::new(2)));

    assert_eq!(a.recv().map(|value| value.0.get()), Some(2));
    assert_eq!(b.recv().map(|value| value.0.get()), Some(1));
}
