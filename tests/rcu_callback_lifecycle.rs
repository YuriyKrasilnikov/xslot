//! Public RCU lifecycle regressions for callback protection, cleanup, and reentry.
//!
//! Callback handles live in test-thread TLS. The published payloads contain
//! only `Arc` state, so they remain ordinary `Send + Sync` RCU payloads. Each
//! callback clones its registration handles after ending the `RefCell` borrow;
//! a harness borrow therefore cannot be mistaken for a backend reentry panic.

use std::cell::RefCell;
use std::mem::ManuallyDrop;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;

use xslot::rcu;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Label {
    A,
    B,
    C,
    X,
}

#[derive(Default)]
struct Counts {
    originals: Mutex<Vec<Label>>,
    clone_created: Mutex<Vec<Label>>,
    clone_drops: Mutex<Vec<Label>>,
}

impl Counts {
    fn originals(&self) -> Vec<Label> {
        self.originals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn clone_created(&self) -> Vec<Label> {
        self.clone_created
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn clone_drops(&self) -> Vec<Label> {
        self.clone_drops
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn record_clone_created(&self, label: Label) {
        self.clone_created
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(label);
    }

    fn record_clone_drop(&self, label: Label) {
        self.clone_drops
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(label);
    }
}

fn assert_clone_accounting(counts: &Counts, expected: &[Label]) {
    let mut created = counts.clone_created();
    let mut dropped = counts.clone_drops();
    let mut expected = expected.to_vec();
    created.sort_unstable();
    dropped.sort_unstable();
    expected.sort_unstable();
    assert_eq!(
        created, expected,
        "successful clone creations are per source"
    );
    assert_eq!(dropped, expected, "successful clone drops are per source");
}

#[derive(Clone, Copy)]
enum ReaderAction {
    Plain,
    SameDepth,
    CaughtInnerPanic,
    Empty,
    Different,
    OuterPanic,
}

struct ReaderPayload {
    label: Label,
    original: bool,
    action: ReaderAction,
    phase: Arc<AtomicUsize>,
    heap: Box<[usize; 2]>,
    counts: Arc<Counts>,
}

struct ReaderContext {
    writer: Rc<rcu::Writer<ReaderPayload>>,
    active: Rc<rcu::Reader<ReaderPayload>>,
    other: Rc<rcu::Reader<ReaderPayload>>,
}

thread_local! {
    static READER_CONTEXT: RefCell<Option<ReaderContext>> = const { RefCell::new(None) };
}

fn with_reader_context<R>(call: impl FnOnce(&ReaderContext) -> R) -> R {
    let context = READER_CONTEXT.with(|cell| {
        let registration = cell.borrow();
        let context = registration
            .as_ref()
            .expect("reader callback registration is installed");
        ReaderContext {
            writer: Rc::clone(&context.writer),
            active: Rc::clone(&context.active),
            other: Rc::clone(&context.other),
        }
    });
    // The RefCell borrow ended above, before the public calls in `call`.
    call(&context)
}

fn install_reader_context(
    writer: Rc<rcu::Writer<ReaderPayload>>,
    active: Rc<rcu::Reader<ReaderPayload>>,
    other: Rc<rcu::Reader<ReaderPayload>>,
) {
    READER_CONTEXT.with(|cell| {
        assert!(
            cell.borrow_mut()
                .replace(ReaderContext {
                    writer,
                    active,
                    other,
                })
                .is_none()
        );
    });
}

fn clear_reader_context() {
    let context = READER_CONTEXT.with(|cell| cell.borrow_mut().take());
    drop(context);
    READER_CONTEXT.with(|cell| assert!(cell.borrow().is_none()));
}

impl ReaderPayload {
    fn original(label: Label, action: ReaderAction, counts: &Arc<Counts>) -> Self {
        Self {
            label,
            original: true,
            action,
            phase: Arc::new(AtomicUsize::new(0)),
            heap: Box::new([17, 29]),
            counts: Arc::clone(counts),
        }
    }

    fn plain(label: Label, counts: &Arc<Counts>) -> Self {
        Self::original(label, ReaderAction::Plain, counts)
    }
}

impl Clone for ReaderPayload {
    fn clone(&self) -> Self {
        let phase = self.phase.fetch_add(1, Ordering::SeqCst);
        match self.action {
            ReaderAction::SameDepth if phase < 2 => {
                with_reader_context(|context| {
                    let nested = context.active.recv().expect("matching current is readable");
                    assert_eq!(nested.label, Label::A);
                    drop(nested);
                    if phase == 0 {
                        context.writer.send(Self::plain(Label::B, &self.counts));
                        context.writer.clear();
                    }
                });
            }
            ReaderAction::CaughtInnerPanic if phase == 0 => {
                with_reader_context(|context| {
                    assert!(catch_unwind(AssertUnwindSafe(|| context.active.recv())).is_err());
                    context.writer.send(Self::plain(Label::B, &self.counts));
                    context.writer.clear();
                });
            }
            ReaderAction::CaughtInnerPanic => panic!("intentional nested Clone panic"),
            ReaderAction::Empty if phase == 0 => {
                with_reader_context(|context| {
                    context.writer.clear();
                    assert!(context.active.recv().is_none());
                });
            }
            ReaderAction::Different if phase == 0 => {
                with_reader_context(|context| {
                    context.writer.send(Self::plain(Label::B, &self.counts));
                    assert!(context.active.has_data());
                    for _ in 0..3 {
                        assert!(catch_unwind(AssertUnwindSafe(|| context.active.recv())).is_err());
                    }
                    let other = context.other.recv().expect("different reader reads B");
                    assert_eq!(other.label, Label::B);
                    drop(other);
                    context.writer.clear();
                });
            }
            ReaderAction::OuterPanic => panic!("intentional outer Clone panic"),
            ReaderAction::Plain
            | ReaderAction::SameDepth
            | ReaderAction::Empty
            | ReaderAction::Different => {}
        }

        // This access is deliberately after nested public operations.  A live
        // outer frame must still protect the heap allocation that owns `self`.
        assert_eq!(self.heap[0] + self.heap[1], 46);
        self.counts.record_clone_created(self.label);
        Self {
            label: self.label,
            original: false,
            action: ReaderAction::Plain,
            phase: Arc::clone(&self.phase),
            heap: Box::new(*self.heap),
            counts: Arc::clone(&self.counts),
        }
    }
}

impl Drop for ReaderPayload {
    fn drop(&mut self) {
        if self.original {
            self.counts
                .originals
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(self.label);
        } else {
            self.counts.record_clone_drop(self.label);
        }
    }
}

type ReaderFixture = (
    Rc<rcu::Writer<ReaderPayload>>,
    Rc<rcu::Reader<ReaderPayload>>,
    Rc<rcu::Reader<ReaderPayload>>,
    Arc<Counts>,
);

fn reader_fixture(action: ReaderAction) -> ReaderFixture {
    let counts = Arc::new(Counts::default());
    let (writer, mut readers) = rcu::broadcast(2);
    let writer = Rc::new(writer);
    let active = Rc::new(readers.remove(0));
    let other = Rc::new(readers.remove(0));
    install_reader_context(Rc::clone(&writer), Rc::clone(&active), Rc::clone(&other));
    writer.send(ReaderPayload::original(Label::A, action, &counts));
    (writer, active, other, counts)
}

#[test]
fn public_nested_same_address_depth_and_caught_panic_keep_outer_heap_live() {
    let (writer, active, _other, counts) = reader_fixture(ReaderAction::SameDepth);
    let result = active.recv().expect("outer A returns after nested reads");
    assert_eq!(result.label, Label::A);
    drop(result);
    writer.send(ReaderPayload::plain(Label::C, &counts));
    assert_eq!(counts.originals(), vec![Label::B, Label::A]);
    assert_eq!(active.recv().map(|value| value.label), Some(Label::C));
    assert_clone_accounting(&counts, &[Label::A, Label::A, Label::A, Label::C]);
    clear_reader_context();

    let (writer, active, _other, counts) = reader_fixture(ReaderAction::CaughtInnerPanic);
    let result = active
        .recv()
        .expect("caught nested panic leaves outer recv live");
    assert_eq!(result.label, Label::A);
    drop(result);
    writer.send(ReaderPayload::plain(Label::C, &counts));
    assert_eq!(counts.originals(), vec![Label::B, Label::A]);
    assert_eq!(active.recv().map(|value| value.label), Some(Label::C));
    assert_clone_accounting(&counts, &[Label::A, Label::C]);
    clear_reader_context();
}

#[test]
fn public_nested_null_and_different_current_preserve_then_recover_outer_frame() {
    let (writer, active, _other, counts) = reader_fixture(ReaderAction::Empty);
    let result = active.recv().expect("outer clone survives nested NULL");
    assert_eq!(result.label, Label::A);
    drop(result);
    writer.send(ReaderPayload::plain(Label::C, &counts));
    assert_eq!(counts.originals(), vec![Label::A]);
    assert_eq!(active.recv().map(|value| value.label), Some(Label::C));
    assert_clone_accounting(&counts, &[Label::A, Label::C]);
    clear_reader_context();

    let (writer, active, _other, counts) = reader_fixture(ReaderAction::Different);
    let result = active
        .recv()
        .expect("caught refusal leaves outer clone live");
    assert_eq!(result.label, Label::A);
    drop(result);
    writer.send(ReaderPayload::plain(Label::C, &counts));
    assert_eq!(counts.originals(), vec![Label::B, Label::A]);
    assert_eq!(active.recv().map(|value| value.label), Some(Label::C));
    assert_clone_accounting(&counts, &[Label::A, Label::B, Label::C]);
    clear_reader_context();
}

#[test]
fn public_outer_clone_unwind_clears_frame_and_reader_recovers() {
    let counts = Arc::new(Counts::default());
    let (writer, mut readers) = rcu::broadcast(1);
    let reader = readers.remove(0);
    assert!(
        reader.recv().is_none(),
        "initial NULL returns through an outer frame"
    );
    writer.send(ReaderPayload::original(
        Label::A,
        ReaderAction::OuterPanic,
        &counts,
    ));
    assert!(catch_unwind(AssertUnwindSafe(|| reader.recv())).is_err());
    writer.send(ReaderPayload::plain(Label::B, &counts));
    writer.clear();
    assert_eq!(counts.originals(), vec![Label::A, Label::B]);
    writer.send(ReaderPayload::plain(Label::C, &counts));
    assert_eq!(reader.recv().map(|value| value.label), Some(Label::C));
    assert_clone_accounting(&counts, &[Label::C]);
}

struct Gate {
    entered: Mutex<bool>,
    released: Mutex<bool>,
    done: Mutex<bool>,
    ready: Condvar,
}

impl Gate {
    const fn new() -> Self {
        Self {
            entered: Mutex::new(false),
            released: Mutex::new(false),
            done: Mutex::new(false),
            ready: Condvar::new(),
        }
    }

    fn wait_entered(&self) {
        let entered = self.entered.lock().expect("gate is not poisoned");
        drop(
            self.ready
                .wait_while(entered, |entered| !*entered)
                .expect("gate is not poisoned"),
        );
    }

    fn release_and_wait_done(&self) {
        {
            let mut released = self.released.lock().expect("gate is not poisoned");
            *released = true;
        }
        self.ready.notify_all();
        let done = self.done.lock().expect("gate is not poisoned");
        drop(
            self.ready
                .wait_while(done, |done| !*done)
                .expect("gate is not poisoned"),
        );
    }

    fn wait_release(&self) {
        {
            let mut entered = self.entered.lock().expect("gate is not poisoned");
            *entered = true;
        }
        self.ready.notify_all();
        let released = self.released.lock().expect("gate is not poisoned");
        drop(
            self.ready
                .wait_while(released, |released| !*released)
                .expect("gate is not poisoned"),
        );
    }

    fn mark_frame_finished(&self) {
        {
            let mut done = self.done.lock().expect("gate is not poisoned");
            *done = true;
        }
        self.ready.notify_all();
    }
}

#[derive(Clone, Copy)]
enum MixBehavior {
    HeldX,
    RefusalA,
    SuccessA,
    Plain,
}

struct MixPayload {
    identity: Label,
    behavior: MixBehavior,
    original: bool,
    gate: Arc<Gate>,
    drops: Arc<Counts>,
}

struct MixContext {
    writer: Rc<rcu::Writer<MixPayload>>,
    active: Rc<rcu::Reader<MixPayload>>,
}

thread_local! {
    // Test callbacks may intentionally panic. A leaked registration on an
    // unexpected path must not run payload destruction during TLS teardown;
    // each expected path takes and destroys this context before final release.
    static MIX_CONTEXT: RefCell<Option<ManuallyDrop<MixContext>>> = const { RefCell::new(None) };
}

fn with_mix_context<R>(call: impl FnOnce(&MixContext) -> R) -> R {
    let context = MIX_CONTEXT.with(|cell| {
        let registration = cell.borrow();
        let context = registration
            .as_ref()
            .expect("mixed callback registration is installed");
        MixContext {
            writer: Rc::clone(&context.writer),
            active: Rc::clone(&context.active),
        }
    });
    // The RefCell borrow ended above, before the public calls in `call`.
    call(&context)
}

impl MixPayload {
    fn original(
        identity: Label,
        behavior: MixBehavior,
        gate: &Arc<Gate>,
        drops: &Arc<Counts>,
    ) -> Self {
        Self {
            identity,
            behavior,
            original: true,
            gate: Arc::clone(gate),
            drops: Arc::clone(drops),
        }
    }
}

impl Clone for MixPayload {
    fn clone(&self) -> Self {
        match self.behavior {
            MixBehavior::HeldX => self.gate.wait_release(),
            MixBehavior::RefusalA => with_mix_context(|context| {
                self.gate.release_and_wait_done();
                context.writer.send(Self::original(
                    Label::B,
                    MixBehavior::Plain,
                    &self.gate,
                    &self.drops,
                ));
            }),
            MixBehavior::SuccessA => with_mix_context(|context| {
                self.gate.release_and_wait_done();
                context.writer.clear();
            }),
            MixBehavior::Plain => {}
        }
        self.drops.record_clone_created(self.identity);
        Self {
            identity: self.identity,
            behavior: MixBehavior::Plain,
            original: false,
            gate: Arc::clone(&self.gate),
            drops: Arc::clone(&self.drops),
        }
    }
}

impl Drop for MixPayload {
    fn drop(&mut self) {
        if self.original {
            self.drops
                .originals
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(self.identity);
        } else {
            self.drops.record_clone_drop(self.identity);
        }
        if self.original && matches!(self.behavior, MixBehavior::HeldX) {
            with_mix_context(|context| match context.active.recv() {
                None => context.writer.send(Self::original(
                    Label::C,
                    MixBehavior::Plain,
                    &self.gate,
                    &self.drops,
                )),
                Some(_) => panic!("active reader must refuse a distinct committed current"),
            });
        }
    }
}

fn run_mixed_callback(behavior: MixBehavior, refusal: bool, expected_current: Label) {
    let gate = Arc::new(Gate::new());
    let drops = Arc::new(Counts::default());
    let (writer, mut readers) = rcu::broadcast(2);
    let writer = Rc::new(writer);
    let active = Rc::new(readers.remove(0));
    let held = readers.remove(0);
    MIX_CONTEXT.with(|cell| {
        assert!(
            cell.borrow_mut()
                .replace(ManuallyDrop::new(MixContext {
                    writer: Rc::clone(&writer),
                    active: Rc::clone(&active),
                }))
                .is_none()
        );
    });

    writer.send(MixPayload::original(
        Label::X,
        MixBehavior::HeldX,
        &gate,
        &drops,
    ));
    let held_gate = Arc::clone(&gate);
    let held_thread = thread::spawn(move || {
        let clone = held.recv().expect("held X clone returns");
        held_gate.mark_frame_finished();
        (held, clone)
    });
    gate.wait_entered();
    writer.send(MixPayload::original(Label::A, behavior, &gate, &drops));

    let outcome = catch_unwind(AssertUnwindSafe(|| active.recv()));
    assert_eq!(
        outcome.is_err(),
        refusal,
        "only the distinct-current route propagates"
    );
    if !refusal {
        drop(
            outcome
                .expect("NULL nested observation succeeds")
                .expect("outer A clone returns"),
        );
    }
    assert!(
        writer.has_data(),
        "callback publication is committed before cleanup"
    );
    let observed = active
        .recv()
        .expect("outer frame was released after callback");
    assert_eq!(
        observed.identity, expected_current,
        "the callback's stable publication identity survives outer return or unwind"
    );
    drop(observed);
    writer.clear();
    let (_held, held_clone) = held_thread.join().expect("held reader does not panic");
    drop(held_clone);
    let context = MIX_CONTEXT.with(|cell| cell.borrow_mut().take());
    if let Some(context) = context {
        // SAFETY: the value was constructed by ManuallyDrop::new above and is
        // removed from TLS before any final-handle release.
        drop(ManuallyDrop::into_inner(context));
    }
    MIX_CONTEXT.with(|cell| assert!(cell.borrow().is_none()));
    assert_eq!(
        drops.originals(),
        vec![Label::X, Label::A, expected_current]
    );
    let expected_clones = if refusal {
        vec![Label::X, expected_current]
    } else {
        vec![Label::X, Label::A, expected_current]
    };
    assert_clone_accounting(&drops, &expected_clones);
}

#[test]
fn public_writer_reentry_and_mixed_reader_callbacks_keep_committed_values_and_owners() {
    run_mixed_callback(MixBehavior::RefusalA, true, Label::B);
    run_mixed_callback(MixBehavior::SuccessA, false, Label::C);
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WriterId {
    Held,
    A,
    Trigger,
    B,
    C,
    D,
    Recovery,
}

#[derive(Default)]
struct WriterCounts {
    originals: Mutex<Vec<WriterId>>,
    clone_created: Mutex<Vec<WriterId>>,
    clone_drops: Mutex<Vec<WriterId>>,
}

#[derive(Clone, Copy)]
enum WriterAction {
    Hold,
    DropA,
    DropB,
    Plain,
}

struct WriterPayload {
    id: WriterId,
    action: WriterAction,
    original: bool,
    gate: Arc<Gate>,
    counts: Arc<WriterCounts>,
}

struct WriterContext {
    writer: Rc<rcu::Writer<WriterPayload>>,
}

thread_local! {
    static WRITER_CONTEXT: RefCell<Option<WriterContext>> = const { RefCell::new(None) };
}

fn with_writer_context<R>(call: impl FnOnce(&WriterContext) -> R) -> R {
    let context = WRITER_CONTEXT.with(|cell| {
        let registration = cell.borrow();
        let context = registration
            .as_ref()
            .expect("writer callback registration is installed");
        WriterContext {
            writer: Rc::clone(&context.writer),
        }
    });
    call(&context)
}

impl WriterPayload {
    fn original(
        id: WriterId,
        action: WriterAction,
        gate: &Arc<Gate>,
        counts: &Arc<WriterCounts>,
    ) -> Self {
        Self {
            id,
            action,
            original: true,
            gate: Arc::clone(gate),
            counts: Arc::clone(counts),
        }
    }
}

impl Clone for WriterPayload {
    fn clone(&self) -> Self {
        if matches!(self.action, WriterAction::Hold) {
            self.gate.wait_release();
        }
        self.counts
            .clone_created
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(self.id);
        Self {
            id: self.id,
            action: WriterAction::Plain,
            original: false,
            gate: Arc::clone(&self.gate),
            counts: Arc::clone(&self.counts),
        }
    }
}

impl Drop for WriterPayload {
    fn drop(&mut self) {
        if !self.original {
            self.counts
                .clone_drops
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(self.id);
            return;
        }
        self.counts
            .originals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(self.id);
        match self.action {
            WriterAction::DropA => with_writer_context(|context| {
                // H remains protected while these public calls append retired
                // owners, then clear the current. The outer collector must
                // restart from live state after this finite callback chain.
                context.writer.send(Self::original(
                    WriterId::B,
                    WriterAction::DropB,
                    &self.gate,
                    &self.counts,
                ));
                context.writer.send(Self::original(
                    WriterId::C,
                    WriterAction::Plain,
                    &self.gate,
                    &self.counts,
                ));
                context.writer.clear();
            }),
            WriterAction::DropB => with_writer_context(|context| {
                context.writer.send(Self::original(
                    WriterId::D,
                    WriterAction::Plain,
                    &self.gate,
                    &self.counts,
                ));
            }),
            WriterAction::Hold | WriterAction::Plain => {}
        }
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "the complete ordered public callback trace is the regression witness"
)]
#[test]
fn public_detached_drop_reenters_same_writer_send_clear_and_freshly_collects() {
    let counts = Arc::new(WriterCounts::default());
    let gate = Arc::new(Gate::new());
    let (writer, mut readers) = rcu::broadcast(1);
    let writer = Rc::new(writer);
    WRITER_CONTEXT.with(|cell| {
        assert!(
            cell.borrow_mut()
                .replace(WriterContext {
                    writer: Rc::clone(&writer),
                })
                .is_none()
        );
    });

    writer.send(WriterPayload::original(
        WriterId::Held,
        WriterAction::Hold,
        &gate,
        &counts,
    ));
    let held = readers.remove(0);
    let held_gate = Arc::clone(&gate);
    let held_thread = thread::spawn(move || {
        let clone = held.recv().expect("held public clone returns");
        held_gate.mark_frame_finished();
        (held, clone)
    });
    gate.wait_entered();
    writer.send(WriterPayload::original(
        WriterId::A,
        WriterAction::DropA,
        &gate,
        &counts,
    ));
    writer.send(WriterPayload::original(
        WriterId::Trigger,
        WriterAction::Plain,
        &gate,
        &counts,
    ));

    assert!(
        !writer.has_data(),
        "the detached A callback's same-writer clear is observable after its finite sends"
    );
    assert_eq!(
        *counts
            .originals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![
            WriterId::A,
            WriterId::Trigger,
            WriterId::B,
            WriterId::C,
            WriterId::D
        ]
    );

    gate.release_and_wait_done();
    let (held, held_clone) = held_thread.join().expect("held reader does not panic");
    drop(held_clone);
    writer.send(WriterPayload::original(
        WriterId::Recovery,
        WriterAction::Plain,
        &gate,
        &counts,
    ));
    assert_eq!(
        *counts
            .originals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![
            WriterId::A,
            WriterId::Trigger,
            WriterId::B,
            WriterId::C,
            WriterId::D,
            WriterId::Held,
        ]
    );
    let recovery = held
        .recv()
        .expect("public reader observes recovery current");
    assert_eq!(recovery.id, WriterId::Recovery);
    drop(recovery);
    writer.clear();
    assert_eq!(
        *counts
            .originals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![
            WriterId::A,
            WriterId::Trigger,
            WriterId::B,
            WriterId::C,
            WriterId::D,
            WriterId::Held,
            WriterId::Recovery,
        ]
    );
    assert_eq!(
        *counts
            .clone_created
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![WriterId::Held, WriterId::Recovery]
    );
    assert_eq!(
        *counts
            .clone_drops
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![WriterId::Held, WriterId::Recovery]
    );
    let context = WRITER_CONTEXT.with(|cell| cell.borrow_mut().take());
    drop(context);
    WRITER_CONTEXT.with(|cell| assert!(cell.borrow().is_none()));
}

struct PanicPayload {
    id: usize,
    original: bool,
    panic_once: Arc<AtomicBool>,
    gate: Option<Arc<Gate>>,
    originals: Arc<Mutex<Vec<usize>>>,
    clone_created: Arc<Mutex<Vec<usize>>>,
    clone_drops: Arc<Mutex<Vec<usize>>>,
}

impl PanicPayload {
    fn original(
        id: usize,
        panic: bool,
        gate: Option<Arc<Gate>>,
        originals: &Arc<Mutex<Vec<usize>>>,
        clone_created: &Arc<Mutex<Vec<usize>>>,
        clone_drops: &Arc<Mutex<Vec<usize>>>,
    ) -> Self {
        Self {
            id,
            original: true,
            panic_once: Arc::new(AtomicBool::new(panic)),
            gate,
            originals: Arc::clone(originals),
            clone_created: Arc::clone(clone_created),
            clone_drops: Arc::clone(clone_drops),
        }
    }
}

impl Clone for PanicPayload {
    fn clone(&self) -> Self {
        if let Some(gate) = &self.gate {
            gate.wait_release();
        }
        self.clone_created
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(self.id);
        Self {
            id: self.id,
            original: false,
            panic_once: Arc::clone(&self.panic_once),
            gate: None,
            originals: Arc::clone(&self.originals),
            clone_created: Arc::clone(&self.clone_created),
            clone_drops: Arc::clone(&self.clone_drops),
        }
    }
}

impl Drop for PanicPayload {
    fn drop(&mut self) {
        if self.original {
            self.originals
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(self.id);
            assert!(
                !self.panic_once.swap(false, Ordering::SeqCst),
                "intentional detached Drop panic"
            );
        } else {
            self.clone_drops
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(self.id);
        }
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "the complete ordered public unwind and recovery trace is the regression witness"
)]
#[test]
fn public_detached_drop_panic_preserves_protected_and_unvisited_originals_for_recovery() {
    let originals = Arc::new(Mutex::new(Vec::new()));
    let clone_created = Arc::new(Mutex::new(Vec::new()));
    let clone_drops = Arc::new(Mutex::new(Vec::new()));
    let gates = [
        Arc::new(Gate::new()),
        Arc::new(Gate::new()),
        Arc::new(Gate::new()),
    ];
    let (writer, mut readers) = rcu::broadcast(3);
    writer.send(PanicPayload::original(
        1,
        true,
        Some(Arc::clone(&gates[0])),
        &originals,
        &clone_created,
        &clone_drops,
    ));
    let first = readers.remove(0);
    let first_gate_for_thread = Arc::clone(&gates[0]);
    let first_thread = thread::spawn(move || {
        let clone = first.recv().expect("first protected clone returns");
        first_gate_for_thread.mark_frame_finished();
        (first, clone)
    });
    gates[0].wait_entered();
    writer.send(PanicPayload::original(
        2,
        false,
        Some(Arc::clone(&gates[1])),
        &originals,
        &clone_created,
        &clone_drops,
    ));
    let second = readers.remove(0);
    let second_gate_for_thread = Arc::clone(&gates[1]);
    let second_thread = thread::spawn(move || {
        let clone = second.recv().expect("second protected clone returns");
        second_gate_for_thread.mark_frame_finished();
        (second, clone)
    });
    gates[1].wait_entered();
    writer.send(PanicPayload::original(
        3,
        false,
        Some(Arc::clone(&gates[2])),
        &originals,
        &clone_created,
        &clone_drops,
    ));
    let third = readers.remove(0);
    let third_gate_for_thread = Arc::clone(&gates[2]);
    let third_thread = thread::spawn(move || {
        let clone = third.recv().expect("third protected clone returns");
        third_gate_for_thread.mark_frame_finished();
        (third, clone)
    });
    gates[2].wait_entered();

    gates[0].release_and_wait_done();
    let (first, first_clone) = first_thread.join().expect("first reader does not panic");
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            writer.send(PanicPayload::original(
                4,
                false,
                None,
                &originals,
                &clone_created,
                &clone_drops,
            ));
        }))
        .is_err()
    );
    assert!(
        writer.has_data(),
        "the later current commits before detached Drop panic"
    );
    let current_four = first
        .recv()
        .expect("returned first reader identifies current 4 after unwind");
    assert_eq!(current_four.id, 4);
    drop(current_four);
    assert_eq!(
        *originals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![1]
    );

    gates[1].release_and_wait_done();
    gates[2].release_and_wait_done();
    let (second, second_clone) = second_thread.join().expect("second reader does not panic");
    let (third, third_clone) = third_thread.join().expect("third reader does not panic");
    drop(first_clone);
    drop(second_clone);
    drop(third_clone);
    writer.clear();
    assert_eq!(
        *originals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![1, 2, 3, 4]
    );
    writer.send(PanicPayload::original(
        5,
        false,
        None,
        &originals,
        &clone_created,
        &clone_drops,
    ));
    let current_five = first
        .recv()
        .expect("public reader identifies recovery current 5");
    assert_eq!(current_five.id, 5);
    drop(current_five);
    // 4 returns and is dropped while readers 2 and 3 remain paused; their
    // public clone frames complete later, before the recovery read of 5.
    assert_eq!(
        *clone_created
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![1, 4, 2, 3, 5]
    );
    // The explicit returned-value drops preserve this causal order as well.
    assert_eq!(
        *clone_drops
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![4, 1, 2, 3, 5]
    );
    writer.clear();
    assert_eq!(
        *originals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![1, 2, 3, 4, 5]
    );
    drop(second);
    drop(third);
}

#[derive(Default)]
struct FinalCounts {
    originals: Mutex<Vec<usize>>,
    clone_created: Mutex<Vec<usize>>,
    clone_drops: Mutex<Vec<usize>>,
}

struct FinalPayload {
    id: usize,
    original: bool,
    panic: bool,
    counts: Arc<FinalCounts>,
    gate: Option<Arc<Gate>>,
}

impl FinalPayload {
    fn original(
        id: usize,
        panic: bool,
        counts: &Arc<FinalCounts>,
        gate: Option<Arc<Gate>>,
    ) -> Self {
        Self {
            id,
            original: true,
            panic,
            counts: Arc::clone(counts),
            gate,
        }
    }
}

impl Clone for FinalPayload {
    fn clone(&self) -> Self {
        if let Some(gate) = &self.gate {
            gate.wait_release();
        }
        self.counts
            .clone_created
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(self.id);
        Self {
            id: self.id,
            original: false,
            panic: false,
            counts: Arc::clone(&self.counts),
            gate: None,
        }
    }
}

impl Drop for FinalPayload {
    fn drop(&mut self) {
        if self.original {
            self.counts
                .originals
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(self.id);
            assert!(!self.panic, "intentional final cleanup panic");
        } else {
            self.counts
                .clone_drops
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(self.id);
        }
    }
}

fn last_handle_final_teardown(panicking_current: bool) {
    let counts = Arc::new(FinalCounts::default());
    let first_gate = Arc::new(Gate::new());
    let second_gate = Arc::new(Gate::new());
    let (writer, mut readers) = rcu::broadcast(2);
    writer.send(FinalPayload::original(
        1,
        !panicking_current,
        &counts,
        Some(Arc::clone(&first_gate)),
    ));

    let first = readers.remove(0);
    let first_gate_for_thread = Arc::clone(&first_gate);
    let first_thread = thread::spawn(move || {
        let value = first.recv().expect("first public clone begins");
        first_gate_for_thread.mark_frame_finished();
        (first, value)
    });
    first_gate.wait_entered();

    writer.send(FinalPayload::original(
        2,
        false,
        &counts,
        Some(Arc::clone(&second_gate)),
    ));
    let second = readers.remove(0);
    let second_gate_for_thread = Arc::clone(&second_gate);
    let second_thread = thread::spawn(move || {
        let value = second.recv().expect("second public clone begins");
        second_gate_for_thread.mark_frame_finished();
        (second, value)
    });
    second_gate.wait_entered();
    writer.send(FinalPayload::original(3, panicking_current, &counts, None));

    // Neither reader has completed its real public Clone frame, so the writer
    // has retained both A and B.  Release both without another writer call;
    // dropping the last public handle below is therefore the only cleanup.
    first_gate.release_and_wait_done();
    second_gate.release_and_wait_done();
    let (first, first_clone) = first_thread.join().expect("first reader does not panic");
    let (second, second_clone) = second_thread.join().expect("second reader does not panic");
    drop(first_clone);
    drop(second_clone);
    assert_eq!(
        *counts
            .clone_created
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![1, 2]
    );
    assert_eq!(
        *counts
            .clone_drops
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![1, 2]
    );
    drop(writer);
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            drop(first);
            drop(second);
        }))
        .is_err()
    );
    assert_eq!(
        *counts
            .originals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![3, 1, 2]
    );
}

#[test]
fn public_last_handle_cleanup_runs_retired_suffix_after_current_panic() {
    last_handle_final_teardown(true);
}

#[test]
fn public_last_handle_cleanup_runs_later_retired_suffix_after_retired_panic() {
    last_handle_final_teardown(false);
}

struct ZstControl {
    entered: [bool; 2],
    released: [bool; 2],
}

static ZST_SERIAL: Mutex<()> = Mutex::new(());
static ZST_CONTROL: Mutex<ZstControl> = Mutex::new(ZstControl {
    entered: [false; 2],
    released: [false; 2],
});
static ZST_READY: Condvar = Condvar::new();
static ZST_CLONES: AtomicUsize = AtomicUsize::new(0);
static ZST_DROPS: AtomicUsize = AtomicUsize::new(0);
static ZST_PANIC_AT: AtomicUsize = AtomicUsize::new(usize::MAX);

// This is deliberately fieldless: the test has no runtime per-instance id to
// rely on.  Its separate publication and destruction counts are logical
// ownership accounting for an actual ZST.
struct CountedZst;

fn reset_zst_control() {
    let mut control = ZST_CONTROL.lock().expect("ZST control is not poisoned");
    *control = ZstControl {
        entered: [false; 2],
        released: [false; 2],
    };
    drop(control);
    ZST_CLONES.store(0, Ordering::SeqCst);
    ZST_DROPS.store(0, Ordering::SeqCst);
    ZST_PANIC_AT.store(usize::MAX, Ordering::SeqCst);
}

fn wait_zst_entered(index: usize) {
    let control = ZST_CONTROL.lock().expect("ZST control is not poisoned");
    drop(
        ZST_READY
            .wait_while(control, |control| !control.entered[index])
            .expect("ZST control is not poisoned"),
    );
}

fn release_zst(index: usize) {
    {
        let mut control = ZST_CONTROL.lock().expect("ZST control is not poisoned");
        control.released[index] = true;
    }
    ZST_READY.notify_all();
}

impl Clone for CountedZst {
    fn clone(&self) -> Self {
        let index = ZST_CLONES.fetch_add(1, Ordering::SeqCst);
        if index < 2 {
            {
                let mut control = ZST_CONTROL.lock().expect("ZST control is not poisoned");
                control.entered[index] = true;
            }
            ZST_READY.notify_all();
            let control = ZST_CONTROL.lock().expect("ZST control is not poisoned");
            drop(
                ZST_READY
                    .wait_while(control, |control| !control.released[index])
                    .expect("ZST control is not poisoned"),
            );
        }
        Self
    }
}

impl Drop for CountedZst {
    fn drop(&mut self) {
        let number = ZST_DROPS.fetch_add(1, Ordering::SeqCst) + 1;
        assert_ne!(
            number,
            ZST_PANIC_AT.load(Ordering::SeqCst),
            "intentional ZST suffix panic"
        );
    }
}

#[test]
fn public_zst_publications_remain_distinct_for_later_collection() {
    let _serial = ZST_SERIAL.lock().expect("ZST test is serialized");
    reset_zst_control();
    let (writer, mut readers) = rcu::broadcast(1);
    writer.send(CountedZst);
    let reader = readers.remove(0);
    let join = thread::spawn(move || {
        let clone = reader.recv().expect("ZST clone returns");
        (reader, clone)
    });
    wait_zst_entered(0);
    writer.send(CountedZst);
    writer.send(CountedZst);
    release_zst(0);
    let (_reader, clone) = join.join().expect("ZST reader does not panic");
    drop(clone);
    writer.clear();
    assert_eq!(ZST_CLONES.load(Ordering::SeqCst), 1);
    assert_eq!(ZST_DROPS.load(Ordering::SeqCst), 4);
}

#[test]
fn public_zst_last_handle_cleanup_keeps_suffix_after_one_panic() {
    let _serial = ZST_SERIAL.lock().expect("ZST test is serialized");
    reset_zst_control();
    let (writer, mut readers) = rcu::broadcast(2);
    writer.send(CountedZst);
    let first = readers.remove(0);
    let first_join = thread::spawn(move || {
        let clone = first.recv().expect("first ZST clone returns");
        (first, clone)
    });
    wait_zst_entered(0);
    writer.send(CountedZst);
    let second = readers.remove(0);
    let second_join = thread::spawn(move || {
        let clone = second.recv().expect("second ZST clone returns");
        (second, clone)
    });
    wait_zst_entered(1);
    writer.send(CountedZst);
    release_zst(0);
    release_zst(1);
    let (first, first_clone) = first_join.join().expect("first ZST reader does not panic");
    let (second, second_clone) = second_join
        .join()
        .expect("second ZST reader does not panic");
    drop(first_clone);
    drop(second_clone);
    // Drops 1 and 2 were returned clones.  Final current C is 3; retired A is
    // 4 and panics; retired B must nevertheless receive the suffix attempt 5.
    ZST_PANIC_AT.store(4, Ordering::SeqCst);
    drop(writer);
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            drop(first);
            drop(second);
        }))
        .is_err()
    );
    assert_eq!(ZST_CLONES.load(Ordering::SeqCst), 2);
    assert_eq!(ZST_DROPS.load(Ordering::SeqCst), 5);
}
