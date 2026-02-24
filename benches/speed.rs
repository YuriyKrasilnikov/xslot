#![feature(test)]
extern crate test;

use test::Bencher;

// ─── safe mode ──────────────────────────────────────────

#[bench]
fn safe_send(b: &mut Bencher) {
    let (a, _b) = xslot::safe::link::<u64, u64>();
    let mut i = 0u64;
    b.iter(|| {
        a.send(i);
        i = i.wrapping_add(1);
    });
}

#[bench]
fn safe_recv_cached(b: &mut Bencher) {
    let (a, ep) = xslot::safe::link::<u64, u64>();
    a.send(42);
    b.iter(|| ep.recv());
}

#[bench]
fn safe_send_recv_cycle(b: &mut Bencher) {
    let (a, ep) = xslot::safe::link::<u64, u64>();
    let mut i = 0u64;
    b.iter(|| {
        a.send(i);
        i = i.wrapping_add(1);
        ep.recv()
    });
}

// ─── fast mode ──────────────────────────────────────────

#[bench]
fn fast_send(b: &mut Bencher) {
    let (a, _b) = xslot::fast::link::<u64, u64>();
    let mut i = 0u64;
    b.iter(|| {
        a.send(i);
        i = i.wrapping_add(1);
    });
}

#[bench]
fn fast_recv_cached(b: &mut Bencher) {
    let (a, ep) = xslot::fast::link::<u64, u64>();
    a.send(42);
    // first recv picks up dirty
    let _ = ep.recv();
    b.iter(|| ep.recv());
}

#[bench]
fn fast_recv_new_data(b: &mut Bencher) {
    let (a, ep) = xslot::fast::link::<u64, u64>();
    let mut i = 0u64;
    b.iter(|| {
        a.send(i);
        i = i.wrapping_add(1);
        ep.recv()
    });
}

#[bench]
fn fast_send_recv_cycle(b: &mut Bencher) {
    let (a, ep) = xslot::fast::link::<u64, u64>();
    let mut i = 0u64;
    b.iter(|| {
        a.send(i);
        i = i.wrapping_add(1);
        ep.recv()
    });
}

// ─── rcu mode ──────────────────────────────────────────

#[bench]
fn rcu_send(b: &mut Bencher) {
    let (w, _readers) = xslot::rcu::broadcast::<u64>(1);
    let mut i = 0u64;
    b.iter(|| {
        w.send(i);
        i = i.wrapping_add(1);
    });
}

#[bench]
fn rcu_recv_cached(b: &mut Bencher) {
    let (w, readers) = xslot::rcu::broadcast::<u64>(1);
    w.send(42);
    b.iter(|| readers[0].recv());
}

#[bench]
fn rcu_send_recv_cycle(b: &mut Bencher) {
    let (w, readers) = xslot::rcu::broadcast::<u64>(1);
    let mut i = 0u64;
    b.iter(|| {
        w.send(i);
        i = i.wrapping_add(1);
        readers[0].recv()
    });
}

#[bench]
fn rcu_recv_4readers(b: &mut Bencher) {
    let (w, readers) = xslot::rcu::broadcast::<u64>(4);
    w.send(42);
    b.iter(|| readers[0].recv());
}

#[bench]
fn rcu_send_string(b: &mut Bencher) {
    let (w, _readers) = xslot::rcu::broadcast::<String>(1);
    let mut i = 0u64;
    b.iter(|| {
        w.send(format!("msg-{i}"));
        i = i.wrapping_add(1);
    });
}
