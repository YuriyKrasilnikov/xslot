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
