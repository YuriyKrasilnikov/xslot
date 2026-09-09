#![feature(test)]
extern crate test;

use std::hint::black_box;
use test::Bencher;

// ─── safe mode ──────────────────────────────────────────

#[bench]
fn safe_publish_u64(b: &mut Bencher) {
    let (sender, _peer) = xslot::safe::link::<u64, u64>();
    let mut value = 0_u64;
    b.iter(|| {
        sender.send(black_box(value));
        value = value.wrapping_add(1);
    });
}

#[bench]
fn safe_recv_cached_u64(b: &mut Bencher) {
    let (sender, receiver) = xslot::safe::link::<u64, u64>();
    sender.send(black_box(42));
    b.iter(|| black_box(receiver.recv()));
}

#[bench]
fn safe_publish_and_recv_u64(b: &mut Bencher) {
    let (sender, receiver) = xslot::safe::link::<u64, u64>();
    let mut value = 0_u64;
    b.iter(|| {
        sender.send(black_box(value));
        value = value.wrapping_add(1);
        black_box(receiver.recv())
    });
}

// ─── fast mode ──────────────────────────────────────────

#[bench]
fn fast_publish_u64(b: &mut Bencher) {
    let (sender, _peer) = xslot::fast::link::<u64, u64>();
    let mut value = 0_u64;
    b.iter(|| {
        sender.send(black_box(value));
        value = value.wrapping_add(1);
    });
}

#[bench]
fn fast_recv_cached_u64(b: &mut Bencher) {
    let (sender, receiver) = xslot::fast::link::<u64, u64>();
    sender.send(black_box(42));
    black_box(receiver.recv());
    b.iter(|| black_box(receiver.recv()));
}

#[bench]
fn fast_publish_and_recv_u64(b: &mut Bencher) {
    let (sender, receiver) = xslot::fast::link::<u64, u64>();
    let mut value = 0_u64;
    b.iter(|| {
        sender.send(black_box(value));
        value = value.wrapping_add(1);
        black_box(receiver.recv())
    });
}

// ─── rcu mode ───────────────────────────────────────────

#[bench]
fn rcu_publish_u64(b: &mut Bencher) {
    let (writer, _readers) = xslot::rcu::broadcast::<u64>(1);
    let mut value = 0_u64;
    b.iter(|| {
        writer.send(black_box(value));
        value = value.wrapping_add(1);
    });
}

#[bench]
fn rcu_recv_cached_u64(b: &mut Bencher) {
    let (writer, readers) = xslot::rcu::broadcast::<u64>(1);
    writer.send(black_box(42));
    b.iter(|| black_box(readers[0].recv()));
}

#[bench]
fn rcu_publish_and_recv_u64(b: &mut Bencher) {
    let (writer, readers) = xslot::rcu::broadcast::<u64>(1);
    let mut value = 0_u64;
    b.iter(|| {
        writer.send(black_box(value));
        value = value.wrapping_add(1);
        black_box(readers[0].recv())
    });
}

#[bench]
fn rcu_recv_cached_one_active_of_four_registered_readers_u64(b: &mut Bencher) {
    let (writer, readers) = xslot::rcu::broadcast::<u64>(4);
    writer.send(black_box(42));
    let active_reader = &readers[0];
    b.iter(|| black_box(active_reader.recv()));
}

#[bench]
fn rcu_publish_formatted_string_allocating(b: &mut Bencher) {
    let (writer, _readers) = xslot::rcu::broadcast::<String>(1);
    let mut value = 0_u64;
    b.iter(|| {
        writer.send(black_box(format!("message-{value}")));
        value = value.wrapping_add(1);
    });
}
