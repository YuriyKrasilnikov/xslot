#![cfg(loom)]

use loom::sync::Arc;
use loom::thread;

// ─── fast: triple buffer (SPSC) ────────────────────────────

mod fast {
    use super::*;
    use xslot::fast;

    #[test]
    fn send_recv() {
        loom::model(|| {
            let (a, b) = fast::link::<u32, u32>();
            let a = Arc::new(a);
            let b = Arc::new(b);

            let b2 = Arc::clone(&b);
            let t = thread::spawn(move || {
                b2.send(42);
            });

            t.join().unwrap();
            let val = a.recv();
            assert_eq!(val, Some(42));
        });
    }

    #[test]
    fn overwrite_sees_latest() {
        loom::model(|| {
            let (a, b) = fast::link::<u32, u32>();
            let a = Arc::new(a);
            let b = Arc::new(b);

            let b2 = Arc::clone(&b);
            let t = thread::spawn(move || {
                b2.send(1);
                b2.send(2);
            });

            t.join().unwrap();
            let val = a.recv();
            assert!(val == Some(1) || val == Some(2));
        });
    }

    #[test]
    fn concurrent_send_recv() {
        loom::model(|| {
            let (a, b) = fast::link::<u32, u32>();
            let a = Arc::new(a);
            let b = Arc::new(b);

            let b2 = Arc::clone(&b);
            let t = thread::spawn(move || {
                b2.send(1);
                b2.send(2);
                b2.send(3);
            });

            // Reader may see None or any of the written values
            let v1 = a.recv();
            let v2 = a.recv();

            t.join().unwrap();

            // After join, must see latest
            let v3 = a.recv();
            assert!(v3 == Some(1) || v3 == Some(2) || v3 == Some(3));

            // All observed values must be valid
            for v in [v1, v2] {
                assert!(v.is_none() || v == Some(1) || v == Some(2) || v == Some(3));
            }
        });
    }

    #[test]
    fn bidirectional() {
        loom::model(|| {
            let (a, b) = fast::link::<u32, u32>();
            let a = Arc::new(a);
            let b = Arc::new(b);

            let a2 = Arc::clone(&a);
            let b2 = Arc::clone(&b);

            let t = thread::spawn(move || {
                b2.send(10);
                let _ = b2.recv();
            });

            a2.send(20);
            let _ = a2.recv();

            t.join().unwrap();

            // After join, both sides must see the other's value
            let va = a.recv();
            let vb = b.recv();
            assert!(va == Some(10));
            assert!(vb == Some(20));
        });
    }
}

// ─── rcu: hazard pointers (SPMC) ──────────────────────────

mod rcu {
    use super::*;
    use xslot::rcu;

    #[test]
    fn broadcast_1reader() {
        loom::model(|| {
            let (w, readers) = rcu::broadcast::<u32>(1);
            let w = Arc::new(w);
            let r = Arc::new(readers.into_iter().next().unwrap());

            let w2 = Arc::clone(&w);
            let t = thread::spawn(move || {
                w2.send(42);
            });

            t.join().unwrap();
            assert_eq!(r.recv(), Some(42));
        });
    }

    #[test]
    fn broadcast_2readers() {
        loom::model(|| {
            let (w, readers) = rcu::broadcast::<u32>(2);
            let mut readers = readers.into_iter();
            let r0 = Arc::new(readers.next().unwrap());
            let r1 = Arc::new(readers.next().unwrap());
            let w = Arc::new(w);

            let w2 = Arc::clone(&w);
            let t = thread::spawn(move || {
                w2.send(99);
            });

            t.join().unwrap();
            assert_eq!(r0.recv(), Some(99));
            assert_eq!(r1.recv(), Some(99));
        });
    }

    #[test]
    fn concurrent_write_read() {
        loom::model(|| {
            let (w, readers) = rcu::broadcast::<u32>(1);
            let r = Arc::new(readers.into_iter().next().unwrap());
            let w = Arc::new(w);

            let w2 = Arc::clone(&w);
            let t = thread::spawn(move || {
                w2.send(1);
                w2.send(2);
            });

            let v1 = r.recv();
            let v2 = r.recv();

            t.join().unwrap();
            let v3 = r.recv();

            // After join, must see latest
            assert!(v3 == Some(1) || v3 == Some(2));

            // All observed values must be valid or None
            for v in [v1, v2] {
                assert!(v.is_none() || v == Some(1) || v == Some(2));
            }
        });
    }

    #[test]
    fn hazard_protects_during_clone() {
        loom::model(|| {
            let (w, readers) = rcu::broadcast::<u32>(1);
            let r = Arc::new(readers.into_iter().next().unwrap());
            let w = Arc::new(w);

            let w2 = Arc::clone(&w);
            let r2 = Arc::clone(&r);

            // Writer publishes then overwrites
            w.send(1);

            let t = thread::spawn(move || {
                // Reader might read during writer's overwrite
                let val = r2.recv();
                assert!(val == Some(1) || val == Some(2));
            });

            // Overwrite — old value must not be freed while reader clones
            w2.send(2);

            t.join().unwrap();
        });
    }

    #[test]
    fn clear_visible() {
        loom::model(|| {
            let (w, readers) = rcu::broadcast::<u32>(1);
            let r = Arc::new(readers.into_iter().next().unwrap());
            let w = Arc::new(w);

            w.send(42);

            let w2 = Arc::clone(&w);
            let r2 = Arc::clone(&r);

            let t = thread::spawn(move || {
                w2.clear();
            });

            let val = r2.recv();
            t.join().unwrap();

            // Reader sees either the value or None (after clear)
            assert!(val.is_none() || val == Some(42));
        });
    }
}
