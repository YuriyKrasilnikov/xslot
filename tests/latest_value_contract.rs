use xslot::{fast, rcu, safe};

#[test]
fn safe_link_is_bidirectional_latest_state() {
    let (a, b) = safe::link::<&'static str, u64>();

    assert!(!a.has_data());
    assert!(!b.has_data());
    assert_eq!(a.recv(), None);
    assert_eq!(b.recv(), None);

    a.send("first");
    assert!(!a.has_data());
    assert!(b.has_data());
    assert_eq!(b.recv(), Some("first"));
    assert_eq!(b.recv(), Some("first"));

    a.send("second");
    a.send("third");
    assert_eq!(b.recv(), Some("third"));

    b.send(10);
    b.send(20);
    assert!(a.has_data());
    assert_eq!(a.recv(), Some(20));
    assert_eq!(b.recv(), Some("third"));

    a.clear();
    assert_eq!(b.recv(), None);
    assert_eq!(a.recv(), Some(20));

    b.clear();
    assert_eq!(a.recv(), None);
}

#[test]
fn fast_link_is_bidirectional_latest_state() {
    let (a, b) = fast::link::<&'static str, u64>();

    assert!(!a.has_data());
    assert!(!b.has_data());
    assert_eq!(a.recv(), None);
    assert_eq!(b.recv(), None);

    a.send("first");
    assert!(!a.has_data());
    assert!(b.has_data());
    assert_eq!(b.recv(), Some("first"));
    assert_eq!(b.recv(), Some("first"));

    a.send("second");
    a.send("third");
    assert_eq!(b.recv(), Some("third"));

    b.send(10);
    b.send(20);
    assert!(a.has_data());
    assert_eq!(a.recv(), Some(20));
    assert_eq!(b.recv(), Some("third"));

    a.clear();
    assert_eq!(b.recv(), None);
    assert_eq!(a.recv(), Some(20));

    b.clear();
    assert_eq!(a.recv(), None);
}

#[test]
fn link_distinguishes_payload_none_from_clear() {
    let (safe_a, safe_b) = safe::link::<Option<u64>, u64>();
    safe_a.send(None);
    assert!(safe_b.has_data());
    assert_eq!(safe_b.recv(), Some(None));
    safe_a.clear();
    assert!(!safe_b.has_data());
    assert_eq!(safe_b.recv(), None);

    let (fast_a, fast_b) = fast::link::<Option<u64>, u64>();
    fast_a.send(None);
    assert!(fast_b.has_data());
    assert_eq!(fast_b.recv(), Some(None));
    fast_a.clear();
    assert!(!fast_b.has_data());
    assert_eq!(fast_b.recv(), None);
}

#[test]
fn rcu_broadcast_is_latest_state_for_all_readers() {
    let (writer, readers) = rcu::broadcast::<u64>(3);

    assert!(!writer.has_data());
    for reader in &readers {
        assert!(!reader.has_data());
        assert_eq!(reader.recv(), None);
    }

    writer.send(1);
    writer.send(2);
    writer.send(3);

    assert!(writer.has_data());
    for reader in &readers {
        assert!(reader.has_data());
        assert_eq!(reader.recv(), Some(3));
        assert_eq!(reader.recv(), Some(3));
    }

    writer.clear();

    assert!(!writer.has_data());
    for reader in &readers {
        assert!(!reader.has_data());
        assert_eq!(reader.recv(), None);
    }
}

#[test]
fn rcu_distinguishes_payload_none_from_clear() {
    let (writer, readers) = rcu::broadcast::<Option<u64>>(2);

    writer.send(None);
    assert!(writer.has_data());
    for reader in &readers {
        assert!(reader.has_data());
        assert_eq!(reader.recv(), Some(None));
    }

    writer.clear();
    assert!(!writer.has_data());
    for reader in &readers {
        assert!(!reader.has_data());
        assert_eq!(reader.recv(), None);
    }
}
