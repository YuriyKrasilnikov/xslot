use xslot::fast;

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
fn fast_link_distinguishes_payload_none_from_clear() {
    let (a, b) = fast::link::<Option<u64>, u64>();

    a.send(None);
    assert!(b.has_data());
    assert_eq!(b.recv(), Some(None));

    a.clear();
    assert!(!b.has_data());
    assert_eq!(b.recv(), None);
}
