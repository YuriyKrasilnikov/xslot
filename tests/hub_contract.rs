use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;

use xslot::{fast, safe};

struct DropValue(Arc<AtomicUsize>);

impl Drop for DropValue {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

macro_rules! check_hub_contract {
    ($backend:ident) => {{
        let (empty, empty_peers) = $backend::hub::<u8, u8>(0);
        assert!(empty.is_empty());
        assert_eq!(empty.len(), 0);
        assert!(empty.peer(0).is_none());
        assert!(empty_peers.is_empty());

        let (singleton, singleton_peers) = $backend::hub::<u8, u8>(1);
        assert!(!singleton.is_empty());
        assert_eq!(singleton.len(), 1);
        assert!(singleton.peer(1).is_none());
        assert_eq!(singleton.peer(0).expect("valid empty peer").recv(), None);
        assert_eq!(singleton_peers[0].recv(), None);

        let (hub, peers) = $backend::hub::<Option<u8>, Option<u8>>(3);
        for index in 0..3 {
            let value = u8::try_from(index).expect("three indices fit in u8");
            hub.peer(index)
                .expect("independent center endpoint")
                .send(Some(value));
        }
        for (index, peer) in peers.iter().enumerate() {
            let value = u8::try_from(index).expect("three indices fit in u8");
            assert_eq!(peer.recv(), Some(Some(value)));
        }

        for (index, peer) in peers.iter().enumerate() {
            let value = u8::try_from(index).expect("three indices fit in u8");
            peer.send(Some(value + 10));
        }
        for index in 0..3 {
            let value = u8::try_from(index).expect("three indices fit in u8");
            assert_eq!(
                hub.peer(index).expect("independent center endpoint").recv(),
                Some(Some(value + 10))
            );
        }

        hub.peer(1).expect("valid peer").send(None);
        assert_eq!(peers[1].recv(), Some(None));
        hub.peer(1).expect("valid peer").clear();
        assert_eq!(peers[1].recv(), None);
        assert_eq!(peers[0].recv(), Some(Some(0)));
        assert_eq!(peers[2].recv(), Some(Some(2)));

        peers[2].send(None);
        assert_eq!(hub.peer(2).expect("valid peer").recv(), Some(None));
        peers[2].clear();
        assert_eq!(hub.peer(2).expect("valid peer").recv(), None);
        assert_eq!(hub.peer(0).expect("valid peer").recv(), Some(Some(10)));
        assert_eq!(hub.peer(1).expect("valid peer").recv(), Some(Some(11)));
    }};
}

macro_rules! check_local_and_drop_lifecycle {
    ($backend:ident) => {{
        let (hub, peers) = $backend::hub::<Rc<u8>, Rc<u8>>(1);
        hub.peer(0).expect("local peer").send(Rc::new(7));
        assert_eq!(*peers[0].recv().expect("local value"), 7);

        let drops = Arc::new(AtomicUsize::new(0));
        let (hub, mut peers) = $backend::hub::<DropValue, DropValue>(2);
        for index in 0..2 {
            hub.peer(index)
                .expect("valid peer")
                .send(DropValue(Arc::clone(&drops)));
            peers[index].send(DropValue(Arc::clone(&drops)));
        }
        drop(peers.remove(0));
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        drop(peers);
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        drop(hub);
        assert_eq!(drops.load(Ordering::SeqCst), 4);
    }};
}

#[test]
fn safe_hub_preserves_direction_index_and_latest_value_contracts() {
    check_hub_contract!(safe);
    check_local_and_drop_lifecycle!(safe);
}

#[test]
fn fast_hub_preserves_direction_index_and_latest_value_contracts() {
    check_hub_contract!(fast);
    check_local_and_drop_lifecycle!(fast);
}

#[test]
fn safe_hub_is_send_sync_and_can_transfer_to_a_thread() {
    fn require_send_sync<T: Send + Sync>() {}
    require_send_sync::<safe::Hub<u64, u64>>();

    let (hub, peers) = safe::hub::<u64, u64>(1);
    let hub = thread::spawn(move || {
        hub.peer(0).expect("valid peer").send(41);
        hub
    })
    .join()
    .expect("safe hub thread completes");
    assert_eq!(peers[0].recv(), Some(41));
    drop(hub);
}

#[test]
fn fast_hub_is_send_and_can_transfer_to_a_thread() {
    fn require_send<T: Send>() {}
    require_send::<fast::Hub<u64, u64>>();

    let (hub, peers) = fast::hub::<u64, u64>(1);
    let hub = thread::spawn(move || {
        hub.peer(0).expect("valid peer").send(41);
        hub
    })
    .join()
    .expect("fast hub thread completes");
    assert_eq!(peers[0].recv(), Some(41));
    drop(hub);
}
