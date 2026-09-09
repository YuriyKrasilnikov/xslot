use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use xslot::rcu::{MeshEndpoint, mesh};

fn endpoint<T: Send + Sync>(endpoints: &[MeshEndpoint<T>], id: usize) -> &MeshEndpoint<T> {
    endpoints
        .iter()
        .find(|endpoint| endpoint.id() == id)
        .expect("every construction identity is present")
}

#[test]
fn incidence_matches_the_independent_expected_matrix() {
    const PARTICIPANTS: usize = 4;
    let endpoints = mesh::<u64>(PARTICIPANTS);

    assert_eq!(endpoints.len(), PARTICIPANTS);
    for receiver_id in 0..PARTICIPANTS {
        let receiver = endpoint(&endpoints, receiver_id);
        assert_eq!(receiver.participant_count(), PARTICIPANTS);
        for source_id in 0..PARTICIPANTS {
            assert_eq!(
                receiver.reader(source_id).is_some(),
                source_id != receiver_id,
                "reader {receiver_id} must have exactly the non-self source {source_id}"
            );
        }
    }
}

#[test]
fn each_writer_reaches_exactly_its_other_participants() {
    const PARTICIPANTS: usize = 3;
    let endpoints = mesh::<u64>(PARTICIPANTS);

    for source_id in 0..PARTICIPANTS {
        endpoint(&endpoints, source_id)
            .writer()
            .send(100 + source_id as u64);
    }

    for receiver_id in 0..PARTICIPANTS {
        let receiver = endpoint(&endpoints, receiver_id);
        assert!(receiver.reader(receiver_id).is_none());
        assert!(receiver.reader(PARTICIPANTS).is_none());
        for source_id in 0..PARTICIPANTS {
            if source_id != receiver_id {
                assert_eq!(
                    receiver.reader(source_id).unwrap().recv(),
                    Some(100 + source_id as u64)
                );
            }
        }
    }
}

#[test]
fn readers_distinguish_empty_from_a_published_none_and_clear() {
    let endpoints = mesh::<Option<u64>>(2);
    let writer = endpoint(&endpoints, 0).writer();
    let reader = endpoint(&endpoints, 1).reader(0).unwrap();

    assert_eq!(reader.recv(), None);
    writer.send(None);
    assert_eq!(reader.recv(), Some(None));
    writer.clear();
    assert_eq!(reader.recv(), None);
}

#[test]
fn zero_and_singleton_meshes_have_the_declared_shapes() {
    assert!(mesh::<u64>(0).is_empty());

    let endpoints = mesh::<u64>(1);
    assert_eq!(endpoints.len(), 1);
    assert_eq!(endpoints[0].id(), 0);
    assert_eq!(endpoints[0].participant_count(), 1);
    assert!(endpoints[0].reader(0).is_none());
    assert!(endpoints[0].reader(1).is_none());
}

#[test]
fn outer_vec_reordering_does_not_change_peer_identity() {
    let mut endpoints = mesh::<u64>(3);
    endpoints.swap(0, 2);

    endpoint(&endpoints, 2).writer().send(22);
    assert_eq!(endpoint(&endpoints, 0).reader(2).unwrap().recv(), Some(22));
    assert_eq!(endpoint(&endpoints, 1).reader(2).unwrap().recv(), Some(22));
    assert!(endpoint(&endpoints, 2).reader(2).is_none());
}

#[test]
fn endpoints_move_between_threads_without_sharing_handles() {
    let mut endpoints = mesh::<u64>(2);
    let local = endpoints.remove(0);
    let moved = endpoints.remove(0);

    let moved = thread::spawn(move || {
        assert_eq!(moved.id(), 1);
        moved.writer().send(9);
        moved
    })
    .join()
    .unwrap();

    assert_eq!(local.reader(moved.id()).unwrap().recv(), Some(9));
}

#[test]
fn peer_slots_are_independent() {
    let endpoints = mesh::<u64>(3);
    endpoint(&endpoints, 0).writer().send(10);
    endpoint(&endpoints, 1).writer().send(20);

    let receiver = endpoint(&endpoints, 2);
    assert_eq!(receiver.reader(0).unwrap().recv(), Some(10));
    assert_eq!(receiver.reader(1).unwrap().recv(), Some(20));
}

struct DropProbe(Arc<AtomicUsize>);

impl Drop for DropProbe {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn partial_endpoint_drop_preserves_the_remaining_reader_owner() {
    let drops = Arc::new(AtomicUsize::new(0));
    let mut endpoints = mesh::<DropProbe>(2);
    endpoints[0].writer().send(DropProbe(Arc::clone(&drops)));

    drop(endpoints.swap_remove(0));
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    drop(endpoints);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}
