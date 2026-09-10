# xslot

`xslot` provides latest-value primitives for shared state between threads. It
is not a message queue: a write replaces the previous value, and a read clones
the current value without consuming it. A reader can therefore observe the
same value more than once, and an empty slot is distinct from a slot containing
`None` when the payload type is `Option<T>`.

## Backends and topologies

| API | Shape | Handle mobility |
|---|---|---|
| `safe::link` | one bidirectional 1:1 link | `Send + Sync` with `Send` payloads; otherwise local |
| `fast::link` | one bidirectional 1:1 link | `Send` but not `Sync` with `Send` payloads; otherwise local |
| `safe::hub`, `fast::hub` | one center and `N` independent bidirectional links | inherits the respective link behavior |
| `rcu::broadcast` | one writer and many readers | requires `T: Send + Sync`; handles are `Send` but not `Sync` |
| `rcu::mesh` | `N` peer-addressed publishers with readers for every other publisher | requires `T: Send + Sync`; endpoints are `Send` but not `Sync` |

`safe` uses mutex-protected slots. `fast` uses an atomic triple-buffer
protocol. `rcu` publishes atomically and uses per-reader hazards while
deferring retired-value cleanup. The implementation work around publication,
cloning, scans, and user callbacks does not give a whole-method progress or
time bound.

## Links and hubs

Each link endpoint writes its own slot and reads the other endpoint's slot.
`hub` composes exactly `N` existing links, so it has `2N` slots. The center
keeps a stable endpoint for each peer; it does not broadcast a value or create
an aggregate snapshot.

```rust
use xslot::safe;

let (center, peers) = safe::hub::<u64, &'static str>(2);
assert_eq!(center.len(), 2);
assert!(center.peer(2).is_none());

center.peer(1).expect("peer one").send(7);
assert_eq!(peers[1].recv(), Some(7));
assert_eq!(peers[0].recv(), None); // peer zero is valid but empty

peers[1].send("ready");
assert_eq!(center.peer(1).unwrap().recv(), Some("ready"));
```

`hub(0)` is empty and `hub(1)` is one ordinary link. `Hub::peer(index)`
returns `None` only for an invalid index; `peer(index).unwrap().recv()` returns
`None` for a valid peer whose opposite slot is empty. Membership is fixed for
the returned handles.

## Broadcast and mesh

`rcu::broadcast` is the existing star-shaped mechanism: one writer publishes a
latest value for all of its readers.

```rust
use xslot::rcu;

let (writer, readers) = rcu::broadcast::<u64>(2);
writer.send(42);
assert_eq!(readers[0].recv(), Some(42));
assert_eq!(readers[1].recv(), Some(42));
```

`rcu::mesh` composes one broadcast for every publisher. A mesh endpoint owns
its writer and reader handles by stable publisher identity; `reader` returns a
reference to its retained handle. There are `N`
broadcasts and `N * (N - 1)` readers, with no self-reader. Reordering the
returned vector does not change `id()` or the identities accepted by `reader`.

```rust
use xslot::rcu;

let endpoints = rcu::mesh::<Option<u64>>(3);
let publisher = endpoints.iter().find(|endpoint| endpoint.id() == 0).unwrap();
publisher.writer().send(Some(9));

let receiver = endpoints.iter().find(|endpoint| endpoint.id() == 1).unwrap();
assert_eq!(receiver.participant_count(), 3);
assert_eq!(receiver.reader(0).unwrap().recv(), Some(Some(9)));
assert!(receiver.reader(1).is_none()); // self
assert!(receiver.reader(3).is_none()); // out of range
```

An empty source slot produces `None`; a published `Option::None` produces
`Some(None)`. `mesh(0)` has no endpoints, and `mesh(1)` has one writer with no
readers. The mesh has no reliable-delivery, disconnect, dynamic-membership, or
all-peer atomic-snapshot guarantee.

## Callbacks and latest values

Payload `Clone` and `Drop` implementations can run user code. In `safe`, a
read clones while holding the source mutex; a clone panic can poison that
mutex. In `fast`, nested reads on the same endpoint panic before changing
reader ownership. In `rcu`, nested reads preserve the outer protection and
reject a different non-null current address. Across backends, writes and
clears publish before dropping displaced values, so a callback can observe or
publish a later state before the outer call returns.

These are latest-value APIs, not channels. They do not guarantee that every
intermediate write is observed, and they do not provide a disconnect signal.

## Local verification helpers

The retained nightly harness can be compiled without running a measurement:

```text
cargo +nightly bench --bench speed --no-run
```

One named harness workload can be smoke-run with Cargo's libtest filtering:

```text
cargo +nightly bench --bench speed -- --exact fast_publish_u64
```

These commands are build/execution checks, not numerical performance evidence
or a backend comparison. The size example reports inline public handle sizes,
not slot storage, heap allocation, or process RSS:

```text
cargo run --example sizes
```

## License

Apache-2.0
