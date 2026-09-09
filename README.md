# xslot — Cross-Slot

A family of inter-thread latest-value primitives for Rust.

**Not a channel. Not message passing. A new model.**

`safe::link` and `fast::link` are bidirectional two-slot links: each endpoint
owns one slot, writes only to it, and reads the other slot by cloning its last
published object. `rcu::broadcast` is a one-writer, many-reader broadcast
slot. Reads do not consume or replace the current object; effects, sharing, and
cost of `T::clone()` are defined by `T`.
Protocol progress properties do not bound arbitrary `Clone` or `Drop`
callbacks, which may run user code. In `fast`, the atomic ownership exchange is
separate from that callback work.

| Backend | Topology | Handle mobility | Read model |
|---|---|---|---|
| `safe` | bidirectional 1:1 | With `Send` payloads, endpoints are `Send + Sync`; non-`Send` payloads remain usable locally | clones under a mutex |
| `fast` | bidirectional 1:1 | With `Send` payloads, endpoints are `Send` but not `Sync`; non-`Send` payloads remain usable locally | triple-buffered latest value |
| `rcu` | one writer, many readers | `broadcast` requires `T: Send + Sync`; its writer and readers are `Send` but not `Sync` | atomic publication with per-reader hazards |

In `safe`, `send` and `clear` publish their completed slot state before
dropping a displaced value, so a destructor may publish a newer value before
the outer call returns. `recv` calls `Clone` while holding the source slot
mutex. Recursive same-slot callbacks can block or panic according to `Mutex`
semantics, and callbacks holding different slot locks can form a cross-thread
wait cycle. A panic from `Clone` may poison its source slot mutex according to
`std::sync::Mutex`'s advisory behavior. Whenever a lock reports poison,
xslot panics rather than recovering the guard. A displaced destructor runs
after the writer releases its mutex; its panic propagates after publication
but does not by itself poison that slot.

In `fast`, nested `recv` or `has_data` on the same endpoint panics before
changing reader ownership. A direct `Clone` panic propagates after the read
guard restores that local state. `send` and `clear` publish before dropping a
displaced value, so that destructor may reenter or panic after publication.

In `rcu`, an outer `recv` clears its hazard and active state on every exit,
including a direct `Clone` panic. A nested read returns `None` for an empty
current state, may clone only the outer protected address, and panics rather
than replacing that protection for a different non-null current address; it
preserves the outer hazard. Writer `send` and `clear` commit before retired
value cleanup, whose callbacks may reenter or panic.

## Principle for link backends

```text
  Thread A                        Thread B
 ┌──────────┐                   ┌──────────┐
 │  SlotA   │ ──── reads ────→ │  SlotA   │
 │ (writes) │                   │ (reads)  │
 │          │                   │          │
 │  SlotB   │ ←── reads ────── │  SlotB   │
 │ (reads)  │                   │ (writes) │
 └──────────┘                   └──────────┘
```

- Thread A **writes** to SlotA, **reads** SlotB
- Thread B **writes** to SlotB, **reads** SlotA
- Link reads do not consume or replace the other side's stored object

## How it differs from channels

| | Channels (mpsc, bichannel) | xslot |
|---|---|---|
| Data | moved through a queue (FIFO) | slot — last value wins |
| Read | consumes (take) | clone; xslot does not consume or replace the stored object |
| Semantics | message passing | shared state with ownership |
| Multiple reads | no, one read per message | yes, clone as many times as needed |

## Backends

### safe — Mutex

Contains no unsafe code.

```rust
use xslot::safe;

let (a, b) = safe::link::<String, u64>();

std::thread::spawn(move || {
    b.send(42);
    if let Some(msg) = b.recv() {
        println!("B received: {msg}");
    }
});

a.send("hello".into());
if let Some(val) = a.recv() {
    println!("A received: {val}");
}
```

### rcu — Broadcast

`rcu::broadcast` has one writer and multiple readers. It uses atomic pointer
publication and per-reader hazards; allocation, retrying, collection scans, and
user callbacks are outside any whole-method time or progress promise.

```rust
use xslot::rcu;

let (writer, readers) = rcu::broadcast::<u64>(2);
writer.send(42);

assert_eq!(readers[0].recv(), Some(42));
assert_eq!(readers[1].recv(), Some(42));
```

### fast — Triple-buffered lock-free

Lock-free triple buffer with atomic swaps. With `Send` payloads, each endpoint
is `Send` but not `Sync`; non-`Send` payloads remain usable locally. Nested
`recv` or `has_data` on the same endpoint panics before changing reader
ownership.

```rust
use xslot::fast;

let (a, b) = fast::link::<String, u64>();

std::thread::spawn(move || {
    b.send(42);
    if let Some(msg) = b.recv() {
        println!("B received: {msg}");
    }
});

a.send("hello".into());
if let Some(val) = a.recv() {
    println!("A received: {val}");
}
```

## API

```rust
// Create a pair
let (a, b) = xslot::safe::link::<TSend, TRecv>();
// or
let (a, b) = xslot::fast::link::<TSend, TRecv>();
// `xslot::rcu::broadcast::<T>(readers)` is the broadcast API.

// Write to own slot
a.send(value);

// Read the other side's slot (clone, T: Clone)
let data: Option<TRecv> = a.recv();

// Clear own slot
a.clear();

// Is there data in the other side's slot?
let ready: bool = a.has_data();
```

## Current and planned topologies

Current exports provide `safe::link` and `fast::link` for bidirectional 1:1
links, plus `rcu::broadcast` for one writer and multiple readers. The named
APIs below are future concepts; none is implemented by this section.

Planned named APIs:

| Mode | Function | Topology | Description |
|------|----------|----------|-------------|
| **hub** | `hub()` | 1:N | Center + N clients (orchestration) |
| **star** | `star()` | 1:N broadcast | Center writes, all read |
| **mesh** | `mesh()` | N:M | Everyone sees everyone (choreography) |
| **ring** | `ring()` | chain | Each reads from the previous |

### hub — orchestration (1:N)

```rust,ignore
// Future API
let (center, clients) = xslot::safe::hub::<Cmd, Status>(4);

// center sends commands to each client
center.send_to(0, Cmd::Start);

// each client reads commands and writes status
clients[0].recv();        // reads the command
clients[0].send(Status::Running);

// center reads statuses
center.recv_from(0);      // reads client 0's status
```

### mesh — choreography (N:M)

```rust,ignore
// Future API
let endpoints = xslot::safe::mesh::<Message>(8);

// each writes to its own slot
endpoints[0].send(Message::Hello);

// each reads from any other
endpoints[1].recv_from(0); // reads slot 0
endpoints[2].recv_from(0); // also reads slot 0
```

## When to use

**xslot is a good fit:**
- Bidirectional communication between threads
- Latest value matters more than history (game state, status, config)
- Need to read multiple times without consuming
- Need a latest-value primitive with backend-specific tradeoffs
- Arenas, ECS, real-time systems

**xslot is NOT a good fit:**
- Need a queue / FIFO (use an SPSC ring buffer)
- Need guaranteed delivery of every message (use a channel)
- Multiple writers to one slot (use MPSC)

## License

Apache-2.0
