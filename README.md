# xslot — Cross-Slot

A bidirectional inter-thread communication primitive for Rust.

**Not a channel. Not message passing. A new model.**

Each side owns its slot, writes only to it, and reads the other side's slot without mutating foreign data.

## Principle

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
- **Nobody mutates the other side's data**

## How it differs from channels

| | Channels (mpsc, bichannel) | xslot |
|---|---|---|
| Data | moved through a queue (FIFO) | slot — last value wins |
| Read | consumes (take) | clone, does not mutate the other side |
| Semantics | message passing | shared state with ownership |
| Multiple reads | no, one read per message | yes, clone as many times as needed |

## Two modes

### safe — Mutex (~18-24ns)

Fully safe Rust. No unsafe. The compiler checks everything.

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

### fast — Triple-buffered lock-free (~1-11ns)

Lock-free triple buffer with atomic swaps. Sound under Miri.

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

## Performance

Benchmarked on x86-64, single-threaded, `u64` payload:

| Operation | safe (Mutex) | fast (triple-buffer) | speedup |
|----------|-------------|----------------------|---------|
| `send()` | ~24ns | ~11ns | 2.2x |
| `recv()` (repeat read) | ~18ns | ~1ns | 19x |
| `recv()` (new data) | ~18ns | ~23ns | — |
| **send+recv cycle** | **~44ns** | **~23ns** | **1.9x** |

Fast mode wins on writes (2x) and repeat reads (19x).
Same-thread send+recv is ~23ns for both modes because the
triple-buffer swap dominates; the real advantage shows when
the reader polls without new data.

## API

```rust
// Create a pair
let (a, b) = xslot::safe::link::<TSend, TRecv>();
// or
let (a, b) = xslot::fast::link::<TSend, TRecv>();

// Write to own slot
a.send(value);

// Read the other side's slot (clone, T: Clone)
let data: Option<TRecv> = a.recv();

// Clear own slot
a.clear();

// Is there data in the other side's slot?
let ready: bool = a.has_data();
```

## Roadmap — topologies

Current version: **1:1** (link).

Planned modes:

| Mode | Function | Topology | Description |
|------|----------|----------|-------------|
| **link** | `link()` | 1:1 | Two endpoints, cross-connected |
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
- Speed is critical (<10ns)
- Arenas, ECS, real-time systems

**xslot is NOT a good fit:**
- Need a queue / FIFO (use an SPSC ring buffer)
- Need guaranteed delivery of every message (use a channel)
- Multiple writers to one slot (use MPSC)

## License

Apache-2.0
