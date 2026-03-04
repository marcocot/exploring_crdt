# crdt_tutorial

A small project to get hands-on with CRDTs (Conflict-free Replicated Data Types). CRDTs are data structures that multiple nodes can edit independently, even offline, and then merge back together with the guarantee that everyone ends up in the same state — no coordination, no conflict resolution logic, no locking. They're at the core of tools like Figma, Redis CRDB, and a bunch of collaborative editors.

This repo implements two CRDTs from scratch in Rust and wires them up over TCP: two terminal clients connect to a relay server and edit the same text document concurrently. You can watch them converge in real time.

This project implements two CRDTs:

- **G-Counter** — a grow-only distributed counter. Each replica tracks its own count; the total is the sum. Merge = element-wise max. Dead simple, good warm-up.

- **RGA** (Replicated Growable Array) — the interesting one. It's a sequence CRDT for text. Every character gets a globally unique ID (replica + sequence number). When two users insert at the same position concurrently, IDs break the tie deterministically. Deletes are tombstones so that late-arriving inserts still know where to land.

## How it works

```
┌──────────┐     TCP      ┌──────────┐     TCP      ┌──────────┐
│ Client A ├─────────────►│  Server  │◄─────────────┤ Client B │
│ (Replica)│◄─────────────┤ (Relay)  ├─────────────►│ (Replica)│
└──────────┘              └──────────┘              └──────────┘
```

The server is dumb on purpose — it just relays operations and keeps an op log so new clients can catch up. All the conflict resolution happens on the clients. That's the whole point of CRDTs: you don't need a smart server.

Messages are newline-delimited JSON over TCP. Nothing fancy.

## Try it

You need three terminals.

```bash
# terminal 1: start the server
cargo run -- server --port 4000

# terminal 2: first client
cargo run -- client --addr 127.0.0.1:4000

# terminal 3: second client
cargo run -- client --addr 127.0.0.1:4000
```

Then type commands in the clients:

```
> insert 0 H
> insert 1 i
> text
Document: "Hi" (length: 2)
> incr
> counter
Counter value: 1
```

The other client sees changes in real time. Full command list:

```
insert <pos> <char>    insert a character
delete <pos>           delete a character (tombstone)
incr                   bump the shared counter
text                   print current document
counter                print counter value
quit                   disconnect
```

## Want to go deeper?

- Shapiro et al., [A comprehensive study of CRDTs](https://hal.inria.fr/inria-00555588) — the foundational survey
- Kleppmann, [CRDTs: The Hard Parts](https://martin.kleppmann.com/2020/07/06/crdt-hard-parts-hydra.html) — where the simple model breaks down
