# raft-kvs

A replicated key-value store on a from-scratch implementation of [Raft](https://raft.github.io/raft.pdf), written in Go with gRPC between nodes and clients.

- Leader election with pre-vote and check-quorum
- Log replication with pipelining, batching and fast conflict backtracking
- Checksummed write-ahead log, snapshots, log compaction, `InstallSnapshot`
- `get`, `put`, `append`, `cas`, `delete` with exactly-once writes across retries
- Linearizable reads through the log, or under a [leader lease](docs/design-note.md)
- Deterministic fault-injection simulator with its own linearizability checker

## Run it

Needs Go 1.26 or newer. Start three servers, each in its own terminal:

```bash
go run ./cmd/raftkv -id 1
```

```bash
go run ./cmd/raftkv -id 2
```

```bash
go run ./cmd/raftkv -id 3
```

Then:

```bash
go run ./cmd/raftkvctl put greeting hello
```

```bash
go run ./cmd/raftkvctl get greeting
```

```bash
go run ./cmd/raftkvctl status
```

Server flags: `-cluster`, `-data`, `-election`, `-snapshot-entries`, `-lease-reads`. All servers must use the same `-election` value.

## Layout

| Path | Contents |
|---|---|
| `raft/` | Consensus core: a single-threaded state machine with no I/O and no clock |
| `storage/` | Write-ahead log and snapshot files |
| `kv/` | State machine and client sessions |
| `replica/` | Joins the three above; shared by the server and the simulator |
| `server/`, `client/` | gRPC service, peer transport, retrying client |
| `sim/`, `linearize/` | Fault injection and history checking |
| `cmd/` | `raftkv`, `raftkvctl`, `chaos`, `bench` |

The core takes the current time as an argument and hands back what to persist, send and apply. The server drives it with the monotonic clock; the simulator drives the same code with virtual, skewed clocks, so a failing run replays exactly from its seed.

## Testing

```bash
go test ./...
```

```bash
go run ./cmd/chaos -runs 10000
```

Each run simulates a 3 or 5 node cluster and four clients under message loss, duplication and reordering, symmetric and one-way partitions, crashes (including during a disk write), process pauses and clock drift. It checks that each term has at most one leader, that no log index ever applies two different entries, that the client history is linearizable, and that clients make progress once faults stop. Half the runs use lease reads.

10,000 seeds, all passing:

| | |
|---|---|
| Client operations completed | 2,697,428 |
| Elections won | 63,627 |
| Node crashes | 73,633 |
| Partitions | 76,934 |
| Process pauses | 49,227 |
| Snapshots taken or installed | 317,018 |
| Lease reads | 646,131 |

### What the harness does and does not catch

Passing runs mean little unless broken code fails them, so I broke it on purpose:

| Injected fault | Result |
|---|---|
| Write deduplication removed | caught in 9,477 of 10,000 runs |
| Lease 5x the election timeout | caught in 71 |
| Lease 2x the election timeout | caught in 5 |
| Lease 1.05x or 1.3x the election timeout | **not caught** |
| Vote refusal removed | **not caught** by random runs; a unit test covers it |
| Old-term entries committed by counting replicas | **not caught** by random runs; a unit test covers it |

The last three need narrow timing that random faults rarely produce.

The simulator uses in-memory storage and its own network. The file-backed log and the gRPC transport are covered by separate tests (torn writes, full-cluster restart, catch-up by snapshot).

## Performance

```bash
go run ./cmd/bench
```

```bash
go run ./cmd/bench -nosync
```

Read-only, 1,000 keys, 128-byte values, median of three 5-second trials. Three nodes in one process on an Apple M5 laptop (macOS 26, on battery), over loopback gRPC and sharing one disk.

With fsync (the durable configuration):

| Clients | Log reads/s | p99 | Lease reads/s | p99 | Speedup |
|---:|---:|---:|---:|---:|---:|
| 1 | 97 | 14 ms | 25,602 | 95 µs | 263x |
| 16 | 633 | 46 ms | 76,932 | 734 µs | 122x |
| 64 | 2,731 | 37 ms | 87,127 | 2.6 ms | 32x |
| 256 | 9,966 | 39 ms | 107,536 | 7.9 ms | 11x |

Without fsync (protocol and network cost only; not safe for real data):

| Clients | Log reads/s | p99 | Lease reads/s | p99 | Speedup |
|---:|---:|---:|---:|---:|---:|
| 1 | 4,445 | 707 µs | 16,504 | 125 µs | 3.7x |
| 16 | 16,446 | 3.2 ms | 79,408 | 723 µs | 4.8x |
| 64 | 29,724 | 5.4 ms | 91,511 | 2.6 ms | 3.1x |
| 256 | 37,180 | 14 ms | 105,746 | 8.1 ms | 2.8x |

A durable flush on macOS takes several milliseconds, so the first table will look very different on a server with fast, power-loss-protected storage. All nodes on one machine also means no real network latency.

## Limitations

- Fixed membership; no reconfiguration or leadership transfer.
- No authentication or TLS. Run it only on a trusted network.
- Snapshots are sent as a single message and copy the whole store.
- Client sessions are never expired.
- Lease reads assume bounded clock drift; see the [design note](docs/design-note.md).
