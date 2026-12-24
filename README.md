# consistent-hash

High-throughput, zero-dependency consistent hash ring for Crystal backed by **MurmurHash64A**, configurable weighted virtual nodes, lock-free immutable snapshots, and an **adaptive 10/12/14-bit radix lookup index**.

## Features

- **Zero third-party dependencies** — uses only Crystal stdlib (`atomic`, `sync`).
- **MurmurHash64A** (`ConsistentHash.murmurhash64a`) — zero-allocation 64-bit full-avalanche hashing over `String` or `Bytes`.
- **Adaptive 10/12/14-bit radix index** — scales its directory automatically (1,024 buckets for `<= 1,024` vnodes, 4,096 for `<= 8,192`, 16,384 for `> 8,192`) to narrow binary search to ~1–4 entries per bucket for near-O(1) lookups even at 1,000+ nodes.
- **Lock-free read path** — lookups (`node_for`, `nodes_for`, `size`, `ring_size`, `empty?`) perform an atomic acquire load of an immutable snapshot; mutations synchronize via `Sync::RWLock` and publish atomically with release semantics.
- **Weighted virtual nodes** — assign heterogeneous capacity via `add_node(id, weight: 2)` or weighted hashes (`{"node-a" => 1, "node-b" => 4}`).
- **Distinct replica routing** — `nodes_for(key, count)` walks clockwise to return up to `count` distinct physical nodes for replication and failover.
- **Multi-threading ready** — tested under both standard single-threaded and `-Dexecution_context` runtimes.

## Installation

Add the dependency to your `shard.yml`:

```yaml
dependencies:
  consistent-hash:
    github: algo-cr/consistent-hash
    version: ~> 1.0.0
```

Run `shards install`.

## Usage

```crystal
require "consistent-hash"

# Create a ring (default: 64 virtual nodes per unit weight)
ring = ConsistentHash::Ring.new(["node-0", "node-1", "node-2"], vnodes: 128)

# Primary owner lookup (lock-free)
owner = ring.node_for("user:42:session") # => "node-1"

# Distinct replica lookup for replication factor 3 (lock-free)
replicas = ring.nodes_for("user:42:session", 3) # => ["node-1", "node-2", "node-0"]

# Add or remove nodes incrementally
ring.add_node("node-3")
ring.add_node("node-heavy", weight: 4)
ring.remove_node("node-0")

# Atomically replace ring membership (built outside the write lock)
ring.set_nodes({"us-east-1a" => 2, "us-east-1b" => 2, "us-east-1c" => 1})

# Direct MurmurHash64A hashing
digest = ConsistentHash.murmurhash64a("my-key")
seeded = ConsistentHash.murmurhash64a("my-key", seed: 0_u64)
```

`ConsistentHash::ConsistentHashRing` is also provided as an ergonomic alias for `ConsistentHash::Ring`.

## API Overview

| Method | Description |
| --- | --- |
| `ConsistentHash.murmurhash64a(key, seed = DEFAULT_SEED)` | Zero-allocation 64-bit MurmurHash64A over `String` or `Bytes`. |
| `Ring.new(nodes = [] of String, vnodes = 64)` | Initialize a ring with unweighted nodes. |
| `Ring.new(weighted_nodes : Hash(String, Int32), vnodes = 64)` | Initialize a ring with weighted nodes. |
| `add_node(id, weight = 1)` | Add a node or update its weight (`true` if changed, `false` if unchanged). |
| `add_nodes(ids, weight = 1)` / `add_nodes(weighted_nodes)` | Batch-add nodes and sort/publish once. |
| `remove_node(id)` | Remove a node and all of its virtual nodes. |
| `rebuild(nodes)` / `set_nodes(nodes)` | Atomically rebuild and swap the ring snapshot outside the write lock. |
| `clear` | Atomically remove all nodes. |
| `node_for(key)` / `node_for_hash(u64)` | Lock-free primary node lookup. |
| `nodes_for(key, count)` / `nodes_for_hash(u64, count)` | Lock-free clockwise lookup of up to `count` distinct physical nodes. |
| `size` / `ring_size` / `empty?` | Lock-free ring counts and emptiness check. |
| `nodes` / `weights` / `includes?(id)` / `weight_of(id)` | Read-locked membership inspection. |

## Testing & Benchmarks

```bash
# Format check
crystal tool format --check src spec bench

# Run specs (standard & execution_context)
crystal spec --verbose
crystal spec -Dexecution_context --verbose

# Run release benchmarks
crystal build --release -Dexecution_context bench/benchmark.cr -o bin/benchmark
./bin/benchmark
./bin/benchmark --json
```

### Sample Benchmark Results

Measured with `crystal build --release -Dexecution_context` (Crystal 1.22.3, `vnodes=64`, Apple Silicon):

| Benchmark | Nodes | Ops/sec | ns/op |
| --- | ---: | ---: | ---: |
| `lookup_node_for` | 10 | ~275M | ~3.6 ns |
| `lookup_node_for` | 100 | ~195M | ~5.1 ns |
| `lookup_node_for` | 1,000 | ~73M | ~13.8 ns |
| `lookup_nodes_for_k3` | 10–1,000 | ~16–20M | ~50–62 ns |
| `rebuild` | 10 | ~39K | ~25.5 µs |
| `rebuild` | 100 | ~2.9K | ~349 µs |
| `rebuild` | 1,000 | ~224 | ~4.46 ms |

## License

MIT License — see [LICENSE](LICENSE).
