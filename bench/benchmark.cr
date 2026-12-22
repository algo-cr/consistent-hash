require "json"
require "../src/consistent-hash"

# Benchmark suite for ConsistentHash::Ring.
#
# Usage:
#   crystal build --release -Dexecution_context bench/benchmark.cr -o bin/benchmark
#   ./bin/benchmark           # human-readable output
#   ./bin/benchmark --json    # machine-readable JSON output
#   ./bin/benchmark --quick   # reduced iteration count for CI smoke checks

json_output = ARGV.includes?("--json")
quick_mode = ARGV.includes?("--quick")

vnodes = 64
node_counts = [10, 100, 1000]
lookup_iters = quick_mode ? 200_000 : 2_000_000
replica_iters = quick_mode ? 100_000 : 1_000_000
replica_k = 3

key_pool_size = 4096
keys = Array(String).new(key_pool_size) { |i| "tenant-#{i % 64}:stream-#{i % 256}:key-#{i}" }
key_mask = key_pool_size - 1

struct BenchResult
  include JSON::Serializable

  getter name : String
  getter nodes : Int32
  getter vnodes : Int32
  getter iterations : Int32
  getter elapsed_ms : Float64
  getter ops_per_sec : Float64
  getter ns_per_op : Float64

  def initialize(
    @name : String,
    @nodes : Int32,
    @vnodes : Int32,
    @iterations : Int32,
    @elapsed_ms : Float64,
    @ops_per_sec : Float64,
    @ns_per_op : Float64,
  )
  end
end

results = [] of BenchResult
sink = 0_u64

node_counts.each do |n|
  node_ids = Array(String).new(n) { |i| "node-#{i.to_s.rjust(4, '0')}" }
  ring = ConsistentHash::Ring.new(node_ids, vnodes: vnodes)

  # Warmup
  10_000.times do |i|
    sink &+= ring.node_for(keys[i & key_mask]).not_nil!.bytesize.to_u64
  end

  # 1. Single-node lookup throughput (node_for)
  t0 = Time.instant
  i = 0
  while i < lookup_iters
    res = ring.node_for(keys[i & key_mask])
    sink &+= res.not_nil!.bytesize.to_u64
    i += 1
  end
  elapsed = (Time.instant - t0).total_seconds
  ops_sec = lookup_iters.to_f / elapsed
  ns_op = (elapsed * 1_000_000_000.0) / lookup_iters
  results << BenchResult.new(
    name: "lookup_node_for",
    nodes: n,
    vnodes: vnodes,
    iterations: lookup_iters,
    elapsed_ms: (elapsed * 1000.0).round(3),
    ops_per_sec: ops_sec.round(1),
    ns_per_op: ns_op.round(2)
  )

  # 2. Replica lookup throughput (nodes_for, k = 3)
  t0 = Time.instant
  i = 0
  while i < replica_iters
    replicas = ring.nodes_for(keys[i & key_mask], replica_k)
    sink &+= replicas.size.to_u64
    i += 1
  end
  elapsed = (Time.instant - t0).total_seconds
  ops_sec = replica_iters.to_f / elapsed
  ns_op = (elapsed * 1_000_000_000.0) / replica_iters
  results << BenchResult.new(
    name: "lookup_nodes_for_k#{replica_k}",
    nodes: n,
    vnodes: vnodes,
    iterations: replica_iters,
    elapsed_ms: (elapsed * 1000.0).round(3),
    ops_per_sec: ops_sec.round(1),
    ns_per_op: ns_op.round(2)
  )

  # 3. Ring rebuild time
  rebuild_iters = case n
                  when  10 then quick_mode ? 200 : 2_000
                  when 100 then quick_mode ? 40 : 400
                  else          quick_mode ? 5 : 40
                  end

  # Warmup rebuild
  ring.rebuild(node_ids)

  t0 = Time.instant
  rebuild_iters.times do
    ring.rebuild(node_ids)
    sink &+= ring.ring_size.to_u64
  end
  elapsed = (Time.instant - t0).total_seconds
  ops_sec = rebuild_iters.to_f / elapsed
  ns_op = (elapsed * 1_000_000_000.0) / rebuild_iters
  results << BenchResult.new(
    name: "rebuild",
    nodes: n,
    vnodes: vnodes,
    iterations: rebuild_iters,
    elapsed_ms: (elapsed * 1000.0).round(3),
    ops_per_sec: ops_sec.round(1),
    ns_per_op: ns_op.round(2)
  )
end

# Prevent dead-code elimination
raise "impossible" if sink == 0_u64

if json_output
  payload = {
    "shard"      => "consistent-hash",
    "version"    => ConsistentHash::VERSION,
    "crystal"    => Crystal::VERSION,
    "vnodes"     => vnodes,
    "replica_k"  => replica_k,
    "quick_mode" => quick_mode,
    "benchmarks" => results,
  }
  puts payload.to_pretty_json
else
  puts "ConsistentHash::Ring Benchmark (Crystal #{Crystal::VERSION}, vnodes=#{vnodes}, quick=#{quick_mode})"
  puts "-" * 86
  printf "%-22s %8s %12s %14s %12s %12s\n", "Benchmark", "Nodes", "Iterations", "Ops/sec", "ns/op", "Total (ms)"
  puts "-" * 86
  results.each do |r|
    printf "%-22s %8d %12d %14.1f %12.2f %12.3f\n",
      r.name, r.nodes, r.iterations, r.ops_per_sec, r.ns_per_op, r.elapsed_ms
  end
  puts "-" * 86
end
