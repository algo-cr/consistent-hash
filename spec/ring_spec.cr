require "./spec_helper"

describe ConsistentHash::Ring do
  describe "construction, alias, and validation" do
    it "exposes ConsistentHashRing as an alias for Ring" do
      ring = ConsistentHash::ConsistentHashRing.new(["node-a", "node-b"])
      ring.should be_a(ConsistentHash::Ring)
      ring.size.should eq(2)
    end

    it "rejects non-positive vnodes and non-positive weights" do
      expect_raises(ArgumentError) { ConsistentHash::Ring.new(vnodes: 0) }
      expect_raises(ArgumentError) { ConsistentHash::Ring.new(vnodes: -8) }
      expect_raises(ArgumentError) { ConsistentHash::Ring.new({"a" => 0}) }
      expect_raises(ArgumentError) { ConsistentHash::Ring.new({"a" => -2}) }

      ring = ConsistentHash::Ring.new(["node-a"])
      expect_raises(ArgumentError) { ring.add_node("node-b", weight: 0) }
      expect_raises(ArgumentError) { ring.add_node("node-b", weight: -1) }
      expect_raises(ArgumentError) { ring.add_nodes(["node-b"], weight: 0) }
      expect_raises(ArgumentError) { ring.add_nodes({"node-b" => 2, "node-c" => 0}) }
      expect_raises(ArgumentError) { ring.rebuild({"node-b" => 0}) }

      # Failed weighted add_nodes / rebuild must not corrupt existing ring state.
      ring.nodes.should eq(["node-a"])
      ring.size.should eq(1)
    end
  end

  describe "empty and single-node edge cases" do
    it "handles empty rings cleanly across all read and write operations" do
      ring = ConsistentHash::Ring.new
      ring.empty?.should be_true
      ring.size.should eq(0)
      ring.ring_size.should eq(0)
      ring.nodes.should be_empty
      ring.weights.should be_empty
      ring.includes?("missing").should be_false
      ring.weight_of("missing").should be_nil
      ring.node_for("key").should be_nil
      ring.node_for("key".to_slice).should be_nil
      ring.node_for_hash(0_u64).should be_nil
      ring.node_for_hash(UInt64::MAX).should be_nil
      ring.nodes_for("key", 3).should be_empty
      ring.nodes_for("key", 0).should be_empty
      ring.nodes_for("key", -5).should be_empty
      ring.remove_node("missing").should be_false
    end

    it "routes every key to the sole node in a single-node ring and clears cleanly" do
      ring = ConsistentHash::Ring.new(["solo"], vnodes: 16)
      ring.empty?.should be_false
      ring.size.should eq(1)
      ring.ring_size.should eq(16)
      ring.includes?("solo").should be_true
      ring.weight_of("solo").should eq(1)

      [0_u64, 1_u64, UInt64::MAX // 2, UInt64::MAX - 1, UInt64::MAX].each do |h|
        ring.node_for_hash(h).should eq("solo")
        ring.nodes_for_hash(h, 5).should eq(["solo"])
      end

      100.times do |i|
        ring.node_for("k-#{i}").should eq("solo")
        ring.nodes_for("k-#{i}", 3).should eq(["solo"])
      end

      ring.clear
      ring.empty?.should be_true
      ring.size.should eq(0)
      ring.ring_size.should eq(0)
      ring.node_for("k-0").should be_nil
    end

    it "handles long node identifiers exceeding the stack fast-path buffer" do
      long_id = "region-us-east-1-zone-a-" + ("x" * 240)
      ring = ConsistentHash::Ring.new([long_id, "short-node"], vnodes: 32)
      ring.size.should eq(2)
      ring.ring_size.should eq(64)

      seen = Set(String).new
      200.times do |i|
        seen << ring.node_for("key-#{i}").not_nil!
      end
      seen.should eq(Set{long_id, "short-node"})
    end
  end

  describe "determinism and radix index correctness" do
    it "is deterministic regardless of node insertion order" do
      ring_a = ConsistentHash::Ring.new(["node-1", "node-2", "node-3", "node-4"])
      ring_b = ConsistentHash::Ring.new(["node-4", "node-2", "node-1", "node-3"])

      ring_a.ring_size.should eq(4 * ConsistentHash::Ring::DEFAULT_VNODES)
      ring_b.ring_size.should eq(ring_a.ring_size)
      ring_a.nodes.should eq(["node-1", "node-2", "node-3", "node-4"])
      ring_b.nodes.should eq(ring_a.nodes)

      500.times do |i|
        key = "partition-#{i}"
        ring_a.node_for(key).should eq(ring_b.node_for(key))
        ring_a.node_for(key.to_slice).should eq(ring_a.node_for(key))
        ring_a.nodes_for(key, 3).should eq(ring_b.nodes_for(key, 3))
      end
    end

    it "matches exact clockwise lower-bound semantics including wrap-around and boundary hashes" do
      nodes = ["alpha", "beta", "gamma", "delta"]
      vnodes = 16
      ring = ConsistentHash::Ring.new(nodes, vnodes: vnodes)

      # Build reference sorted entries directly from ConsistentHash.murmurhash64a.
      entries = Array(ConsistentHash::Ring::RingEntry).new
      nodes.each do |node_id|
        vnodes.times do |i|
          entries << ConsistentHash::Ring::RingEntry.new(
            ConsistentHash.murmurhash64a("#{node_id}\0vnode:#{i}"),
            node_id
          )
        end
      end
      entries.sort!

      reference_lookup = ->(h : UInt64) do
        found = entries.find { |e| e.hash >= h }
        (found || entries.first).node_id
      end

      # Probe exact entry hashes, entry hashes +/- 1, 0, UInt64::MAX, and radix bucket edges.
      probes = [0_u64, 1_u64, UInt64::MAX - 1, UInt64::MAX]
      entries.each do |e|
        probes << e.hash
        probes << (e.hash - 1_u64) if e.hash > 0_u64
        probes << (e.hash + 1_u64) if e.hash < UInt64::MAX
      end
      1024.times do |b|
        edge = b.to_u64 << 54
        probes << edge
        probes << (edge - 1_u64) if edge > 0_u64
      end

      probes.each do |h|
        ring.node_for_hash(h).should eq(reference_lookup.call(h))
      end
    end
  end

  describe "distinct replica selection (nodes_for)" do
    it "returns up to count distinct physical nodes starting with node_for" do
      nodes = (0...12).map { |i| "node-#{i.to_s.rjust(2, '0')}" }
      ring = ConsistentHash::Ring.new(nodes, vnodes: 64)

      200.times do |i|
        key = "replica-key-#{i}"
        primary = ring.node_for(key).not_nil!

        ring.nodes_for(key, 0).should be_empty
        ring.nodes_for(key, -1).should be_empty

        # Fast path (target <= 8)
        r3 = ring.nodes_for(key, 3)
        r3.size.should eq(3)
        r3.uniq.size.should eq(3)
        r3.first.should eq(primary)

        r8 = ring.nodes_for(key, 8)
        r8.size.should eq(8)
        r8.uniq.size.should eq(8)
        r8.first.should eq(primary)
        r8[0, 3].should eq(r3)

        # Set path (target > 8) and clamping when count > size
        r10 = ring.nodes_for(key, 10)
        r10.size.should eq(10)
        r10.uniq.size.should eq(10)
        r10[0, 8].should eq(r8)

        r_all = ring.nodes_for(key, 50)
        r_all.size.should eq(12)
        r_all.uniq.size.should eq(12)
        r_all[0, 10].should eq(r10)
      end
    end
  end

  describe "distribution balance and standard deviation" do
    it "distributes 20,000 keys evenly across 10 nodes with low relative standard deviation" do
      node_count = 10
      nodes = (0...node_count).map { |i| "worker-#{i}" }
      ring = ConsistentHash::Ring.new(nodes, vnodes: 128)

      total_keys = 20_000
      counts = Hash(String, Int32).new(0)
      total_keys.times do |i|
        target = ring.node_for("tenant-#{i % 50}:partition-#{i}").not_nil!
        counts[target] += 1
      end

      mean = total_keys.to_f / node_count
      variance = nodes.sum { |n| (counts[n] - mean) ** 2 } / node_count
      std_dev = Math.sqrt(variance)
      rel_std_dev = std_dev / mean

      # With 128 vnodes and MurmurHash64A, theoretical relative std dev is ~1/sqrt(128) ≈ 8.8%.
      rel_std_dev.should be < 0.15

      nodes.each do |n|
        share = counts[n].to_f / total_keys
        share.should be > 0.07
        share.should be < 0.13
      end
    end
  end

  describe "minimal key movement invariant" do
    it "moves approximately 1/(N+1) keys when adding a node and 1/N when removing a node" do
      base_nodes = (0...8).map { |i| "shard-#{i}" }
      ring = ConsistentHash::Ring.new(base_nodes, vnodes: 128)

      total_keys = 15_000
      before = Array(String).new(total_keys) { |i| ring.node_for("obj-#{i}").not_nil! }

      # Scale up: 8 -> 9 nodes (ideal movement = 1/9 ≈ 11.1%)
      ring.add_node("shard-8").should be_true
      ring.add_node("shard-8").should be_false # idempotent

      moved_up = 0
      non_new_moves = 0
      total_keys.times do |i|
        after = ring.node_for("obj-#{i}").not_nil!
        if after != before[i]
          moved_up += 1
          non_new_moves += 1 unless after == "shard-8"
        end
      end

      # Strict consistency invariant: adding a node must ONLY move keys onto the new node!
      non_new_moves.should eq(0)

      up_ratio = moved_up.to_f / total_keys
      up_ratio.should be > 0.07
      up_ratio.should be < 0.16

      # Scale down: 9 -> 8 nodes restores 100% identical original mapping
      ring.remove_node("shard-8").should be_true
      ring.remove_node("shard-8").should be_false

      restored_mismatches = 0
      total_keys.times do |i|
        restored_mismatches += 1 if ring.node_for("obj-#{i}").not_nil! != before[i]
      end
      restored_mismatches.should eq(0)

      # Remove an existing node from 8 -> 7 (ideal movement = 1/8 = 12.5%, only keys on removed node move)
      removed = "shard-3"
      ring.remove_node(removed).should be_true
      moved_down = 0
      unexpected_moves = 0
      total_keys.times do |i|
        after = ring.node_for("obj-#{i}").not_nil!
        if before[i] == removed
          after.should_not eq(removed)
          moved_down += 1
        elsif after != before[i]
          unexpected_moves += 1
        end
      end

      unexpected_moves.should eq(0)
      down_ratio = moved_down.to_f / total_keys
      down_ratio.should be > 0.08
      down_ratio.should be < 0.18
    end
  end

  describe "weighted nodes" do
    it "distributes keys proportionally to configured node weights" do
      weights = {"small" => 1, "medium" => 2, "large" => 5}
      ring = ConsistentHash::Ring.new(weights, vnodes: 128)

      ring.size.should eq(3)
      ring.ring_size.should eq((1 + 2 + 5) * 128)
      ring.weight_of("small").should eq(1)
      ring.weight_of("medium").should eq(2)
      ring.weight_of("large").should eq(5)
      ring.weights.should eq(weights)

      total_keys = 24_000
      counts = Hash(String, Int32).new(0)
      total_keys.times do |i|
        counts[ring.node_for("weighted-key-#{i}").not_nil!] += 1
      end

      # Ideal shares: small = 1/8 (0.125), medium = 2/8 (0.250), large = 5/8 (0.625)
      (counts["small"].to_f / total_keys).should be_close(0.125, 0.03)
      (counts["medium"].to_f / total_keys).should be_close(0.250, 0.04)
      (counts["large"].to_f / total_keys).should be_close(0.625, 0.04)
    end

    it "supports dynamic weight updates via add_node and atomic replacement via rebuild / set_nodes" do
      ring = ConsistentHash::Ring.new(vnodes: 64)
      ring.add_node("a", weight: 1).should be_true
      ring.add_node("b", weight: 1).should be_true
      ring.ring_size.should eq(128)

      # Same weight is a no-op
      ring.add_node("a", weight: 1).should be_false

      # Increasing weight updates vnodes and ring_size
      ring.add_node("a", weight: 3).should be_true
      ring.weight_of("a").should eq(3)
      ring.ring_size.should eq(4 * 64)

      # rebuild and set_nodes atomically replace membership
      ring.rebuild(["x", "y", "z"])
      ring.nodes.should eq(["x", "y", "z"])
      ring.ring_size.should eq(3 * 64)
      ring.includes?("a").should be_false

      ring.set_nodes({"p" => 2, "q" => 4})
      ring.nodes.should eq(["p", "q"])
      ring.weight_of("p").should eq(2)
      ring.weight_of("q").should eq(4)
      ring.ring_size.should eq(6 * 64)

      ring.set_nodes([] of String)
      ring.empty?.should be_true
      ring.size.should eq(0)
    end
  end
end
