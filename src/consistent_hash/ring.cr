require "atomic"
require "sync"

module ConsistentHash
  # High-throughput consistent hash ring with configurable virtual nodes (vnodes),
  # optional per-node weights, lock-free immutable read snapshots, and a 10-bit
  # radix index for cache-friendly O(1)-like lookups.
  #
  # Reads (`node_for`, `nodes_for`, `size`, `ring_size`, `empty?`) are completely
  # lock-free via atomic acquire loads of an immutable snapshot. Topology updates
  # (`add_node`, `add_nodes`, `remove_node`, `rebuild`, `set_nodes`, `clear`) are
  # serialized with `Sync::RWLock` and publish a new snapshot with release semantics.
  class Ring
    DEFAULT_VNODES = 64

    private RADIX_BITS  = 10
    private RADIX_SIZE  = 1 << RADIX_BITS # 1024 buckets (~4 KB, fits in L1 cache)
    private RADIX_SHIFT = 64 - RADIX_BITS

    # Single virtual-node entry on the sorted 64-bit hash ring.
    struct RingEntry
      include Comparable(RingEntry)

      getter hash : UInt64
      getter node_id : String

      def initialize(@hash : UInt64, @node_id : String)
      end

      def <=>(other : RingEntry) : Int32
        cmp = @hash <=> other.hash
        return cmp unless cmp == 0
        @node_id <=> other.node_id
      end
    end

    # Immutable read-only ring snapshot published atomically for lock-free lookups.
    # Parallel arrays (`hashes` and `nodes`) maximize cache density during search,
    # and `buckets` narrows binary search to ~ring_size/1024 entries.
    private class RingSnapshot
      getter hashes : Array(UInt64)
      getter nodes : Array(String)
      getter node_count : Int32
      @buckets : StaticArray(Int32, 1025)

      EMPTY = RingSnapshot.new([] of RingEntry, 0)

      def initialize(ring : Array(RingEntry), @node_count : Int32)
        len = ring.size
        @hashes = Array(UInt64).new(len)
        @nodes = Array(String).new(len)
        ring.each do |entry|
          @hashes << entry.hash
          @nodes << entry.node_id
        end

        @buckets = StaticArray(Int32, 1025).new(len)
        if len > 0
          hashes_ptr = @hashes.to_unsafe
          buckets_ptr = @buckets.to_unsafe
          idx = 0
          b = 0
          while b < RADIX_SIZE
            while idx < len && (hashes_ptr[idx] >> RADIX_SHIFT).to_i32 < b
              idx += 1
            end
            buckets_ptr[b] = idx
            b += 1
          end
          buckets_ptr[RADIX_SIZE] = len
        else
          @buckets.to_slice.fill(0)
        end
      end

      @[AlwaysInline]
      def empty? : Bool
        @hashes.empty?
      end

      @[AlwaysInline]
      def find_index(key_hash : UInt64) : Int32
        len = @hashes.size
        return -1 if len == 0
        b = (key_hash >> RADIX_SHIFT).to_i32
        buckets_ptr = @buckets.to_unsafe
        lo = buckets_ptr[b]
        hi = buckets_ptr[b + 1]
        ptr = @hashes.to_unsafe
        while lo < hi
          mid = (lo + hi) >> 1
          if ptr[mid] < key_hash
            lo = mid + 1
          else
            hi = mid
          end
        end
        lo == len ? 0 : lo
      end
    end

    # Base virtual nodes per unit weight.
    getter vnodes : Int32

    @lock : Sync::RWLock
    @nodes : Hash(String, Int32)
    @ring : Array(RingEntry)
    @snapshot : Atomic(RingSnapshot)

    # Creates a new ring with optional initial unweighted nodes.
    def initialize(nodes : Enumerable(String) = [] of String, @vnodes : Int32 = DEFAULT_VNODES)
      raise ArgumentError.new("vnodes must be positive, got #{@vnodes}") if @vnodes <= 0
      @lock = Sync::RWLock.new
      @nodes = Hash(String, Int32).new
      @ring = [] of RingEntry
      @snapshot = Atomic(RingSnapshot).new(RingSnapshot::EMPTY)
      add_nodes(nodes)
    end

    # Creates a new ring with initial weighted nodes (`node_id => weight`).
    def initialize(weighted_nodes : Hash(String, Int32), @vnodes : Int32 = DEFAULT_VNODES)
      raise ArgumentError.new("vnodes must be positive, got #{@vnodes}") if @vnodes <= 0
      @lock = Sync::RWLock.new
      @nodes = Hash(String, Int32).new
      @ring = [] of RingEntry
      @snapshot = Atomic(RingSnapshot).new(RingSnapshot::EMPTY)
      add_nodes(weighted_nodes)
    end

    # Computes a deterministic 64-bit ring position using zero-allocation MurmurHash64A.
    @[AlwaysInline]
    def self.hash_key(key : String | Bytes) : UInt64
      ConsistentHash.murmurhash64a(key)
    end

    # Adds a single physical node with `weight * vnodes` virtual nodes to the ring.
    #
    # Returns `true` if the node was newly added or its weight changed, `false` if
    # the node was already present with the same weight.
    def add_node(node_id : String, weight : Int32 = 1) : Bool
      validate_weight(weight)
      @lock.write do
        existing = @nodes[node_id]?
        return false if existing == weight

        if existing
          @ring.reject! { |entry| entry.node_id == node_id }
        end

        @nodes[node_id] = weight
        append_vnodes_locked(node_id, weight)
        @ring.sort!
        publish_snapshot_locked
        true
      end
    end

    # Adds multiple unweighted (or uniformly weighted) physical nodes in a single batch,
    # sorting and publishing a snapshot once.
    def add_nodes(node_ids : Enumerable(String), weight : Int32 = 1) : Nil
      validate_weight(weight)
      @lock.write do
        changed = false
        node_ids.each do |node_id|
          existing = @nodes[node_id]?
          next if existing == weight
          if existing
            @ring.reject! { |entry| entry.node_id == node_id }
          end
          @nodes[node_id] = weight
          append_vnodes_locked(node_id, weight)
          changed = true
        end
        if changed
          @ring.sort!
          publish_snapshot_locked
        end
      end
    end

    # Adds multiple weighted physical nodes (`node_id => weight`) in a single batch,
    # sorting and publishing a snapshot once.
    def add_nodes(weighted_nodes : Hash(String, Int32)) : Nil
      weighted_nodes.each_value { |weight| validate_weight(weight) }
      @lock.write do
        changed = false
        weighted_nodes.each do |node_id, weight|
          existing = @nodes[node_id]?
          next if existing == weight
          if existing
            @ring.reject! { |entry| entry.node_id == node_id }
          end
          @nodes[node_id] = weight
          append_vnodes_locked(node_id, weight)
          changed = true
        end
        if changed
          @ring.sort!
          publish_snapshot_locked
        end
      end
    end

    # Removes a physical node and all of its virtual nodes from the ring.
    # Returns `true` if the node was present and removed, `false` otherwise.
    def remove_node(node_id : String) : Bool
      @lock.write do
        return false unless @nodes.delete(node_id)
        @ring.reject! { |entry| entry.node_id == node_id }
        publish_snapshot_locked
        true
      end
    end

    # Atomically replaces the entire ring membership with `node_ids`.
    # The new ring and radix index are constructed outside the write lock.
    def rebuild(node_ids : Enumerable(String), weight : Int32 = 1) : Nil
      validate_weight(weight)
      new_nodes = Hash(String, Int32).new
      new_ring = Array(RingEntry).new
      vnode_count = @vnodes * weight

      node_ids.each do |node_id|
        next if new_nodes.has_key?(node_id)
        new_nodes[node_id] = weight
        vnode_count.times do |i|
          new_ring << RingEntry.new(vnode_hash(node_id, i), node_id)
        end
      end

      new_ring.sort!
      new_snap = new_ring.empty? ? RingSnapshot::EMPTY : RingSnapshot.new(new_ring, new_nodes.size)

      @lock.write do
        @nodes = new_nodes
        @ring = new_ring
        @snapshot.set(new_snap, :release)
      end
    end

    # Atomically replaces the entire ring membership with weighted nodes (`node_id => weight`).
    # The new ring and radix index are constructed outside the write lock.
    def rebuild(weighted_nodes : Hash(String, Int32)) : Nil
      total_vnodes = 0_i64
      weighted_nodes.each_value do |weight|
        validate_weight(weight)
        total_vnodes += weight.to_i64 * @vnodes.to_i64
      end
      raise ArgumentError.new("total virtual node count exceeds Int32::MAX") if total_vnodes > Int32::MAX

      new_nodes = Hash(String, Int32).new(initial_capacity: weighted_nodes.size)
      new_ring = Array(RingEntry).new(total_vnodes.to_i32)

      weighted_nodes.each do |node_id, weight|
        new_nodes[node_id] = weight
        vnode_count = @vnodes * weight
        vnode_count.times do |i|
          new_ring << RingEntry.new(vnode_hash(node_id, i), node_id)
        end
      end

      new_ring.sort!
      new_snap = new_ring.empty? ? RingSnapshot::EMPTY : RingSnapshot.new(new_ring, new_nodes.size)

      @lock.write do
        @nodes = new_nodes
        @ring = new_ring
        @snapshot.set(new_snap, :release)
      end
    end

    # Alias for `#rebuild(node_ids, weight: weight)`.
    def set_nodes(node_ids : Enumerable(String), weight : Int32 = 1) : Nil
      rebuild(node_ids, weight: weight)
    end

    # Alias for `#rebuild(weighted_nodes)`.
    def set_nodes(weighted_nodes : Hash(String, Int32)) : Nil
      rebuild(weighted_nodes)
    end

    # Atomically removes all nodes from the ring.
    def clear : Nil
      @lock.write do
        @nodes.clear
        @ring.clear
        @snapshot.set(RingSnapshot::EMPTY, :release)
      end
    end

    # Returns `true` if `node_id` is currently a member of the ring.
    def includes?(node_id : String) : Bool
      @lock.read { @nodes.has_key?(node_id) }
    end

    # Returns the configured weight for `node_id`, or `nil` if not present.
    def weight_of(node_id : String) : Int32?
      @lock.read { @nodes[node_id]? }
    end

    # Returns a sorted list of all physical node IDs currently in the ring.
    def nodes : Array(String)
      @lock.read { @nodes.keys.sort! }
    end

    # Returns a copy of the `node_id => weight` map for all current members.
    def weights : Hash(String, Int32)
      @lock.read { @nodes.dup }
    end

    # Returns the number of physical nodes in the ring (lock-free).
    @[AlwaysInline]
    def size : Int32
      @snapshot.get(:acquire).node_count
    end

    # Returns the total number of virtual node entries on the ring (lock-free).
    @[AlwaysInline]
    def ring_size : Int32
      @snapshot.get(:acquire).hashes.size
    end

    # Returns `true` if the ring has no nodes (lock-free).
    @[AlwaysInline]
    def empty? : Bool
      @snapshot.get(:acquire).empty?
    end

    # Returns the primary responsible node for an arbitrary key, or `nil` if empty.
    # Lock-free read path backed by the 10-bit radix index.
    @[AlwaysInline]
    def node_for(key : String | Bytes) : String?
      node_for_hash(ConsistentHash.murmurhash64a(key))
    end

    # Returns the primary responsible node for a pre-computed 64-bit hash,
    # or `nil` if the ring is empty.
    @[AlwaysInline]
    def node_for_hash(key_hash : UInt64) : String?
      snap = @snapshot.get(:acquire)
      return nil if snap.empty?
      idx = snap.find_index(key_hash)
      snap.nodes.to_unsafe[idx]
    end

    # Returns up to `count` distinct physical nodes walking clockwise from `key`'s
    # position on the ring (for replication factor N / failover routing).
    def nodes_for(key : String | Bytes, count : Int32) : Array(String)
      nodes_for_hash(ConsistentHash.murmurhash64a(key), count)
    end

    # Returns up to `count` distinct physical nodes walking clockwise from a
    # pre-computed 64-bit hash position on the ring.
    def nodes_for_hash(key_hash : UInt64, count : Int32) : Array(String)
      return [] of String if count <= 0
      snap = @snapshot.get(:acquire)
      return [] of String if snap.empty?

      target = count < snap.node_count ? count : snap.node_count
      result = Array(String).new(target)

      start_idx = snap.find_index(key_hash)
      nodes_ptr = snap.nodes.to_unsafe
      ring_len = snap.nodes.size

      if target <= 8
        idx = start_idx
        ring_len.times do
          node_id = nodes_ptr[idx]
          idx += 1
          idx = 0 if idx == ring_len

          dup = false
          j = 0
          while j < result.size
            if result.to_unsafe[j] == node_id
              dup = true
              break
            end
            j += 1
          end
          next if dup

          result << node_id
          break if result.size == target
        end
      else
        seen = Set(String).new(initial_capacity: target)
        idx = start_idx
        ring_len.times do
          node_id = nodes_ptr[idx]
          idx += 1
          idx = 0 if idx == ring_len
          next if seen.includes?(node_id)
          seen << node_id
          result << node_id
          break if result.size == target
        end
      end

      result
    end

    private def validate_weight(weight : Int32) : Nil
      raise ArgumentError.new("weight must be positive, got #{weight}") if weight <= 0
      if weight.to_i64 * @vnodes.to_i64 > Int32::MAX
        raise ArgumentError.new("weight * vnodes exceeds Int32::MAX (#{weight} * #{@vnodes})")
      end
    end

    private def publish_snapshot_locked : Nil
      snap = @ring.empty? ? RingSnapshot::EMPTY : RingSnapshot.new(@ring, @nodes.size)
      @snapshot.set(snap, :release)
    end

    private def append_vnodes_locked(node_id : String, weight : Int32) : Nil
      vnode_count = @vnodes * weight
      vnode_count.times do |i|
        @ring << RingEntry.new(vnode_hash(node_id, i), node_id)
      end
    end

    # Computes the virtual node hash for `"#{node_id}\0vnode:#{index}"` using a
    # stack buffer on the fast path to avoid per-vnode String allocations.
    private def vnode_hash(node_id : String, index : Int32) : UInt64
      id_len = node_id.bytesize
      if id_len <= 220
        buf = uninitialized StaticArray(UInt8, 256)
        ptr = buf.to_unsafe
        ptr.copy_from(node_id.to_unsafe, id_len)
        pos = id_len
        ptr[pos] = 0_u8
        ptr[pos + 1] = 'v'.ord.to_u8
        ptr[pos + 2] = 'n'.ord.to_u8
        ptr[pos + 3] = 'o'.ord.to_u8
        ptr[pos + 4] = 'd'.ord.to_u8
        ptr[pos + 5] = 'e'.ord.to_u8
        ptr[pos + 6] = ':'.ord.to_u8
        pos += 7

        if index == 0
          ptr[pos] = '0'.ord.to_u8
          pos += 1
        else
          digits = uninitialized StaticArray(UInt8, 12)
          dlen = 0
          n = index
          while n > 0
            digits[dlen] = ('0'.ord + (n % 10)).to_u8
            n //= 10
            dlen += 1
          end
          while dlen > 0
            dlen -= 1
            ptr[pos] = digits[dlen]
            pos += 1
          end
        end

        ConsistentHash.murmurhash64a(Slice.new(ptr, pos))
      else
        ConsistentHash.murmurhash64a("#{node_id}\0vnode:#{index}")
      end
    end
  end
end
