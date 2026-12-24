require "atomic"
require "sync"

module ConsistentHash
  # High-throughput consistent hash ring with configurable virtual nodes (vnodes),
  # optional per-node weights, lock-free immutable read snapshots, and an
  # adaptive 10/12/14-bit radix index for cache-friendly O(1)-like lookups.
  #
  # Reads (`node_for`, `nodes_for`, `size`, `ring_size`, `empty?`) are completely
  # lock-free via atomic acquire loads of an immutable snapshot. Topology updates
  # (`add_node`, `add_nodes`, `remove_node`, `rebuild`, `set_nodes`, `clear`) are
  # serialized with `Sync::RWLock` and publish a new snapshot with release semantics.
  #
  # ```
  # ring = ConsistentHash::Ring.new(["node-0", "node-1", "node-2"], vnodes: 128)
  # ring.node_for("user:42:session")     # => "node-1"
  # ring.nodes_for("user:42:session", 2) # => ["node-1", "node-2"]
  # ring.add_node("node-heavy", weight: 4)
  # ```
  class Ring
    # Default number of virtual nodes per unit of physical node weight.
    DEFAULT_VNODES = 64

    # Single virtual-node entry on the sorted 64-bit hash ring.
    struct RingEntry
      include Comparable(RingEntry)

      # 64-bit ring position for this virtual node.
      getter hash : UInt64

      # Identifier of the physical node owning this virtual node.
      getter node_id : String

      # Creates a new ring entry at *hash* for *node_id*.
      def initialize(@hash : UInt64, @node_id : String)
      end

      # Compares entries by `hash`, breaking ties lexicographically by `node_id`.
      def <=>(other : RingEntry) : Int32
        cmp = @hash <=> other.hash
        return cmp unless cmp == 0
        @node_id <=> other.node_id
      end
    end

    # Immutable read-only ring snapshot published atomically for lock-free lookups.
    # Inline `Slice` buffers avoid `Array` pointer chasing, and an adaptive radix
    # directory narrows binary search to ~1..4 entries per bucket.
    private class RingSnapshot
      getter hashes : Slice(UInt64)
      getter nodes : Slice(String)
      getter node_count : Int32
      @buckets : Slice(Int32)
      @radix_shift : Int32

      EMPTY = RingSnapshot.new

      # Constructs an empty snapshot.
      def initialize
        @hashes = Slice(UInt64).empty
        @nodes = Slice(String).empty
        @buckets = Slice(Int32).empty
        @node_count = 0
        @radix_shift = 64
      end

      # Constructs a snapshot directly from pre-built parallel slices and radix buckets.
      def initialize(
        @hashes : Slice(UInt64),
        @nodes : Slice(String),
        @buckets : Slice(Int32),
        @radix_shift : Int32,
        @node_count : Int32,
      )
      end

      @[AlwaysInline]
      def self.radix_bits_for(len : Int32) : Int32
        if len <= 1024
          10
        elsif len <= 8192
          12
        else
          14
        end
      end

      @[AlwaysInline]
      def empty? : Bool
        @hashes.size == 0
      end

      @[AlwaysInline]
      def find_index(key_hash : UInt64) : Int32
        len = @hashes.size
        return -1 if len == 0
        b = (key_hash >> @radix_shift).to_i32!
        buckets_ptr = @buckets.to_unsafe
        lo = buckets_ptr[b]
        hi = buckets_ptr[b + 1]
        if lo < hi
          ptr = @hashes.to_unsafe
          size = hi - lo
          while size > 1
            half = size >> 1
            lo += half if ptr[lo + half - 1] < key_hash
            size -= half
          end
          lo += 1 if ptr[lo] < key_hash
        end
        lo == len ? 0 : lo
      end
    end

    # Base virtual nodes per unit weight.
    getter vnodes : Int32

    @lock : Sync::RWLock
    @nodes : Hash(String, Int32)
    @snapshot : Atomic(RingSnapshot)

    # Creates a new ring with optional initial unweighted nodes.
    def initialize(nodes : Enumerable(String) = [] of String, @vnodes : Int32 = DEFAULT_VNODES)
      raise ArgumentError.new("vnodes must be positive, got #{@vnodes}") if @vnodes <= 0
      @lock = Sync::RWLock.new
      @nodes = Hash(String, Int32).new
      @snapshot = Atomic(RingSnapshot).new(RingSnapshot::EMPTY)
      add_nodes(nodes)
    end

    # Creates a new ring with initial weighted nodes (`node_id => weight`).
    def initialize(weighted_nodes : Hash(String, Int32), @vnodes : Int32 = DEFAULT_VNODES)
      raise ArgumentError.new("vnodes must be positive, got #{@vnodes}") if @vnodes <= 0
      @lock = Sync::RWLock.new
      @nodes = Hash(String, Int32).new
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
        @nodes[node_id] = weight
        rebuild_from_nodes_locked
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
          next if @nodes[node_id]? == weight
          @nodes[node_id] = weight
          changed = true
        end
        rebuild_from_nodes_locked if changed
      end
    end

    # Adds multiple weighted physical nodes (`node_id => weight`) in a single batch,
    # sorting and publishing a snapshot once.
    def add_nodes(weighted_nodes : Hash(String, Int32)) : Nil
      weighted_nodes.each_value { |weight| validate_weight(weight) }
      @lock.write do
        changed = false
        weighted_nodes.each do |node_id, weight|
          next if @nodes[node_id]? == weight
          @nodes[node_id] = weight
          changed = true
        end
        rebuild_from_nodes_locked if changed
      end
    end

    # Removes a physical node and all of its virtual nodes from the ring.
    # Returns `true` if the node was present and removed, `false` otherwise.
    def remove_node(node_id : String) : Bool
      @lock.write do
        return false unless @nodes.delete(node_id)
        old_snap = @snapshot.get(:relaxed)
        if @nodes.empty?
          @snapshot.set(RingSnapshot::EMPTY, :release)
          return true
        end

        old_hashes = old_snap.hashes.to_unsafe
        old_nodes = old_snap.nodes.to_unsafe
        old_len = old_snap.hashes.size
        # Count remaining entries (exact via total weight * vnodes)
        new_len = 0
        @nodes.each_value { |w| new_len += w * @vnodes }

        radix_bits = RingSnapshot.radix_bits_for(new_len)
        radix_size = 1 << radix_bits
        radix_shift = 64 - radix_bits

        hashes = Slice(UInt64).new(Pointer(UInt64).malloc(new_len), new_len)
        nodes = Slice(String).new(Pointer(String).malloc(new_len), new_len)
        buckets = Slice(Int32).new(radix_size + 1, 0)
        hashes_ptr = hashes.to_unsafe
        nodes_ptr = nodes.to_unsafe
        buckets_ptr = buckets.to_unsafe

        out_idx = 0
        i = 0
        while i < old_len
          nid = old_nodes[i]
          unless nid == node_id
            h = old_hashes[i]
            hashes_ptr[out_idx] = h
            nodes_ptr[out_idx] = nid
            out_idx += 1
          end
          i += 1
        end

        idx = 0
        b = 0
        while b < radix_size
          while idx < out_idx && (hashes_ptr[idx] >> radix_shift).to_i32! < b
            idx += 1
          end
          buckets_ptr[b] = idx
          b += 1
        end
        buckets_ptr[radix_size] = out_idx

        @snapshot.set(RingSnapshot.new(hashes[0, out_idx], nodes[0, out_idx], buckets, radix_shift, @nodes.size), :release)
        true
      end
    end

    # Atomically replaces the entire ring membership with `node_ids`.
    # The new ring and radix index are constructed outside the write lock.
    def rebuild(node_ids : Enumerable(String), weight : Int32 = 1) : Nil
      validate_weight(weight)
      vnode_count = @vnodes * weight

      if node_ids.is_a?(Indexable(String))
        n = node_ids.size
        new_nodes = Hash(String, Int32).new(initial_capacity: n)
        node_ids.each do |node_id|
          new_nodes[node_id] = weight
        end
      else
        new_nodes = Hash(String, Int32).new
        node_ids.each do |node_id|
          new_nodes[node_id] = weight
        end
      end

      total = new_nodes.size.to_i64 * vnode_count.to_i64
      raise ArgumentError.new("total virtual node count exceeds Int32::MAX") if total > Int32::MAX
      new_snap = build_snapshot_from_nodes(new_nodes, total.to_i32)

      @lock.write do
        @nodes = new_nodes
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

      new_nodes = weighted_nodes.dup
      new_snap = build_snapshot_from_nodes(new_nodes, total_vnodes.to_i32)

      @lock.write do
        @nodes = new_nodes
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
    # Lock-free read path backed by the adaptive 10/12/14-bit radix index.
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
      start_idx = snap.find_index(key_hash)
      nodes_ptr = snap.nodes.to_unsafe
      ring_len = snap.nodes.size

      if target == 1
        return [nodes_ptr[start_idx]]
      end

      if target <= 8
        Array(String).build(target) do |buf|
          buf[0] = nodes_ptr[start_idx]
          found = 1
          idx = start_idx + 1
          idx = 0 if idx == ring_len

          remaining = ring_len - 1
          while remaining > 0
            node_id = nodes_ptr[idx]
            idx += 1
            idx = 0 if idx == ring_len
            remaining -= 1

            dup = false
            j = 0
            while j < found
              if buf[j].same?(node_id)
                dup = true
                break
              end
              j += 1
            end
            next if dup

            buf[found] = node_id
            found += 1
            break if found == target
          end
          found
        end
      else
        seen = Set(UInt64).new(initial_capacity: target)
        Array(String).build(target) do |buf|
          found = 0
          idx = start_idx
          remaining = ring_len
          while remaining > 0
            node_id = nodes_ptr[idx]
            idx += 1
            idx = 0 if idx == ring_len
            remaining -= 1

            oid = node_id.object_id
            next if seen.includes?(oid)
            seen << oid
            buf[found] = node_id
            found += 1
            break if found == target
          end
          found
        end
      end
    end

    private def validate_weight(weight : Int32) : Nil
      raise ArgumentError.new("weight must be positive, got #{weight}") if weight <= 0
      if weight.to_i64 * @vnodes.to_i64 > Int32::MAX
        raise ArgumentError.new("weight * vnodes exceeds Int32::MAX (#{weight} * #{@vnodes})")
      end
    end

    private def rebuild_from_nodes_locked : Nil
      total = 0_i64
      @nodes.each_value { |w| total += w.to_i64 * @vnodes.to_i64 }
      raise ArgumentError.new("total virtual node count exceeds Int32::MAX") if total > Int32::MAX
      snap = build_snapshot_from_nodes(@nodes, total.to_i32)
      @snapshot.set(snap, :release)
    end

    # Generates all virtual node hashes, counts radix buckets in the same pass,
    # scatters into parallel slices, and insertion-sorts each tiny radix bucket.
    private def build_snapshot_from_nodes(nodes_map : Hash(String, Int32), total : Int32) : RingSnapshot
      return RingSnapshot::EMPTY if total == 0

      radix_bits = RingSnapshot.radix_bits_for(total)
      radix_size = 1 << radix_bits
      radix_shift = 64 - radix_bits

      buckets = Slice(Int32).new(radix_size + 1, 0)
      buckets_ptr = buckets.to_unsafe

      raw_hashes = Pointer(UInt64).malloc(total)
      raw_nodes = Pointer(String).malloc(total)
      buf = uninitialized StaticArray(UInt8, 256)
      buf_ptr = buf.to_unsafe

      # Pass 1: hash all virtual nodes and count radix bucket frequencies simultaneously.
      write_idx = 0
      nodes_map.each do |node_id, weight|
        vnode_count = @vnodes * weight
        id_len = node_id.bytesize
        if id_len <= 220
          buf_ptr.copy_from(node_id.to_unsafe, id_len)
          prefix_len = id_len
          buf_ptr[prefix_len] = 0_u8
          buf_ptr[prefix_len + 1] = 'v'.ord.to_u8
          buf_ptr[prefix_len + 2] = 'n'.ord.to_u8
          buf_ptr[prefix_len + 3] = 'o'.ord.to_u8
          buf_ptr[prefix_len + 4] = 'd'.ord.to_u8
          buf_ptr[prefix_len + 5] = 'e'.ord.to_u8
          buf_ptr[prefix_len + 6] = ':'.ord.to_u8
          prefix_len += 7

          i = 0
          while i < vnode_count
            pos = prefix_len
            if i < 10
              buf_ptr[pos] = ('0'.ord + i).to_u8
              pos += 1
            elsif i < 100
              buf_ptr[pos] = ('0'.ord + (i // 10)).to_u8
              buf_ptr[pos + 1] = ('0'.ord + (i % 10)).to_u8
              pos += 2
            elsif i < 1000
              q100 = i // 100
              rem100 = i - q100 * 100
              buf_ptr[pos] = ('0'.ord + q100).to_u8
              buf_ptr[pos + 1] = ('0'.ord + (rem100 // 10)).to_u8
              buf_ptr[pos + 2] = ('0'.ord + (rem100 % 10)).to_u8
              pos += 3
            else
              digits = uninitialized StaticArray(UInt8, 12)
              dlen = 0
              n = i
              while n > 0
                digits[dlen] = ('0'.ord + (n % 10)).to_u8
                n //= 10
                dlen += 1
              end
              while dlen > 0
                dlen -= 1
                buf_ptr[pos] = digits[dlen]
                pos += 1
              end
            end

            h = ConsistentHash.murmurhash64a(Slice.new(buf_ptr, pos))
            raw_hashes[write_idx] = h
            raw_nodes[write_idx] = node_id
            buckets_ptr[(h >> radix_shift).to_i32!] += 1
            write_idx += 1
            i += 1
          end
        else
          i = 0
          while i < vnode_count
            h = ConsistentHash.murmurhash64a("#{node_id}\0vnode:#{i}")
            raw_hashes[write_idx] = h
            raw_nodes[write_idx] = node_id
            buckets_ptr[(h >> radix_shift).to_i32!] += 1
            write_idx += 1
            i += 1
          end
        end
      end

      # Prefix sum to compute bucket start offsets and write cursors.
      cursors = Pointer(Int32).malloc(radix_size)
      acc = 0
      b = 0
      while b < radix_size
        c = buckets_ptr[b]
        buckets_ptr[b] = acc
        cursors[b] = acc
        acc += c
        b += 1
      end
      buckets_ptr[radix_size] = total

      # Pass 2: scatter entries into bucket-partitioned parallel slices.
      hashes = Slice(UInt64).new(Pointer(UInt64).malloc(total), total)
      nodes = Slice(String).new(Pointer(String).malloc(total), total)
      hashes_ptr = hashes.to_unsafe
      nodes_ptr = nodes.to_unsafe

      i = 0
      while i < total
        h = raw_hashes[i]
        b = (h >> radix_shift).to_i32!
        dst = cursors[b]
        cursors[b] = dst + 1
        hashes_ptr[dst] = h
        nodes_ptr[dst] = raw_nodes[i]
        i += 1
      end

      # Pass 3: insertion-sort each tiny bucket in-place (avg 0.6..3.9 entries/bucket).
      b = 0
      while b < radix_size
        lo = buckets_ptr[b]
        hi = buckets_ptr[b + 1]
        b_len = hi - lo
        if b_len > 1
          if b_len <= 32
            j = lo + 1
            while j < hi
              kh = hashes_ptr[j]
              kn = nodes_ptr[j]
              k = j - 1
              while k >= lo
                ph = hashes_ptr[k]
                break if ph < kh || (ph == kh && nodes_ptr[k] <= kn)
                hashes_ptr[k + 1] = ph
                nodes_ptr[k + 1] = nodes_ptr[k]
                k -= 1
              end
              hashes_ptr[k + 1] = kh
              nodes_ptr[k + 1] = kn
              j += 1
            end
          else
            tmp = Array(RingEntry).new(b_len) { |off| RingEntry.new(hashes_ptr[lo + off], nodes_ptr[lo + off]) }
            tmp.sort!
            tmp_ptr = tmp.to_unsafe
            off = 0
            while off < b_len
              e = tmp_ptr[off]
              hashes_ptr[lo + off] = e.hash
              nodes_ptr[lo + off] = e.node_id
              off += 1
            end
          end
        end
        b += 1
      end

      RingSnapshot.new(hashes, nodes, buckets, radix_shift, nodes_map.size)
    end
  end
end
