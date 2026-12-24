require "./consistent_hash/ring"

# High-throughput, zero-dependency consistent hash ring and MurmurHash64A
# implementation for Crystal.
#
# ```
# require "consistent-hash"
#
# ring = ConsistentHash::Ring.new(["node-0", "node-1", "node-2"], vnodes: 128)
# owner = ring.node_for("user:42:session")
# replicas = ring.nodes_for("user:42:session", 3)
# ```
module ConsistentHash
  # Current shard version.
  VERSION = "1.0.0"

  # Default 64-bit seed used by `murmurhash64a` when no explicit seed is supplied.
  DEFAULT_SEED = 0x84222325cbf29ce4_u64

  @[AlwaysInline]
  private def self.read_u64_le(ptr : Pointer(UInt8)) : UInt64
    {% if flag?(:big_endian) %}
      ptr[0].to_u64 |
        (ptr[1].to_u64 << 8) |
        (ptr[2].to_u64 << 16) |
        (ptr[3].to_u64 << 24) |
        (ptr[4].to_u64 << 32) |
        (ptr[5].to_u64 << 40) |
        (ptr[6].to_u64 << 48) |
        (ptr[7].to_u64 << 56)
    {% else %}
      v = uninitialized UInt64
      Intrinsics.memcpy(pointerof(v).as(Void*), ptr.as(Void*), 8_u64, false)
      v
    {% end %}
  end

  # Computes a deterministic 64-bit hash using zero-allocation MurmurHash64A.
  #
  # Provides full-avalanche 64-bit mixing so sequential keys (such as `node-0`,
  # `node-1`, `node-2`, ...) distribute uniformly across the hash space.
  #
  # ```
  # digest = ConsistentHash.murmurhash64a("my-key".to_slice)
  # seeded = ConsistentHash.murmurhash64a("my-key".to_slice, seed: 0_u64)
  # ```
  @[AlwaysInline]
  def self.murmurhash64a(bytes : Bytes, seed : UInt64 = DEFAULT_SEED) : UInt64
    len = bytes.size
    ptr = bytes.to_unsafe
    m = 0xc6a4a7935bd1e995_u64
    h = seed ^ (len.to_u64! &* m)

    cur = ptr
    end8 = ptr + (len & ~7)
    while cur < end8
      k = read_u64_le(cur)
      k &*= m
      k ^= k >> 47
      k &*= m
      h ^= k
      h &*= m
      cur += 8
    end

    rem = len & 7
    if rem > 0
      if len >= 8
        t = read_u64_le(ptr + len - 8) >> ((8 - rem) << 3)
      else
        t = 0_u64
        shift = 0
        if (rem & 4) != 0
          {% if flag?(:big_endian) %}
            t = cur[0].to_u64 | (cur[1].to_u64 << 8) | (cur[2].to_u64 << 16) | (cur[3].to_u64 << 24)
          {% else %}
            v32 = uninitialized UInt32
            Intrinsics.memcpy(pointerof(v32).as(Void*), cur.as(Void*), 4_u64, false)
            t = v32.to_u64
          {% end %}
          cur += 4
          shift = 32
        end
        if (rem & 2) != 0
          t |= (cur[0].to_u64 | (cur[1].to_u64 << 8)) << shift
          cur += 2
          shift += 16
        end
        if (rem & 1) != 0
          t |= cur[0].to_u64 << shift
        end
      end
      h ^= t
      h &*= m
    end

    h ^= h >> 47
    h &*= m
    h ^= h >> 47
    h
  end

  # Computes a deterministic 64-bit MurmurHash64A digest for a `String` without allocating.
  @[AlwaysInline]
  def self.murmurhash64a(key : String, seed : UInt64 = DEFAULT_SEED) : UInt64
    murmurhash64a(key.to_slice, seed)
  end

  # Ergonomic alias for `ConsistentHash::Ring`.
  alias ConsistentHashRing = Ring
end
