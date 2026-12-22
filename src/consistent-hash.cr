require "./consistent_hash/ring"

module ConsistentHash
  VERSION = "0.1.0"

  # Default 64-bit seed used by `murmurhash64a` when no explicit seed is supplied.
  DEFAULT_SEED = 0x84222325cbf29ce4_u64

  # Computes a deterministic 64-bit hash using zero-allocation MurmurHash64A.
  #
  # Provides full-avalanche 64-bit mixing so sequential keys (such as `node-0`,
  # `node-1`, `node-2`, ...) distribute uniformly across the hash space.
  def self.murmurhash64a(bytes : Bytes, seed : UInt64 = DEFAULT_SEED) : UInt64
    len = bytes.size
    ptr = bytes.to_unsafe
    m = 0xc6a4a7935bd1e995_u64
    h = seed ^ (len.to_u64 &* m)

    nblocks = len >> 3
    i = 0
    while i < nblocks
      off = i << 3
      k = ptr[off].to_u64 |
          (ptr[off + 1].to_u64 << 8) |
          (ptr[off + 2].to_u64 << 16) |
          (ptr[off + 3].to_u64 << 24) |
          (ptr[off + 4].to_u64 << 32) |
          (ptr[off + 5].to_u64 << 40) |
          (ptr[off + 6].to_u64 << 48) |
          (ptr[off + 7].to_u64 << 56)
      k &*= m
      k ^= k >> 47
      k &*= m
      h ^= k
      h &*= m
      i += 1
    end

    tail = nblocks << 3
    rem = len & 7
    if rem > 0
      t = 0_u64
      j = rem - 1
      while j >= 0
        t = (t << 8) | ptr[tail + j].to_u64
        j -= 1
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
