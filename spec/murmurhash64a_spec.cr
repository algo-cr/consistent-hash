require "./spec_helper"

describe "ConsistentHash.murmurhash64a" do
  it "matches canonical MurmurHash64A vectors with seed 0 across all tail lengths" do
    vectors = {
      ""                                            => 0x0000000000000000_u64,
      "a"                                           => 0x071717d2d36b6b11_u64,
      "ab"                                          => 0x62be85b2fe53d1f8_u64,
      "abc"                                         => 0x9cc9c33498a95efb_u64,
      "abcd"                                        => 0xec1044c45cc5097a_u64,
      "abcde"                                       => 0x1182974836d6dbb7_u64,
      "abcdef"                                      => 0xb78e3425fc996779_u64,
      "abcdefg"                                     => 0x241aa52b0a62005d_u64,
      "abcdefgh"                                    => 0xafdb0257ff41aa98_u64,
      "abcdefghi"                                   => 0xc9b9d84356146ac2_u64,
      "hello world"                                 => 0xd3ba2368a832afce_u64,
      "The quick brown fox jumps over the lazy dog" => 0x5589ca33042a861b_u64,
      "node-0\0vnode:0"                             => 0x2f765d1d5bb0c32c_u64,
    }

    vectors.each do |input, expected|
      ConsistentHash.murmurhash64a(input, seed: 0_u64).should eq(expected)
      ConsistentHash.murmurhash64a(input.to_slice, seed: 0_u64).should eq(expected)
    end
  end

  it "matches canonical MurmurHash64A vectors with custom seed 0x9747b28c" do
    seed = 0x9747b28c_u64
    vectors = {
      ""                                            => 0x8397626cd6895052_u64,
      "a"                                           => 0xe96b6245652273ae_u64,
      "ab"                                          => 0x9be5e012c4364087_u64,
      "abc"                                         => 0xa9316c8740c81414_u64,
      "abcd"                                        => 0xbb245b4802d79fa0_u64,
      "abcde"                                       => 0x7642c616c328015a_u64,
      "abcdef"                                      => 0x9b645e3f7775d796_u64,
      "abcdefg"                                     => 0x5b4f5856bf1718a1_u64,
      "abcdefgh"                                    => 0x617b517726694eba_u64,
      "abcdefghi"                                   => 0x63c2a246fd386297_u64,
      "hello world"                                 => 0x5afe4b039590ded9_u64,
      "The quick brown fox jumps over the lazy dog" => 0x029a7747a564bd84_u64,
      "node-0\0vnode:0"                             => 0x016078a58fe03832_u64,
    }

    vectors.each do |input, expected|
      ConsistentHash.murmurhash64a(input, seed: seed).should eq(expected)
      ConsistentHash.murmurhash64a(input.to_slice, seed: seed).should eq(expected)
    end
  end

  it "matches deterministic default-seed vectors and Ring.hash_key" do
    vectors = {
      ""                                            => 0x1489ab319dab0833_u64,
      "a"                                           => 0x3a31b4451e5355b5_u64,
      "ab"                                          => 0x94805090d28a507a_u64,
      "abc"                                         => 0x145879392b41ff07_u64,
      "abcd"                                        => 0x4bf4cdc2b95e9cdf_u64,
      "abcde"                                       => 0x355f979ca1c4c8d4_u64,
      "abcdef"                                      => 0x96662a25cbaf587b_u64,
      "abcdefg"                                     => 0x21e47c9344956cb4_u64,
      "abcdefgh"                                    => 0xd810f2b3d2e82d53_u64,
      "abcdefghi"                                   => 0x42d7185fd2585e5a_u64,
      "hello world"                                 => 0xa1ffc9700f1b28f9_u64,
      "The quick brown fox jumps over the lazy dog" => 0x843d5f4293db423f_u64,
      "node-0\0vnode:0"                             => 0x7e1c7966ec929310_u64,
    }

    vectors.each do |input, expected|
      ConsistentHash.murmurhash64a(input).should eq(expected)
      ConsistentHash::Ring.hash_key(input).should eq(expected)
      ConsistentHash::Ring.hash_key(input.to_slice).should eq(expected)
    end
  end

  it "exhibits strong avalanche mixing on single-bit input changes" do
    base = "shard-key-00000000".to_slice.dup
    base_hash = ConsistentHash.murmurhash64a(base)

    total_flipped = 0
    trials = 64
    trials.times do |bit|
      mutated = base.dup
      mutated[bit // 8] ^= (1_u8 << (bit % 8))
      diff = base_hash ^ ConsistentHash.murmurhash64a(mutated)
      total_flipped += diff.popcount
    end

    avg_flipped = total_flipped.to_f / trials
    avg_flipped.should be > 28.0
    avg_flipped.should be < 36.0
  end
end
