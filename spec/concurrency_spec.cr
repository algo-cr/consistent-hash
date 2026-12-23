require "./spec_helper"

describe "ConsistentHash::Ring concurrency" do
  it "handles concurrent multi-fiber lookups and topology mutations safely" do
    initial_nodes = (0...16).map { |i| "node-#{i}" }
    ring = ConsistentHash::Ring.new(initial_nodes, vnodes: 64)

    stop = Atomic(Bool).new(false)
    errors = Channel(Exception).new(64)
    done = Channel(Nil).new(32)

    reader_fibers = 6
    writer_fibers = 2

    reader_fibers.times do |r|
      spawn do
        begin
          iter = 0
          until stop.get(:acquire)
            key = "concurrent-key-#{r}-#{iter}"
            primary = ring.node_for(key)
            if primary.nil?
              raise "expected non-nil primary on always-non-empty ring"
            end

            replicas = ring.nodes_for(key, 3)
            if replicas.empty? || replicas.uniq.size != replicas.size
              raise "invalid replica set: #{replicas.inspect}"
            end

            if ring.size <= 0 || ring.ring_size <= 0
              raise "unexpected empty snapshot during concurrent non-empty updates"
            end

            iter += 1
            Fiber.yield if (iter & 0xFF) == 0
          end
        rescue ex
          errors.send(ex)
        ensure
          done.send(nil)
        end
      end
    end

    writer_fibers.times do |w|
      spawn do
        begin
          25.times do |round|
            ephemeral = "ephemeral-#{w}-#{round}"
            ring.add_node(ephemeral, weight: (round % 3) + 1)
            ring.includes?(ephemeral)
            ring.nodes
            Fiber.yield
            ring.remove_node(ephemeral)

            if w == 0 && round % 5 == 0
              # Rebuild with core nodes + rotating extras so ring is never empty
              members = Hash(String, Int32).new
              16.times { |i| members["node-#{i}"] = (i % 2) + 1 }
              members["burst-#{round}"] = 2
              ring.set_nodes(members)
            end
          end
        rescue ex
          errors.send(ex)
        ensure
          done.send(nil)
        end
      end
    end

    # Wait for writers to finish, then signal readers to stop
    writer_fibers.times { done.receive }
    stop.set(true, :release)
    reader_fibers.times { done.receive }

    # Drain any recorded errors
    select
    when ex = errors.receive
      fail("Concurrent fiber raised #{ex.class}: #{ex.message}")
    else
      # no errors
    end

    # Final rebuild converges deterministically
    final_nodes = (0...10).map { |i| "final-#{i}" }
    ring.rebuild(final_nodes)
    ring.size.should eq(10)
    ring.nodes.should eq(final_nodes)
    ring.ring_size.should eq(10 * 64)
  end

  {% if flag?(:execution_context) %}
    it "handles true parallel OS-thread lookups and mutations under ExecutionContext::Parallel" do
      ctx = Fiber::ExecutionContext::Parallel.new("consistent-hash-parallel", maximum: 4)
      core_nodes = (0...12).map { |i| "core-#{i}" }
      ring = ConsistentHash::Ring.new(core_nodes, vnodes: 64)

      stop = Atomic(Bool).new(false)
      errors = Channel(Exception).new(64)
      readers_ready = Channel(Nil).new(32)
      reader_done = Channel(Nil).new(32)
      writer_done = Channel(Nil).new(1)
      read_ops = Atomic(Int64).new(0_i64)

      reader_threads = 3
      reader_threads.times do |r|
        ctx.spawn do
          signaled_ready = false
          begin
            local_ops = 0_i64
            until stop.get(:acquire)
              key = "mt-key-#{r}-#{local_ops}"
              node = ring.node_for(key)
              raise "unexpected nil node" if node.nil?

              replicas = ring.nodes_for(key, 3)
              if replicas.size != 3 || replicas.uniq.size != 3
                raise "invalid parallel replica set: #{replicas.inspect}"
              end

              local_ops += 1
              unless signaled_ready
                signaled_ready = true
                readers_ready.send(nil)
              end
            end
            read_ops.add(local_ops, :relaxed)
          rescue ex
            errors.send(ex)
          ensure
            readers_ready.send(nil) unless signaled_ready
            reader_done.send(nil)
          end
        end
      end

      # Wait until every parallel reader has executed at least one lookup before mutating
      reader_threads.times { readers_ready.receive }

      ctx.spawn do
        begin
          40.times do |round|
            dyn = "dyn-#{round}"
            ring.add_node(dyn, weight: (round % 3) + 1)
            ring.remove_node(dyn)
            if round % 8 == 0
              ring.rebuild(core_nodes + ["extra-#{round}"])
            end
          end
        rescue ex
          errors.send(ex)
        ensure
          writer_done.send(nil)
        end
      end

      # Wait for writer, then stop parallel readers
      writer_done.receive
      stop.set(true, :release)
      reader_threads.times { reader_done.receive }

      select
      when ex = errors.receive
        fail("Parallel fiber raised #{ex.class}: #{ex.message}")
      else
        # no errors
      end

      read_ops.get(:acquire).should be > 0_i64
      ring.size.should be >= core_nodes.size
    end
  {% end %}
end
