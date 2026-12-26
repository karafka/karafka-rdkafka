# frozen_string_literal: true

describe Rdkafka::Producer::MessageBuffer do
  let(:buffer) { described_class.new }
  let(:header_type) { Rdkafka::Bindings::RD_KAFKA_VTYPE_HEADER }
  let(:value_type) { Rdkafka::Bindings::RD_KAFKA_VTYPE_VALUE }

  # Buffers are per thread, so each test starts without one
  def in_new_thread(&block)
    Thread.new(&block).value
  end

  def entry(index)
    Rdkafka::Bindings::ProduceArgument.new(buffer.entries + (index * Rdkafka::Bindings::ProduceArgument.size))
  end

  def bytes_at(index)
    bytes = entry(index)[:value][:bytes]

    bytes[:pointer].read_bytes(bytes[:size])
  end

  def header_at(index)
    header = entry(index)[:value][:header]

    [header[:name].read_string, header[:value].read_bytes(header[:size])]
  end

  describe "entries" do
    it "writes a pointer" do
      pointer = FFI::MemoryPointer.new(:int)
      buffer.add_pointer(Rdkafka::Bindings::RD_KAFKA_VTYPE_OPAQUE, pointer)

      assert_equal(1, buffer.count)
      assert_equal(Rdkafka::Bindings::RD_KAFKA_VTYPE_OPAQUE, entry(0)[:vtype])
      assert_equal(pointer.address, entry(0)[:value][:pointer].address)
    end

    it "writes an int32" do
      buffer.add_int32(Rdkafka::Bindings::RD_KAFKA_VTYPE_PARTITION, -1)

      assert_equal(Rdkafka::Bindings::RD_KAFKA_VTYPE_PARTITION, entry(0)[:vtype])
      assert_equal(-1, entry(0)[:value][:int32])
    end

    it "writes an int64" do
      buffer.add_int64(Rdkafka::Bindings::RD_KAFKA_VTYPE_TIMESTAMP, 2**40)

      assert_equal(Rdkafka::Bindings::RD_KAFKA_VTYPE_TIMESTAMP, entry(0)[:vtype])
      assert_equal(2**40, entry(0)[:value][:int64])
    end

    it "copies bytes, null bytes included" do
      buffer.add_bytes(value_type, "a\0b")

      assert_equal(value_type, entry(0)[:vtype])
      assert_equal("a\0b", bytes_at(0))
    end

    it "points empty bytes at memory, so they are not null" do
      buffer.add_bytes(value_type, "")

      refute_predicate(entry(0)[:value][:bytes][:pointer], :null?)
      assert_equal(0, entry(0)[:value][:bytes][:size])
    end

    it "copies the name and the value of a header" do
      buffer.add_header("name", "va\0lue")

      assert_equal(header_type, entry(0)[:vtype])
      assert_equal(["name", "va\0lue"], header_at(0))
    end

    it "copies the name of a header with several values once" do
      name = "long name" * 1_000
      values = Array.new(20) { |i| "value#{i}" }
      values.each { |value| buffer.add_header(name, value) }
      buffer.add_header("other", "value")

      assert_equal(values.map { |value| [name, value] } + [["other", "value"]], Array.new(21) { |i| header_at(i) })
      assert_equal(1, Array.new(20) { |i| entry(i)[:value][:header][:name].address }.uniq.size)
    end

    it "copies the same name again for the next message" do
      name = "name"
      buffer.add_header(name, "value")
      buffer.reset
      buffer.add_bytes(value_type, "overwrites the first message")
      buffer.add_header(name, "value")

      assert_equal(["name", "value"], header_at(1))
    end

    it "does not move the entries of a message it reserved room for" do
      # With the 7 other entries this is one more than an array of 1024 entries holds
      buffer.reserve(1_018)
      reserved = buffer.entries
      1_025.times { buffer.add_header("name", "value") }

      assert_same(reserved, buffer.entries)
    end

    it "does not grow for a message that fits" do
      initial = buffer.entries
      buffer.reserve(9)

      assert_same(initial, buffer.entries)
    end

    it "keeps the earlier entries when their number grows" do
      expected = Array.new(100) { |i| ["name#{i}", "value#{i}"] }
      expected.each { |name, value| buffer.add_header(name, value) }

      assert_equal(100, buffer.count)
      assert_equal(expected, Array.new(100) { |i| header_at(i) })
    end

    it "keeps the values of every type when their number grows" do
      pointer = FFI::MemoryPointer.new(:int)

      50.times do |i|
        buffer.add_int32(Rdkafka::Bindings::RD_KAFKA_VTYPE_PARTITION, i)
        buffer.add_int64(Rdkafka::Bindings::RD_KAFKA_VTYPE_TIMESTAMP, i)
        buffer.add_pointer(Rdkafka::Bindings::RD_KAFKA_VTYPE_OPAQUE, pointer)
      end

      values = Array.new(50) do |i|
        [entry(i * 3)[:value][:int32], entry((i * 3) + 1)[:value][:int64], entry((i * 3) + 2)[:value][:pointer].address]
      end

      assert_equal(Array.new(50) { |i| [i, i, pointer.address] }, values)
    end

    it "keeps the earlier bytes when the arena grows more than once" do
      sizes = [10, 5_000, 20, 50_000, 30, 500_000]
      expected = sizes.each_with_index.map { |size, i| i.to_s * size }

      expected.each { |bytes| buffer.add_bytes(value_type, bytes) }
      GC.start

      assert_equal(expected, Array.new(sizes.size) { |i| bytes_at(i) })
    end
  end

  describe "null characters in a header name" do
    ["a\0b", "a\0b".b, "a\0b".encode("UTF-16LE"), "a\0b".dup.force_encoding("UTF-7")].each do |name|
      it "rejects one in #{name.encoding}" do
        assert_raises(ArgumentError) { buffer.add_header(name, "value") }
        assert_equal(0, buffer.count)
      end
    end

    it "treats one in a name that is not valid in its encoding as FFI does" do
      name = "\xff\0"

      if defined?(JRUBY_VERSION)
        buffer.add_header(name, "value")

        assert_equal(1, buffer.count)
      else
        assert_raises(ArgumentError) { buffer.add_header(name, "value") }
      end
    end

    ["ab", "ü", "ab".encode("UTF-16LE"), "ab".dup.force_encoding("UTF-7")].each do |name|
      it "accepts a #{name.encoding} name without one (#{name.bytes.join(" ")})" do
        buffer.add_header(name, "value")

        assert_equal(1, buffer.count)
      end
    end
  end

  describe ".acquire and .release" do
    it "reuses a released buffer, empty" do
      in_new_thread do
        first = described_class.acquire
        first.add_bytes(value_type, "bytes")
        described_class.release(first)
        second = described_class.acquire

        assert_same(first, second)
        assert_equal(0, second.count)
      end
    end

    it "writes each message from the start of the memory it keeps" do
      addresses = Array.new(2) do
        buffer.add_bytes(value_type, "bytes")
        entry(0)[:value][:bytes][:pointer].address.tap { buffer.reset }
      end

      assert_equal(1, addresses.uniq.size)
    end

    it "gives another buffer while one is in use" do
      in_new_thread do
        described_class.release(described_class.new)
        outer = described_class.acquire
        inner = described_class.acquire

        refute_same(outer, inner)
      end
    end

    it "reuses an idle buffer in another fiber of the thread" do
      in_new_thread do
        buffer = described_class.acquire
        described_class.release(buffer)

        assert_same(buffer, Fiber.new { described_class.acquire }.resume)
      end
    end

    it "gives another buffer to a fiber while one of the thread is in use" do
      in_new_thread do
        described_class.release(described_class.new)
        in_use = nil
        builder = Fiber.new do
          in_use = described_class.acquire
          Fiber.yield
        end
        builder.resume
        other = described_class.acquire

        refute_same(in_use, other)
      end
    end

    it "keeps one buffer after fibers that overlapped" do
      in_new_thread do
        first = nil
        builder = Fiber.new do
          first = described_class.acquire
          Fiber.yield
          described_class.release(first)
        end
        builder.resume
        second = described_class.acquire
        described_class.release(second)
        builder.resume
        third = described_class.acquire
        fourth = described_class.acquire

        assert_same(second, third)
        refute_same(second, fourth)
        refute_same(first, fourth)
      end
    end

    it "replaces a buffer a dropped fiber left in use" do
      in_new_thread do
        first = described_class.acquire
        described_class.release(first)
        Fiber.new { described_class.acquire }.resume
        replacement = described_class.acquire
        described_class.release(replacement)

        assert_same(replacement, described_class.acquire)
      end
    end

    it "does not share a buffer between threads" do
      released = in_new_thread do
        buffer = described_class.acquire
        described_class.release(buffer)
        buffer
      end

      refute_same(released, in_new_thread { described_class.acquire })
    end

    it "keeps the idle buffer when a too large one is released" do
      in_new_thread do
        kept = described_class.acquire
        described_class.release(kept)
        dropped = described_class.new
        dropped.add_bytes(value_type, "x" * 200_000)
        described_class.release(dropped)

        assert_same(kept, described_class.acquire)
      end
    end

    it "keeps a buffer that held the largest content it is meant for" do
      in_new_thread do
        kept = described_class.acquire
        kept.add_bytes(value_type, "x" * described_class::MAX_CONTENT_SIZE)
        described_class.release(kept)

        assert_same(kept, described_class.acquire)
      end
    end

    it "drops a buffer whose arena grew too large" do
      in_new_thread do
        dropped = described_class.acquire
        dropped.add_bytes(value_type, "x" * 200_000)
        described_class.release(dropped)

        refute_same(dropped, described_class.acquire)
      end
    end

    it "clears the slot when the kept buffer grows too large" do
      in_new_thread do
        buffer = described_class.acquire
        described_class.release(buffer)

        assert_same(buffer, described_class.acquire)
        buffer.add_bytes(value_type, "x" * 200_000)
        described_class.release(buffer)

        refute_same(buffer, described_class.acquire)
      end
    end

    it "keeps a buffer with 512 entries" do
      in_new_thread do
        kept = described_class.acquire
        512.times { kept.add_header("name", "value") }
        described_class.release(kept)

        assert_same(kept, described_class.acquire)
      end
    end

    it "drops a buffer with too many entries" do
      in_new_thread do
        dropped = described_class.acquire
        513.times { dropped.add_header("name", "value") }
        described_class.release(dropped)

        refute_same(dropped, described_class.acquire)
      end
    end
  end
end
