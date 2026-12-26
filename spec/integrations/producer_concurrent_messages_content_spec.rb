# frozen_string_literal: true

# This integration test verifies that messages produced at the same time arrive with their own
# payload, key and headers.
#
# `Producer#produce` builds each message in native memory that a thread reuses for its next
# message, so two messages in the making must never share it.
#
# Scenarios:
# 1. Threads that produce through one producer
# 2. Fibers of one thread that switch while a message is being built, from the `#to_s` of a header
# 3. Messages of very different sizes and header counts produced one after another
# 4. A message produced from the `#to_s` of a header of another message
#
# Uses librdkafka's mock cluster, so it needs no Kafka broker.
#
# Exit codes:
# - 0: every message arrived once and unchanged
# - 1: a message is missing, duplicated or changed

require_relative "support/mock_cluster"
require_relative "support/assert"
require "rdkafka"

TOPIC = "it-producer-concurrent-messages-content"
THREADS = 8
MESSAGES_PER_THREAD = 500
FIBERS = 20
MESSAGES_PER_FIBER = 25
# Bytes of payload: empty, usual, past the initial size of the native memory, and past the size up
# to which messages are built there
SIZES = [0, 1, 100, 5_000, 60_000, 70_000].freeze
HEADER_COUNTS = [0, 1, 9, 40].freeze
MANY_HEADERS = 300
TIMEOUT = 60

# Header value that runs the block when it is converted
class CallbackValue
  def initialize(value, &block)
    @value = value
    @block = block
  end

  def to_s
    @block.call
    @value
  end
end

def message(id, size: 100, header_count: 3)
  {
    payload: "#{id}|".ljust(size, id)[0, size],
    key: "key-#{id}",
    headers: Array.new(header_count) { |i| ["header-#{i}", "#{id}-#{i}"] }.to_h
  }
end

def consume(cluster, count)
  consumer = cluster.config("group.id": "#{TOPIC}-group", "auto.offset.reset": "earliest").consumer
  consumer.subscribe(TOPIC)
  consumed = {}
  duplicates = []
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + TIMEOUT

  while consumed.size < count && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
    received = consumer.poll(100)
    next unless received

    duplicates << received.key if consumed.key?(received.key)
    consumed[received.key] = { payload: received.payload, key: received.key, headers: received.headers }
  end

  assert_equal([], duplicates, "messages consumed more than once")

  consumed
ensure
  consumer&.close
end

MockCluster.run do |cluster|
  cluster.create_topic(TOPIC, 3)
  producer = cluster.config("linger.ms": 5).producer
  expected = Queue.new
  handles = Queue.new

  produce = lambda do |content, headers = content[:headers]|
    expected << content
    handles << producer.produce(topic: TOPIC, **content, headers: headers)
  end

  threads = Array.new(THREADS) do |thread|
    Thread.new do
      MESSAGES_PER_THREAD.times { |i| produce.call(message("thread-#{thread}-#{i}")) }
    end
  end
  threads.each(&:value)

  fibers = Array.new(FIBERS) do |fiber|
    Fiber.new do
      MESSAGES_PER_FIBER.times do |i|
        content = message("fiber-#{fiber}-#{i}")
        switching = content[:headers].transform_values { |value| CallbackValue.new(value) { Fiber.yield } }

        produce.call(content, switching)
      end
    end
  end

  until fibers.empty?
    fibers.each(&:resume)
    fibers.select!(&:alive?)
  end

  SIZES.product(HEADER_COUNTS).each_with_index do |(size, header_count), i|
    produce.call(message("size-#{i}", size: size, header_count: header_count))
  end

  # Not combined with the sizes, because JRuby cannot pass that many headers of a large message
  produce.call(message("many-headers", header_count: MANY_HEADERS))

  outer = message("outer")
  nesting = outer[:headers].each_with_index.to_h do |(name, value), i|
    [name, CallbackValue.new(value) { produce.call(message("inner-#{i}")) }]
  end
  produce.call(outer, nesting)

  Array.new(handles.size) { handles.pop }.each { |handle| handle.wait(max_wait_timeout_ms: TIMEOUT * 1_000) }
  producer.close

  expected = Array.new(expected.size) { expected.pop }.to_h { |content| [content[:key], content] }
  consumed = consume(cluster, expected.size)
  changed = expected.reject { |key, content| consumed[key] == content }.keys

  assert_equal([], changed, "#{changed.size} of #{expected.size} messages are missing or changed")
end
