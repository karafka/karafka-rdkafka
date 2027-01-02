# frozen_string_literal: true

# This integration test verifies that building a small message in the reusable native buffer
# (`rd_kafka_produceva`) stays cheaper than the variadic `rd_kafka_producev` it replaced.
#
# The buffered call exists only to lower the cost of `Producer#produce`, and everything done before
# it (sizing the headers, converting the ones that are not Strings) eats into that gain. Nothing
# else fails when the gain is gone, because the messages sent are the same.
#
# Scenarios:
# 1. Small messages, with String headers and with headers that need a conversion, go through the
#    buffered call. Ones over 64 KB, also only once a header is converted, go through the variadic
# 2. Small messages take less CPU and fewer allocations than the same ones forced through the
#    variadic call
#
# Both sides of the comparison run in this process, in alternating rounds, and only their order is
# checked, so the result does not depend on how fast the machine is. CPU time of the producing
# thread is used and the best round of each side is taken, to leave out the noise of a busy host.
#
# The costs are checked only on MRI: JRuby does not count allocations, and its JIT compiles in the
# background for much longer than this spec runs.
#
# The broker is unreachable on purpose: `#produce` only enqueues, so no Kafka broker is needed.
#
# Exit codes:
# - 0: small messages use the buffered call and it is the cheaper one
# - 1: a message used the wrong native call, or the buffered call is not cheaper

require "rdkafka"
require_relative "support/assert"
require_relative "support/native_call_counter"

$stdout.sync = true

TOPIC = "it-producer-buffered-produce-cost"
ROUNDS = 40
MESSAGES_PER_ROUND = 500

# Header value with a `#to_s` too large for the buffer
class LargeValue
  CONTENT = ("x" * 70_000).freeze

  def to_s
    CONTENT
  end
end

def message(headers = nil, size: 100)
  { topic: TOPIC, payload: "x" * size, key: "key", headers: headers }
end

SMALL = {
  "no headers" => message,
  "1 String header" => message({ "name" => "value" }),
  "5 String headers" => message(Array.new(5) { |i| ["name-#{i}", "value-#{i}"] }.to_h),
  "header with an array of Strings" => message({ "name" => %w[a b c] }),
  "Integer header value" => message({ "name" => 12_345 }),
  "Symbol header name" => message({ name: "value" })
}.freeze

LARGE = {
  "70 KB payload" => message(size: 70_000),
  "70 KB String header" => message({ "name" => LargeValue::CONTENT }),
  "header with a 70 KB #to_s" => message({ "name" => LargeValue.new })
}.freeze

def build_producer
  Rdkafka::Config.new(
    "bootstrap.servers": "127.0.0.1:1",
    "queue.buffering.max.messages": 100_000,
    log_level: 0
  ).producer
end

# @return [Float] CPU microseconds of this thread per produced message
def cpu_cost(producer, message)
  started = Process.clock_gettime(Process::CLOCK_THREAD_CPUTIME_ID)
  MESSAGES_PER_ROUND.times { producer.produce(**message) }
  (Process.clock_gettime(Process::CLOCK_THREAD_CPUTIME_ID) - started) / MESSAGES_PER_ROUND * 1_000_000
ensure
  producer.purge
end

# @return [Integer] objects allocated per produced message
def allocations(producer, message)
  before = GC.stat(:total_allocated_objects)
  MESSAGES_PER_ROUND.times { producer.produce(**message) }
  (GC.stat(:total_allocated_objects) - before) / MESSAGES_PER_ROUND
ensure
  producer.purge
end

# @return [Array<Integer>] number of buffered and of variadic native calls for one message
def native_calls(producer, message)
  NativeCallCounter.reset
  producer.produce(**message)
  [NativeCallCounter.count(:rd_kafka_produceva), NativeCallCounter.count(:rd_kafka_producev)]
ensure
  producer.purge
end

if RUBY_ENGINE == "ruby"
  producer = build_producer
  variadic_producer = build_producer
  # Explicit arguments, because a splat would add an allocation to this side only
  variadic_producer.define_singleton_method(:bufferable?) do |_payload, _key, _partition, _size|
    false
  end

  SMALL.each do |name, message|
    buffered = []
    variadic = []

    ROUNDS.times do
      buffered << cpu_cost(producer, message)
      variadic << cpu_cost(variadic_producer, message)
    end

    costs = format("%.2f us buffered, %.2f us variadic", buffered.min, variadic.min)
    puts "#{name}: #{costs}"
    assert(buffered.min < variadic.min, "#{name}: the buffered call takes more CPU (#{costs})")

    allocated = [allocations(producer, message), allocations(variadic_producer, message)]
    assert(
      allocated[0] < allocated[1],
      "#{name}: the buffered call does not allocate less (buffered, variadic: #{allocated})"
    )
  end

  producer.close
  variadic_producer.close
end

# Only now, because the counting wrappers would add to the measured costs, and with no producer
# open, because on JRuby a polling thread can miss a binding while the wrappers are added
NativeCallCounter.watch(:rd_kafka_produceva)
NativeCallCounter.watch(:rd_kafka_producev)

producer = build_producer

SMALL.each do |name, message|
  assert_equal([1, 0], native_calls(producer, message), "#{name}: buffered and variadic calls")
end

LARGE.each do |name, message|
  assert_equal([0, 1], native_calls(producer, message), "#{name}: buffered and variadic calls")
end

producer.close
