# frozen_string_literal: true

# This integration test documents what each interrupt does to librdkafka's in-use gate when it
# arrives during a `ShareConsumer#poll`.
#
# MRI delivers a pending `Thread#kill` at the boundary of a callback librdkafka serves inside the
# call, before the callback body runs, so no Ruby rescue can catch it: the kill unwinds the native
# call before the gate is released, stranding it on the killed thread's id. `Thread#raise` and
# `Timeout` are delivered inside the callback and absorbed by FFI, so the call completes and
# releases the gate; the raised error can be lost, so only the close is asserted.
#
# No broker is required: `poll` waits on the local queue, and the connection failures to the dead
# bootstrap address queue the error callback inside the call.
#
# Exit codes:
# - 0: every interrupt behaved as documented
# - 1: otherwise

require "rdkafka"
require "timeout"
require_relative "support/assert"

$stdout.sync = true

exit(0) unless RUBY_ENGINE == "ruby"

POLL_TIMEOUT_MS = 2_000
INTERRUPT_AFTER_MS = 500
JOIN_TIMEOUT_MS = 15_000

def build_consumer(name)
  consumer = Rdkafka::Config.new(
    "bootstrap.servers": "127.0.0.1:9999",
    "group.id": "share-consumer-killed-poll-close-#{name}"
  ).share_consumer

  consumer.subscribe("share-consumer-killed-poll-close-#{name}")
  consumer
end

# Returns the RdkafkaError raised by close, nil when close succeeded
def close_error(consumer)
  consumer.close
  nil
rescue Rdkafka::RdkafkaError => e
  e
end

# 1. `Thread#raise` inside `poll`: FFI absorbs it, the call completes and releases the gate
consumer = build_consumer("raise")
poller = Thread.new do
  consumer.poll(POLL_TIMEOUT_MS)
rescue Exception
  nil
end
sleep(INTERRUPT_AFTER_MS / 1000.0)
poller.raise("boom")
assert_equal(poller, poller.join(JOIN_TIMEOUT_MS / 1000.0), "raise: the poller finished", hard: true)
error = close_error(consumer)
assert_equal(nil, error&.code, "raise: close succeeded (got #{error.inspect})", hard: true)
assert(consumer.closed?, "raise: the consumer reports closed", hard: true)

# 2. `Timeout` inside `poll`: same as raise
consumer = build_consumer("timeout")
poller = Thread.new do
  Timeout.timeout(INTERRUPT_AFTER_MS / 1000.0) { consumer.poll(POLL_TIMEOUT_MS) }
rescue Exception
  nil
end
assert_equal(poller, poller.join(JOIN_TIMEOUT_MS / 1000.0), "timeout: the poller finished", hard: true)
error = close_error(consumer)
assert_equal(nil, error&.code, "timeout: close succeeded (got #{error.inspect})", hard: true)
assert(consumer.closed?, "timeout: the consumer reports closed", hard: true)

# 3. `Thread#kill` inside `poll`: the kill strands the gate on the killed thread's id, so a close
#    from this thread raises `conflict`
consumer = build_consumer("kill")
poller = Thread.new { consumer.poll(POLL_TIMEOUT_MS) }
sleep(INTERRUPT_AFTER_MS / 1000.0)
poller.kill
assert_equal(poller, poller.join(JOIN_TIMEOUT_MS / 1000.0), "kill: the poller died", hard: true)
assert_equal(nil, poller.value, "kill: the poller was killed inside poll", hard: true)
error = close_error(consumer)
assert_equal(:conflict, error&.code, "kill: close raised conflict (got #{error.inspect})", hard: true)

puts "PASS: raise and Timeout release the gate; a kill strands it and close raises conflict"
# The killed consumer cannot be closed from this thread: a normal exit would run the finalizer and
# the at_exit client close, and both raise conflict on the stranded gate
exit!(0)
