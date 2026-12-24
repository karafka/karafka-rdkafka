# frozen_string_literal: true

# This integration test verifies that `ShareConsumer#close` succeeds after `Thread#kill`,
# `Thread#raise` or `Timeout` interrupted a `ShareConsumer#poll`.
#
# librdkafka gates the handle on the calling thread and releases the gate when the call returns.
# MRI delivers a pending `Thread#kill` at the boundary of a callback librdkafka serves inside the
# call, before the callback body runs, so no Ruby rescue can catch it: unwound there it skips the
# release and strands the gate on the killed thread, and `close` from another thread keeps raising
# `conflict`. `#poll` defers a pending kill until the native call has returned, so the release
# runs and `close` succeeds.
#
# `Thread#raise` and `Timeout` are not deferred: MRI delivers them inside the callback being
# served and FFI absorbs them there, so the call completes and releases the gate. The raised error
# can then be lost (an FFI behavior), so only the close is asserted.
#
# No broker is required: `poll` waits on the local queue, and the connection failures to the dead
# bootstrap address queue the error callback inside the call.
#
# Exit codes:
# - 0: every scenario ended with the consumer closed
# - 1: otherwise

require "rdkafka"
require "timeout"
require_relative "support/assert"

$stdout.sync = true

exit(0) unless RUBY_ENGINE == "ruby"

POLL_TIMEOUT_MS = 2_000
INTERRUPT_AFTER = 0.5
JOIN_TIMEOUT = 15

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

# 1. `Thread#kill` inside `poll`: the deferred kill fires when the call returns, so the poller
# dies without a value and the gate is released
consumer = build_consumer("kill")
poller = Thread.new { consumer.poll(POLL_TIMEOUT_MS) }
sleep(INTERRUPT_AFTER)
poller.kill
assert_equal(poller, poller.join(JOIN_TIMEOUT), "kill: the poller died", hard: true)
assert_equal(nil, poller.value, "kill: the poller was killed inside poll", hard: true)
# a gate stranded by the killed thread would raise `conflict` here
error = close_error(consumer)
assert_equal(nil, error&.code, "kill: close succeeded (got #{error.inspect})", hard: true)
assert(consumer.closed?, "kill: the consumer reports closed", hard: true)

# 2. `Thread#raise` inside `poll`: delivered inside a served callback and absorbed by FFI, the
# call completes and the gate is released
consumer = build_consumer("raise")
poller = Thread.new do
  consumer.poll(POLL_TIMEOUT_MS)
rescue Exception
  nil
end
sleep(INTERRUPT_AFTER)
poller.raise("boom")
assert_equal(poller, poller.join(JOIN_TIMEOUT), "raise: the poller finished", hard: true)
error = close_error(consumer)
assert_equal(nil, error&.code, "raise: close succeeded (got #{error.inspect})", hard: true)
assert(consumer.closed?, "raise: the consumer reports closed", hard: true)

# 3. `Timeout` inside `poll`: same delivery and absorption as `Thread#raise`
consumer = build_consumer("timeout")
poller = Thread.new do
  Timeout.timeout(INTERRUPT_AFTER) { consumer.poll(POLL_TIMEOUT_MS) }
rescue Exception
  nil
end
assert_equal(poller, poller.join(JOIN_TIMEOUT), "timeout: the poller finished", hard: true)
error = close_error(consumer)
assert_equal(nil, error&.code, "timeout: close succeeded (got #{error.inspect})", hard: true)
assert(consumer.closed?, "timeout: the consumer reports closed", hard: true)

puts "PASS: close succeeds after kill, raise and Timeout inside poll"
exit!(0)
