# frozen_string_literal: true

# This integration test verifies that `ShareConsumer#close` keeps raising `conflict` after a thread
# was killed inside `ShareConsumer#poll`.
#
# librdkafka marks the share handle in use for the duration of a call (`rd_kafka_share_acquire`)
# and clears the mark when the call returns (`rd_kafka_share_release`). On MRI a pending
# `Thread#kill` is delivered as librdkafka serves a queued callback inside the call, before the
# callback body runs, so no Ruby rescue can catch it: the kill unwinds the native call and the
# release never runs. The mark stays set, every later gated call raises `conflict` - including the
# ones `#close` makes - and the consumer can never be closed.
#
# `Thread#raise` and `Timeout` did not leave the mark on MRI 4.0: MRI defers their delivery out of
# the blocking call, so the release runs. Not asserted here. JRuby delivers the kill only after
# the call returns too, so this holds on MRI only.
#
# No broker is required: `poll` waits on the local queue, and the connection failures to the dead
# bootstrap address queue the error callback inside the call.
#
# Exit codes:
# - 0: both closes raised `conflict`
# - 1: otherwise

require "rdkafka"
require_relative "support/assert"

$stdout.sync = true

exit(0) unless RUBY_ENGINE == "ruby"

POLL_TIMEOUT_MS = 2_000
SECOND_CLOSE_AFTER = 2

consumer = Rdkafka::Config.new(
  "bootstrap.servers": "127.0.0.1:9999",
  "group.id": "share-consumer-killed-poll-close-conflict"
).share_consumer

consumer.subscribe("share-consumer-killed-poll-close-conflict")

def close_error(consumer)
  consumer.close
  nil
rescue Rdkafka::RdkafkaError => e
  e
end

poller = Thread.new { consumer.poll(POLL_TIMEOUT_MS) }

sleep(0.5)
poller.kill
poller.join

# A killed thread has no value; a poller that finished the call has its batch instead
assert_equal(nil, poller.value, "the poller was killed inside poll")

error = close_error(consumer)
assert_equal(
  :conflict,
  error&.code,
  "the first close raised conflict (got #{error.inspect})",
  hard: true
)

sleep(SECOND_CLOSE_AFTER)

error = close_error(consumer)
assert_equal(
  :conflict,
  error&.code,
  "the close #{SECOND_CLOSE_AFTER}s later raised conflict (got #{error.inspect})",
  hard: true
)

puts "PASS: close keeps raising conflict after a thread was killed inside poll"
# The consumer cannot be closed: a normal exit would run the finalizer and the at_exit client close,
# and both raise conflict on the leaked mark
exit!(0)
