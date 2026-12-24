# frozen_string_literal: true

# This integration test verifies that `ShareConsumer#close` keeps raising `conflict` after a thread
# was killed inside `ShareConsumer#poll`.
#
# The kill lands at the invocation boundary of a callback librdkafka serves inside the call, before
# the callback body runs, so no Ruby rescue can catch it: it unwinds the native call and
# `rd_kafka_share_release` never runs, leaving the mark taken by `rd_kafka_share_acquire` set.
#
# `Thread#raise` and `Timeout` do not leave the mark: MRI delivers them only after the blocking
# call returns, so the release runs. Not asserted here. JRuby delivers the kill after the call
# returns too, so this holds on MRI only.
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
SECOND_CLOSE_AFTER_MS = 2_000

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

sleep(SECOND_CLOSE_AFTER_MS / 1000.0)

error = close_error(consumer)
assert_equal(
  :conflict,
  error&.code,
  "the close #{SECOND_CLOSE_AFTER_MS / 1000}s later raised conflict (got #{error.inspect})",
  hard: true
)

puts "PASS: close keeps raising conflict after a thread was killed inside poll"
# The consumer cannot be closed: a normal exit would run the finalizer and the at_exit client close,
# and both raise conflict on the leaked mark
exit!(0)
