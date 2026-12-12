# frozen_string_literal: true

# This integration test verifies that `Producer#close` called from a callback that fires inside one
# of the producer's own calls raises `Rdkafka::CloseInCallbackError` at once instead of raising
# `ThreadError`, and that the producer can still be closed after the callback returns.
#
# Two callbacks are covered:
# - the statistics callback, which fires on the polling thread;
# - the delivery callback, which fires when a produced message is reported.
#
# Requires a running Kafka broker at 127.0.0.1:9092.
#
# Exit codes:
# - 0: both callbacks raised `CloseInCallbackError`, left the producer open, and it closed afterwards
# - 1: an assertion failed

require "rdkafka"
require "securerandom"
require_relative "support/assert"
require_relative "support/wait_for_topic"

BOOTSTRAP = "127.0.0.1:9092"
WAIT_TIMEOUT = 20

# Waits until the block returns a truthy value or the timeout passes
def wait_until(timeout)
  deadline = Time.now + timeout
  sleep(0.05) until yield || Time.now > deadline
end

# Close from the statistics callback, served on the polling thread.
stats_producer = Rdkafka::Config.new(
  "bootstrap.servers": BOOTSTRAP,
  "statistics.interval.ms": 100
).producer
stats_name = stats_producer.name
stats_outcome = nil

Rdkafka::Config.statistics_callback = lambda do |stats|
  next if stats_outcome || stats["name"] != stats_name

  begin
    stats_producer.close
    stats_outcome = :closed
  rescue => e
    stats_outcome = e.class
  end
end

wait_until(WAIT_TIMEOUT) { stats_outcome }
Rdkafka::Config.statistics_callback = nil

assert(!stats_outcome.nil?, "statistics callback did not fire within #{WAIT_TIMEOUT}s", hard: true)
assert_equal(Rdkafka::CloseInCallbackError, stats_outcome, "close from the statistics callback", hard: true)
assert(!stats_producer.closed?, "producer must stay open after the rejected close", hard: true)

stats_producer.close
assert(stats_producer.closed?, "producer must close after the callback returns", hard: true)

# Close from the delivery callback, served on the polling thread.
topic = "producer-close-in-callback-#{SecureRandom.hex(6)}"
admin = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP).admin
admin.create_topic(topic, 1, 1).wait(max_wait_timeout_ms: 15_000)
WaitForTopic.wait_for_topic(admin, topic, partitions: 1)
admin.close

delivery_producer = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP).producer
delivery_outcome = nil

delivery_producer.delivery_callback = lambda do |_report, _handle|
  next if delivery_outcome

  begin
    delivery_producer.close
    delivery_outcome = :closed
  rescue => e
    delivery_outcome = e.class
  end
end
delivery_producer.produce(topic: topic, payload: "close-in-callback")

wait_until(WAIT_TIMEOUT) { delivery_outcome }

assert(!delivery_outcome.nil?, "delivery callback did not fire within #{WAIT_TIMEOUT}s", hard: true)
assert_equal(Rdkafka::CloseInCallbackError, delivery_outcome, "close from the delivery callback", hard: true)
assert(!delivery_producer.closed?, "producer must stay open after the rejected close", hard: true)

delivery_producer.close
assert(delivery_producer.closed?, "producer must close after the callback returns", hard: true)

puts "OK: close from the statistics and delivery callbacks raised CloseInCallbackError"
