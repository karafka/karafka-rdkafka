# frozen_string_literal: true

# This integration test verifies that `Consumer#close` called from a callback that fires inside one
# of the consumer's own calls raises `Rdkafka::CloseInCallbackError` at once instead of hanging, and
# that the consumer can still be closed after the callback returns.
#
# Three cases are covered:
# - the statistics callback, which fires while `poll` serves the consumer queue;
# - the rebalance callback, which fires when a subscription receives its first assignment;
# - the block passed to `events_poll_nb_each`, which runs while that method drains the queue.
#
# Requires a running Kafka broker at 127.0.0.1:9092.
#
# Exit codes:
# - 0: all three raised `CloseInCallbackError`, left the consumer open, and it closed afterwards
# - 1: an assertion failed or a close hung

require "rdkafka"
require "securerandom"
require_relative "support/assert"
require_relative "support/wait"
require_relative "support/wait_for_topic"

BOOTSTRAP = "127.0.0.1:9092"
POLL_TIMEOUT = 20

# Close from the statistics callback.
stats_consumer = Rdkafka::Config.new(
  "bootstrap.servers": BOOTSTRAP,
  "group.id": "consumer-close-in-callback-stats-#{SecureRandom.hex(4)}",
  "statistics.interval.ms": 100
).consumer
stats_name = stats_consumer.name
stats_outcome = nil

Rdkafka::Config.statistics_callback = lambda do |stats|
  next if stats_outcome || stats["name"] != stats_name

  begin
    stats_consumer.close
    stats_outcome = :closed
  rescue => e
    stats_outcome = e.class
  end
end

within(POLL_TIMEOUT + 5) do
  deadline = Time.now + POLL_TIMEOUT
  stats_consumer.poll(200) while stats_outcome.nil? && Time.now < deadline
end
Rdkafka::Config.statistics_callback = nil

assert(!stats_outcome.nil?, "statistics callback did not fire within #{POLL_TIMEOUT}s", hard: true)
assert_equal(Rdkafka::CloseInCallbackError, stats_outcome, "close from the statistics callback", hard: true)
assert(!stats_consumer.closed?, "consumer must stay open after the rejected close", hard: true)

# The same thread that served the callback can close once the callback has returned
stats_consumer.close
assert(stats_consumer.closed?, "consumer must close after the callback returns", hard: true)

# Close from the rebalance callback.
topic = "consumer-close-in-callback-#{SecureRandom.hex(6)}"
admin = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP).admin
admin.create_topic(topic, 1, 1).wait(max_wait_timeout_ms: 15_000)
WaitForTopic.wait_for_topic(admin, topic, partitions: 1)
admin.close

rebalance_state = {}
listener = Struct.new(:state) do
  def on_partitions_assigned(_tpl)
    return if state[:outcome]

    begin
      state[:consumer].close
      state[:outcome] = :closed
    rescue => e
      state[:outcome] = e.class
    end
  end
end.new(rebalance_state)

config = Rdkafka::Config.new(
  "bootstrap.servers": BOOTSTRAP,
  "group.id": "consumer-close-in-callback-rebalance-#{SecureRandom.hex(4)}"
)
config.consumer_rebalance_listener = listener
rebalance_consumer = config.consumer
rebalance_state[:consumer] = rebalance_consumer
rebalance_consumer.subscribe(topic)

within(POLL_TIMEOUT + 5) do
  deadline = Time.now + POLL_TIMEOUT
  rebalance_consumer.poll(200) while rebalance_state[:outcome].nil? && Time.now < deadline
end

assert(!rebalance_state[:outcome].nil?, "rebalance callback did not fire within #{POLL_TIMEOUT}s", hard: true)
assert_equal(Rdkafka::CloseInCallbackError, rebalance_state[:outcome], "close from the rebalance callback", hard: true)
assert(!rebalance_consumer.closed?, "consumer must stay open after the rejected close", hard: true)

rebalance_consumer.close
assert(rebalance_consumer.closed?, "consumer must close after the callback returns", hard: true)

# Close from the block passed to `events_poll_nb_each`. The statistics callback makes the drain
# serve events, so the block runs without any stubbing.
poll_config = Rdkafka::Config.new(
  "bootstrap.servers": BOOTSTRAP,
  "group.id": "consumer-close-in-callback-events-poll-#{SecureRandom.hex(4)}",
  "statistics.interval.ms": 100
)
poll_config.consumer_poll_set = false
poll_consumer = poll_config.consumer
poll_outcome = nil

within(POLL_TIMEOUT + 5) do
  deadline = Time.now + POLL_TIMEOUT
  while poll_outcome.nil? && Time.now < deadline
    poll_consumer.events_poll_nb_each do |_count|
      begin
        poll_consumer.close
        poll_outcome = :closed
      rescue => e
        poll_outcome = e.class
      end
      :stop
    end
  end
end

assert(!poll_outcome.nil?, "events_poll_nb_each block did not run within #{POLL_TIMEOUT}s", hard: true)
assert_equal(Rdkafka::CloseInCallbackError, poll_outcome, "close from the events_poll_nb_each block", hard: true)
assert(!poll_consumer.closed?, "consumer must stay open after the rejected close", hard: true)

poll_consumer.close
assert(poll_consumer.closed?, "consumer must close after the block returns", hard: true)
