# frozen_string_literal: true

# This integration test verifies that `ShareConsumer#close` called from a callback that fires inside
# one of the consumer's own calls raises `Rdkafka::CloseInCallError` at once instead of hanging, and
# that the consumer can still be closed after the callback returns.
#
# Two callbacks are covered:
# - the statistics callback, which fires while `events_poll` serves the local queue;
# - the acknowledgement commit callback, which fires when a commit completes.
#
# Each part that drives a callback runs in a thread bounded by a timeout, so a regression that makes
# `close` hang again exits with 1 instead of blocking the process until the CI job timeout.
#
# Requires a running Kafka broker with share groups enabled at 127.0.0.1:9092.
#
# Exit codes:
# - 0: both callbacks raised `CloseInCallError`, left the consumer open, and it closed afterwards
# - 1: an assertion failed or a close hung

require "rdkafka"
require "securerandom"
require_relative "support/assert"
require_relative "support/share_group"
require_relative "support/wait_for_topic"

$stdout.sync = true

BOOTSTRAP = "127.0.0.1:9092"
POLL_TIMEOUT = 20

# Runs the block in a thread and fails the spec if it does not finish within `timeout` seconds. A
# `close` that hangs (the bug this spec guards against) would otherwise block the process until the
# CI job timeout with no exit code.
def within(timeout)
  thread = Thread.new { yield }
  return if thread.join(timeout)

  fail_spec("timed out after #{timeout}s: a close hung instead of raising CloseInCallError", hard: true)
end

# Close from the statistics callback.
stats_consumer = Rdkafka::Config.new(
  "bootstrap.servers": BOOTSTRAP,
  "group.id": "share-close-in-callback-stats-#{SecureRandom.hex(4)}",
  "statistics.interval.ms": 100
).share_consumer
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
  stats_consumer.events_poll(200) while stats_outcome.nil? && Time.now < deadline
end
Rdkafka::Config.statistics_callback = nil

assert(!stats_outcome.nil?, "statistics callback did not fire within #{POLL_TIMEOUT}s", hard: true)
assert_equal(Rdkafka::CloseInCallError, stats_outcome, "close from the statistics callback", hard: true)
assert(!stats_consumer.closed?, "consumer must stay open after the rejected close", hard: true)

# The same thread that served the callback can close once the callback has returned
stats_consumer.close
assert(stats_consumer.closed?, "consumer must close after the callback returns", hard: true)

# Close from the acknowledgement commit callback.
topic = "share-close-in-callback-#{SecureRandom.hex(6)}"
group = "share-close-in-callback-group-#{SecureRandom.hex(4)}"
admin = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP).admin
admin.create_topic(topic, 1, 1).wait(max_wait_timeout_ms: 15_000)
WaitForTopic.wait_for_topic(admin, topic, partitions: 1)
ShareGroup.start_from_earliest(admin, group)
admin.close

producer = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP).producer
handles = 3.times.map { |i| producer.produce(topic: topic, payload: "payload-#{i}") }
handles.each { |handle| handle.wait(max_wait_timeout_ms: 15_000) }
producer.close

ack_consumer = Rdkafka::Config.new(
  "bootstrap.servers": BOOTSTRAP,
  "group.id": group,
  "share.acknowledgement.mode": "explicit"
).share_consumer
ack_outcome = nil

ack_consumer.acknowledgement_commit_callback = lambda do |_results, _error|
  next if ack_outcome

  begin
    ack_consumer.close
    ack_outcome = :closed
  rescue => e
    ack_outcome = e.class
  end
end
ack_consumer.subscribe(topic)

messages = []
30.times do
  messages = ack_consumer.poll(1_000)
  break unless messages.empty?
end
assert(!messages.empty?, "no records delivered to the ack-commit consumer", hard: true)

messages.each { |message| ack_consumer.acknowledge(message, :accept) }
ack_consumer.commit_async

within(POLL_TIMEOUT + 5) do
  deadline = Time.now + POLL_TIMEOUT
  ack_consumer.poll(200) while ack_outcome.nil? && Time.now < deadline
end

assert(!ack_outcome.nil?, "acknowledgement commit callback did not fire within #{POLL_TIMEOUT}s", hard: true)
assert_equal(Rdkafka::CloseInCallError, ack_outcome, "close from the acknowledgement commit callback", hard: true)
assert(!ack_consumer.closed?, "consumer must stay open after the rejected close", hard: true)

ack_consumer.close
assert(ack_consumer.closed?, "consumer must close after the callback returns", hard: true)

puts "OK: close from the statistics and acknowledgement commit callbacks raised CloseInCallError"
