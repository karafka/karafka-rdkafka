# frozen_string_literal: true

# This integration test verifies that many threads producing to new topics at once create exactly
# one librdkafka topic handle per topic, never hand a missing handle to librdkafka, and that
# `close` destroys every handle created.
#
# The first `produce` to a topic creates its topic handle. That check-then-create was not atomic:
# on JRuby, where threads run in parallel, concurrent first produces created several handles for
# one topic (all but the last leaked, as `close` destroys only the stored one), or found the
# config stored without its handle and passed a NULL handle to `rd_kafka_producev`, which crashed
# the process with a segfault. Handle creation is now serialized per producer.
#
# The messages go to topics that do not exist, with a short `message.timeout.ms`: only the topic
# handles matter here, not the deliveries.
#
# Requires a running Kafka broker at localhost:9092.
#
# Exit codes:
# - 0: one topic handle per topic, no errors, and every handle destroyed by `close`
# - 1: duplicate or missing topic handles, a produce error, or a handle not destroyed by `close`

require "rdkafka"
require "securerandom"
require_relative "support/native_call_counter"

THREADS = 16
TOPICS = Array.new(20) { "it-concurrent-first-produce-#{SecureRandom.uuid}" }
CLOSE_TIMEOUT = 10

NativeCallCounter.watch(:rd_kafka_topic_new, by: ->(_inner, topic_name, _config) { topic_name }) do |handle|
  !handle.null?
end
NativeCallCounter.watch(:rd_kafka_topic_destroy)

producer = Rdkafka::Config.new(
  "bootstrap.servers": "localhost:9092",
  "message.timeout.ms": 1_000
).producer

start = Queue.new
errors = Queue.new

threads = Array.new(THREADS) do
  Thread.new do
    start.pop

    TOPICS.each do |topic_name|
      producer.produce(topic: topic_name, payload: "payload")
    rescue => e
      errors << e
    end
  end
end

THREADS.times { start << true }
threads.each(&:join)

exit!(1) unless errors.empty?

counts = TOPICS.map { |topic_name| NativeCallCounter.count(:rd_kafka_topic_new, topic_name) }

exit!(1) unless counts.all?(1)

closer = Thread.new { producer.close }

exit!(1) unless closer.join(CLOSE_TIMEOUT)
exit(1) unless NativeCallCounter.balanced?(:rd_kafka_topic_new, :rd_kafka_topic_destroy)

exit(0)
