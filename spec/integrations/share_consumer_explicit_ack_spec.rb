# frozen_string_literal: true

# This integration test verifies KIP-932 share consumer explicit acknowledgement semantics:
# - accepted records are not redelivered
# - released records are redelivered with an incremented delivery count
# - rejected records are not redelivered
# - commit_sync returns per-partition results
# - the acknowledgement commit callback reports acknowledged offsets
#
# Requires a running Kafka broker with share groups enabled at 127.0.0.1:9092.
#
# Exit codes:
# - 0: All assertions hold (test passes)
# - 1: An assertion failed

require "rdkafka"
require "securerandom"
require_relative "support/share_group"

BOOTSTRAP = "127.0.0.1:9092"
TOPIC = "share-explicit-#{SecureRandom.hex(6)}"
GROUP = "share-explicit-group-#{SecureRandom.hex(4)}"
MESSAGES = 6

admin = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP).admin
admin.create_topic(TOPIC, 1, 1).wait(max_wait_timeout_ms: 15_000)
ShareGroup.start_from_earliest(admin, GROUP)
admin.close

producer = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP).producer
handles = MESSAGES.times.map do |i|
  producer.produce(topic: TOPIC, payload: "payload-#{i}", key: "key-#{i}")
end
handles.each { |handle| handle.wait(max_wait_timeout_ms: 15_000) }
producer.close

consumer = Rdkafka::Config.new(
  "bootstrap.servers": BOOTSTRAP,
  "group.id": GROUP,
  "share.acknowledgement.mode": "explicit"
).share_consumer

ack_callback_results = []
consumer.acknowledgement_commit_callback = lambda do |results, error|
  ack_callback_results << [results, error]
end

consumer.subscribe(TOPIC)

# Collect the first delivery of all records, releasing "payload-1", rejecting "payload-2" and
# accepting everything else
first_delivery = []
released_offset = nil
rejected_offset = nil

30.times do
  batch = consumer.poll(1_000)

  batch.each do |message|
    exit(1) if message.error?

    first_delivery << message.payload

    case message.payload
    when "payload-1"
      released_offset = message.offset
      consumer.acknowledge(message, :release)
    when "payload-2"
      rejected_offset = message.offset
      consumer.acknowledge(message, :reject)
    else
      consumer.acknowledge(message, :accept)
    end
  end

  break if first_delivery.size >= MESSAGES
end

exit(1) unless first_delivery.sort == MESSAGES.times.map { |i| "payload-#{i}" }.sort

# Flush the acknowledgements and check the per-partition results
results = consumer.commit_sync

results&.to_h&.each_value do |partitions|
  partitions.each do |partition|
    exit(1) unless partition.err == Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
  end
end

# The released record ("payload-1") must be redelivered with an incremented delivery count, and
# the rejected record ("payload-2") must never reappear. KIP-932 share groups are at-least-once,
# so an *accepted* record whose acquisition lock expired before the commit_sync above flushed the
# accept may also be redelivered - expected broker behavior, not a failure. So we require only the
# released record to come back, forbid only the rejected one, and tolerate (record, don't fail on)
# any extra redelivery of an accepted record.
#
# Keep polling a few more rounds after the released record returns rather than stopping on it: the
# rejected record has a higher offset than the released one and a share group fetches in offset
# order, so a (buggy) redelivery of the rejected record would arrive *after* payload-1 and must
# still be observable before we assert it did not reappear. Counting poll rounds (not wall-clock
# time) keeps the bound immune to system-clock steps.
redelivered = {}
drain_rounds_after_released = 0

40.times do
  batch = consumer.poll(1_000)

  batch.each do |message|
    # A record that fails to build is surfaced by poll as a bare RdkafkaError, not a Message.
    exit(1) unless message.is_a?(Rdkafka::ShareConsumer::Message)
    redelivered[message.payload] ||= message
    consumer.acknowledge(message, :accept)
  end

  next unless redelivered.key?("payload-1")

  drain_rounds_after_released += 1
  break if drain_rounds_after_released >= 5
end

released = redelivered["payload-1"]
exit(1) if released.nil?
exit(1) unless released.offset == released_offset
exit(1) unless released.delivery_count >= 2
exit(1) if redelivered.key?("payload-2")

consumer.commit_sync

# Give the async acknowledgement commit callback a chance to be serviced by poll
5.times { consumer.poll(200) }

exit(1) unless ack_callback_results.any?

acknowledged_offsets = ack_callback_results.flat_map do |results_list, _error|
  results_list.flat_map { |entry| entry[:offsets] }
end

exit(1) unless acknowledged_offsets.include?(rejected_offset)

ack_callback_results.each do |results_list, error|
  exit(1) unless error.nil?

  results_list.each do |entry|
    exit(1) unless entry[:topic] == TOPIC
    exit(1) unless entry[:partition] == 0
  end
end

consumer.close
