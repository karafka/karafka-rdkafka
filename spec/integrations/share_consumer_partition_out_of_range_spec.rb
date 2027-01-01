# frozen_string_literal: true

# This integration test verifies that `ShareConsumer#acknowledge` and `#acknowledge_batch` raise
# `RangeError` for a partition that does not fit in a 32-bit integer, on every Ruby engine, and
# leave the real record alone: a copy of a delivered record whose partition keeps that record's
# lower 32 bits must not archive it.
#
# Scenarios, alternating `#acknowledge` and `#acknowledge_batch`:
# - `:reject` of such a copy raises `RangeError`
# - the released records come back with an incremented delivery count
#
# Requires a running Kafka broker with share groups enabled at 127.0.0.1:9092.
#
# Exit codes:
# - 0: every call raised and every released record came back
# - 1: a call did not raise or a record was archived instead of staying for redelivery

require "rdkafka"
require "securerandom"
require_relative "support/assert"
require_relative "support/share_group"
require_relative "support/wait_for_topic"

BOOTSTRAP = "127.0.0.1:9092"
TOPIC = "share-partition-out-of-range-#{SecureRandom.hex(6)}"
GROUP = "share-partition-out-of-range-group-#{SecureRandom.hex(4)}"
PARTITIONS = [0, 1].freeze
MESSAGES = 8

admin = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP).admin
admin.create_topic(TOPIC, PARTITIONS.size, 1).wait(max_wait_timeout_ms: 15_000)
WaitForTopic.wait_for_topic(admin, TOPIC, partitions: PARTITIONS.size)
ShareGroup.start_from_earliest(admin, GROUP)
admin.close

producer = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP).producer
MESSAGES.times
  .map { |i| producer.produce(topic: TOPIC, payload: "payload-#{i}", partition: i % PARTITIONS.size) }
  .each { |handle| handle.wait(max_wait_timeout_ms: 15_000) }
producer.close

consumer = Rdkafka::Config.new(
  "bootstrap.servers": BOOTSTRAP,
  "group.id": GROUP,
  "share.acknowledgement.mode": "explicit"
).share_consumer

consumer.subscribe(TOPIC)

def out_of_range(message)
  Struct.new(:topic, :partition, :offset).new(message.topic, message.partition + 2**32, message.offset)
end

first_delivery = {}

begin
  30.times do
    batch = consumer.poll(1_000)
    next if batch.empty?

    batch.each_with_index do |message, index|
      copy = out_of_range(message)

      error = begin
        index.odd? ? consumer.acknowledge(copy, :reject) : consumer.acknowledge_batch([copy], :reject)
        nil
      rescue RangeError => e
        e
      end

      assert(error, "rejecting a copy of #{message.topic}/#{message.partition}@#{message.offset} in partition #{message.partition} + 2**32 raises RangeError")
      consumer.acknowledge(message, :release)
    end

    batch.each { |message| first_delivery[message.payload] = message }
    break if first_delivery.size >= MESSAGES
  end

  assert_equal(MESSAGES, first_delivery.size, "every record was delivered")

  redelivered = {}

  40.times do
    batch = consumer.poll(1_000)
    batch.each do |message|
      redelivered[message.payload] = message
      consumer.acknowledge(message)
    end
    break if (first_delivery.keys - redelivered.keys).empty?
  end

  consumer.commit_sync

  first_delivery.each_key do |payload|
    assert(redelivered.key?(payload), "#{payload} comes back after its release")
    assert(redelivered[payload].delivery_count >= 2, "#{payload} comes back with an incremented delivery count")
  end
ensure
  consumer.close
end
