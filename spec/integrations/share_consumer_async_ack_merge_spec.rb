# frozen_string_literal: true

# This integration test verifies that share consumer acknowledgements from several commit_async
# calls, queued while an earlier async acknowledgement request is still in flight, reach the broker
# in ascending offset order.
#
# librdkafka merges every async commit issued for a partition while a request is in flight into
# the batch pending for that partition. Without sorting the merged entries, acknowledging
# interleaved offsets across commits (e.g. every fourth record per commit_async, as multiple
# threads acknowledging records of the same partition do) produces a non-ascending batch that the
# broker rejects as a whole with INVALID_REQUEST, losing the acknowledgements until their
# acquisition locks expire. The bundled librdkafka is patched to sort merged batches
# (dist/patches/rdkafka_share_async_ack_sort.patch).
#
# Covers a single-partition topic and a two-partition topic, where every commit_async sweeps up
# the pending acknowledgements of both partitions.
#
# Requires a running Kafka broker with share groups enabled at 127.0.0.1:9092.
#
# Exit codes:
# - 0: All acknowledgements were accepted in ascending order (test passes)
# - 1: The broker rejected an acknowledgement batch, or a batch was not ascending

require "rdkafka"
require "securerandom"
require_relative "support/share_group"

BOOTSTRAP = "127.0.0.1:9092"
MESSAGES_PER_PARTITION = 20
# Number of commit_async calls the delivered records are spread across
SLICES = 4

def run_scenario(partitions)
  topic = "share-async-ack-merge-#{SecureRandom.hex(6)}"
  group = "share-async-ack-merge-group-#{SecureRandom.hex(4)}"

  admin = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP).admin
  admin.create_topic(topic, partitions, 1).wait(max_wait_timeout_ms: 15_000)
  ShareGroup.start_from_earliest(admin, group)
  admin.close

  producer = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP).producer
  handles = partitions.times.flat_map do |partition|
    MESSAGES_PER_PARTITION.times.map do |i|
      producer.produce(topic: topic, partition: partition, payload: "payload-#{partition}-#{i}")
    end
  end
  handles.each { |handle| handle.wait(max_wait_timeout_ms: 15_000) }
  producer.close

  consumer = Rdkafka::Config.new(
    "bootstrap.servers": BOOTSTRAP,
    "group.id": group,
    "share.acknowledgement.mode": "explicit"
  ).share_consumer

  results = Queue.new
  consumer.acknowledgement_commit_callback = ->(offsets, error) { results << [offsets, error] }
  consumer.subscribe(topic)

  # In explicit mode every delivered record must be acknowledged before the next poll. Each
  # batch is spread across SLICES commit_async calls so the offsets merged into the batch pending
  # for its partition interleave: only the first commit_async goes out immediately, the following
  # ones queue up behind it.
  messages = []
  60.times do
    batch = consumer.poll(1_000)
    next if batch.empty?

    batch.each do |message|
      exit(1) unless message.is_a?(Rdkafka::ShareConsumer::Message)
    end

    slices = Hash.new { |hash, key| hash[key] = [] }
    batch.group_by(&:partition).each_value do |partition_messages|
      partition_messages.each_with_index { |message, i| slices[i % SLICES] << message }
    end

    slices.each_value do |slice|
      slice.each { |message| consumer.acknowledge(message, :accept) }
      consumer.commit_async
    end

    messages.concat(batch)
    break if messages.size >= partitions * MESSAGES_PER_PARTITION
  end

  consumer.commit_sync

  exit(1) unless messages.map(&:partition).uniq.sort == partitions.times.to_a

  expected = messages.map { |message| [message.partition, message.offset] }.sort
  acknowledged = []
  errors = []

  20.times do
    consumer.poll(500)

    until results.empty?
      offsets, error = results.pop
      errors << error if error

      offsets.each do |partition_offsets|
        exit(1) unless partition_offsets[:offsets] == partition_offsets[:offsets].sort

        partition_offsets[:offsets].each do |offset|
          acknowledged << [partition_offsets[:partition], offset]
        end
      end
    end

    break if errors.any? || acknowledged.size >= expected.size
  end

  exit(1) unless errors.empty?
  exit(1) unless acknowledged.sort == expected

  consumer.close
end

run_scenario(1)
run_scenario(2)
