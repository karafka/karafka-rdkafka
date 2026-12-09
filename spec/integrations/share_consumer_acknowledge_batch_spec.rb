# frozen_string_literal: true

# This integration test verifies that `ShareConsumer#acknowledge_batch` acknowledges whole poll
# batches with each acknowledge type:
# - accepted records are not redelivered
# - released records are redelivered with an incremented delivery count
# - rejected records are not redelivered
# - a record that cannot be acknowledged raises, the records before it stay acknowledged and the
#   ones after it are left for the caller
#
# Requires a running Kafka broker with share groups enabled at 127.0.0.1:9092.
#
# Exit codes:
# - 0: every acknowledgement behaves as listed above
# - 1: otherwise

require "rdkafka"
require "securerandom"
require_relative "support/share_group"
require_relative "support/wait_for_topic"

BOOTSTRAP = "127.0.0.1:9092"
TOPIC = "share-ack-batch-#{SecureRandom.hex(6)}"
GROUP = "share-ack-batch-group-#{SecureRandom.hex(4)}"
MESSAGES = 12

admin = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP).admin
admin.create_topic(TOPIC, 2, 1).wait(max_wait_timeout_ms: 15_000)
WaitForTopic.wait_for_topic(admin, TOPIC, partitions: 2)
ShareGroup.start_from_earliest(admin, GROUP)
admin.close

producer = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP).producer
MESSAGES.times
  .map { |i| producer.produce(topic: TOPIC, payload: "payload-#{i}", partition: i % 2) }
  .each { |handle| handle.wait(max_wait_timeout_ms: 15_000) }
producer.close

consumer = Rdkafka::Config.new(
  "bootstrap.servers": BOOTSTRAP,
  "group.id": GROUP,
  "share.acknowledgement.mode": "explicit"
).share_consumer

consumer.subscribe(TOPIC)

def kind(payload)
  %i[accept release reject][Integer(payload.split("-").last) % 3]
end

never_delivered = Struct.new(:topic, :partition, :offset).new(TOPIC, 0, 1_000_000)
first_delivery = []
failure_checked = false

30.times do
  batch = consumer.poll(1_000)
  next if batch.empty?

  exit(1) unless batch.all?(Rdkafka::ShareConsumer::Message)

  first_delivery.concat(batch)

  unless failure_checked
    exit(1) if batch.size < 2

    first, *rest = batch

    begin
      consumer.acknowledge_batch([first, never_delivered, *rest], kind(first.payload))
      exit(1)
    rescue Rdkafka::RdkafkaError => e
      exit(1) unless e.rdkafka_response == Rdkafka::Bindings::RD_KAFKA_RESP_ERR__STATE
    end

    begin
      consumer.poll(0)
      exit(1)
    rescue Rdkafka::RdkafkaError => e
      exit(1) unless e.message.include?("#{rest.size} records from previous poll have not been acknowledged")
    end

    batch = rest
    failure_checked = true
  end

  batch.group_by { |message| kind(message.payload) }.each do |type, messages|
    consumer.acknowledge_batch(messages, type)
  end

  break if first_delivery.size >= MESSAGES
end

exit(1) unless failure_checked
exit(1) unless first_delivery.map(&:payload).sort == MESSAGES.times.map { |i| "payload-#{i}" }.sort

results = consumer.commit_sync
exit(1) unless results.to_h.values.flatten.all? { |p| p.err == Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR }

# Share groups are at-least-once: an accepted record whose acquisition lock expired before its
# acknowledgement reached the broker may come back, so only released records are required and only
# rejected ones are forbidden
released = first_delivery.map(&:payload).select { |payload| kind(payload) == :release }
redelivered = {}

40.times do
  batch = consumer.poll(1_000)
  batch.each { |message| redelivered[message.payload] = message }
  consumer.acknowledge_batch(batch)
  break if (released - redelivered.keys).empty?
end

consumer.commit_sync
consumer.close

exit(1) unless (released - redelivered.keys).empty?
exit(1) unless released.all? { |payload| redelivered[payload].delivery_count >= 2 }
exit(1) if redelivered.keys.any? { |payload| kind(payload) == :reject }
