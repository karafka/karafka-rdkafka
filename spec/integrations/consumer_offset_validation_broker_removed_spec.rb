# frozen_string_literal: true

# This integration test verifies that a consumer keeps consuming after the broker it validates its
# positions on leaves the cluster metadata while those OffsetForLeaderEpoch requests are in flight.
#
# The client decommissions the removed broker and fails the in-flight OffsetForLeaderEpoch
# requests with `destroy_broker`. librdkafka handled that failure with a leader query while it held
# the partition lock, while the decommissioned broker's thread took the client lock and then the
# same partition lock (confluentinc/librdkafka#5476). When the two met, the client's main thread
# stopped for good: no more messages, statistics or callbacks. karafka-rdkafka carries
# `dist/patches/rdkafka_offset_leader_epoch_deadlock.patch` for it.
#
# Broker 3 delays the OffsetForLeaderEpoch responses, and a delayed response holds back the later
# responses on its connection. The consumer also reads an empty partition led by broker 3 with
# `fetch.wait.max.ms` of 1 s, which makes librdkafka count broker 3 as busy with a blocking Fetch,
# so it sends its metadata refreshes to another broker and learns of the removal in time.
#
# The mock cluster moves the partitions off the removed broker before that broker's thread gets to
# them, so this scenario does not force the deadlock itself. It checks, from the consumer's `fetch`
# debug log, that the patched error path ran in every round, and that the consumer recovers from it.
#
# Uses librdkafka's mock cluster, so it needs no Kafka broker.
#
# Exit codes:
# - 0: in every round OffsetForLeaderEpoch requests failed with `destroy_broker` and the consumer
#   received the messages produced after the broker was removed
# - 1: otherwise (with a deadlocked client it exits without closing, as `close` would never return)

require_relative "support/mock_cluster"
require "logger"
require "securerandom"
require "stringio"
require_relative "support/assert"

PARTITIONS = 64
ROUNDS = 5
OFFSET_FOR_LEADER_EPOCH_DELAY_MS = 10_000
DESTROY_BROKER_FAILURE = "OffsetForLeaderEpoch requested failed: Local: Broker handle destroyed"

log = StringIO.new
Rdkafka::Config.logger = Logger.new(log)
Rdkafka::Config.ensure_log_thread

def now
  Process.clock_gettime(Process::CLOCK_MONOTONIC)
end

def receive(consumer, count, timeout_ms)
  received = 0
  deadline = now + (timeout_ms / 1_000.0)

  while received < count && now <= deadline
    received += 1 if consumer.poll(100)
  end

  received
end

ROUNDS.times do |round|
  MockCluster.run(broker_count: 3) do |cluster|
    topic = "it-consumer-offset-validation-broker-removed-#{SecureRandom.hex(6)}"
    idle_topic = "#{topic}-idle"
    cluster.create_topic(topic, PARTITIONS, 3)
    cluster.create_topic(idle_topic, 1, 3)
    PARTITIONS.times { |partition| cluster.move_partition_leader(topic, partition, 2) }
    cluster.move_partition_leader(idle_topic, 0, 3)

    producer = cluster.config.producer
    consumer = cluster.config(
      "group.id": "it-consumer-offset-validation-broker-removed-#{SecureRandom.hex(6)}",
      "topic.metadata.refresh.interval.ms": 200,
      "enable.auto.commit": false,
      "fetch.wait.max.ms": 1_000,
      debug: "fetch"
    ).consumer

    produce = lambda do
      PARTITIONS.times do |partition|
        producer.produce(topic: topic, payload: "payload", partition: partition)
      end

      producer.flush
    end

    tpl = Rdkafka::Consumer::TopicPartitionList.new
    tpl.add_topic_and_partitions_with_offsets(
      topic, PARTITIONS.times.to_h { |partition| [partition, 0] }
    )
    tpl.add_topic_and_partitions_with_offsets(idle_topic, 0 => 0)

    begin
      produce.call
      consumer.assign(tpl)

      assert_equal(
        PARTITIONS,
        receive(consumer, PARTITIONS, 20_000),
        "round #{round}: messages received before the leader move"
      )

      cluster.start_request_tracking
      cluster.delay_requests(
        :offset_for_leader_epoch,
        OFFSET_FOR_LEADER_EPOCH_DELAY_MS,
        count: PARTITIONS,
        broker_ids: [3]
      )
      PARTITIONS.times { |partition| cluster.move_partition_leader(topic, partition, 3) }

      assert(
        cluster.wait_for_request(:offset_for_leader_epoch, timeout_in_seconds: 10),
        "round #{round}: no OffsetForLeaderEpoch request after the leader move"
      )

      failures_before = log.string.scan(DESTROY_BROKER_FAILURE).size
      cluster.remove_broker_from_metadata(3)
      produce.call

      assert_equal(
        PARTITIONS,
        receive(consumer, PARTITIONS, 30_000),
        "round #{round}: messages received after broker 3 left the metadata",
        hard: true
      )

      assert(
        log.string.scan(DESTROY_BROKER_FAILURE).size > failures_before,
        "round #{round}: no OffsetForLeaderEpoch request failed with destroy_broker"
      )
    ensure
      consumer.close
      producer.close
    end
  end
end
