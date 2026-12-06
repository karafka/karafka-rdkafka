# frozen_string_literal: true

# This integration test verifies that partitions added to a topic that only a non-leader member
# of a consumer group subscribes to get assigned (classic protocol, non-uniform subscriptions).
#
# The group leader refreshed metadata and checked partition counts only for its own subscribed
# topics, so it did not see the new partitions, did not rejoin and left them unassigned.
# karafka-rdkafka carries `dist/patches/rdkafka_cgrp_leader_group_topics.patch` for it.
#
# Requires a running Kafka broker at localhost:9092.
#
# Scenario: the leader consumer subscribes to topic A, a second consumer of the same group
# subscribes to topic B. Both topics have 1 partition. After the second consumer gets B [0],
# topic B grows to 3 partitions.
#
# Exit codes:
# - 0: the second consumer got B [0, 1, 2] and the leader kept A [0]
# - 1: otherwise

require "rdkafka"
require "securerandom"

BOOTSTRAP = "localhost:9092"
TOPIC_A = "it-non-uniform-new-partitions-a-#{SecureRandom.hex(6)}"
TOPIC_B = "it-non-uniform-new-partitions-b-#{SecureRandom.hex(6)}"
GROUP_ID = "it-non-uniform-new-partitions-#{SecureRandom.hex(6)}"
REFRESH_INTERVAL_MS = 5_000
ASSIGNMENT_TIMEOUT = REFRESH_INTERVAL_MS * 12 / 1_000

def now
  Process.clock_gettime(Process::CLOCK_MONOTONIC)
end

def assigned_partitions(consumer, topic)
  consumer.assignment.to_h.fetch(topic, []).map(&:partition).sort
end

def wait_for_partition_count(admin, topic, count)
  deadline = now + 30

  loop do
    begin
      return if admin.metadata(topic).topics.first[:partition_count] == count
    rescue Rdkafka::RdkafkaError => e
      raise unless e.code == :unknown_topic_or_part
    end

    exit(1) if now > deadline

    sleep(0.2)
  end
end

def poll_until(consumers, timeout)
  deadline = now + timeout

  until yield
    exit(1) if now > deadline

    consumers.each { |consumer| consumer.poll(100) }
  end
end

admin = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP).admin
consumers = []

begin
  admin.create_topic(TOPIC_A, 1, 1).wait(max_wait_timeout_ms: 15_000)
  admin.create_topic(TOPIC_B, 1, 1).wait(max_wait_timeout_ms: 15_000)
  wait_for_partition_count(admin, TOPIC_A, 1)
  wait_for_partition_count(admin, TOPIC_B, 1)

  config = {
    "bootstrap.servers": BOOTSTRAP,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",
    "topic.metadata.refresh.interval.ms": REFRESH_INTERVAL_MS
  }

  # The first member of an empty group becomes its leader and stays the leader on rejoins
  leader = Rdkafka::Config.new(config).consumer
  consumers << leader
  leader.subscribe(TOPIC_A)
  poll_until(consumers, 30) { assigned_partitions(leader, TOPIC_A) == [0] }

  member = Rdkafka::Config.new(config).consumer
  consumers << member
  member.subscribe(TOPIC_B)
  poll_until(consumers, 30) do
    assigned_partitions(member, TOPIC_B) == [0] && assigned_partitions(leader, TOPIC_A) == [0]
  end

  admin.create_partitions(TOPIC_B, 3).wait(max_wait_timeout_ms: 15_000)
  wait_for_partition_count(admin, TOPIC_B, 3)

  poll_until(consumers, ASSIGNMENT_TIMEOUT) do
    assigned_partitions(member, TOPIC_B) == [0, 1, 2] &&
      assigned_partitions(leader, TOPIC_A) == [0]
  end
ensure
  consumers.each(&:close)
  admin.close
end
