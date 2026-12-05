# frozen_string_literal: true

# This integration test verifies that a group leader whose `topic.blacklist` matches a topic that
# only another member subscribes to does not rebalance the group on every metadata refresh
# (classic protocol, non-uniform subscriptions).
#
# `dist/patches/rdkafka_cgrp_leader_group_topics.patch` makes the leader compare the partition
# counts of the other members' topics with the ones its assignor used. The blacklisted topic must
# be left out of both, or the two never match and every metadata update triggers a rejoin.
#
# Requires a running Kafka broker at localhost:9092.
#
# Scenario: the leader consumer blacklists topic B and subscribes to topic A, a second consumer of
# the same group subscribes to topic B. The leader's assignor ignores blacklisted topics, so the
# second consumer gets no partitions. After the second consumer joined, both consumers are polled
# for 4 metadata refresh intervals.
#
# Exit codes:
# - 0: no consumer got a new assignment after the second consumer joined
# - 1: otherwise

require "rdkafka"
require "securerandom"

BOOTSTRAP = "localhost:9092"
TOPIC_A = "it-non-uniform-leader-blacklist-a-#{SecureRandom.hex(6)}"
TOPIC_B = "it-non-uniform-leader-blacklist-b-#{SecureRandom.hex(6)}"
GROUP_ID = "it-non-uniform-leader-blacklist-#{SecureRandom.hex(6)}"
REFRESH_INTERVAL_MS = 5_000

# Counts the assignments
class AssignmentsCounter
  attr_reader :count

  def initialize
    @count = 0
  end

  def on_partitions_assigned(_list)
    @count += 1
  end
end

def now
  Process.clock_gettime(Process::CLOCK_MONOTONIC)
end

def assigned_partitions(consumer, topic)
  consumer.assignment.to_h.fetch(topic, []).map(&:partition).sort
end

def wait_for_topic(admin, topic)
  deadline = now + 30

  loop do
    begin
      return if admin.metadata(topic).topics.first[:partition_count] == 1
    rescue Rdkafka::RdkafkaError => e
      raise unless e.code == :unknown_topic_or_part
    end

    exit(1) if now > deadline

    sleep(0.2)
  end
end

def poll_for(consumers, seconds)
  deadline = now + seconds

  consumers.each { |consumer| consumer.poll(100) } while now < deadline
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
  wait_for_topic(admin, TOPIC_A)
  wait_for_topic(admin, TOPIC_B)

  config = {
    "bootstrap.servers": BOOTSTRAP,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",
    "topic.metadata.refresh.interval.ms": REFRESH_INTERVAL_MS
  }

  leader_counter = AssignmentsCounter.new
  leader_config = Rdkafka::Config.new(config.merge("topic.blacklist": TOPIC_B))
  leader_config.consumer_rebalance_listener = leader_counter

  # The first member of an empty group becomes its leader and stays the leader on rejoins
  leader = leader_config.consumer
  consumers << leader
  leader.subscribe(TOPIC_A)
  poll_until(consumers, 30) { assigned_partitions(leader, TOPIC_A) == [0] }

  member_counter = AssignmentsCounter.new
  member_config = Rdkafka::Config.new(config)
  member_config.consumer_rebalance_listener = member_counter
  member = member_config.consumer
  consumers << member
  member.subscribe(TOPIC_B)
  poll_until(consumers, 30) do
    member_counter.count.positive? && assigned_partitions(leader, TOPIC_A) == [0]
  end

  leader_assignments = leader_counter.count
  member_assignments = member_counter.count

  poll_for(consumers, REFRESH_INTERVAL_MS * 4 / 1_000)

  exit(1) unless leader_counter.count == leader_assignments
  exit(1) unless member_counter.count == member_assignments
  exit(1) unless assigned_partitions(leader, TOPIC_A) == [0]
ensure
  consumers.each(&:close)
  admin.close
end
