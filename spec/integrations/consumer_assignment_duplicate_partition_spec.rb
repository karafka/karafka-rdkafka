# frozen_string_literal: true

# This integration test verifies that a consumer survives a classic protocol group assignment
# that lists one partition twice, on its first assignment.
#
# A raw protocol client joins the group first, so the mock coordinator elects it leader, and its
# SyncGroup assigns partition 0 of a topic twice to the consumer. The coordinator forwards the
# assignment as it is. librdkafka refuses to assign it ("Duplicate ... in input list").
#
# Scenarios:
# - eager assignor, no rebalance listener: the internal assign failure is logged, nothing is
#   assigned
# - eager assignor, rebalance listener: the listener gets the assignment, its assign fails,
#   nothing is assigned
# - cooperative assignor, no rebalance listener: the partition is assigned once
#
# Uses librdkafka's mock cluster, so it needs no Kafka broker. A crash in librdkafka kills the
# process with a signal instead of a 0 or 1 exit code.
#
# Exit codes:
# - 0: every scenario behaved as listed
# - 1: otherwise

require_relative "support/mock_cluster"
require_relative "support/raw_group_leader"
require "securerandom"
require "stringio"

TOPIC = "it-consumer-assignment-duplicate-partition"
POLL_AFTER_SYNC_SECONDS = 5

# Rebalance listener recording the assigned partitions
class AssignedPartitionsListener
  attr_reader :partitions

  def initialize
    @partitions = []
  end

  def on_partitions_assigned(list)
    @partitions.concat(list.to_h.fetch(TOPIC, []).map(&:partition))
  end
end

def with_duplicate_assignment(listener: nil, protocol: "range")
  MockCluster.run do |cluster|
    cluster.create_topic(TOPIC, 2)
    cluster.start_request_tracking
    log = StringIO.new
    Rdkafka::Config.logger = Logger.new(log)
    group_id = "it-duplicate-assignment-#{SecureRandom.hex(6)}"
    leader = RawGroupLeader.new(cluster.bootstrap_servers, group_id, protocol: protocol)
    joining = Thread.new { leader.join }

    config = cluster.config(
      "group.id": group_id,
      "partition.assignment.strategy": protocol
    )
    config.consumer_rebalance_listener = listener if listener
    consumer = config.consumer

    begin
      consumer.subscribe(TOPIC)
      consumer.poll(100) while joining.alive?

      return false unless joining.value.zero?
      return false unless leader.other_member_ids.size == 1

      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 10
      while cluster.request_timestamps(:sync_group).empty?
        return false if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

        consumer.poll(100)
      end

      syncing = Thread.new do
        leader.sync(
          leader.other_member_ids.first => { TOPIC => [0, 0] },
          leader.member_id => { TOPIC => [1] }
        )
      end
      consumer.poll(100) while syncing.alive?

      return false unless syncing.value.zero?

      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + POLL_AFTER_SYNC_SECONDS
      consumer.poll(100) while Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline

      yield(consumer, log.string)
    ensure
      leader.close
      consumer.close
      Rdkafka::Config.logger = Logger.new($stdout)
    end
  end
end

exit(1) unless with_duplicate_assignment do |consumer, log|
  log.include?("internal assign of 2 partition(s) failed: Duplicate") &&
    consumer.assignment.empty?
end

listener = AssignedPartitionsListener.new
exit(1) unless with_duplicate_assignment(listener: listener) do |consumer, log|
  log.include?("application *assign() call failed: Duplicate") &&
    listener.partitions == [0, 0] &&
    consumer.assignment.empty?
end

exit(1) unless with_duplicate_assignment(protocol: "cooperative-sticky") do |consumer, log|
  consumer.assignment.to_h.fetch(TOPIC, []).map(&:partition) == [0] && !log.include?("Duplicate")
end
