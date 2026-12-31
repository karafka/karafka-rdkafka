# frozen_string_literal: true

# This integration test shows how to compute the lag of another consumer group with
# `Admin#list_consumer_group_offsets` and `Admin#list_offsets`, and verifies it end to end.
#
# The group has a live member while the admin reads its committed offsets. The admin must not
# join the group: the member keeps its assignment and gets no rebalance.
#
# Requires a running Kafka broker at localhost:9092.
#
# Exit codes:
# - 0: the offsets and lag were read correctly without disturbing the group
# - 1: an offset or the lag was wrong, or the group was rebalanced

require "rdkafka"
require "securerandom"
require_relative "support/assert"
require_relative "support/list_consumer_group_offsets_settled"
require_relative "support/wait_for_topic"

$stdout.sync = true

PARTITIONS = 2
MESSAGES_PER_PARTITION = 10
COMMITTED = { 0 => 4, 1 => 7 }.freeze

# Counts every assignment the live member receives
class AssignmentCounter
  attr_reader :count

  def initialize
    @count = 0
  end

  def on_partitions_assigned(_list)
    @count += 1
  end

  def on_partitions_revoked(_list)
    nil
  end
end

topic_name = "it-list-cg-offsets-#{SecureRandom.hex(6)}"
group_name = "it-list-cg-offsets-#{SecureRandom.hex(6)}"

admin = Rdkafka::Config.new("bootstrap.servers": "localhost:9092").admin
producer = Rdkafka::Config.new("bootstrap.servers": "localhost:9092").producer

counter = AssignmentCounter.new
consumer_config = Rdkafka::Config.new(
  "bootstrap.servers": "localhost:9092",
  "group.id": group_name,
  "enable.auto.commit": false,
  "auto.offset.reset": "earliest"
)
consumer_config.consumer_rebalance_listener = counter
consumer = consumer_config.consumer

begin
  admin.create_topic(topic_name, PARTITIONS, 1).wait(max_wait_timeout_ms: 15_000)
  WaitForTopic.wait_for_topic(admin, topic_name, partitions: PARTITIONS)

  PARTITIONS.times do |partition|
    MESSAGES_PER_PARTITION.times do |i|
      producer.produce(topic: topic_name, payload: "m#{i}", partition: partition).wait(max_wait_timeout_ms: 15_000)
    end
  end

  consumer.subscribe(topic_name)

  deadline = Time.now + 30
  consumer.poll(100) while consumer.assignment.empty? && Time.now < deadline
  assert(!consumer.assignment.empty?, "consumer got no assignment of #{topic_name} within 30s")

  tpl = Rdkafka::Consumer::TopicPartitionList.new
  tpl.add_topic_and_partitions_with_offsets(topic_name, COMMITTED)
  consumer.commit(tpl)

  assignments_before = counter.count

  report = list_consumer_group_offsets_settled(admin, group_name)
  committed = report.partitions.to_h { |part| [part[:partition], part[:offset]] }

  end_offsets = admin
    .list_offsets({ topic_name => Array.new(PARTITIONS) { |p| { partition: p, offset: :latest } } })
    .wait(max_wait_timeout_ms: 15_000)
    .offsets
    .to_h { |info| [info[:partition], info[:offset]] }

  lag = committed.to_h { |partition, offset| [partition, end_offsets.fetch(partition) - offset] }

  assert_equal(group_name, report.group_name, "listed group name")
  assert_equal(COMMITTED, committed, "listed committed offsets per partition")
  assert_equal(
    COMMITTED.transform_values { |offset| MESSAGES_PER_PARTITION - offset },
    lag,
    "lag per partition (end offsets: #{end_offsets.inspect})"
  )

  # Give a rebalance, if any was triggered, the time to reach the member
  deadline = Time.now + 5
  consumer.poll(100) while Time.now < deadline

  assert_equal(assignments_before, counter.count, "assignments of the live member (listing must not rebalance)")
  assert(!consumer.assignment.empty?, "live member lost its assignment after the listing")
ensure
  consumer.close
  producer.close

  begin
    admin.delete_topic(topic_name).wait(max_wait_timeout_ms: 15_000)
  rescue Rdkafka::RdkafkaError
    nil
  end

  admin.close
end

exit(0)
