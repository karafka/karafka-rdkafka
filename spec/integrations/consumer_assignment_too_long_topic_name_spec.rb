# frozen_string_literal: true

# This integration test verifies that a consumer survives a group assignment with a topic name
# longer than librdkafka accepts (512 bytes), and that `Consumer#assign` with such a name raises.
#
# Classic protocol: a raw protocol client joins the group first, so the mock coordinator elects
# it leader, and its SyncGroup assigns a topic to the consumer. The coordinator forwards the
# assignment as it is. Next-generation protocol (KIP-848): the mock broker has a 513 bytes topic
# and the consumer subscribes to a regex matching it.
#
# Scenarios:
# - classic, 513 bytes topic, no rebalance listener: not assigned, the consumer rejoins
# - classic, 513 bytes topic, rebalance listener: not assigned, the listener does not get it
# - classic, 512 bytes topic: assigned
# - KIP-848, 513 bytes topic, no rebalance listener: not assigned, the failure is logged
# - KIP-848, 513 bytes topic, rebalance listener: the listener gets it, not assigned
# - `Consumer#assign` with a 513 bytes topic after a valid assign: raises `invalid_arg`, the
#   consumer has no assignment afterwards
#
# Uses librdkafka's mock cluster, so it needs no Kafka broker. A crash in librdkafka kills the
# process with a signal instead of a 0 or 1 exit code.
#
# Exit codes:
# - 0: every scenario behaved as listed
# - 1: otherwise

require_relative "support/mock_cluster"
require "securerandom"
require "stringio"

TOO_LONG = "a" * 513
AT_LIMIT = "b" * 512
TOPIC = "it-consumer-assignment-too-long-topic-name"
POLL_AFTER_SYNC_SECONDS = 5

# Group member speaking the classic group protocol directly, to send an assignment that a
# librdkafka leader would not send
class RawGroupLeader
  attr_reader :member_id

  def initialize(bootstrap_servers, group_id)
    host, port = bootstrap_servers.split(",").first.split(":")
    @socket = TCPSocket.new(host, Integer(port))
    @group_id = group_id
    @correlation_id = 0
  end

  def join
    # JoinGroup v0: session timeout 30000 ms, empty member id, one "range" protocol
    response = request(
      11,
      str(@group_id) + [30_000].pack("l>") + str("") + str("consumer") +
        [1].pack("l>") + str("range") + bytes([0, 0].pack("s>l>"))
    )

    error_code, @generation_id = response.unpack("s>l>")
    offset = 6
    _protocol, offset = read_str(response, offset)
    _leader_id, offset = read_str(response, offset)
    @member_id, offset = read_str(response, offset)
    member_count = response.byteslice(offset, 4).unpack1("l>")
    offset += 4

    @member_ids = Array.new(member_count) do
      member_id, offset = read_str(response, offset)
      metadata_size = response.byteslice(offset, 4).unpack1("l>")
      offset += 4 + [metadata_size, 0].max
      member_id
    end

    error_code
  end

  def other_member_ids
    @member_ids - [@member_id]
  end

  def sync(assignments)
    # SyncGroup v0
    payload = str(@group_id) + [@generation_id].pack("l>") + str(@member_id) +
      [assignments.size].pack("l>")

    assignments.each do |member_id, topic_name|
      # ConsumerProtocolAssignment v0: one topic with partition 0, no user data
      member_state = [0, 1].pack("s>l>") + str(topic_name) + [1, 0, -1].pack("l>l>l>")
      payload += str(member_id) + bytes(member_state)
    end

    request(14, payload).unpack1("s>")
  end

  def close
    @socket.close
  end

  private

  def request(api_key, payload)
    @correlation_id += 1
    message = [api_key, 0, @correlation_id].pack("s>s>l>") + str("raw-group-leader") + payload
    @socket.write([message.bytesize].pack("l>") + message)
    response = @socket.read(@socket.read(4).unpack1("l>"))
    response.byteslice(4..)
  end

  def str(value)
    [value.bytesize].pack("s>") + value
  end

  def bytes(value)
    [value.bytesize].pack("l>") + value
  end

  def read_str(data, offset)
    size = data.byteslice(offset, 2).unpack1("s>")
    [data.byteslice(offset + 2, size), offset + 2 + size]
  end
end

# Rebalance listener recording the assigned topics
class AssignedTopicsListener
  attr_reader :topics

  def initialize
    @topics = []
  end

  def on_partitions_assigned(list)
    @topics.concat(list.to_h.keys)
  end
end

# Runs a classic protocol rebalance in which the raw leader assigns partition 0 of the given
# topic to the consumer, and yields the cluster and the consumer after polling for a while
def with_classic_assignment(topic_name, listener)
  MockCluster.run do |cluster|
    cluster.create_topic(TOPIC, 1)
    cluster.create_topic(AT_LIMIT, 1)
    cluster.start_request_tracking
    group_id = "it-too-long-assignment-#{SecureRandom.hex(6)}"
    leader = RawGroupLeader.new(cluster.bootstrap_servers, group_id)
    joining = Thread.new { leader.join }

    config = cluster.config("group.id": group_id)
    config.consumer_rebalance_listener = listener if listener
    consumer = config.consumer

    begin
      consumer.subscribe(TOPIC, AT_LIMIT)
      consumer.poll(100) while joining.alive?

      return false unless joining.value.zero?
      return false unless leader.other_member_ids.size == 1

      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 10
      while cluster.request_timestamps(:sync_group).empty?
        return false if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

        consumer.poll(100)
      end

      syncing = Thread.new do
        leader.sync(leader.other_member_ids.first => topic_name, leader.member_id => TOPIC)
      end
      consumer.poll(100) while syncing.alive?

      return false unless syncing.value.zero?

      poll_for(consumer, POLL_AFTER_SYNC_SECONDS)

      yield(cluster, consumer)
    ensure
      leader.close
      consumer.close
    end
  end
end

# Subscribes a next-generation protocol (KIP-848) consumer to a regex matching a 513 bytes topic
# the mock broker has, and yields the consumer and its log after polling for a while
def with_consumer_protocol_assignment(listener)
  MockCluster.run do |cluster|
    cluster.create_topic(TOO_LONG, 1)
    log = StringIO.new
    Rdkafka::Config.logger = Logger.new(log)

    config = cluster.config(
      "group.id": "it-too-long-kip848-#{SecureRandom.hex(6)}",
      "group.protocol": "consumer"
    )
    config.consumer_rebalance_listener = listener if listener
    consumer = config.consumer

    begin
      consumer.subscribe("^a+$")
      poll_for(consumer, POLL_AFTER_SYNC_SECONDS)

      yield(consumer, log.string)
    ensure
      consumer.close
      Rdkafka::Config.logger = Logger.new($stdout)
    end
  end
end

def poll_for(consumer, seconds)
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + seconds
  consumer.poll(100) while Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
end

def assign_raises_invalid_arg?
  MockCluster.run do |cluster|
    cluster.create_topic(TOPIC, 1)
    consumer = cluster.config("group.id": "it-too-long-assign-#{SecureRandom.hex(6)}").consumer

    begin
      valid = Rdkafka::Consumer::TopicPartitionList.new
      valid.add_topic(TOPIC, [0])
      consumer.assign(valid)

      return false unless consumer.assignment.to_h.key?(TOPIC)

      list = Rdkafka::Consumer::TopicPartitionList.new
      list.add_topic(TOPIC, [0])
      list.add_topic(TOO_LONG, [0])
      consumer.assign(list)
      false
    rescue Rdkafka::RdkafkaError => e
      # The failed assign leaves the consumer without an assignment
      e.code == :invalid_arg && consumer.assignment.empty?
    ensure
      consumer.close
    end
  end
end

exit(1) unless with_classic_assignment(TOO_LONG, nil) do |cluster, consumer|
  # The leader's join, the consumer's join and its rejoin after the rejected assignment
  !consumer.assignment.to_h.key?(TOO_LONG) &&
    cluster.request_timestamps(:join_group).size >= 3
end

listener = AssignedTopicsListener.new
exit(1) unless with_classic_assignment(TOO_LONG, listener) do |_cluster, consumer|
  !consumer.assignment.to_h.key?(TOO_LONG) && !listener.topics.include?(TOO_LONG)
end

exit(1) unless with_classic_assignment(AT_LIMIT, nil) do |_cluster, consumer|
  consumer.assignment.to_h.key?(AT_LIMIT)
end

exit(1) unless with_consumer_protocol_assignment(nil) do |consumer, log|
  consumer.assignment.empty? && log.include?("has an invalid topic name")
end

listener = AssignedTopicsListener.new
exit(1) unless with_consumer_protocol_assignment(listener) do |consumer, log|
  # The rebalance callback gets the partitions, but assigning them fails
  consumer.assignment.empty? && listener.topics == [TOO_LONG] &&
    log.include?("has an invalid topic name")
end

exit(1) unless assign_raises_invalid_arg?
