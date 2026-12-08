# frozen_string_literal: true

require "socket"
require_relative "mock_cluster"

# Group member speaking the classic group protocol (JoinGroup and SyncGroup v0) directly, to send
# assignments that a librdkafka leader would not send. The mock coordinator elects the first
# member to join as the leader and forwards its SyncGroup member states as they are. It requires
# the first protocol of every member to match the leader's.
#
# @example
#   leader = RawGroupLeader.new(cluster.bootstrap_servers, "group")
#   leader.join
#   leader.sync(leader.other_member_ids.first => { "events" => [0, 0] })
class RawGroupLeader
  # @return [String] member id the coordinator gave this member
  attr_reader :member_id

  # @param bootstrap_servers [String] bootstrap servers of the mock cluster
  # @param group_id [String] group to join
  # @param protocol [String] name of the only assignment protocol this member supports
  def initialize(bootstrap_servers, group_id, protocol: "range")
    host, port = bootstrap_servers.split(",").first.split(":")
    @socket = TCPSocket.new(host, Integer(port))
    @group_id = group_id
    @protocol = protocol
    @correlation_id = 0
  end

  # Joins the group and waits until the coordinator completes the join of every member
  #
  # @return [Integer] Kafka error code of the JoinGroup response
  def join
    # Session timeout 30000 ms, empty member id, one protocol with an empty subscription
    response = request(
      MockCluster::API_KEYS.fetch(:join_group),
      str(@group_id) + [30_000].pack("l>") + str("") + str("consumer") +
        [1].pack("l>") + str(@protocol) + bytes([0, 0].pack("s>l>"))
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

  # @return [Array<String>] ids of the other members of the joined generation
  def other_member_ids
    @member_ids - [@member_id]
  end

  # Sends the leader's SyncGroup with the given assignments
  #
  # @param assignments [Hash{String => Hash{String => Array<Integer>}}] partitions of each
  #   topic, per member id, sent in the given order and with repetitions
  # @return [Integer] Kafka error code of the SyncGroup response
  def sync(assignments)
    payload = str(@group_id) + [@generation_id].pack("l>") + str(@member_id) +
      [assignments.size].pack("l>")

    assignments.each do |member_id, topics|
      # ConsumerProtocolAssignment v0, no user data
      member_state = [0, topics.size].pack("s>l>")

      topics.each do |topic_name, partitions|
        member_state += str(topic_name) + [partitions.size, *partitions].pack("l>*")
      end

      member_state += [-1].pack("l>")
      payload += str(member_id) + bytes(member_state)
    end

    request(MockCluster::API_KEYS.fetch(:sync_group), payload).unpack1("s>")
  end

  # @return [void]
  def close
    @socket.close
  end

  private

  # Sends a request (v0, header v1) and reads its response
  #
  # @param api_key [Integer] Kafka protocol API key
  # @param payload [String] encoded request body
  # @return [String] response body, without the correlation id
  def request(api_key, payload)
    @correlation_id += 1
    message = [api_key, 0, @correlation_id].pack("s>s>l>") + str("raw-group-leader") + payload
    @socket.write([message.bytesize].pack("l>") + message)
    response = @socket.read(@socket.read(4).unpack1("l>"))
    response.byteslice(4..)
  end

  # @param value [String] value to encode
  # @return [String] the value as a Kafka protocol STRING (INT16 length prefix)
  def str(value)
    [value.bytesize].pack("s>") + value
  end

  # @param value [String] value to encode
  # @return [String] the value as Kafka protocol BYTES (INT32 length prefix)
  def bytes(value)
    [value.bytesize].pack("l>") + value
  end

  # @param data [String] encoded response
  # @param offset [Integer] byte offset of a Kafka protocol STRING in the data
  # @return [Array(String, Integer)] the string and the offset right after it
  def read_str(data, offset)
    size = data.byteslice(offset, 2).unpack1("s>")
    [data.byteslice(offset + 2, size), offset + 2 + size]
  end
end
