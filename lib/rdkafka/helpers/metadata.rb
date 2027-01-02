# frozen_string_literal: true

module Rdkafka
  module Helpers
    # Shared `#metadata` implementation for Admin, Consumer and Producer.
    #
    # `rd_kafka_metadata()` is handle-agnostic in librdkafka - it works on any `rd_kafka_t`
    # (consumer, producer or admin) - so this Ruby-level implementation is identical across all
    # three client types. Includers must provide a private `#closed_check(method)` that raises
    # their own `Closed*Error`.
    module Metadata
      # Performs the metadata request using this client
      #
      # @param topic_name [String, nil] metadata about particular topic or all if nil
      # @param timeout_ms [Integer] metadata request timeout
      # @param allow_leaderless [Boolean] when true, a partition reported without a leader
      #   (partition-level +leader_not_available+) is returned in place with +:leader+ set to
      #   -1 and its other fields, causing no retry and no raise. A partition of a new topic
      #   whose leader is not elected yet comes back the same way, so callers must handle a -1
      #   leader. Topic-level errors and every other partition error still retry or raise as
      #   before. Off by default: existing callers expect a real broker id in +:leader+.
      # @return [Rdkafka::Metadata] requested metadata
      #
      # @example Topic with a leader for every partition
      #   client.metadata("events").topics
      #   # => [{ topic_name: "events", partition_count: 2, partitions: [
      #   #        { partition_id: 0, leader: 1, replica_count: 1,
      #   #          in_sync_replica_brokers: 1, replicas: [1], isrs: [1] },
      #   #        { partition_id: 1, leader: 2, replica_count: 1,
      #   #          in_sync_replica_brokers: 1, replicas: [2], isrs: [2] } ] }]
      #
      # @example Leaderless partition returned with leader: -1
      #   client.metadata("events", allow_leaderless: true).topics
      #   # => [{ topic_name: "events", partition_count: 2, partitions: [
      #   #        { partition_id: 0, leader: 1, replica_count: 1,
      #   #          in_sync_replica_brokers: 1, replicas: [1], isrs: [1] },
      #   #        { partition_id: 1, leader: -1, replica_count: 1,
      #   #          in_sync_replica_brokers: 0, replicas: [2], isrs: [] } ] }]
      def metadata(topic_name = nil, timeout_ms = Defaults::METADATA_TIMEOUT_MS, allow_leaderless: false)
        closed_check(__method__)

        @native_kafka.with_inner do |inner|
          # Must stay fully qualified: this module is itself named `Metadata`, so a bare
          # `Metadata.new` here would resolve to `Rdkafka::Helpers::Metadata` (no `.new`) instead
          # of this class.
          Rdkafka::Metadata.new(inner, topic_name, timeout_ms, allow_leaderless: allow_leaderless)
        end
      end
    end
  end
end
