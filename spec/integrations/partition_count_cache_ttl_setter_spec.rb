# frozen_string_literal: true

# This integration test verifies that `Rdkafka::Config.partition_count_cache_ttl_ms=` changes how
# long `partition_key` produces rely on a cached partition count, for the whole process and
# without dropping counts that are already cached.
#
# We cache the count of a 1-partition topic under the default (30 s) TTL and add partitions. The
# cached count stays at 1. After lowering the TTL to 1 s, the next lookup refreshes it to the new
# count. Statistics are not enabled, so only the TTL can trigger that refresh.
#
# Requires a running Kafka broker at localhost:9092.
#
# Exit codes:
# - 0: the cached count was kept and refreshed according to the new TTL
# - 1: the count was not cached under the default TTL, or not refreshed after lowering it

require "rdkafka"
require "securerandom"

TOPIC = "partitions-count-cache-ttl-#{SecureRandom.hex(6)}"
TTL_MS = 1_000

Rdkafka::Producer.partition_count_cache = Rdkafka::Producer::PartitionCountCache.new

config = Rdkafka::Config.new("bootstrap.servers": "localhost:9092")

admin = config.admin
admin.create_topic(TOPIC, 1, 1).wait

producer = config.producer
initial = producer.partition_count(TOPIC)

exit(1) if initial != 1

admin.create_partitions(TOPIC, 3).wait
admin.close

sleep((TTL_MS / 1000.0) + 0.5)

cached = producer.partition_count(TOPIC)

exit(1) if cached != 1

Rdkafka::Config.partition_count_cache_ttl_ms = TTL_MS

refreshed = producer.partition_count(TOPIC)
producer.close

exit(1) if refreshed != 3

exit(0)
