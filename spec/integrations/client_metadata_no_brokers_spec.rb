# frozen_string_literal: true

# This integration test verifies that a producer and a consumer keep working after the cluster
# answers Metadata requests with topics but no brokers, as a fenced single-node KRaft broker does.
#
# librdkafka takes such a response as valid and removes every broker it knows
# (confluentinc/librdkafka#5301). karafka-rdkafka carries
# `dist/patches/rdkafka_metadata_no_brokers.patch` for it.
#
# Without the patch, a client with `metadata.recovery.strategy: none` never gets a broker again.
# With the default `rebootstrap` it usually recovers, but can lose its re-bootstrap in a race.
#
# The only broker of the mock cluster is left out of the Metadata responses until the client logs
# one with no brokers. Then a second broker is added, so the responses list a broker again.
#
# Uses librdkafka's mock cluster, so it needs no Kafka broker.
#
# Exit codes:
# - 0: with each strategy, the same producer delivered and the same consumer received a message
#   after the responses with no brokers, and `#metadata` raised `partial` in between
# - 1: otherwise

require_relative "support/mock_cluster"
require_relative "support/assert"
require "logger"
require "securerandom"
require "stringio"

TOPIC = "it-client-metadata-no-brokers-#{SecureRandom.hex(6)}"
WAIT_SECONDS = 20

def wait_until
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + WAIT_SECONDS

  until (result = yield)
    return if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

    sleep(0.05)
  end

  result
end

def delivery_error(producer, payload)
  producer
    .produce(topic: TOPIC, payload: payload, partition: 0)
    .wait(max_wait_timeout_ms: WAIT_SECONDS * 1_000, raise_response_error: false)
    .error
rescue Rdkafka::AbstractHandle::WaitTimeoutError => e
  e
end

def with_cluster(strategy)
  MockCluster.run do |cluster|
    cluster.limit_api_version(:fetch, 11)
    cluster.create_topic(TOPIC, 1)

    yield(
      cluster,
      cluster.config(
        debug: "metadata",
        "metadata.recovery.strategy": strategy,
        "topic.metadata.refresh.interval.ms": 500
      )
    )
  end
end

# Hides the only broker and waits until the client gets a Metadata response without it
def lose_brokers(cluster, client_name)
  log = StringIO.new
  Rdkafka::Config.logger = Logger.new(log)

  cluster.remove_broker_from_metadata(1)
  received = wait_until do
    yield if block_given?
    log.string.match?(/ 0 brokers, [1-9]\d* topics/)
  end
  assert(received, "#{client_name} got no Metadata response with topics but no brokers", hard: true)
end

def restore_brokers(cluster)
  cluster.move_partition_leader(TOPIC, 0, cluster.add_broker)
end

def metadata_error(producer)
  producer.metadata(TOPIC)
  nil
rescue Rdkafka::RdkafkaError => e
  e.code
end

# The clients log at the debug level
Rdkafka::Config.logger = Logger.new(File::NULL)

%w[none rebootstrap].each do |strategy|
  with_cluster(strategy) do |cluster, config|
    producer = config.producer
    assert_equal(nil, delivery_error(producer, "before"), "#{strategy}: first delivery", hard: true)

    lose_brokers(cluster, "#{strategy}: producer")
    assert_equal(:partial, metadata_error(producer), "#{strategy}: metadata error", hard: true)
    restore_brokers(cluster)

    assert_equal(nil, delivery_error(producer, "after"), "#{strategy}: last delivery", hard: true)
    producer.close
  end

  with_cluster(strategy) do |cluster, config|
    config[:"group.id"] = TOPIC
    consumer = config.consumer
    partitions = Rdkafka::Consumer::TopicPartitionList.new
    partitions.add_topic_and_partitions_with_offsets(TOPIC, 0 => 0)
    consumer.assign(partitions)

    %w[before after].each do |payload|
      if payload == "after"
        lose_brokers(cluster, "#{strategy}: consumer") { consumer.poll(50) }
        restore_brokers(cluster)
      end

      producer = cluster.config.producer
      assert_equal(nil, delivery_error(producer, payload), "#{strategy}: #{payload}", hard: true)
      producer.close

      message = wait_until { consumer.poll(100) }
      assert_equal(payload, message&.payload, "#{strategy}: received message", hard: true)
    end

    consumer.close
  end
end
