# frozen_string_literal: true

# This integration test verifies that a failed consumer close is reported, not lost.
#
# `rd_kafka_consumer_close` returns an error code, so a failed close (e.g. of a fatally-errored
# consumer) must not look like a clean close:
#
# 1. When the native close fails (here: the native consumer was already closed, so librdkafka
#    returns "Consumer already closed"), `#close` passes an `RdkafkaError` with the
#    "Consumer close failed" broker message to `Rdkafka::Config.error_callback`. `#close` does
#    not raise and the consumer ends up closed.
# 2. Closing a healthy consumer reports nothing.
#
# Requires a running Kafka broker at localhost:9092.
#
# Exit codes:
# - 0: the failed close was reported and the clean close was not
# - 1: any scenario failed

require "rdkafka"
require "securerandom"

BOOTSTRAP = "localhost:9092"
TOPIC = "it-consumer-close-error-#{SecureRandom.hex(6)}"
WAIT_MS = 30_000

close_errors = []

Rdkafka::Config.error_callback = lambda do |error|
  close_errors << error if error.broker_message == "Consumer close failed"
end

def build_consumer
  Rdkafka::Config.new(
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "it-consumer-close-error-#{SecureRandom.hex(6)}",
    "auto.offset.reset": "earliest"
  ).consumer
end

def wait_for_assignment(consumer)
  deadline = Time.now + 30

  consumer.poll(100) while consumer.assignment.empty? && Time.now < deadline
end

admin = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP).admin
admin.create_topic(TOPIC, 1, 1).wait(max_wait_timeout_ms: WAIT_MS)
admin.close

# Scenario 1: the native close fails
begin
  consumer = build_consumer
  consumer.subscribe(TOPIC)
  wait_for_assignment(consumer)

  consumer.instance_variable_get(:@native_kafka).with_inner do |inner|
    Rdkafka::Bindings.rd_kafka_consumer_close(inner)
  end

  begin
    consumer.close
  rescue
    exit(1)
  end

  exit(1) unless consumer.closed?
  exit(1) unless close_errors.size == 1
  exit(1) unless close_errors.first.code == :destroy
ensure
  consumer&.close
end

# Scenario 2: a healthy consumer
begin
  close_errors.clear

  consumer = build_consumer
  consumer.subscribe(TOPIC)
  wait_for_assignment(consumer)
  consumer.close

  exit(1) unless close_errors.empty?
ensure
  consumer&.close
end

exit(0)
