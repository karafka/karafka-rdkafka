# frozen_string_literal: true

# This integration test verifies that unsubscribing a share consumer does not leave records it
# acquired locked until their acquisition lock (30s by default) expires:
# - records acquired by a ShareFetch still in flight when unsubscribing reach another member on
#   their first delivery, right away
# - in explicit mode, delivered records that were not acknowledged are released to another member
#   and the consumer can poll again after subscribing again
# - in implicit mode, delivered records are accepted on unsubscribe and not redelivered
# - after subscribing again, records are fetched and acknowledged without errors
#
# librdkafka only leaves the group on unsubscribe; the share sessions, whose close makes the broker
# release the member's acquisitions, are closed on unsubscribe by the bundled librdkafka patch
# (dist/patches/rdkafka_share_unsubscribe_release.patch).
#
# Requires a running Kafka broker with share groups enabled at 127.0.0.1:9092.
#
# Exit codes:
# - 0: All assertions hold (test passes)
# - 1: An assertion failed

require "rdkafka"
require "securerandom"
require_relative "support/share_group"

BOOTSTRAP = "127.0.0.1:9092"
# Well below the default 30s acquisition lock
RELEASE_DEADLINE = 10

def setup_topic(prefix)
  topic = "#{prefix}-#{SecureRandom.hex(6)}"
  group = "#{prefix}-group-#{SecureRandom.hex(4)}"

  admin = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP).admin
  admin.create_topic(topic, 1, 1).wait(max_wait_timeout_ms: 15_000)
  ShareGroup.start_from_earliest(admin, group)
  admin.close

  [topic, group]
end

def produce(producer, topic, count, prefix)
  count.times do |i|
    producer.produce(topic: topic, payload: "#{prefix}-#{i}").wait(max_wait_timeout_ms: 15_000)
  end
end

def share_consumer(group, mode)
  Rdkafka::Config.new(
    "bootstrap.servers": BOOTSTRAP,
    "group.id": group,
    "share.acknowledgement.mode": mode
  ).share_consumer
end

def first_batch(consumer)
  30.times do
    batch = consumer.poll(500)
    return batch unless batch.empty?
  end

  []
end

# Lets a member that has nothing to fetch yet join the group: share group membership and
# assignment come with the heartbeats driven by poll
def join(consumer)
  started = Time.now
  consumer.poll(500) while Time.now - started < 6
end

# Polls until count records arrived or the deadline passed, acknowledging them in explicit mode
def drain(consumer, count, deadline, explicit: true)
  started = Time.now
  received = []

  while received.size < count && Time.now - started < deadline
    consumer.poll(500).each do |message|
      received << message
      consumer.acknowledge(message, :accept) if explicit
    end
  end

  [received, Time.now - started]
end

producer = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP).producer

# Records acquired by a fetch in flight when unsubscribing
topic, group = setup_topic("share-unsub-inflight")
produce(producer, topic, 1, "first")

member = share_consumer(group, "explicit")
member.subscribe(topic)
first = first_batch(member)
exit(1) unless first.size == 1
first.each { |message| member.acknowledge(message, :accept) }
member.commit_sync
# Nothing is left to fetch, so a long-polling ShareFetch stays in flight
2.times { member.poll(500) }

other = share_consumer(group, "explicit")
other.subscribe(topic)
2.times { other.poll(300) }

member.unsubscribe
produce(producer, topic, 20, "payload")

received, elapsed = drain(other, 20, 25)
counts = received.map(&:delivery_count).tally
exit(1) unless received.size == 20 && counts == { 1 => 20 }
exit(1) unless elapsed < RELEASE_DEADLINE

member.close
other.close

# Explicit mode: delivered records that were not acknowledged
topic, group = setup_topic("share-unsub-explicit")
produce(producer, topic, 5, "unacked")

member = share_consumer(group, "explicit")
member.subscribe(topic)
unacked = first_batch(member)
exit(1) if unacked.empty?

other = share_consumer(group, "explicit")
other.subscribe(topic)
join(other)

member.unsubscribe
received, elapsed = drain(other, unacked.size, 25)
exit(1) unless received.map(&:offset).sort == unacked.map(&:offset).sort
exit(1) unless elapsed < RELEASE_DEADLINE
other.commit_sync
other.close

# The records are gone from this member, so polling after subscribing again must not fail on
# them not being acknowledged
member.subscribe(topic)
produce(producer, topic, 1, "explicit-after")
begin
  received, = drain(member, 1, 20)
rescue Rdkafka::RdkafkaError
  exit(1)
end
exit(1) unless received.map(&:payload) == ["explicit-after-0"]
member.commit_sync
member.close

# Implicit mode: delivered records are accepted on unsubscribe
topic, group = setup_topic("share-unsub-implicit")
produce(producer, topic, 5, "implicit")

member = share_consumer(group, "implicit")
member.subscribe(topic)
delivered = first_batch(member)
exit(1) if delivered.empty?

other = share_consumer(group, "implicit")
other.subscribe(topic)
join(other)

member.unsubscribe
member.close
received, = drain(other, 1, RELEASE_DEADLINE, explicit: false)
exit(1) unless received.empty?
other.close

# Subscribing again after unsubscribing
topic, group = setup_topic("share-unsub-resubscribe")
member = share_consumer(group, "explicit")
callback_errors = []
member.acknowledgement_commit_callback = ->(_offsets, error) { callback_errors << error if error }

3.times do |round|
  member.subscribe(topic)
  produce(producer, topic, 5, "round-#{round}")

  received, = drain(member, 5, 30)
  exit(1) unless received.map(&:payload).sort == 5.times.map { |i| "round-#{round}-#{i}" }
  exit(1) unless received.map(&:delivery_count).all?(1)

  results = member.commit_sync
  results&.to_h&.each_value do |partitions|
    partitions.each do |partition|
      exit(1) unless partition.err == Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
    end
  end

  member.unsubscribe
end

5.times { member.events_poll(200) }
exit(1) unless callback_errors.empty?
member.close

producer.close
