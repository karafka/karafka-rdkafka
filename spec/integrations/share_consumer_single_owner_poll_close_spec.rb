# frozen_string_literal: true

# This integration test verifies that `ShareConsumer#close` from another thread stops a thread that
# uses the share consumer in a loop.
#
# On MRI the polling thread owns the share consumer, so its calls are counted without the access
# mutex. `close` has to wait for its call in flight, then the next call has to raise
# `ClosedConsumerError`. A blocking `events_poll` is waited for until it returns, and a poller killed
# mid-call must not keep `close` waiting. Other Rubies take the full protocol for every call, and
# the same has to hold there, except for the killed poller (see below).
#
# No broker is required: `events_poll` and `events_poll_nb` serve only the local queue.
#
# Exit codes:
# - 0: every `close` returned and every poller got `ClosedConsumerError`
# - 1: otherwise

require "rdkafka"

CLOSE_TIMEOUT = 15
ROUNDS = 20

def share_consumer(name)
  Rdkafka::Config.new(
    "bootstrap.servers": "127.0.0.1:9999",
    "group.id": name
  ).share_consumer
end

ROUNDS.times do |round|
  consumer = share_consumer("share-single-owner-poll-close-#{round}")
  polling = Queue.new

  poller = Thread.new do
    consumer.events_poll_nb(0)
    polling << true

    loop do
      consumer.events_poll_nb(0)
      consumer.events_poll(round.even? ? 0 : 200)
    end
  rescue Rdkafka::ClosedConsumerError
    :closed
  end

  polling.pop

  closer = Thread.new { consumer.close }

  exit(1) if closer.join(CLOSE_TIMEOUT).nil?
  exit(1) unless poller.join(CLOSE_TIMEOUT)&.value == :closed
  exit(1) unless consumer.closed?
end

# JRuby does not end a thread killed inside a blocking native call, so this part runs on MRI only,
# where the killed thread is the owner and `close` has to drop the count it left
exit(0) unless RUBY_ENGINE == "ruby"

ROUNDS.times do |round|
  consumer = share_consumer("share-single-owner-killed-#{round}")
  polling = Queue.new

  poller = Thread.new do
    consumer.events_poll_nb(0)
    polling << true

    loop { consumer.events_poll(2_000) }
  end

  polling.pop
  sleep(0.05)
  poller.kill

  exit(1) if poller.join(CLOSE_TIMEOUT).nil?

  closer = Thread.new { consumer.close }

  exit(1) if closer.join(CLOSE_TIMEOUT).nil?
  exit(1) unless consumer.closed?
end
