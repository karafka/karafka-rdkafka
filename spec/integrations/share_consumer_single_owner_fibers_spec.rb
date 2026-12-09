# frozen_string_literal: true

# This integration test verifies that `ShareConsumer#close` waits for every fiber of the thread that
# uses the share consumer.
#
# On MRI the thread that uses the share consumer owns it, and all its fibers share the owner's call
# counter, so two of them can be inside a call at the same time. `close` from another thread has to
# wait for a fiber suspended inside a call, and fibers that call in turns have to get
# `ClosedConsumerError` once it returns. Other Rubies take the full protocol for every call, and the
# same has to hold there.
#
# No broker is required: `events_poll_nb` serves only the local queue.
#
# Exit codes:
# - 0: `close` waited for the suspended fibers and the polling fibers got `ClosedConsumerError`
# - 1: otherwise

require "rdkafka"
require_relative "support/assert"

CLOSE_TIMEOUT = 15
ROUNDS = 1_000

def share_consumer(name)
  Rdkafka::Config.new(
    "bootstrap.servers": "127.0.0.1:9999",
    "group.id": name
  ).share_consumer
end

consumer = share_consumer("share-single-owner-fibers-suspended")
consumer.events_poll_nb(0)

suspended = Array.new(2) do
  Fiber.new { consumer.send(:with_native, :events_poll_nb) { Fiber.yield } }
end

suspended.each(&:resume)

closer = Thread.new { consumer.close }

assert(closer.join(1).nil?, "close returned while both fibers were suspended inside a call")

suspended[0].resume

assert(closer.join(0.5).nil?, "close returned while one fiber was still suspended inside a call")
assert(!consumer.closed?, "consumer closed while one fiber was still suspended inside a call")

suspended[1].resume

assert(!closer.join(CLOSE_TIMEOUT).nil?, "close did not return within #{CLOSE_TIMEOUT}s after both fibers left")
assert(consumer.closed?, "consumer not closed after close returned")

consumer = share_consumer("share-single-owner-fibers-polling")

polling = Array.new(2) do
  Fiber.new do
    loop do
      consumer.events_poll_nb(0)
      Fiber.yield
    end
  rescue Rdkafka::ClosedConsumerError
    :closed
  end
end

results = []
closer = nil

ROUNDS.times do |round|
  closer ||= Thread.new { consumer.close } if round == ROUNDS / 2

  polling.each_with_index do |fiber, index|
    results[index] = fiber.resume if fiber.alive?
  end

  break unless polling.any?(&:alive?)

  Thread.pass
end

assert(
  !closer.join(CLOSE_TIMEOUT).nil?,
  "close of the polled consumer did not return within #{CLOSE_TIMEOUT}s (fiber results: #{results.inspect})"
)

polling.each_with_index { |fiber, index| results[index] = fiber.resume while fiber.alive? }

assert_equal(%i[closed closed], results, "polling fiber results after close")
assert(consumer.closed?, "polled consumer not closed after close returned")
