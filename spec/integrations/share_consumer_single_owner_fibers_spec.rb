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

exit(1) unless RUBY_ENGINE != "ruby" || consumer.instance_variable_get(:@owner).equal?(Thread.current)

suspended = Array.new(2) do
  Fiber.new { consumer.send(:with_native, :events_poll_nb) { Fiber.yield } }
end

suspended.each(&:resume)

closer = Thread.new { consumer.close }

exit(1) unless closer.join(1).nil?

suspended[0].resume

exit(1) unless closer.join(0.5).nil?
exit(1) if consumer.closed?

suspended[1].resume

exit(1) if closer.join(CLOSE_TIMEOUT).nil?
exit(1) unless consumer.closed?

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

exit(1) if closer.join(CLOSE_TIMEOUT).nil?

polling.each_with_index { |fiber, index| results[index] = fiber.resume while fiber.alive? }

exit(1) unless results == %i[closed closed]
exit(1) unless consumer.closed?
