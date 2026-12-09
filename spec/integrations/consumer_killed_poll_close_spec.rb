# frozen_string_literal: true

# This integration test verifies that `Consumer#close` returns after a thread was killed while it
# waited inside `Consumer#poll`.
#
# `#close` waits for the operations in progress to finish. JRuby cannot stop a blocking native call,
# so it delivers the kill after the call returns.
#
# A thread calls `Consumer#poll` with a long timeout and is killed while it waits. `close` must wait
# for that call to return and then finish within a timeout.
#
# No broker is required: `poll` waits on the local queue.
#
# Exit codes:
# - 0: `close` returned
# - 1: `close` did not return

require "rdkafka"

POLL_TIMEOUT_MS = 2_000
CLOSE_TIMEOUT = 15

consumer = Rdkafka::Config.new(
  "bootstrap.servers": "127.0.0.1:9999",
  "group.id": "consumer-killed-poll-close"
).consumer

poller = Thread.new { consumer.poll(POLL_TIMEOUT_MS) }

sleep(0.5)
poller.kill
poller.join

closer = Thread.new { consumer.close }

# A normal exit runs the consumer finalizer, which waits for the stuck close
exit!(1) if closer.join(CLOSE_TIMEOUT).nil?

exit(0)
