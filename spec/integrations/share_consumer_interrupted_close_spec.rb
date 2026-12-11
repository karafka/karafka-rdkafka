# frozen_string_literal: true

# This integration test verifies that `ShareConsumer#close` returns after calls on the share
# consumer were interrupted by `Timeout` and by signal trap handlers that raised.
#
# `ShareConsumer` counts the calls that use the native handle, and `#close` waits for that count to
# reach zero. An interrupt between the increment and the decrement could leave the count above
# zero, so `close` waited forever.
#
# On MRI the thread that used the share consumer first owns it and its calls skip this protocol, so
# an interrupt there can leave the count too high, by design. A thread that stays alive takes the
# ownership first, so every call below is a call from a non-owner thread and takes the full protocol.
#
# A thread calls `ShareConsumer#subscription` in a loop under a very short `Timeout`. Then the main
# thread calls it in a loop while another process sends it a signal every 0.5 ms (a thread would
# get the GVL too rarely), and the trap handler raises. After that, `close` must return within a
# timeout.
#
# The trap phase runs for `TRAP_RUN_FOR`: on MRI only some trap raises land inside the window, and
# the `Timeout` phase reaches it only on JRuby.
#
# The trap phase starts once the first signal arrived: the sender is a new Ruby process, and JRuby
# takes seconds to boot it. JRuby runs each trap handler in its own thread and raises the error in
# the main thread later.
#
# No broker is required: `subscription` reads only local state.
#
# Exit codes:
# - 0: `close` returned
# - 1: `close` did not return, or no call was interrupted

require "rdkafka"
require "timeout"
require_relative "support/assert"

# Ruby 4.1.0-preview1 segfaults in the VM (`hook_before_rewind`, vm.c) now and then when a trap
# handler raises while an `ensure` runs under `Thread.handle_interrupt`, which is what this test
# does thousands of times. It reproduces without rdkafka and is fixed on Ruby master, so the test is
# skipped on that preview only.
exit(0) if RUBY_ENGINE == "ruby" && RUBY_DESCRIPTION.include?("4.1.0preview1")

TIMEOUT_RUN_FOR = 2
TRAP_RUN_FOR = 10
SENDER_BOOT_TIMEOUT = 60
CLOSE_TIMEOUT = 20

Trapped = Class.new(StandardError)

consumer = Rdkafka::Config.new(
  "bootstrap.servers": "127.0.0.1:9999",
  "group.id": "share-consumer-interrupted-close",
  "socket.timeout.ms": 5_000
).share_consumer

owner_claimed = Queue.new
release_owner = Queue.new

owner = Thread.new do
  consumer.subscription
  owner_claimed << true
  release_owner.pop
end

owner_claimed.pop

timed_out = Thread.new do
  count = 0
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + TIMEOUT_RUN_FOR

  while Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
    begin
      Timeout.timeout(0.00001) { consumer.subscription }
    rescue Timeout::Error
      count += 1
    end
  end

  count
end.value

assert(
  timed_out.positive?,
  "a ShareConsumer#subscription call was interrupted by Timeout in #{TIMEOUT_RUN_FOR}s"
)

raised = 0
signaled = false
# Holds at most one token, so no raise lands in the `rescue`
token = Queue.new

# No `rescue` in the handler: a `rescue` there clears the error that an `ensure` under
# `Thread.handle_interrupt` unwinds, and Ruby 3.3 and 4.1.0-preview1 then segfault in the VM
# (`hook_before_rewind`, https://bugs.ruby-lang.org/issues/22415)
trap("USR1") do
  signaled = true

  next unless token.pop(timeout: 0)

  raise Trapped
end

sender = spawn(RbConfig.ruby, "-e", "loop { Process.kill('USR1', #{Process.pid}); sleep(0.0005) }")

boot_deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + SENDER_BOOT_TIMEOUT
sleep(0.01) until signaled || Process.clock_gettime(Process::CLOCK_MONOTONIC) > boot_deadline

deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + TRAP_RUN_FOR

begin
  token << true

  consumer.subscription while Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline

  begin
    token.pop(true)
  rescue ThreadError
    sleep
  end
rescue Trapped
  raised += 1
  retry
end

Process.kill("KILL", sender)
Process.wait(sender)
trap("USR1", "IGNORE")

assert(
  raised.positive?,
  "a trap handler raise interrupted ShareConsumer#subscription in #{TRAP_RUN_FOR}s (signal received: " \
  "#{signaled})"
)

closer = Thread.new { consumer.close }

# A normal exit runs the share consumer finalizer, which waits for the stuck close
assert(
  closer.join(CLOSE_TIMEOUT),
  "ShareConsumer#close returned within #{CLOSE_TIMEOUT}s (interrupted calls: #{timed_out} by Timeout, " \
  "#{raised} by trap)",
  hard: true
)

release_owner << true
owner.join
