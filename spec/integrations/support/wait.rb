# frozen_string_literal: true

require_relative "assert"

# Bounded waits for the integration specs. Each fails the spec with a reason and an exit code when
# it runs out, so a hung operation reports itself instead of blocking until the CI job timeout.

# Runs the block in a thread and fails the spec if it does not finish within `timeout` seconds. A
# `close` that hangs (the bug these specs guard against) would otherwise block the process until the
# CI job timeout with no exit code.
#
# @param timeout [Numeric] seconds to let the block run before failing the spec
def within(timeout)
  thread = Thread.new { yield }
  return if thread.join(timeout)

  fail_spec("timed out after #{timeout}s: a close hung instead of raising CloseInCallbackError", hard: true)
end

# Waits until the block returns a truthy value, failing the spec once the timeout passes.
#
# @param description [String] what is being waited for, used in the failure message
# @param timeout [Numeric] seconds to wait before failing the spec
def wait_until(description, timeout:)
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout

  until yield
    if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      fail_spec("timed out waiting for #{description}", hard: true)
    end

    sleep(0.05)
  end
end
