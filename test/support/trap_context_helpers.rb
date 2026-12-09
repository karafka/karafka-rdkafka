# frozen_string_literal: true

# Runs code from a signal trap handler, where MRI forbids blocking (`Mutex#synchronize` raises
# `ThreadError`). MRI runs GC finalizers the same way, so tests of close paths use it.
module TrapContextHelpers
  # Runs the block from a `USR1` trap handler and returns its error class, or `:ok` when it raised
  # nothing
  #
  # @return [Symbol, Class] `:ok` or the class of the error the block raised
  def in_trap_context
    result = nil
    previous = trap("USR1") do
      result = begin
        yield
        :ok
      rescue => error
        error.class
      end
    end
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 5

    Process.kill("USR1", Process.pid)
    sleep(0.01) until result || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

    refute_nil(result, "the trap handler did not run")

    result
  ensure
    trap("USR1", previous)
  end
end
