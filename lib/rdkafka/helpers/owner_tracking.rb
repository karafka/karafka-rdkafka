# frozen_string_literal: true

module Rdkafka
  module Helpers
    # Tracks the thread that owns a native handle, so the calls of that thread can skip the access
    # mutex. The first thread to use the handle claims it, and the next one claims it again once
    # that thread has died.
    #
    # Includers must call `#setup_owner_tracking` in their initializer, count the owner's calls in
    # `@owner_operations` themselves and drain them with `#wait_for_owner_operations` before they
    # destroy the handle. The counter is an ivar of the includer, not of an object of its own, so
    # the owner's calls pay for no extra method call. Only the owner writes it, and never under a
    # lock: MRI's GVL makes a plain ivar update by a single writer atomic.
    module OwnerTracking
      # How long `#wait_for_owner_operations` waits between checks of the owner's operations
      # counter. It waits for an owner operation for as long as that operation takes, because it
      # can be as slow as the native call it wraps: a `poll` with a large timeout, a blocking
      # commit.
      EXCLUSIVE_WAIT_STEP = 0.05

      # How long `#wait_for_owner_operations` waits for the owner's operations counter before
      # logging that it is still waiting, naming the owner thread and its backtrace. Waiting is not
      # a failure, so it keeps waiting. The log is what makes a count that never drains diagnosable
      # while it waits.
      EXCLUSIVE_WAIT_WARN = 30.0

      private_constant :EXCLUSIVE_WAIT_STEP, :EXCLUSIVE_WAIT_WARN

      private

      # Sets up the tracking state
      #
      # @param enabled [Boolean] whether a thread can own the handle
      def setup_owner_tracking(enabled)
        # The owner thread, `nil` while not claimed yet. `false` means no thread can claim it: the
        # includer disabled it, or the Ruby has no GVL, where an unlocked counter loses updates
        # and every call takes the full protocol, where `Thread.handle_interrupt` is also what
        # makes a killed thread's decrement run.
        @owner = (enabled && RUBY_ENGINE == "ruby") ? nil : false
        @owner_operations = 0
      end

      # Whether the calling thread can claim the handle: nothing owns it yet, or the thread that did
      # is gone. `false` means no thread can claim it.
      #
      # @param owner [Thread, false, nil] the current owner
      # @return [Boolean]
      def claimable?(owner)
        owner.nil? || (owner.is_a?(Thread) && !owner.alive?)
      end

      # Claims the handle for the calling thread, unless another live thread claimed it first
      #
      # @param mutex [Mutex] the includer's access mutex, not held by the caller
      def claim_owner(mutex)
        mutex.synchronize do
          next unless claimable?(@owner)

          # Anything a dead owner left in the counter was skipped by an interrupt, and waiting for
          # it would wait forever
          @owner_operations = 0
          @owner = Thread.current
        end
      end

      # Whether a live owner has operations in flight. A count left behind by a thread that has
      # since died is ignored: an interrupt skipped its decrement.
      #
      # @return [Boolean]
      def owner_operations_in_flight?
        @owner_operations.positive? && @owner.is_a?(Thread) && @owner.alive?
      end

      # Waits until the owner has no operations in flight, with `mutex` held by the caller
      #
      # Owner operations are counted outside the mutex and never broadcast, so they are waited on
      # with a short clock instead of on the condition variable. There is no timeout here and there
      # must not be one: an owner operation can legitimately take as long as the native call it
      # wraps. A count left behind by a thread that has since died is dropped: a dead thread cannot
      # have an operation in flight any more.
      #
      # @param mutex [Mutex] the includer's access mutex, held by the caller
      # @param condition [ConditionVariable] waited on with `mutex` released
      # @param action [String] what the caller waits to do, for the warning
      # @param block_in_own_operation [Boolean] whether an owner that waits from inside its own
      #   operation, with no fiber scheduler, waits on `condition` alone, as the full protocol does,
      #   instead of on the clock
      def wait_for_owner_operations(mutex, condition, action, block_in_own_operation: false)
        return unless @owner_operations.positive?

        began = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        reported = false

        while @owner_operations.positive?
          owner = @owner

          break unless owner.is_a?(Thread) && owner.alive?

          # That operation is below the caller on the stack, so the count cannot drain, and without
          # a fiber scheduler no other fiber can drain it either: the wait stays visible to Ruby's
          # deadlock detection
          if block_in_own_operation && owner.equal?(Thread.current) && Fiber.scheduler.nil?
            condition.wait(mutex)
            next
          end

          condition.wait(mutex, EXCLUSIVE_WAIT_STEP)
          next if reported
          next if Process.clock_gettime(Process::CLOCK_MONOTONIC) - began < EXCLUSIVE_WAIT_WARN

          reported = true
          Rdkafka::Config.logger.warn(
            "waiting to #{action}: #{owner.inspect} " \
            "has #{@owner_operations} operation(s) in flight. If this never resolves, a " \
            "Thread#raise, Timeout or raising signal trap skipped the decrement of a " \
            "fast-path operation. Owner backtrace: " \
            "#{Array(owner.backtrace).first(5).join(" | ")}"
          )
        end
      end
    end
  end
end
