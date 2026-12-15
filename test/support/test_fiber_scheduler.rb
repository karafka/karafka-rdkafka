# frozen_string_literal: true

# A minimal `Fiber::Scheduler` that runs its fibers on the calling thread and supports only
# sleeping and blocking on a `Mutex` or `ConditionVariable`, which is what the tests need to run
# client calls from fibers that a scheduler switches between
class TestFiberScheduler
  def initialize
    @lock = Thread::Mutex.new
    # Fibers waiting for a wakeup, with the monotonic time to wake them at (nil: until unblocked)
    @waiting = {}
    @ready = []
  end

  # @param block [Proc] the fiber's code
  # @return [Fiber] the started fiber
  def fiber(&block)
    fiber = Fiber.new(blocking: false, &block)
    fiber.resume
    fiber
  end

  # @param duration [Numeric, nil] how long to sleep, nil to sleep until unblocked
  def kernel_sleep(duration = nil)
    wait(duration)
  end

  # @param _blocker [Object] what the fiber blocks on
  # @param timeout [Numeric, nil] how long to block at most
  def block(_blocker, timeout = nil)
    wait(timeout)
  end

  # @param _blocker [Object] what the fiber blocked on
  # @param fiber [Fiber] the fiber to wake
  def unblock(_blocker, fiber)
    @lock.synchronize do
      @waiting.delete(fiber)
      @ready << fiber
    end
  end

  # @param fiber [Fiber] the fiber to interrupt
  # @param exception [Exception] the error to raise in it
  def fiber_interrupt(fiber, exception)
    fiber.raise(exception)
  end

  # @raise [NotImplementedError] the tests do no IO from scheduled fibers
  def io_wait(*)
    raise NotImplementedError
  end

  # Runs the fibers until none waits any more
  def close
    loop do
      due = @lock.synchronize do
        now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        timed = @waiting.select { |_, at| at && at <= now }.keys
        timed.each { |fiber| @waiting.delete(fiber) }
        ready = @ready + timed
        @ready.clear

        (ready.empty? && @waiting.empty?) ? nil : ready
      end

      break unless due

      due.each { |fiber| fiber.resume if fiber.alive? }
      sleep(0.001) if due.empty?
    end
  end

  private

  # @param timeout [Numeric, nil] how long to wait at most
  def wait(timeout)
    @lock.synchronize do
      @waiting[Fiber.current] = timeout && (Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout)
    end

    Fiber.yield
  end
end
