# frozen_string_literal: true

module Rdkafka
  module Helpers
    # Marks the fibers running one of this client's own calls that serve its callbacks, so that
    # the client's `#close` can reject a close issued from inside one of them instead of hanging.
    #
    # The marker is a per-client list of fibers. Each fiber adds and deletes only its own entry, so
    # two calls overlapping on two threads cannot leave a stale mark for each other, and a nested
    # call of the same client on one fiber keeps the mark until the outer call returns. The client's
    # own calls that serve its callbacks (`Producer#flush`, `Producer#events_poll_nb_each`) run on
    # the caller's fiber with the client object at hand, and they run per poll on the producer poll
    # loop of WaterDrop's `:fd` poller, where the marker ops cost far less than the thread-local
    # writes of {Rdkafka::Config.with_callback_client}.
    # The callbacks librdkafka dispatches by instance name (statistics, error, OAuthBearer token
    # refresh, rebalance, offset and acknowledgement commit) keep the name marker: their native
    # trampolines capture the client name alone on purpose, so they cannot mark the client without
    # pinning it. {Rdkafka::Config.in_callback_of?} reads both markers.
    module CallbackMarker
      # Whether the calling fiber is inside one of this client's marked calls.
      #
      # @return [Boolean]
      # @!visibility private
      def callback_fiber?
        @callback_fibers.include?(Fiber.current)
      end

      private

      # Sets up the marker state. Includers must call this in their initializer.
      #
      # @return [void]
      # @!visibility private
      def setup_callback_marker
        # Fibers currently inside one of this client's marked calls. Each fiber writes and deletes
        # only its own entry, and a fiber cannot run two marked calls at once, so the list never
        # holds a duplicate. On MRI every Array op here is a single C call that runs no Ruby code
        # (`Fiber` uses the built-in identity `#==`), so the GVL makes the marker safe without a
        # lock; off MRI the locked variants below take the mutex around each op.
        @callback_fibers = []
        @callback_fibers_mutex = Mutex.new
      end

      # Runs `block` with the calling fiber on the marker list. A nested call on an already marked
      # fiber only yields: the call that marked the fiber owns the mark and clears it when it
      # returns, so the guard stays active for the whole outer call.
      #
      # @yield the block to run while the fiber is marked
      # @return [Object] the block's return value
      # @!visibility private
      def with_callback_fiber
        fiber = Fiber.current
        return yield if @callback_fibers.include?(fiber)

        begin
          # The insert sits inside the begin, so an async raise cannot leave the fiber behind
          @callback_fibers << fiber
          yield
        ensure
          @callback_fibers.delete(fiber)
        end
      end

      # Without a GVL concurrent writes to one Array are not safe, so off MRI the marker runs each
      # Array op under the mutex. The block runs outside the lock: a marked call must not hold the
      # mutex across user code.
      #
      # @return [Boolean]
      # @!visibility private
      def slow_callback_fiber?
        @callback_fibers_mutex.synchronize { @callback_fibers.include?(Fiber.current) }
      end

      # Non-MRI variant of {#with_callback_fiber}, locking each Array op. The nested check and the
      # insert need not be atomic: only this fiber ever inserts its own entry, and a fiber cannot
      # run two marked calls at once. Like the MRI body, the insert sits inside the begin, so an
      # async raise cannot leave the fiber behind; a raise before the insert makes the ensure
      # delete a missing entry, which is a no-op.
      #
      # @yield the block to run while the fiber is marked
      # @return [Object] the block's return value
      # @!visibility private
      def slow_with_callback_fiber
        fiber = Fiber.current
        nested = @callback_fibers_mutex.synchronize { @callback_fibers.include?(fiber) }
        return yield if nested

        begin
          @callback_fibers_mutex.synchronize { @callback_fibers << fiber }
          yield
        ensure
          begin
            @callback_fibers_mutex.synchronize { @callback_fibers.delete(fiber) }
          rescue Exception
            # Without a GVL a pending async raise can be delivered as the cleanup synchronize
            # starts and skip its block, leaving the fiber marked. The raise has been delivered
            # by the time this runs, so a second synchronize completes the cleanup before the
            # raise goes on to propagate.
            @callback_fibers_mutex.synchronize { @callback_fibers.delete(fiber) }
            raise
          end
        end
      end

      unless RUBY_ENGINE == "ruby"
        remove_method(:callback_fiber?)
        remove_method(:with_callback_fiber)
        alias_method :callback_fiber?, :slow_callback_fiber?
        alias_method :with_callback_fiber, :slow_with_callback_fiber
        public :callback_fiber?
      end
    end
  end
end
