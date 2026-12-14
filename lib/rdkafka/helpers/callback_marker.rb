# frozen_string_literal: true

module Rdkafka
  module Helpers
    # Marks the fiber that runs one of this client's own callbacks, so that the client's `#close`
    # can reject a close issued from inside one of them instead of hanging.
    #
    # The marker is an ivar of the includer holding the fiber, unlike the thread-local name marker
    # of {Rdkafka::Config.with_callback_client}. The client's own calls that serve its callbacks
    # (`Producer#flush`, `Producer#events_poll_nb_each`) run on the caller's fiber with the client
    # object at hand, and they run per poll on the producer poll loop of WaterDrop's `:fd` poller,
    # where two ivar writes cost far less than the thread-local writes. The callbacks librdkafka
    # dispatches by instance name (statistics, error, OAuthBearer token refresh, rebalance, offset
    # and acknowledgement commit) keep the name marker: their native trampolines capture the client
    # name alone on purpose, so they cannot mark the client without pinning it.
    # {Rdkafka::Config.in_callback_of?} reads both markers.
    module CallbackMarker
      # The fiber currently running one of this client's callbacks, or `nil` when none is. Only
      # the fiber that set it reads it back as itself, and MRI's GVL makes a plain ivar update
      # atomic, so no lock is needed.
      # @!visibility private
      attr_reader :callback_fiber

      private

      # Runs `block` with {#callback_fiber} set to the current fiber, restoring the previous value
      # afterwards, so a nested call of the same client restores correctly.
      #
      # @yield the block to run while the marker is set
      # @return [Object] the block's return value
      # @!visibility private
      def with_callback_fiber
        previous = @callback_fiber
        @callback_fiber = Fiber.current
        yield
      ensure
        @callback_fiber = previous
      end
    end
  end
end
