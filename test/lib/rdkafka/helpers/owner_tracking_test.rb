# frozen_string_literal: true

describe Rdkafka::Helpers::OwnerTracking do
  let(:host_class) do
    Class.new do
      include Rdkafka::Helpers::OwnerTracking

      public :claimable?, :claim_owner, :owner_operations_in_flight?, :wait_for_owner_operations

      attr_accessor :owner, :owner_operations

      def initialize(enabled)
        setup_owner_tracking(enabled)
      end
    end
  end

  let(:host) { host_class.new(true) }
  let(:mutex) { Mutex.new }
  let(:condition) { ConditionVariable.new }
  let(:dead_thread) { Thread.new {}.tap(&:join) }

  context "when tracking is disabled" do
    it "never lets a thread claim" do
      disabled = host_class.new(false)

      disabled.claim_owner(mutex)

      assert_same(false, disabled.owner)
    end
  end

  context "when nothing owns the handle yet" do
    before { skip "No thread claims off MRI" unless RUBY_ENGINE == "ruby" }

    it "lets the calling thread claim it" do
      host.claim_owner(mutex)

      assert_same(Thread.current, host.owner)
    end
  end

  context "when a live thread owns the handle" do
    it "keeps that owner and its count" do
      host.owner = Thread.current
      host.owner_operations = 1

      Thread.new { host.claim_owner(mutex) }.join

      assert_same(Thread.current, host.owner)
      assert_equal(1, host.owner_operations)
      assert_predicate(host, :owner_operations_in_flight?)
    end
  end

  context "when the owner died with operations counted" do
    before do
      host.owner = dead_thread
      host.owner_operations = 2
    end

    it "ignores its count" do
      refute_predicate(host, :owner_operations_in_flight?)
    end

    it "lets the next thread claim the handle and drops the count" do
      host.claim_owner(mutex)

      assert_same(Thread.current, host.owner)
      assert_equal(0, host.owner_operations)
    end

    it "does not wait for it" do
      mutex.synchronize { host.wait_for_owner_operations(mutex, condition, "close") }

      assert_equal(2, host.owner_operations)
    end
  end

  context "when a live owner has an operation in flight" do
    it "waits until the operation ends" do
      started = Queue.new
      finish = Queue.new
      owner = Thread.new do
        host.owner = Thread.current
        host.owner_operations += 1
        started << true
        finish.pop
        host.owner_operations -= 1
      end
      started.pop

      waiter = Thread.new { mutex.synchronize { host.wait_for_owner_operations(mutex, condition, "close") } }
      sleep(0.2)

      assert_predicate(waiter, :alive?)

      finish << true
      waiter.join(5)
      owner.join

      refute_predicate(waiter, :alive?)
      assert_equal(0, host.owner_operations)
    end
  end
end
