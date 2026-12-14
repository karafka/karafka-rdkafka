# frozen_string_literal: true

describe Rdkafka::Helpers::CallbackMarker do
  let(:host_class) do
    Class.new do
      include Rdkafka::Helpers::CallbackMarker

      public :callback_fiber?, :with_callback_fiber

      def initialize
        setup_callback_marker
      end
    end
  end

  let(:host) { host_class.new }

  it "marks the calling fiber for the duration of the call" do
    refute_predicate(host, :callback_fiber?)

    inside = host.with_callback_fiber { host.callback_fiber? }

    assert(inside)
    refute_predicate(host, :callback_fiber?)
  end

  it "keeps the mark of the outer call when a nested call on the same fiber returns" do
    inner = nil
    outer = nil

    host.with_callback_fiber do
      inner = host.with_callback_fiber { host.callback_fiber? }
      outer = host.callback_fiber?
    end

    assert(inner)
    assert(outer)
    refute_predicate(host, :callback_fiber?)
  end

  it "clears the mark when the block raises" do
    assert_raises(RuntimeError) { host.with_callback_fiber { raise "boom" } }

    refute_predicate(host, :callback_fiber?)
  end

  it "keeps the marks of two fibers on one thread apart" do
    other_marked = nil
    first = Fiber.new do
      host.with_callback_fiber do
        Fiber.yield
        host.callback_fiber?
      end
    end
    first.resume

    refute_predicate(host, :callback_fiber?, "a mark set on another fiber must not read as marked here")
    other = Fiber.new { other_marked = host.with_callback_fiber { host.callback_fiber? } }
    other.resume
    resumed_marked = first.resume

    assert(other_marked)
    assert(resumed_marked, "the first fiber must stay marked while its call is suspended")
    refute_predicate(host, :callback_fiber?)
  end

  it "leaves no mark behind when two threads overlap and the earlier call returns first" do
    a_inside = Queue.new
    b_inside = Queue.new
    a_done = Queue.new
    b_done = Queue.new
    go = Queue.new

    thread_a = Thread.new do
      inside = host.with_callback_fiber do
        a_inside << true
        b_inside.pop
        host.callback_fiber?
      end
      a_done << true
      go.pop
      [inside, host.callback_fiber?]
    end
    a_inside.pop

    thread_b = Thread.new do
      inside = host.with_callback_fiber do
        b_inside << true
        a_done.pop
        host.callback_fiber?
      end
      b_done << true
      go.pop
      [inside, host.callback_fiber?]
    end

    # A enters, then B enters, then A returns first, then B. Both check their mark only after
    # both calls have returned: B's return implies A's, because B waits for A inside its call.
    b_done.pop
    go << true
    go << true

    inside_a, after_a = thread_a.value
    inside_b, after_b = thread_b.value

    assert(inside_a)
    assert(inside_b)
    refute(after_a, "the fiber of the call that returned first must not stay marked")
    refute(after_b, "the fiber of the call that returned last must not stay marked")
    refute_predicate(host, :callback_fiber?)
  end
end
