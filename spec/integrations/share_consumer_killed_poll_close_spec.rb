# frozen_string_literal: true

# This integration test documents what each interrupt does to librdkafka's in-use gate when it
# arrives during a `ShareConsumer#poll`.
#
# No broker is required: `poll` waits on the local queue. The dead bootstrap address keeps
# queueing error callbacks inside the call, so one is served after the interrupt arrives; the
# quiet one (a listening socket that never answers) queues nothing, so none is served after it.
#
# Exit codes:
# - 0: every interrupt behaved as documented
# - 1: otherwise

require "open3"
require "rdkafka"
require "rbconfig"
require "socket"
require "timeout"
require_relative "support/assert"

$stdout.sync = true

exit(0) unless RUBY_ENGINE == "ruby"

Rdkafka::Config.logger = Logger.new(nil)

POLL_TIMEOUT_MS = 2_000
QUIET_POLL_TIMEOUT_MS = 1_000
SETTLE_AFTER_SUBSCRIBE_MS = 500
INTERRUPT_AFTER_MS = 500
QUIET_INTERRUPT_AFTER_MS = 400
CONTROL_CALLBACK_BODY_MS = 1_500
KILLED_CALLBACK_BODY_MS = 1_000
CALLBACK_WAIT_TIMEOUT_MS = 5_000
JOIN_TIMEOUT_MS = 15_000

DEAD_SERVERS = "127.0.0.1:9999"
QUIET_SERVER = TCPServer.new("127.0.0.1", 0)
QUIET_SERVERS = "127.0.0.1:#{QUIET_SERVER.addr[1]}"
LIB_DIR = File.expand_path("../../lib", __dir__)

# Consumers left stranded by a kill: kept referenced so no finalizer touches them mid-run
stranded = []

def build_consumer(name, servers = DEAD_SERVERS)
  consumer = Rdkafka::Config.new(
    "bootstrap.servers": servers,
    "group.id": "share-consumer-killed-poll-close-#{name}"
  ).share_consumer

  consumer.subscribe("share-consumer-killed-poll-close-#{name}")
  consumer
end

def close_error(consumer)
  consumer.close
  nil
rescue Rdkafka::RdkafkaError => e
  e
end

# Waits until the armed callback signals it is running; false when it never arrives
def callback_served(inside)
  !inside.pop(timeout: CALLBACK_WAIT_TIMEOUT_MS / 1000.0).nil?
end

# Arms an error callback that records it was served, then blocks; the first interrupt delivered
# while it runs lands inside its body and is recorded there
def serve_blocking_callback(landed)
  inside = Queue.new
  armed = true
  Rdkafka::Config.error_callback = lambda do |_|
    next unless armed

    armed = false
    begin
      inside << true
      sleep(CONTROL_CALLBACK_BODY_MS / 1000.0)
    rescue Exception => e
      landed << e.class
      raise
    end
  end
  inside
end

# The child process of scenario 8: strand the gate and exit normally, so the at_exit client close
# runs on the stranded handle
if ENV["KILLED_POLL_EXIT_CHILD"]
  consumer = build_consumer("exit-child")
  poller = Thread.new { consumer.poll(POLL_TIMEOUT_MS) }
  sleep(INTERRUPT_AFTER_MS / 1000.0)
  poller.kill
  poller.join
  exit 0
end

# 1. `Thread#raise` while a callback is being served
landed = []
inside = serve_blocking_callback(landed)
consumer = build_consumer("raise-in-callback")
sleep(SETTLE_AFTER_SUBSCRIBE_MS / 1000.0)
poller = Thread.new do
  consumer.poll(POLL_TIMEOUT_MS)
  :returned
end
assert(callback_served(inside), "raise: a callback was served inside poll", hard: true)
poller.raise("boom")
assert_equal(poller, poller.join(JOIN_TIMEOUT_MS / 1000.0), "raise: the poller finished", hard: true)
assert_equal([RuntimeError], landed, "raise: the error landed inside the served callback", hard: true)
assert_equal(:returned, poller.value, "raise: poll completed", hard: true)
assert_equal(nil, close_error(consumer)&.code, "raise: close succeeded", hard: true)
assert(consumer.closed?, "raise: the consumer reports closed", hard: true)
Rdkafka::Config.error_callback = nil

# 2. `Timeout` while a callback is being served: same, the timeout error lands in the callback
landed = []
inside = serve_blocking_callback(landed)
consumer = build_consumer("timeout-in-callback")
sleep(SETTLE_AFTER_SUBSCRIBE_MS / 1000.0)
poller = Thread.new do
  Timeout.timeout(INTERRUPT_AFTER_MS / 1000.0) { consumer.poll(POLL_TIMEOUT_MS) }
  :returned
end
assert(callback_served(inside), "timeout: a callback was served inside poll", hard: true)
assert_equal(poller, poller.join(JOIN_TIMEOUT_MS / 1000.0), "timeout: the poller finished", hard: true)
assert(landed.any?, "timeout: the timeout landed inside the served callback (got #{landed.inspect})", hard: true)
assert_equal(:returned, poller.value, "timeout: poll completed", hard: true)
assert_equal(nil, close_error(consumer)&.code, "timeout: close succeeded", hard: true)
assert(consumer.closed?, "timeout: the consumer reports closed", hard: true)
Rdkafka::Config.error_callback = nil

# 3. `Thread#kill` at a callback boundary
consumer = build_consumer("kill")
poller = Thread.new { consumer.poll(POLL_TIMEOUT_MS) }
sleep(INTERRUPT_AFTER_MS / 1000.0)
poller.kill
assert_equal(poller, poller.join(JOIN_TIMEOUT_MS / 1000.0), "kill: the poller died", hard: true)
assert_equal(nil, poller.value, "kill: the poller was killed inside poll", hard: true)
error = close_error(consumer)
assert_equal(:conflict, error&.code, "kill: close raised conflict (got #{error.inspect})", hard: true)
stranded << consumer

# 4. `Thread#kill` inside a callback body
log = []
inside = Queue.new
armed = true
Rdkafka::Config.error_callback = lambda do |_|
  next unless armed

  armed = false
  begin
    inside << true
    sleep(KILLED_CALLBACK_BODY_MS / 1000.0)
    log << :finished
  ensure
    log << :ensure_ran
  end
end
consumer = build_consumer("kill-in-callback")
poller = Thread.new { consumer.poll(POLL_TIMEOUT_MS) }
assert(callback_served(inside), "kill in callback: a callback was served inside poll", hard: true)
poller.kill
assert_equal(poller, poller.join(JOIN_TIMEOUT_MS / 1000.0), "kill in callback: the poller died", hard: true)
assert(!log.include?(:finished), "kill in callback: the callback body did not finish (log: #{log.inspect})", hard: true)
assert(log.include?(:ensure_ran), "kill in callback: the callback body ran its ensure (log: #{log.inspect})", hard: true)
error = close_error(consumer)
assert_equal(:conflict, error&.code, "kill in callback: close raised conflict (got #{error.inspect})", hard: true)
stranded << consumer
Rdkafka::Config.error_callback = nil

# 5. `Thread#kill` with no callback being served
consumer = build_consumer("kill-quiet", QUIET_SERVERS)
poller = Thread.new do
  consumer.poll(QUIET_POLL_TIMEOUT_MS)
  :returned
end
sleep(QUIET_INTERRUPT_AFTER_MS / 1000.0)
poller.kill
assert_equal(poller, poller.join(JOIN_TIMEOUT_MS / 1000.0), "kill quiet: the poller died", hard: true)
assert_equal(nil, poller.value, "kill quiet: the poller was killed", hard: true)
assert_equal(nil, close_error(consumer)&.code, "kill quiet: close succeeded", hard: true)

# 6. `Thread#raise` with no callback being served
raised = []
consumer = build_consumer("raise-quiet", QUIET_SERVERS)
poller = Thread.new do
  consumer.poll(QUIET_POLL_TIMEOUT_MS)
rescue => e
  raised << e.class
end
sleep(QUIET_INTERRUPT_AFTER_MS / 1000.0)
poller.raise("boom")
assert_equal(poller, poller.join(JOIN_TIMEOUT_MS / 1000.0), "raise quiet: the poller finished", hard: true)
assert_equal([RuntimeError], raised, "raise quiet: the error propagated from poll", hard: true)
assert_equal(nil, close_error(consumer)&.code, "raise quiet: close succeeded", hard: true)

# 7. `Timeout` with no callback being served
raised = []
consumer = build_consumer("timeout-quiet", QUIET_SERVERS)
poller = Thread.new do
  Timeout.timeout(QUIET_INTERRUPT_AFTER_MS / 1000.0) { consumer.poll(QUIET_POLL_TIMEOUT_MS) }
rescue Timeout::Error => e
  raised << e.class
end
assert_equal(poller, poller.join(JOIN_TIMEOUT_MS / 1000.0), "timeout quiet: the poller finished", hard: true)
assert_equal([Timeout::Error], raised, "timeout quiet: the error propagated from poll", hard: true)
assert_equal(nil, close_error(consumer)&.code, "timeout quiet: close succeeded", hard: true)

# 8. A normal process exit with a stranded consumer fails
# The child can segfault on the stranded handle, and that must not dump a core
Process.setrlimit(:CORE, 0)
output, status = Open3.capture2e(
  { "KILLED_POLL_EXIT_CHILD" => "1" }, RbConfig.ruby, "-I#{LIB_DIR}", __FILE__
)
tail = output[-2_000..] || output
assert(
  !status.success?,
  "exit child: a normal exit after a stranded kill must fail (child #{status}, output: #{tail})",
  hard: true
)
assert(
  output.include?("(conflict)"),
  "exit child: the at_exit close must raise conflict (output: #{tail})",
  hard: true
)

puts "PASS: a kill that lands while a callback is served strands the gate; every other interrupt releases it"
# The stranded consumers cannot be closed from this thread: a normal exit raises `conflict` from
# the at_exit close and can crash
exit!(0)
