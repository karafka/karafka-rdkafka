# frozen_string_literal: true

# This integration test verifies that `Admin#close` returns while an admin operation is still
# pending, and that the operation's handle then fails with `destroy`.
#
# `rd_kafka_destroy` fails the pending operation and runs the background event callback on the
# librdkafka background thread. That callback needs the GVL. `rd_kafka_destroy` was attached
# without `blocking: true`, so the closing thread held the GVL while it waited for the background
# thread, and the process froze.
#
# Scenarios, each in a child process that is killed when it does not finish in time (a frozen
# process cannot time itself out):
# - queued: `create_topic` against an unreachable broker, so the request is never sent
#
# No broker is required.
#
# Exit codes:
# - 0: in every scenario `close` returned and the handle failed with `destroy`
# - 1: in a scenario `close` did not return, or the handle did not fail with `destroy`

SCENARIO = ENV["SCENARIO"]
SCENARIOS = %w[queued].freeze
DEADLINE = 60
TOPIC = "it-admin-close-pending-#{rand(1_000_000)}"

require_relative "support/assert"

# Fails the child with what the handle did when it did not fail with destroy
def close_with_pending_create_topic(admin)
  handle = admin.create_topic(TOPIC, 1, 1)

  sleep(0.5)

  admin.close

  begin
    result = handle.wait(max_wait_timeout_ms: 5_000)
    fail_spec("create_topic handle succeeded after close (result: #{result.inspect})")
  rescue Rdkafka::RdkafkaError => e
    assert_equal(:destroy, e.code, "create_topic handle error code after close (error: #{e.message})")
  end
end

case SCENARIO
when "queued"
  require "rdkafka"

  admin = Rdkafka::Config.new("bootstrap.servers": "127.0.0.1:9095").admin

  close_with_pending_create_topic(admin)

  exit
end

require "tempfile"

SCENARIOS.each do |scenario|
  # The child output is kept so a failure can show it
  output = Tempfile.new("admin-close-pending")
  pid = Process.spawn(
    { "SCENARIO" => scenario },
    RbConfig.ruby, "-I#{File.expand_path("../../lib", __dir__)}", __FILE__,
    %i[out err] => [output.path, "w"]
  )
  child_output = -> { File.read(output.path).then { |text| text[-2_000..] || text } }

  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + DEADLINE
  status = nil

  while status.nil? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
    _, status = Process.waitpid2(pid, Process::WNOHANG)
    sleep(0.1) if status.nil?
  end

  if status.nil?
    Process.kill(:KILL, pid)
    Process.wait(pid)
    fail_spec("#{scenario}: close froze, child killed after #{DEADLINE}s\n#{child_output.call}")
  end

  assert(
    status.success?,
    "#{scenario}: close returned but the handle did not fail with destroy (#{status.inspect})\n#{child_output.call}"
  )
end
