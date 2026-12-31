# frozen_string_literal: true

# This integration test verifies that statistics with a duplicate key (librdkafka can report two
# brokers under one name) parse with json 2.13, the first version with the `allow_duplicate_key`
# option, which warns on a duplicate key unless it is allowed.
#
# Runs with its own Gemfile from a copy of this directory, with RDKAFKA_GEM_DIR pointing at the
# gem. Does not require a Kafka broker.
#
# Exit codes:
# - 0: the statistics were parsed with the last duplicate winning, with nothing logged or warned
# - 1: json is not 2.13.0, the statistics did not reach the callback, an error was logged or json
#   warned

require "rdkafka"
require "stringio"
# This directory runs from a temp copy, so the helper is loaded from the gem
require File.join(ENV.fetch("RDKAFKA_GEM_DIR"), "spec/integrations/support/assert")

JSON_VERSION = "2.13.0"
JSON_STATS = '{"brokers":{"localhost:9093/bootstrap":{"nodeid":-1},' \
  '"localhost:9093/bootstrap":{"nodeid":-2}}}'
EXPECTED = { "brokers" => { "localhost:9093/bootstrap" => { "nodeid" => -2 } } }.freeze

assert_equal(JSON_VERSION, JSON::VERSION, "json version")

log = StringIO.new
Rdkafka::Config.logger = Logger.new(log)

received = []
Rdkafka::Config.statistics_callback = ->(stats) { received << stats }

warnings = StringIO.new
original_stderr = $stderr
$stderr = warnings

begin
  result = Rdkafka::Bindings::StatsCallback.call(nil, JSON_STATS, JSON_STATS.bytesize, nil)
ensure
  $stderr = original_stderr
end

assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, result, "statistics callback result")
assert_equal([EXPECTED], received, "statistics passed to the callback")
assert(log.string.empty?, "nothing logged (log: #{log.string})")
assert(warnings.string.empty?, "json did not warn (stderr: #{warnings.string})")

exit(0)
