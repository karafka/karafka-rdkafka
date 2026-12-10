# frozen_string_literal: true

# This integration test shows what `Admin#list_consumer_group_offsets` returns for a consumer group
# that does not exist, as a counterexample to `admin_list_consumer_group_offsets_spec.rb`.
#
# The call does not raise for an unknown group. Without a partition list it returns no partitions.
# With a partition list it returns every requested partition with a nil offset and no error, the
# same as for a group that has not committed. Reading the offsets does not create the group.
#
# Requires a running Kafka broker at localhost:9092.
#
# Exit codes:
# - 0: the unknown group gave no offsets and no error, and was not created
# - 1: the call raised, returned an offset or an error, or created the group

require "rdkafka"
require "securerandom"
require_relative "support/assert"
require_relative "support/list_consumer_group_offsets_settled"
require_relative "support/wait_for_topic"

$stdout.sync = true

PARTITIONS = 2

topic_name = "it-list-cg-offsets-unknown-#{SecureRandom.hex(6)}"
group_name = "it-list-cg-offsets-unknown-#{SecureRandom.hex(6)}"

admin = Rdkafka::Config.new("bootstrap.servers": "localhost:9092").admin

begin
  admin.create_topic(topic_name, PARTITIONS, 1).wait(max_wait_timeout_ms: 15_000)
  WaitForTopic.wait_for_topic(admin, topic_name, partitions: PARTITIONS)

  # Scenario 1: no partition list
  report = list_consumer_group_offsets_settled(admin, group_name)

  assert_equal(group_name, report.group_name, "group name of the report without partitions")
  assert(report.partitions.empty?, "unknown group reported partitions: #{report.partitions.first(10).inspect}")

  # Scenario 2: an explicit partition list of an existing topic
  tpl = Rdkafka::Consumer::TopicPartitionList.new
  tpl.add_topic(topic_name, PARTITIONS)

  report = list_consumer_group_offsets_settled(admin, group_name, tpl)

  assert_equal(
    Array.new(PARTITIONS) { |p| p },
    report.partitions.map { |part| part[:partition] }.sort,
    "partitions reported for the requested list"
  )
  assert(
    report.partitions.all? { |part| part[:offset].nil? },
    "unknown group has committed offsets: #{report.partitions.inspect}"
  )
  assert(
    report.partitions.all? { |part| part[:error].nil? },
    "unknown group partitions carry errors: #{report.partitions.inspect}"
  )

  # Scenario 3: the reads did not create the group
  groups = admin.list_consumer_groups.wait(max_wait_timeout_ms: 15_000).groups.map { |group| group[:group_id] }

  assert(!groups.include?(group_name), "listing offsets created the group #{group_name}")
rescue Rdkafka::RdkafkaError => e
  fail_spec("unexpected #{e.class}: #{e.message}\n  #{e.backtrace.first(5).join("\n  ")}")
ensure
  begin
    admin.delete_topic(topic_name).wait(max_wait_timeout_ms: 15_000)
  rescue Rdkafka::RdkafkaError
    nil
  end

  admin.close
end

exit(0)
