# frozen_string_literal: true

# This integration test verifies that `Admin#describe_acl` raises the broker's request-level
# error when the broker rejects the whole DescribeAcls request, instead of resolving with an
# empty ACL list.
#
# Known failure: librdkafka 2.16.0 reads the request-level error of DescribeAcls in
# rd_kafka_DescribeAclsResponse_parse but drops it, so the handle resolves with no error and an
# empty list (confluentinc/librdkafka#5654). While that holds, this spec accepts the empty list.
# Once a librdkafka bump propagates the error, the spec fails and asks to drop the
# known-failure branch.
#
# Requires the `kafka-no-authorizer` broker of docker-compose.yml at localhost:9096.
#
# Exit codes:
# - 0: the known failure is still present: describe_acl resolved with an empty ACL list
# - 1: describe_acl raised security_disabled, so the known failure is fixed and this spec must
#   be updated, any other result, or the broker was not reachable

require "rdkafka"
require_relative "support/assert"

BOOTSTRAP = "localhost:9096"

admin = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP).admin

begin
  # The CI wait loop only checks the `kafka` broker, so wait for this one separately
  begin
    admin.describe_cluster.wait(max_wait_timeout_ms: 60_000)
  rescue Rdkafka::AbstractHandle::WaitTimeoutError, Rdkafka::RdkafkaError => e
    fail_spec("kafka-no-authorizer broker at #{BOOTSTRAP} is not reachable: #{e.class}: #{e.message}")
  end

  error = nil
  report = nil

  begin
    report = admin.describe_acl(
      resource_type: Rdkafka::Bindings::RD_KAFKA_RESOURCE_ANY,
      resource_name: nil,
      resource_pattern_type: Rdkafka::Bindings::RD_KAFKA_RESOURCE_PATTERN_ANY,
      principal: nil,
      host: nil,
      operation: Rdkafka::Bindings::RD_KAFKA_ACL_OPERATION_ANY,
      permission_type: Rdkafka::Bindings::RD_KAFKA_ACL_PERMISSION_TYPE_ANY
    ).wait(max_wait_timeout_ms: 15_000)
  rescue Rdkafka::RdkafkaError => e
    error = e
  end

  if error&.code == :security_disabled
    fail_spec(
      "describe_acl raises security_disabled now: the librdkafka bump fixed " \
      "confluentinc/librdkafka#5654. Remove the known-failure branch from this spec."
    )
  end

  if error
    fail_spec(
      "describe_acl raised #{error.code} (#{error.message}), " \
      "expected security_disabled or the empty ACL list"
    )
  end

  assert_equal(
    [],
    report.acls,
    "known failure confluentinc/librdkafka#5654: expected the empty ACL list"
  )

  exit(0)
ensure
  admin.close
end
