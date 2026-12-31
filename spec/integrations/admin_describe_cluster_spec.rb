# frozen_string_literal: true

# This integration test shows how to describe a cluster with `Admin#describe_cluster` and verifies
# the result end to end.
#
# `describe_cluster` returns the cluster id, the current controller and every broker node (id,
# host, port and rack) without fetching any topic metadata. With
# `include_authorized_operations: true` it also returns the operations this client may perform on
# the cluster, as `Rdkafka::Bindings::RD_KAFKA_ACL_OPERATION_*` codes.
#
# Requires a running Kafka broker at localhost:9092.
#
# Exit codes:
# - 0: the cluster was described correctly
# - 1: a described value was missing or wrong

require "rdkafka"
require_relative "support/assert"

$stdout.sync = true

admin = Rdkafka::Config.new("bootstrap.servers": "localhost:9092").admin

begin
  report = admin.describe_cluster.wait(max_wait_timeout_ms: 15_000)

  assert(!report.cluster_id.to_s.empty?, "cluster_id is empty (got: #{report.cluster_id.inspect})")
  assert(!report.nodes.empty?, "describe_cluster returned no nodes")

  report.nodes.each do |node|
    assert(node[:id].is_a?(Integer), "node id is not an Integer (node: #{node.inspect})")
    assert(!node[:host].to_s.empty?, "node host is empty (node: #{node.inspect})")
    assert(node[:port].is_a?(Integer) && node[:port].positive?, "node port is not a positive Integer (node: #{node.inspect})")
  end

  assert(
    report.nodes.include?(report.controller),
    "controller is not among the nodes (controller: #{report.controller.inspect}, nodes: #{report.nodes.inspect})"
  )
  assert_equal(nil, report.authorized_operations, "authorized_operations without include_authorized_operations")

  report = admin.describe_cluster(include_authorized_operations: true).wait(max_wait_timeout_ms: 15_000)

  assert(
    report.authorized_operations.is_a?(Array) && !report.authorized_operations.empty?,
    "authorized_operations with include_authorized_operations is not a non-empty Array " \
    "(got: #{report.authorized_operations.inspect})"
  )
ensure
  admin.close
end

exit(0)
