# frozen_string_literal: true

require "securerandom"

describe Rdkafka::Metadata do
  let(:native_kafka) do
    config = rdkafka_consumer_config
    native_config = config.send(:native_config)
    config.send(:native_kafka, native_config, :rd_kafka_consumer)
  end

  after do
    Rdkafka::Bindings.rd_kafka_consumer_close(native_kafka)
    Rdkafka::Bindings.rd_kafka_destroy(native_kafka)
  end

  context "passing in a topic name" do
    context "that is non-existent topic" do
      it "raises an appropriate exception" do
        topic_name = TestTopics.non_existing

        error = assert_raises(Rdkafka::RdkafkaError) do
          described_class.new(native_kafka, topic_name)
        end

        assert_equal("Broker: Unknown topic or partition (unknown_topic_or_part)", error.message)
      end
    end

    context "that is longer than librdkafka accepts" do
      it "raises an exception instead of crashing" do
        error = assert_raises(Rdkafka::RdkafkaError) do
          described_class.new(native_kafka, "a" * 513)
        end

        assert_equal(:topic_exception, error.code)
      end

      it "does not destroy the missing native topic" do
        Rdkafka::Bindings.expects(:rd_kafka_topic_destroy).never

        assert_raises(Rdkafka::RdkafkaError) { described_class.new(native_kafka, "a" * 513) }
      end
    end

    context "that is at the librdkafka length limit" do
      it "raises the broker error" do
        error = assert_raises(Rdkafka::RdkafkaError) do
          described_class.new(native_kafka, "a" * 512)
        end

        assert_equal(:topic_exception, error.code)
      end
    end

    context "that is one of our test topics" do
      let(:topic_name) { TestTopics.create(partitions: 25) }
      let(:topic_metadata) { described_class.new(native_kafka, topic_name) }

      it "#brokers returns our single broker" do
        assert_equal(1, topic_metadata.brokers.length)
        assert_equal(1, topic_metadata.brokers[0][:broker_id])
        assert_includes(%w[127.0.0.1 localhost], topic_metadata.brokers[0][:broker_name])
        assert_equal(rdkafka_base_config[:"bootstrap.servers"].split(":").last.to_i, topic_metadata.brokers[0][:broker_port])
      end

      it "#topics returns data on our test topic" do
        assert_equal(1, topic_metadata.topics.length)
        assert_equal(25, topic_metadata.topics[0][:partition_count])
        assert_equal(25, topic_metadata.topics[0][:partitions].length)
        assert_equal(topic_name, topic_metadata.topics[0][:topic_name])
      end

      it "#topics exposes the replica and in-sync replica broker ids per partition" do
        topic_metadata.topics[0][:partitions].each do |partition|
          assert_equal([1], partition[:replicas])
          assert_equal([1], partition[:isrs])
          assert_equal(1, partition[:replica_count])
        end
      end
    end
  end

  context "not passing in a topic name" do
    it "#brokers returns our single broker" do
      metadata = described_class.new(native_kafka, nil)

      assert_equal(1, metadata.brokers.length)
      assert_equal(1, metadata.brokers[0][:broker_id])
      assert_includes(%w[127.0.0.1 localhost], metadata.brokers[0][:broker_name])
      assert_equal(rdkafka_base_config[:"bootstrap.servers"].split(":").last.to_i, metadata.brokers[0][:broker_port])
    end

    it "#topics returns data about existing topics" do
      # Force topic creation before querying metadata
      test_topic = TestTopics.create
      metadata = described_class.new(native_kafka, nil)
      result = metadata.topics.map { |topic| topic[:topic_name] }

      assert_includes(result, test_topic)
    end
  end

  context "when a non-zero error code is returned" do
    before do
      Rdkafka::Bindings.stubs(:rd_kafka_metadata).returns(error_code_unsupported_feature)
    end

    it "creating the instance raises an exception" do
      error = assert_raises(Rdkafka::RdkafkaError) do
        described_class.new(native_kafka, TestTopics.unique)
      end

      assert_match(/Local: Required feature not supported by broker \(unsupported_feature\)/, error.message)
    end
  end

  context "when the fetch is retried" do
    # Builds a minimal native metadata struct carrying a single topic with the given response
    # error, so the real parse path raises that error after rd_kafka_metadata "allocated" it.
    # Returns the backing pointers (kept referenced so they are not garbage collected).
    def build_metadata_with_topic_error(resp_err)
      topic_buf = FFI::MemoryPointer.new(Rdkafka::Metadata::TopicMetadata.size)
      topic = Rdkafka::Metadata::TopicMetadata.new(topic_buf)
      topic[:partition_count] = 0
      topic[:rd_kafka_resp_err] = resp_err

      meta_buf = FFI::MemoryPointer.new(Rdkafka::Metadata::Metadata.size)
      meta = Rdkafka::Metadata::Metadata.new(meta_buf)
      meta[:brokers_count] = 0
      meta[:topics_count] = 1
      meta[:topics_metadata] = topic_buf

      [meta_buf, topic_buf]
    end

    let(:topic_name) { TestTopics.unique }

    before do
      @topic_destroys = 0
      @metadata_destroys = 0

      # Make the backoff zero so sleep is instant between retries.
      stub_const("Rdkafka::Defaults::METADATA_RETRY_BACKOFF_BASE_MS", 0)
      Rdkafka::Bindings.stubs(:rd_kafka_topic_new).returns(FFI::MemoryPointer.new(:int))
      Rdkafka::Bindings.stubs(:rd_kafka_topic_destroy).with { @topic_destroys += 1 }
      Rdkafka::Bindings.stubs(:rd_kafka_metadata_destroy).with { @metadata_destroys += 1 }
    end

    it "destroys every attempt's native topic handle and metadata struct, not just the last" do
      # leader_not_available is retried and surfaces from the parse step, which only runs after
      # rd_kafka_metadata has already allocated the struct.
      err_meta, _err_topic = build_metadata_with_topic_error(error_code_leader_not_available)
      ok_meta = FFI::MemoryPointer.new(Rdkafka::Metadata::Metadata.size) # zeroed => empty success

      # First two attempts return the erroring struct, the third succeeds.
      structs = [err_meta, err_meta, ok_meta]
      fetch = 0
      Rdkafka::Bindings.stubs(:rd_kafka_metadata).with do |_client, _flag, _topic, ptr, _timeout|
        ptr.write_pointer(structs[fetch])
        fetch += 1
      end.returns(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR)

      described_class.new(native_kafka, topic_name, 10)

      assert_equal(3, fetch)
      assert_equal(3, @metadata_destroys)
      assert_equal(3, @topic_destroys)
    end

    it "does not destroy a metadata struct when the fetch itself fails before allocating one" do
      # timed_out is retried, but the fetch never succeeds so no struct is allocated.
      Rdkafka::Bindings.stubs(:rd_kafka_metadata).returns(Rdkafka::Bindings::RD_KAFKA_RESP_ERR__TIMED_OUT)

      error = assert_raises(Rdkafka::RdkafkaError) do
        described_class.new(native_kafka, topic_name, 10)
      end

      assert_equal(:timed_out, error.code)
      assert_equal(0, @metadata_destroys)
    end

    it "keeps the request timeout constant across retries instead of clobbering it with the backoff" do
      timeouts = []
      Rdkafka::Bindings.stubs(:rd_kafka_metadata).with do |_client, _flag, _topic, _ptr, timeout|
        timeouts << timeout
      end.returns(Rdkafka::Bindings::RD_KAFKA_RESP_ERR__TIMED_OUT) # timed_out => retried until MAX_RETRIES

      assert_raises(Rdkafka::RdkafkaError) { described_class.new(native_kafka, topic_name, 2_000) }

      # Every attempt uses the configured request timeout. Before the fix the timeout was
      # overwritten with the backoff (which, with the zeroed base above, would be 0 after attempt 1).
      assert_equal(Rdkafka::Defaults::METADATA_MAX_RETRIES + 1, timeouts.size)
      assert_equal(Array.new(timeouts.size, 2_000), timeouts)
    end

    it "caps the retry backoff so a long retry sequence cannot block for minutes" do
      stub_const("Rdkafka::Defaults::METADATA_RETRY_BACKOFF_BASE_MS", 100)
      stub_const("Rdkafka::Defaults::METADATA_RETRY_BACKOFF_MAX_MS", 30)
      stub_const("Rdkafka::Defaults::METADATA_MAX_RETRIES", 5)
      Rdkafka::Bindings.stubs(:rd_kafka_metadata).returns(Rdkafka::Bindings::RD_KAFKA_RESP_ERR__TIMED_OUT)

      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      assert_raises(Rdkafka::RdkafkaError) { described_class.new(native_kafka, topic_name, 10) }
      elapsed_ms = (Process.clock_gettime(Process::CLOCK_MONOTONIC) - started) * 1_000

      # 5 retries capped at 30ms => ~150ms. Uncapped (100 * 2**attempt) would be 200+400+800+1600+
      # 3200 = 6.2s, so a 1s ceiling cleanly separates capped from uncapped.
      assert_operator(elapsed_ms, :<, 1_000)
    end

    it "stops after the minimum attempts once the retry budget is exhausted" do
      stub_const("Rdkafka::Defaults::METADATA_RETRY_BUDGET_MS", 0)
      calls = 0
      Rdkafka::Bindings.stubs(:rd_kafka_metadata).with { calls += 1 }.returns(Rdkafka::Bindings::RD_KAFKA_RESP_ERR__TIMED_OUT) # timed_out => retryable, never succeeds

      assert_raises(Rdkafka::RdkafkaError) { described_class.new(native_kafka, topic_name, 10) }

      # With a zero budget the deadline is immediately past, so the loop ends as soon as the
      # minimum-attempts floor is met: exactly METADATA_MIN_ATTEMPTS tries, neither fewer (the floor
      # is honoured) nor up to METADATA_MAX_RETRIES (the budget stops it).
      assert_equal(Rdkafka::Defaults::METADATA_MIN_ATTEMPTS, calls)
    end

    context "when a partition has no leader" do
      # Builds a native metadata struct from a description of topics so the real parse path reads
      # exactly the partitions under test. Each topic is a Hash of +:name+, optional +:error+ and
      # +:partitions+; each partition a Hash of +:id+, optional +:error+, +:leader+ and the
      # +:replicas+ / +:isrs+ broker-id arrays. Returns the metadata pointer and every backing
      # pointer; the caller must keep the second value referenced until it finishes asserting, or
      # the GC frees the struct mid-parse.
      def build_metadata(topics)
        keep = []
        topics_ptr = FFI::MemoryPointer.new(Rdkafka::Metadata::TopicMetadata.size * topics.size)
        keep << topics_ptr

        topics.each_with_index do |topic, i|
          topic_struct = Rdkafka::Metadata::TopicMetadata.new(
            topics_ptr + (i * Rdkafka::Metadata::TopicMetadata.size)
          )
          name_ptr = FFI::MemoryPointer.from_string(topic[:name])
          keep << name_ptr
          topic_struct.pointer.put_pointer(Rdkafka::Metadata::TopicMetadata.offset_of(:topic_name), name_ptr)
          topic_struct[:rd_kafka_resp_err] = topic.fetch(:error, 0)

          partitions = topic.fetch(:partitions, [])
          topic_struct[:partition_count] = partitions.size
          next if partitions.empty?

          partitions_ptr = FFI::MemoryPointer.new(Rdkafka::Metadata::PartitionMetadata.size * partitions.size)
          keep << partitions_ptr
          partitions.each_with_index do |partition, j|
            partition_struct = Rdkafka::Metadata::PartitionMetadata.new(
              partitions_ptr + (j * Rdkafka::Metadata::PartitionMetadata.size)
            )
            partition_struct[:partition_id] = partition[:id]
            partition_struct[:rd_kafka_resp_err] = partition.fetch(:error, 0)
            partition_struct[:leader] = partition.fetch(:leader, 1)
            write_broker_ids(partition_struct, :replicas, :replica_count, partition.fetch(:replicas, []), keep)
            write_broker_ids(partition_struct, :isrs, :in_sync_replica_brokers, partition.fetch(:isrs, []), keep)
          end
          topic_struct[:partitions_metadata] = partitions_ptr
        end

        meta_buf = FFI::MemoryPointer.new(Rdkafka::Metadata::Metadata.size)
        keep << meta_buf
        meta = Rdkafka::Metadata::Metadata.new(meta_buf)
        meta[:brokers_count] = 0
        meta[:topics_count] = topics.size
        meta[:topics_metadata] = topics_ptr

        [meta_buf, keep]
      end

      # Writes a replicas / isrs broker-id array into a partition struct and records its pointer.
      def write_broker_ids(partition_struct, pointer_field, count_field, ids, keep)
        partition_struct[count_field] = ids.size

        if ids.empty?
          partition_struct[pointer_field] = FFI::Pointer::NULL
        else
          ids_ptr = FFI::MemoryPointer.new(:int32, ids.size)
          ids_ptr.write_array_of_int32(ids)
          keep << ids_ptr
          partition_struct[pointer_field] = ids_ptr
        end
      end

      # Stubs the native fetch to hand back +metadata_ptr+ on every call and counts the calls.
      def stub_metadata_fetch(metadata_ptr)
        @fetches = 0

        Rdkafka::Bindings.stubs(:rd_kafka_metadata).with do |_client, _flag, _topic, ptr, _timeout|
          ptr.write_pointer(metadata_ptr)
          @fetches += 1
        end.returns(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR)
      end

      leaderless_code = Rdkafka::Bindings::RD_KAFKA_RESP_ERR_LEADER_NOT_AVAILABLE
      let(:other_partition_error) { error_code_replica_not_available }

      it "retries then raises when the flag is left off" do
        meta, _keep = build_metadata(
          [{ name: topic_name, partitions: [
            { id: 0, error: leaderless_code, leader: -1, replicas: [2], isrs: [] },
            { id: 1, leader: 1, replicas: [1], isrs: [1] }
          ] }]
        )
        stub_metadata_fetch(meta)

        error = assert_raises(Rdkafka::RdkafkaError) { described_class.new(native_kafka, topic_name, 10) }

        assert_equal(:leader_not_available, error.code)
        assert_equal(Rdkafka::Defaults::METADATA_MAX_RETRIES + 1, @fetches)
      end

      it "retries then raises when the flag is explicitly false" do
        meta, _keep = build_metadata(
          [{ name: topic_name, partitions: [{ id: 0, error: leaderless_code, leader: -1, replicas: [2], isrs: [] }] }]
        )
        stub_metadata_fetch(meta)

        error = assert_raises(Rdkafka::RdkafkaError) do
          described_class.new(native_kafka, topic_name, 10, allow_leaderless: false)
        end

        assert_equal(:leader_not_available, error.code)
        assert_equal(Rdkafka::Defaults::METADATA_MAX_RETRIES + 1, @fetches)
      end

      {
        "first" => [
          { id: 2, error: leaderless_code, leader: -1, replicas: [2], isrs: [] },
          { id: 0, leader: 7, replicas: [7], isrs: [7] },
          { id: 1, leader: 9, replicas: [9], isrs: [9] }
        ],
        "middle" => [
          { id: 2, leader: 7, replicas: [7], isrs: [7] },
          { id: 0, error: leaderless_code, leader: -1, replicas: [2], isrs: [] },
          { id: 1, leader: 9, replicas: [9], isrs: [9] }
        ],
        "last" => [
          { id: 1, leader: 9, replicas: [9], isrs: [9] },
          { id: 0, error: leaderless_code, leader: -1, replicas: [2], isrs: [] }
        ],
        "all" => [
          { id: 1, error: leaderless_code, leader: -1, replicas: [2], isrs: [] },
          { id: 0, error: leaderless_code, leader: -1, replicas: [3], isrs: [] }
        ]
      }.each do |position, partitions|
        it "returns every partition in order when the leaderless one is #{position}" do
          meta, _keep = build_metadata([{ name: topic_name, partitions: partitions }])
          stub_metadata_fetch(meta)

          result = described_class.new(native_kafka, topic_name, 10, allow_leaderless: true)
          parsed = result.topics.first[:partitions]

          assert_equal(1, @fetches)
          assert_equal(1, @metadata_destroys)
          # Compare the whole partition hash so every field is proved, not just the leader: a
          # leaderless partition keeps its id, replica and in-sync counts and their broker ids.
          expected = partitions.map do |p|
            {
              partition_id: p[:id],
              leader: (p[:error] == leaderless_code) ? -1 : p[:leader],
              replica_count: p[:replicas].size,
              in_sync_replica_brokers: p[:isrs].size,
              replicas: p[:replicas],
              isrs: p[:isrs]
            }
          end

          assert_equal(expected, parsed)
        end
      end

      it "forces leader -1 even when the native leader is not -1" do
        meta, _keep = build_metadata(
          [{ name: topic_name, partitions: [{ id: 0, error: leaderless_code, leader: 4, replicas: [2], isrs: [] }] }]
        )
        stub_metadata_fetch(meta)

        result = described_class.new(native_kafka, topic_name, 10, allow_leaderless: true)

        assert_equal([-1], result.topics.first[:partitions].map { |p| p[:leader] })
      end

      it "raises another partition error with the flag on" do
        meta, _keep = build_metadata(
          [{ name: topic_name,
             partitions: [{ id: 0, error: other_partition_error, leader: 1, replicas: [1], isrs: [1] }] }]
        )
        stub_metadata_fetch(meta)

        error = assert_raises(Rdkafka::RdkafkaError) do
          described_class.new(native_kafka, topic_name, 10, allow_leaderless: true)
        end

        assert_equal(:replica_not_available, error.code)
        assert_equal(1, @fetches)
      end

      it "raises another partition error that follows a leaderless partition" do
        meta, _keep = build_metadata(
          [{ name: topic_name, partitions: [
            { id: 0, error: leaderless_code, leader: -1, replicas: [2], isrs: [] },
            { id: 1, error: other_partition_error, leader: 1, replicas: [1], isrs: [1] }
          ] }]
        )
        stub_metadata_fetch(meta)

        error = assert_raises(Rdkafka::RdkafkaError) do
          described_class.new(native_kafka, topic_name, 10, allow_leaderless: true)
        end

        assert_equal(:replica_not_available, error.code)
        assert_equal(1, @fetches)
      end

      it "still retries and raises a topic-level leader_not_available with the flag on" do
        meta, _keep = build_metadata(
          [{ name: topic_name, error: leaderless_code, partitions: [
            { id: 0, error: leaderless_code, leader: -1, replicas: [2], isrs: [] }
          ] }]
        )
        stub_metadata_fetch(meta)

        error = assert_raises(Rdkafka::RdkafkaError) do
          described_class.new(native_kafka, topic_name, 10, allow_leaderless: true)
        end

        assert_equal(:leader_not_available, error.code)
        assert_equal(Rdkafka::Defaults::METADATA_MAX_RETRIES + 1, @fetches)
      end

      it "raises a topic-level error that is not leader_not_available with the flag on" do
        meta, _keep = build_metadata(
          [{ name: topic_name, error: error_code_topic_authorization_failed, partitions: [] }]
        )
        stub_metadata_fetch(meta)

        error = assert_raises(Rdkafka::RdkafkaError) do
          described_class.new(native_kafka, topic_name, 10, allow_leaderless: true)
        end

        assert_equal(:topic_authorization_failed, error.code)
        assert_equal(1, @fetches)
      end

      it "still retries a request-level timed_out with the flag on" do
        calls = 0
        Rdkafka::Bindings.stubs(:rd_kafka_metadata).with { calls += 1 }
          .returns(Rdkafka::Bindings::RD_KAFKA_RESP_ERR__TIMED_OUT)

        error = assert_raises(Rdkafka::RdkafkaError) do
          described_class.new(native_kafka, topic_name, 10, allow_leaderless: true)
        end

        assert_equal(:timed_out, error.code)
        assert_equal(Rdkafka::Defaults::METADATA_MAX_RETRIES + 1, calls)
      end

      it "returns all topics with the leaderless partition tolerated for the full cluster" do
        meta, _keep = build_metadata([
          { name: "healthy-a", partitions: [{ id: 0, leader: 1, replicas: [1], isrs: [1] }] },
          { name: "mixed", partitions: [
            { id: 0, leader: 1, replicas: [1], isrs: [1] },
            { id: 1, error: leaderless_code, leader: -1, replicas: [2], isrs: [] }
          ] },
          { name: "healthy-b", partitions: [{ id: 0, leader: 1, replicas: [1], isrs: [1] }] }
        ])
        stub_metadata_fetch(meta)

        result = described_class.new(native_kafka, nil, 10, allow_leaderless: true)

        assert_equal(1, @fetches)
        assert_equal(%w[healthy-a mixed healthy-b], result.topics.map { |t| t[:topic_name] })
        assert_equal([1], result.topics[0][:partitions].map { |p| p[:leader] })
        assert_equal([1, -1], result.topics[1][:partitions].map { |p| p[:leader] })
        assert_equal([1], result.topics[2][:partitions].map { |p| p[:leader] })
      end

      it "raises for the full cluster when the flag is off" do
        meta, _keep = build_metadata([
          { name: "healthy-a", partitions: [{ id: 0, leader: 1, replicas: [1], isrs: [1] }] },
          { name: "mixed", partitions: [{ id: 1, error: leaderless_code, leader: -1, replicas: [2], isrs: [] }] }
        ])
        stub_metadata_fetch(meta)

        error = assert_raises(Rdkafka::RdkafkaError) { described_class.new(native_kafka, nil, 10) }

        assert_equal(:leader_not_available, error.code)
      end
    end
  end
end
