# frozen_string_literal: true

module Rdkafka
  class Producer
    # @private
    # Native memory with the arguments of one `rd_kafka_produceva` call: the `rd_kafka_vu_t` array
    # and an arena with the payload, key and header bytes the array points to.
    #
    # librdkafka copies everything before `rd_kafka_produceva` returns, so each thread keeps one
    # idle buffer and reuses it for its next message.
    class MessageBuffer
      # Key under which the current thread keeps its buffer, idle or active
      THREAD_KEY = :rdkafka_producer_message_buffer

      # Payload, key and header bytes up to which copying them here is cheaper than a variadic call
      MAX_CONTENT_SIZE = 64 * 1024

      # Largest number of entries of a message without headers: topic, flags, payload, key,
      # partition, timestamp and opaque
      BASE_ENTRIES = 7
      # Initial number of entries, enough for a message with 9 headers
      ENTRIES_CAPACITY = 16
      # Initial size of the arena in bytes
      ARENA_CAPACITY = 4 * 1024

      # Largest number of entries a buffer may have to be kept for the next message
      MAX_KEPT_ENTRIES_CAPACITY = 512
      # Largest arena in bytes a buffer may have to be kept for the next message
      MAX_KEPT_ARENA_CAPACITY = 2 * MAX_CONTENT_SIZE

      # Size of one entry
      ENTRY_SIZE = Bindings::ProduceArgument.size
      # Offset of the value in an entry
      VALUE_OFFSET = Bindings::ProduceArgument.offset_of(:value)
      # Offset of the size in a payload or key value
      BYTES_SIZE_OFFSET = Bindings::ProduceArgumentBytes.offset_of(:size)
      # Offset of the value pointer in a header value
      HEADER_VALUE_OFFSET = Bindings::ProduceArgumentHeader.offset_of(:value)
      # Offset of the value size in a header value
      HEADER_SIZE_OFFSET = Bindings::ProduceArgumentHeader.offset_of(:size)

      # Null character, not allowed in a header name
      NULL_CHARACTER = "\0"

      private_constant :THREAD_KEY, :BASE_ENTRIES, :ENTRIES_CAPACITY, :ARENA_CAPACITY,
        :MAX_KEPT_ENTRIES_CAPACITY, :MAX_KEPT_ARENA_CAPACITY, :ENTRY_SIZE, :VALUE_OFFSET, :BYTES_SIZE_OFFSET,
        :HEADER_VALUE_OFFSET, :HEADER_SIZE_OFFSET, :NULL_CHARACTER

      class << self
        # Takes the idle buffer of the current thread, or a new one when it is active. A buffer is
        # active while its message is being built. Another fiber of the same thread can reach
        # {.acquire} before this one is released, when the produce waits on the client mutex under a
        # fiber scheduler, and it must not fill the buffer this one is still using. The slot is a
        # thread variable, because `Thread#[]` is fiber-local.
        #
        # @return [MessageBuffer] empty buffer that belongs to the caller until {.release}
        def acquire
          buffer = Thread.current.thread_variable_get(THREAD_KEY)

          return new if buffer.nil? || buffer.active?

          buffer.active = true
          buffer
        end

        # Empties the buffer and makes it the idle buffer of the current thread, unless it grew
        # too large or the slot already holds another idle buffer. A slot holding a buffer that
        # a dropped fiber left active gets replaced, so the thread reliably gets an idle buffer
        # back.
        #
        # @param buffer [MessageBuffer]
        def release(buffer)
          buffer.reset
          buffer.active = false

          thread = Thread.current
          slot = thread.thread_variable_get(THREAD_KEY)
          if buffer.reusable?
            thread.thread_variable_set(THREAD_KEY, buffer) if slot.nil? || slot.active?
          elsif slot.equal?(buffer)
            thread.thread_variable_set(THREAD_KEY, nil)
          end
        end
      end

      # @return [FFI::MemoryPointer] array of `rd_kafka_vu_t`
      attr_reader :entries

      # @return [Integer] number of entries in use
      attr_reader :count

      # @param value [Boolean] is the buffer checked out of the thread's slot
      attr_writer :active

      # Allocates the initial entries and arena
      def initialize
        @active = true
        @entries_capacity = ENTRIES_CAPACITY
        @entries = FFI::MemoryPointer.new(ENTRY_SIZE, @entries_capacity, false)
        @count = 0
        @arena_capacity = ARENA_CAPACITY
        @arena = FFI::MemoryPointer.new(:char, @arena_capacity, false)
        @arena_address = @arena.address
        @arena_used = 0
        @full_arenas = []
        @name = nil
        @name_address = 0
      end

      # @return [Boolean] is the buffer checked out of the thread's slot
      def active?
        @active
      end

      # Empties the buffer
      def reset
        @count = 0
        @arena_used = 0
        @full_arenas.clear
        @name = nil
      end

      # @return [Boolean] is the buffer small enough to be kept
      def reusable?
        @arena_capacity <= MAX_KEPT_ARENA_CAPACITY && @entries_capacity <= MAX_KEPT_ENTRIES_CAPACITY
      end

      # Makes room for a whole message in one step, instead of doubling and copying the array many
      # times when it has a lot of headers
      #
      # @param headers_count [Integer] number of headers of the message
      def reserve(headers_count)
        needed = BASE_ENTRIES + headers_count

        grow_entries(needed) if needed > @entries_capacity
      end

      # @param type [Integer] `RD_KAFKA_VTYPE_*` with a pointer value
      # @param pointer [FFI::Pointer, FFI::Struct]
      def add_pointer(type, pointer)
        offset = add_entry(type)

        @entries.put_pointer(offset, pointer)
      end

      # @param type [Integer] `RD_KAFKA_VTYPE_*` with an int or an int32 value
      # @param value [Integer]
      def add_int32(type, value)
        offset = add_entry(type)

        @entries.put_int32(offset, value)
      end

      # @param type [Integer] `RD_KAFKA_VTYPE_*` with an int64 value
      # @param value [Integer]
      def add_int64(type, value)
        offset = add_entry(type)

        @entries.put_int64(offset, value)
      end

      # @param type [Integer] `RD_KAFKA_VTYPE_*` with a pointer and size value
      # @param bytes [String]
      def add_bytes(type, bytes)
        offset = add_entry(type)

        @entries.put_ulong(offset, copy(bytes))
        @entries.put_ulong(offset + BYTES_SIZE_OFFSET, bytes.bytesize)
      end

      # The values of one header come with the same name object, which is copied only once, because
      # the size compared with {MAX_CONTENT_SIZE} also counts it once.
      #
      # @param name [String]
      # @param value [String]
      # @raise [ArgumentError] when the name contains a null character
      def add_header(name, value)
        unless name.equal?(@name)
          # librdkafka reads the name up to the first null, so it would be cut short
          raise ArgumentError.new("string contains null byte") if null_character?(name)

          @name_address = copy(name)
          @name = name
        end

        offset = add_entry(Bindings::RD_KAFKA_VTYPE_HEADER)

        @entries.put_ulong(offset, @name_address)
        @entries.put_ulong(offset + HEADER_VALUE_OFFSET, copy(value))
        @entries.put_long(offset + HEADER_SIZE_OFFSET, value.bytesize)
      end

      private

      # Same check as the one FFI does for a `:string` argument
      #
      # @param name [String]
      # @return [Boolean]
      def null_character?(name)
        encoding = name.encoding

        found = if encoding.ascii_compatible?
          name.include?(NULL_CHARACTER)
        elsif encoding.dummy?
          name.b.include?(NULL_CHARACTER)
        else
          name.include?(NULL_CHARACTER.encode(encoding))
        end

        # FFI on JRuby does not check a name that is not valid in its encoding
        found && (RUBY_ENGINE == "ruby" || name.valid_encoding?)
      end

      # @param type [Integer] `RD_KAFKA_VTYPE_*`
      # @return [Integer] offset at which the value of the new entry goes
      def add_entry(type)
        grow_entries(@count + 1) if @count == @entries_capacity

        offset = @count * ENTRY_SIZE
        @entries.put_int(offset, type)
        @count += 1

        offset + VALUE_OFFSET
      end

      # Copies the bytes with a trailing null, which only header names need
      #
      # @param bytes [String]
      # @return [Integer] address of the copy
      def copy(bytes)
        size = bytes.bytesize + 1

        replace_arena(size) if @arena_used + size > @arena_capacity

        offset = @arena_used
        @arena.put_string(offset, bytes)
        @arena_used += size

        @arena_address + offset
      end

      # Doubles the number of entries until enough of them fit
      #
      # @param needed [Integer] number of entries that have to fit
      def grow_entries(needed)
        capacity = @entries_capacity * 2
        capacity *= 2 while capacity < needed
        entries = FFI::MemoryPointer.new(ENTRY_SIZE, capacity, false)
        entries.put_bytes(0, @entries.get_bytes(0, @count * ENTRY_SIZE)) unless @count.zero?

        @entries = entries
        @entries_capacity = capacity
      end

      # Starts a larger arena. The full one stays alive until {#reset}, because entries of this
      # message already point into it.
      #
      # @param size [Integer] number of bytes that have to fit
      def replace_arena(size)
        capacity = @arena_capacity * 2
        capacity *= 2 while capacity < size
        arena = FFI::MemoryPointer.new(:char, capacity, false)

        @full_arenas << @arena
        @arena = arena
        @arena_address = arena.address
        @arena_capacity = capacity
        @arena_used = 0
      end
    end
  end
end
