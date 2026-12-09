# frozen_string_literal: true

# This integration test verifies that clients still alive at process exit are destroyed before
# librdkafka can be unmapped.
#
# `Rdkafka::Bindings` loads librdkafka through ffi, which holds the only `dlopen` reference to it.
# Ruby's shutdown sweep frees every object regardless of reachability, so it frees ffi's
# `DynamicLibrary` and `dlclose`s librdkafka while librdkafka's own threads are still parked
# inside that mapping. The first thread to wake returns into unmapped memory and the process dies
# with SIGSEGV. GC finalizers cannot prevent this on their own: the finalizer that closes a client
# and the free that unmaps the library belong to the same unordered sweep, which is why the crash
# is intermittent. The gem now closes registered clients from an `at_exit` hook, which runs before
# that sweep begins, while Ruby can still stop and join threads.
#
# Racing the sweep reproduces the crash only intermittently, so each child unmaps librdkafka
# itself instead. The unmap is registered as an `at_exit` hook before the gem is required:
# `at_exit` is LIFO, so it runs immediately after the gem's own cleanup hook and reproduces the
# shutdown ordering exactly, leaving thread lifetime as the only variable between the two modes.
#
#   leaked  - a bare `rd_kafka_new` handle with no Ruby owner, which no cleanup can reach. It
#             must crash; if it does not, the unmap is not working here and the managed result
#             would prove nothing, so the spec skips rather than passing.
#   managed - ordinary clients, closed by the gem's hook before the identical unmap.
#
# No broker is needed: librdkafka spawns its threads whether or not the cluster answers.
# Linux only: macOS has no equivalent unmap-on-exit path and musl's `dlclose` is a no-op, so both
# report a skip rather than a failure.
#
# Exit codes:
# - 0: every managed child survived, or the platform cannot unmap librdkafka (skip)
# - 1: a managed child crashed - live clients are reaching the shutdown sweep again

require "ffi"

CHILD_MODE = ENV["RDKAFKA_CHILD_MODE"]
RUNS = Integer(ENV.fetch("RUNS", "3"))
CLIENTS = Integer(ENV.fetch("CLIENTS", "4"))
WAIT_SECONDS = Float(ENV.fetch("WAIT_SECONDS", "5"))
BOOTSTRAP = "127.0.0.1:1"

# Bound on how many references may be holding librdkafka open. Dropping a fixed two would leave
# the library mapped if anything else took a reference, which would silently turn the canary green.
MAX_DLCLOSE = 8

# `dlclose` through libc directly: the reference that has to go is ffi's, not one of ours.
module Dl
  extend FFI::Library

  ffi_lib FFI::Library::LIBC
  attach_function :dlopen, [:string, :int], :pointer
  attach_function :dlclose, [:pointer], :int

  RTLD_LAZY = 0x1
  RTLD_NOLOAD = 0x4
end

def librdkafka_mapped?
  File.readlines("/proc/self/maps").grep(/librdkafka/).any?
end

def unmap_librdkafka(path)
  handle = Dl.dlopen(path, Dl::RTLD_LAZY | Dl::RTLD_NOLOAD)
  return false if handle.null?

  MAX_DLCLOSE.times do
    return true unless librdkafka_mapped?

    Dl.dlclose(handle)
  end

  !librdkafka_mapped?
end

# Starts librdkafka's threads without creating a Ruby object that owns them. Deliberately not
# built through `Rdkafka::Config`, so the handle is invisible to any shutdown cleanup the gem
# implements and the canary cannot be neutralised by a change to that cleanup.
def leak_native_handle
  config = Rdkafka::Bindings.rd_kafka_conf_new
  error = FFI::MemoryPointer.from_string(" " * 256)

  Rdkafka::Bindings.rd_kafka_conf_set(config, "bootstrap.servers", BOOTSTRAP, error, 256)
  Rdkafka::Bindings.rd_kafka_conf_set(config, "log_level", "0", error, 256)

  handle = Rdkafka::Bindings.rd_kafka_new(:rd_kafka_producer, config, error, 256)
  raise error.read_string if handle.null?

  handle
end

if CHILD_MODE
  # The parent reads this output, and `exit!` below skips flushing it
  $stdout.sync = true

  # Filled in after the require below. The hook has to be registered first so that LIFO ordering
  # places it after the gem's own cleanup, which is the point in shutdown being reproduced.
  librdkafka = {}

  at_exit do
    unless unmap_librdkafka(librdkafka.fetch(:path))
      puts "UNMAP_UNAVAILABLE"
      next
    end

    # Give a parked thread the chance to wake up and return into the hole.
    sleep WAIT_SECONDS

    puts "SURVIVED"

    # The unmap above also dropped ffi's reference, so the shutdown sweep would `dlclose` a handle
    # glibc has already freed. That crash comes from this test, not the gem, so skip the sweep.
    exit!(0)
  end

  require "rdkafka"

  librdkafka[:path] = Rdkafka::Bindings
    .ffi_libraries
    .map(&:name)
    .find { |name| name.include?("librdkafka") }

  raise "librdkafka is not among the loaded ffi libraries" unless librdkafka[:path]

  if CHILD_MODE == "leaked"
    CLIENTS.times { leak_native_handle }
  else
    config = { "bootstrap.servers" => BOOTSTRAP, "log_level" => 0 }

    # Held in a global so they stay reachable: an unreferenced client could be collected and
    # closed by its finalizer before the hook runs, which would not exercise the hook at all.
    $clients = Array.new(CLIENTS) do |i|
      Rdkafka::Config.new(config.merge("group.id" => "shutdown-dlclose-#{i}")).consumer
    end
    $clients.concat(Array.new(CLIENTS) { Rdkafka::Config.new(config).producer })
  end

  # Let librdkafka spin up its main/broker threads.
  sleep 1

  exit(0)
end

exit(0) unless RbConfig::CONFIG["host_os"].include?("linux")

# Inherited by every child: the expected crashes must not dump cores. Set here rather than as a
# `spawn` option, which JRuby does not support.
Process.setrlimit(:CORE, 0)

def run_child(mode)
  read, write = IO.pipe

  env = {
    "RDKAFKA_CHILD_MODE" => mode,
    "WAIT_SECONDS" => WAIT_SECONDS.to_s,
    "CLIENTS" => CLIENTS.to_s
  }

  pid = Process.spawn(
    env,
    RbConfig.ruby, "-I#{File.expand_path("../../lib", __dir__)}", __FILE__,
    out: write, err: write
  )
  write.close
  output = read.read
  read.close
  _, status = Process.waitpid2(pid)

  if status.signaled?
    :crashed
  elsif output.include?("UNMAP_UNAVAILABLE")
    :unmap_unavailable
  elsif status.success? && output.include?("SURVIVED")
    :survived
  else
    :error
  end
end

def tally(mode)
  Array.new(RUNS) { run_child(mode) }.tally
end

leaked_counts = tally("leaked")

# musl's dlclose is a no-op, so librdkafka cannot be unmapped there
exit(0) if leaked_counts[:unmap_unavailable] == RUNS

# Leaked native handles that do not crash on the unmap mean this environment does not reproduce
# the hazard, so the managed result would prove nothing
exit(0) unless leaked_counts[:crashed] == RUNS

# A managed child that did not survive the unmap means live clients reach the shutdown sweep again
exit(1) unless tally("managed").except(:survived).empty?

exit(0)
