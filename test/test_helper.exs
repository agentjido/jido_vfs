# Keep test repositories independent of host commit-signing settings.
git_config_index = String.to_integer(System.get_env("GIT_CONFIG_COUNT", "0"))
System.put_env("GIT_CONFIG_KEY_#{git_config_index}", "commit.gpgsign")
System.put_env("GIT_CONFIG_VALUE_#{git_config_index}", "false")
System.put_env("GIT_CONFIG_COUNT", Integer.to_string(git_config_index + 1))

# Plumbline requires Elixir 1.20. On older versions, skip the API contracts.
unless Code.ensure_loaded?(Plumbline.APICase) do
  defmodule Plumbline.APICase do
    @moduledoc false
    defmacro __using__(opts) do
      quote do
        use ExUnit.Case, unquote(opts)
        import Plumbline.APICase
        @moduletag skip: "Plumbline requires Elixir 1.20"
        test "public API contract", do: :ok
      end
    end

    defmacro public_api(_module, _contract), do: nil
    defmacro internal(_module), do: nil
  end
end

# Prefer Minio. Without its binary, S3 tests use an in-process fake S3.
minio_available? =
  try do
    # Capture stdio to suppress minio's JSON output
    ExUnit.CaptureIO.capture_io(fn ->
      {:ok, _} = JidoVfsTest.Minio.start_link()
      :ok = JidoVfsTest.Minio.wait_for_ready()
      JidoVfsTest.Minio.initialize_bucket("default")
    end)

    true
  rescue
    RuntimeError -> false
  end

# Check if git is configured properly for tests
git_available? =
  case System.cmd("git", ["config", "user.name"], stderr_to_stdout: true) do
    {name, 0} when byte_size(name) > 0 -> true
    _ -> false
  end

unless minio_available? do
  :ok = JidoVfsTest.FakeS3.start()
  Application.put_env(:jido_vfs, :test_minio_config, JidoVfsTest.FakeS3.config())
  {:ok, _} = JidoVfsTest.Minio.initialize_bucket("default")
end

# Expose probe results to test modules for deterministic compile-time tagging.
Application.put_env(:jido_vfs, :git_available, git_available?)

# Build exclusion list
excludes = [:integration]
excludes = if git_available?, do: excludes, else: [:git | excludes]

unless minio_available? do
  IO.puts("\n⚠️  Minio not available - S3 tests will use the in-process fake S3")
end

unless git_available? do
  IO.puts("\n⚠️  Git user not configured - Git tests will be skipped")
end

IO.puts("\n📋 To run integration tests: mix test --include integration")
IO.puts("📋 To run git tests: mix test --include git")

ExUnit.start(capture_log: true, exclude: excludes)
