defmodule Jido.VFS.Adapter.Git do
  @moduledoc """
  Jido.VFS adapter for Git repositories with versioning support.

  This adapter provides filesystem operations backed by a Git repository,
  with automatic or manual commit modes for version control.

  Use a dedicated, host-owned checkout with a local `.git` directory. Keep
  other writers out of the checkout while it is in use. The adapter exposes
  ordinary worktree files and directories, excluding links and repository
  metadata. It does not use host Git settings, hooks or content filters.

  ## Direct usage

      filesystem = Jido.VFS.Adapter.Git.configure(
        path: "/path/to/repo",
        mode: :manual,
        author: [name: "Bot", email: "bot@example.com"]
      )
      
      Jido.VFS.write(filesystem, "file.txt", "content")
      Jido.VFS.commit(filesystem, "Add new file")

  ## Options

    * `:path` - Path to Git repository (will be created if doesn't exist)
    * `:branch` - Git branch to use (defaults to current branch or "main")
    * `:mode` - `:auto` commits on every operation, `:manual` requires explicit commits
    * `:author` - Author info `[name: "Name", email: "email@domain.com"]`
    * `:commit_message` - Function to generate commit messages `(operation_info) -> String.t()`

  """

  alias Jido.VFS.Adapter.Git.Worktree
  alias Jido.VFS.Adapter.Local
  alias Jido.VFS.Errors
  alias Jido.VFS.Revision

  defmodule Config do
    @moduledoc """
    Runtime configuration for the Git adapter.
    """

    @enforce_keys [:repo_path, :branch, :author_name, :author_email, :auto_commit?, :local_config]
    defstruct [
      :repo_path,
      :branch,
      :author_name,
      :author_email,
      :auto_commit?,
      :local_config,
      commit_message: &__MODULE__.default_commit_message/1
    ]

    @type t :: %__MODULE__{
            repo_path: String.t(),
            branch: String.t(),
            author_name: String.t(),
            author_email: String.t(),
            auto_commit?: boolean(),
            local_config: map(),
            commit_message: (map() -> String.t())
          }

    @doc """
    Builds the default commit message for auto-generated Git commits.
    """
    @spec default_commit_message(%{operation: term(), path: term()}) :: String.t()
    def default_commit_message(%{operation: op, path: path}) do
      "Jido.VFS #{op} #{path} at #{DateTime.utc_now() |> DateTime.to_iso8601()}"
    end
  end

  defmodule WriteStream do
    @moduledoc """
    Collectable write stream that checks its path again when opened.
    """

    @enforce_keys [:root, :path, :stream]
    defstruct [:root, :path, :stream]

    @type t :: %__MODULE__{root: Path.t(), path: Path.t(), stream: Collectable.t()}

    defimpl Collectable do
      def into(%{root: root, path: path, stream: stream}) do
        Jido.VFS.Adapter.Git.Worktree.validate!(root, [path])
        Collectable.into(stream)
      end
    end
  end

  @behaviour Jido.VFS.Adapter
  @behaviour Jido.VFS.Adapter.Versioning

  @impl Jido.VFS.Adapter
  def unsupported_operations, do: [:copy_between]

  @impl Jido.VFS.Adapter
  def versioning_module, do: __MODULE__

  @impl Jido.VFS.Adapter
  @spec configure(keyword()) :: {__MODULE__, Config.t()}
  def configure(opts) do
    repo_path = opts |> Keyword.fetch!(:path) |> Path.expand()
    mode = Keyword.get(opts, :mode, :manual)
    branch = Keyword.get(opts, :branch)
    author = Keyword.get(opts, :author, [])
    commit_message_fn = Keyword.get(opts, :commit_message, &Config.default_commit_message/1)
    author_name = Keyword.get(author, :name, "Jido.VFS")
    author_email = Keyword.get(author, :email, "jido.vfs@localhost")

    # Ensure Git is available
    case System.find_executable("git") do
      nil -> raise "Git executable not found in PATH"
      _ -> :ok
    end

    File.mkdir_p!(repo_path)

    current_branch =
      Worktree.locked(repo_path, fn ->
        setup_repository(repo_path, branch, author_name, author_email)
      end)

    # Configure local adapter for actual file operations
    local_config = Local.configure(prefix: repo_path) |> elem(1)

    config = %Config{
      repo_path: repo_path,
      branch: current_branch,
      author_name: author_name,
      author_email: author_email,
      auto_commit?: mode == :auto,
      local_config: local_config,
      commit_message: commit_message_fn
    }

    {__MODULE__, config}
  end

  defp setup_repository(path, target_branch, author_name, author_email) do
    new? = File.lstat(Path.join(path, ".git")) == {:error, :enoent}
    if new?, do: git!(path, ["init"])
    Worktree.validate!(path, if(new?, do: [".gitkeep"], else: []))
    check_settings!(path)

    if new? do
      keep = Path.join(path, ".gitkeep")
      unless File.exists?(keep), do: File.write!(keep, "", [:exclusive])
      git!(path, ["add", ".gitkeep"])

      git!(path, [
        "-c",
        "user.name=#{author_name}",
        "-c",
        "user.email=#{author_email}",
        "commit",
        "-m",
        "Initial commit"
      ])
    end

    current_branch = get_current_branch(path)

    if target_branch in [nil, current_branch] do
      current_branch
    else
      git!(path, ["check-ref-format", "--branch", target_branch])

      if branch_exists?(path, target_branch),
        do: git!(path, ["checkout", target_branch, "--"]),
        else: git!(path, ["checkout", "-b", target_branch])

      target_branch
    end
  end

  defp get_current_branch(repo_path) do
    case git(repo_path, ["branch", "--show-current"]) do
      {output, 0} ->
        String.trim(output)

      _ ->
        # Fallback for older Git versions or detached HEAD
        case git(repo_path, ["symbolic-ref", "--short", "HEAD"]) do
          {output, 0} -> String.trim(output)
          _ -> "main"
        end
    end
  end

  defp branch_exists?(repo_path, branch) do
    case git(repo_path, ["show-ref", "--verify", "--quiet", "refs/heads/#{branch}"]) do
      {_, 0} -> true
      _ -> false
    end
  end

  defp git!(repo_path, args) do
    case git(repo_path, args) do
      {output, 0} -> output
      {output, code} -> raise "Git command failed (#{code}): #{output}"
    end
  end

  @git_options ~w(--no-pager --literal-pathspecs
    -c core.hooksPath=/dev/null -c core.fsmonitor=false -c commit.gpgSign=false
    -c core.attributesFile=/dev/null -c core.excludesFile=/dev/null
    -c core.protectHFS=true -c core.protectNTFS=true -c submodule.recurse=false
    -c maintenance.auto=false -c gc.auto=0 -c log.showSignature=false)

  defp git(repo_path, args) do
    unset = for {"GIT_" <> _ = key, _} <- System.get_env(), into: %{}, do: {key, nil}

    env =
      Map.merge(unset, %{
        "GIT_DIR" => Path.join(repo_path, ".git"),
        "GIT_WORK_TREE" => repo_path,
        "GIT_CONFIG_NOSYSTEM" => "1",
        "GIT_CONFIG_GLOBAL" => "/dev/null",
        "GIT_ATTR_NOSYSTEM" => "1",
        "GIT_TEMPLATE_DIR" => "",
        "GIT_ALLOW_PROTOCOL" => "",
        "GIT_NO_LAZY_FETCH" => "1",
        "GIT_TERMINAL_PROMPT" => "0",
        "HOME" => nil,
        "XDG_CONFIG_HOME" => nil,
        "LC_ALL" => "C"
      })

    System.cmd("git", @git_options ++ args, cd: repo_path, env: env, stderr_to_stdout: true)
  end

  defp check_settings!(root) do
    keys = git!(root, ~w(config --file .git/config --no-includes --null --name-only --list))

    if Enum.any?(String.split(keys, <<0>>), fn key ->
         String.starts_with?(key, ["include.", "includeif.", "filter.", "diff."]) or
           key in ["extensions.worktreeconfig", "core.worktree", "core.alternaterefscommand"]
       end) do
      raise ArgumentError, "Git adapter requires self-contained repository settings"
    end
  end

  defp stage_and_commit(config, operation_info) do
    # Stage all changes
    git!(config.repo_path, ["add", "-A"])

    # Check if there are any changes to commit
    case git(config.repo_path, ["diff", "--cached", "--quiet"]) do
      {_, 0} ->
        # No changes to commit
        :ok

      _ ->
        # There are changes, commit them
        message = config.commit_message.(operation_info)

        git!(config.repo_path, [
          "-c",
          "user.name=#{config.author_name}",
          "-c",
          "user.email=#{config.author_email}",
          "commit",
          "-m",
          message
        ])

        :ok
    end
  end

  defp maybe_auto_commit(config, operation_info) do
    if config.auto_commit? do
      stage_and_commit(config, operation_info)
    else
      # Just stage the changes
      git!(config.repo_path, ["add", "-A"])
      :ok
    end
  end

  # Each operation checks its paths and runs under the worktree lock, so
  # Local and Git only see ordinary worktree entries.
  defp checked(config, paths, fun), do: Worktree.run(config.repo_path, paths, fun)

  defp dir_paths(path) when path in ["", "."], do: []
  defp dir_paths(path), do: [path]

  @impl Jido.VFS.Adapter
  def write(config, path, contents, opts) do
    checked(config, [path], fn ->
      with :ok <- Local.write(config.local_config, path, contents, opts) do
        maybe_auto_commit(config, %{operation: :write, path: path})
      end
    end)
  end

  @impl Jido.VFS.Adapter
  def read(config, path) do
    checked(config, [path], fn -> Local.read(config.local_config, path) end)
  end

  @impl Jido.VFS.Adapter
  def read_stream(config, path, opts) do
    checked(config, [path], fn ->
      with {:ok, stream} <- Local.read_stream(config.local_config, path, opts) do
        {:ok,
         Stream.flat_map([stream], fn stream ->
           Worktree.validate!(config.repo_path, [path])
           stream
         end)}
      end
    end)
  end

  @impl Jido.VFS.Adapter
  def write_stream(config, path, opts) do
    checked(config, [path], fn ->
      with {:ok, stream} <- Local.write_stream(config.local_config, path, opts) do
        # Auto-commit is left to the caller for streams.
        {:ok, %WriteStream{root: config.repo_path, path: path, stream: stream}}
      end
    end)
  end

  @impl Jido.VFS.Adapter
  def delete(config, path) do
    checked(config, [path], fn ->
      with :ok <- Local.delete(config.local_config, path) do
        maybe_auto_commit(config, %{operation: :delete, path: path})
      end
    end)
  end

  @impl Jido.VFS.Adapter
  def move(config, source, destination, opts) do
    checked(config, [source, destination], fn ->
      with :ok <- Local.move(config.local_config, source, destination, opts) do
        maybe_auto_commit(config, %{operation: :move, path: "#{source} -> #{destination}"})
      end
    end)
  end

  @impl Jido.VFS.Adapter
  def copy(config, source, destination, opts) do
    checked(config, [source, destination], fn ->
      with :ok <- Local.copy(config.local_config, source, destination, opts) do
        maybe_auto_commit(config, %{operation: :copy, path: "#{source} -> #{destination}"})
      end
    end)
  end

  @impl Jido.VFS.Adapter
  def copy(_source_config, _source_path, _destination_config, _destination_path, _opts) do
    # Cross-adapter copy not supported for Git
    {:error, Errors.UnsupportedOperation.exception(operation: :copy_between, adapter: __MODULE__)}
  end

  @impl Jido.VFS.Adapter
  def file_exists(config, path) do
    checked(config, [path], fn -> Local.file_exists(config.local_config, path) end)
  end

  @impl Jido.VFS.Adapter
  def list_contents(config, path) do
    checked(config, dir_paths(path), fn ->
      with {:ok, entries} <- Local.list_contents(config.local_config, path) do
        dir = Path.join(config.repo_path, path)

        {:ok,
         Enum.filter(entries, fn entry ->
           not Worktree.reserved?(entry.name) and
             match?(
               {:ok, %{type: type}} when type in [:directory, :regular],
               File.lstat(Path.join(dir, entry.name))
             )
         end)}
      end
    end)
  end

  @impl Jido.VFS.Adapter
  def create_directory(config, path, opts) do
    # Git doesn't track empty directories, so create a .gitkeep file
    gitkeep_path = Path.join(path, ".gitkeep")

    checked(config, [path, gitkeep_path], fn ->
      with :ok <- Local.create_directory(config.local_config, path, opts),
           :ok <- Local.write(config.local_config, gitkeep_path, "", []) do
        maybe_auto_commit(config, %{operation: :create_directory, path: path})
      end
    end)
  end

  @impl Jido.VFS.Adapter
  def delete_directory(config, path, opts) do
    checked(config, [path], fn ->
      with :ok <- Local.delete_directory(config.local_config, path, opts) do
        maybe_auto_commit(config, %{operation: :delete_directory, path: path})
      end
    end)
  end

  @impl Jido.VFS.Adapter
  def clear(config) do
    checked(config, [], fn ->
      with :ok <- clear_repository_contents(config.repo_path) do
        maybe_auto_commit(config, %{operation: :clear, path: "."})
      end
    end)
  end

  @impl Jido.VFS.Adapter
  def set_visibility(config, path, visibility) do
    checked(config, [path], fn ->
      with :ok <- Local.set_visibility(config.local_config, path, visibility) do
        maybe_auto_commit(config, %{operation: :set_visibility, path: path})
      end
    end)
  end

  @impl Jido.VFS.Adapter
  def visibility(config, path) do
    checked(config, [path], fn -> Local.visibility(config.local_config, path) end)
  end

  @impl Jido.VFS.Adapter
  def starts_processes, do: false

  defp clear_repository_contents(repo_path) do
    with {:ok, entries} <- File.ls(repo_path) do
      entries
      |> Enum.reject(&Worktree.reserved?/1)
      |> Enum.reduce_while(:ok, fn entry, :ok ->
        path = Path.join(repo_path, entry)

        case File.rm_rf(path) do
          {:ok, _} ->
            {:cont, :ok}

          {:error, reason, _failed_path} ->
            {:halt, {:error, Errors.to_error(reason)}}
        end
      end)
    else
      {:error, reason} ->
        {:error, Errors.to_error(reason)}
    end
  end

  # Versioning behaviour implementation

  @impl Jido.VFS.Adapter.Versioning
  @spec commit(Config.t(), String.t() | nil, keyword()) :: :ok | {:error, term}
  def commit(config, message \\ nil, _opts \\ []) do
    checked(config, [], fn -> do_commit(config, message) end)
  end

  defp do_commit(config, message) do
    try do
      # Stage all changes first
      git!(config.repo_path, ["add", "-A"])

      # Check if there are any changes to commit
      case git(config.repo_path, ["diff", "--cached", "--quiet"]) do
        {_, 0} ->
          # No changes to commit
          :ok

        _ ->
          # There are changes, commit them
          commit_message =
            message || "Manual commit at #{DateTime.utc_now() |> DateTime.to_iso8601()}"

          git!(config.repo_path, [
            "-c",
            "user.name=#{config.author_name}",
            "-c",
            "user.email=#{config.author_email}",
            "commit",
            "-m",
            commit_message
          ])

          :ok
      end
    rescue
      e -> {:error, adapter_error(:commit, e)}
    end
  end

  @impl Jido.VFS.Adapter.Versioning
  @spec revisions(Config.t(), String.t(), keyword()) :: {:ok, [Revision.t()]} | {:error, term}
  def revisions(config, path \\ ".", opts \\ []) do
    try do
      limit = Keyword.get(opts, :limit)

      args = ["log", "--pretty=format:%H|%an|%ae|%at|%s"]
      args = if limit, do: args ++ ["--max-count=#{limit}"], else: args
      args = if path != "." and path != "", do: args ++ ["--", path], else: args

      case git(config.repo_path, args) do
        {output, 0} ->
          revisions =
            output
            |> String.split("\n", trim: true)
            |> Enum.map(&parse_revision_line/1)

          {:ok, revisions}

        {error, _code} ->
          {:error, adapter_error(:revisions, error)}
      end
    rescue
      e -> {:error, adapter_error(:revisions, e)}
    end
  end

  defp parse_revision_line(line) do
    [sha, author_name, author_email, timestamp, message] = String.split(line, "|", parts: 5)

    datetime =
      timestamp
      |> String.to_integer()
      |> DateTime.from_unix!()

    %Revision{
      sha: sha,
      author_name: author_name,
      author_email: author_email,
      message: message,
      timestamp: datetime
    }
  end

  @impl Jido.VFS.Adapter.Versioning
  @spec read_revision(Config.t(), String.t(), String.t(), keyword()) ::
          {:ok, binary()} | {:error, term}
  def read_revision(config, path, sha, _opts \\ []) do
    try do
      with {:ok, commit} <- resolve_commit(config, sha, :read_revision) do
        case git(config.repo_path, ["show", "#{commit}:#{path}"]) do
          {output, 0} -> {:ok, output}
          {error, _code} -> {:error, read_revision_error(path, error)}
        end
      end
    rescue
      e -> {:error, adapter_error(:read_revision, e)}
    end
  end

  @impl Jido.VFS.Adapter.Versioning
  @spec rollback(Config.t(), String.t(), keyword()) :: :ok | {:error, term}
  def rollback(config, sha, opts \\ []) do
    path = Keyword.get(opts, :path)

    checked(config, List.wrap(path), fn ->
      try do
        with {:ok, commit} <- resolve_commit(config, sha, :rollback) do
          if path do
            case git(config.repo_path, ["checkout", commit, "--", path]) do
              {_output, 0} -> :ok
              {error, _code} -> {:error, rollback_path_error(path, error)}
            end
          else
            case git(config.repo_path, ["reset", "--hard", commit]) do
              {_output, 0} ->
                :ok

              {error, _code} ->
                {:error, adapter_error(:rollback, %{revision: sha, reason: error})}
            end
          end
        end
      rescue
        e -> {:error, adapter_error(:rollback, e)}
      end
    end)
  end

  # Resolve a revision to a commit ID so it is never read as an option.
  defp resolve_commit(config, sha, operation) do
    case git(config.repo_path, [
           "rev-parse",
           "--verify",
           "--quiet",
           "--end-of-options",
           "#{sha}^{commit}"
         ]) do
      {output, 0} ->
        {:ok, String.trim(output)}

      {error, _code} ->
        {:error, adapter_error(operation, %{revision: sha, reason: error})}
    end
  end

  defp read_revision_error(path, error) when is_binary(error) do
    if String.contains?(error, "exists on disk, but not in") or
         String.contains?(error, "does not exist in") do
      Errors.FileNotFound.exception(file_path: path)
    else
      adapter_error(:read_revision, error)
    end
  end

  defp read_revision_error(_path, error), do: adapter_error(:read_revision, error)

  defp rollback_path_error(path, error) when is_binary(error) do
    if String.contains?(error, "pathspec") or
         String.contains?(error, "did not match any file") or
         String.contains?(error, "does not exist in") do
      Errors.FileNotFound.exception(file_path: path)
    else
      adapter_error(:rollback, %{path: path, reason: error})
    end
  end

  defp rollback_path_error(path, error),
    do: adapter_error(:rollback, %{path: path, reason: error})

  defp adapter_error(operation, reason) do
    Errors.AdapterError.exception(
      adapter: __MODULE__,
      reason: %{operation: operation, reason: normalize_error_reason(reason)}
    )
  end

  defp normalize_error_reason(%{__exception__: true} = exception), do: Exception.message(exception)
  defp normalize_error_reason(reason), do: reason
end
