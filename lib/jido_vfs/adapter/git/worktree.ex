defmodule Jido.VFS.Adapter.Git.Worktree do
  @moduledoc false

  alias Jido.VFS.Errors.InvalidPath
  alias Jido.VFS.RelativePath

  # Serialize path checks with renames and checkouts on this node, including
  # when two handles refer to the same directory under different names.
  @doc "Runs `fun` while holding the lock for the directory at `root`."
  @spec locked(Path.t(), (-> result)) :: result | :aborted when result: term()
  def locked(root, fun) do
    case File.lstat(root) do
      {:ok, %{type: :directory} = stat} ->
        :global.trans({{__MODULE__, identity(stat)}, self()}, fun, [node()])

      _ ->
        invalid!(root)
    end
  end

  @doc "Checks `paths` under the lock for `root`, then runs `fun`."
  @spec run(Path.t(), [Path.t()], (-> result)) :: result | {:error, Exception.t()} | :aborted
        when result: term()
  def run(root, paths, fun) do
    locked(root, fn ->
      validate!(root, paths)
      fun.()
    end)
  rescue
    error in InvalidPath -> {:error, error}
  end

  @doc "Raises unless `root` is a standalone repository and each path names a worktree entry."
  @spec validate!(Path.t(), [Path.t()]) :: :ok
  def validate!(root, paths) do
    dir = Path.join(root, ".git")

    with {:ok, %{type: :directory} = stat} <- File.lstat(dir),
         {:error, :enoent} <- File.lstat(Path.join(dir, "commondir")),
         {:ok, %{type: :regular, links: 1}} <- File.lstat(Path.join(dir, "config")) do
      Enum.each(paths, fn path ->
        unless valid?(root, path, stat), do: invalid!(path)
      end)
    else
      _ -> invalid!(dir)
    end
  end

  defp valid?(root, path, git) do
    is_binary(path) and String.valid?(path) and RelativePath.relative?(path) and
      not String.contains?(path, ["\\", ":", <<0>>]) and
      components?(root, Path.split(path), git)
  end

  defp components?(_, [], _), do: false

  defp components?(parent, [name | rest], git) do
    candidate = Path.join(parent, name)

    not reserved?(name) and
      case File.lstat(candidate) do
        {:ok, %{type: :directory} = stat} ->
          identity(stat) != identity(git) and (rest == [] or components?(candidate, rest, git))

        {:ok, %{type: :regular, links: 1}} ->
          rest == []

        {:error, :enoent} ->
          not Enum.any?(rest, &reserved?/1)

        _ ->
          false
      end
  end

  @doc "Returns `true` for names that refer to repository metadata."
  @spec reserved?(String.t()) :: boolean()
  def reserved?(name) do
    name
    |> String.downcase(:ascii)
    |> String.replace(~r/[. ]+\z/, "")
    |> Kernel.in(["", ".git", "git~1"])
  end

  defp identity(stat), do: {stat.major_device, stat.minor_device, stat.inode}

  defp invalid!(path), do: raise(InvalidPath, invalid_path: path, reason: "not a worktree path")
end
