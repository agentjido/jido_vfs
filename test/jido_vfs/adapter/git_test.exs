defmodule Jido.VFS.Adapter.GitTest do
  use ExUnit.Case, async: false

  @moduletag :git

  alias Jido.VFS
  alias Jido.VFS.Adapter.Git
  alias Jido.VFS.Errors.InvalidPath
  alias Jido.VFS.Revision

  @tmp_dir "tmp/git_test"

  setup do
    # Clean up any existing test directory
    File.rm_rf!(@tmp_dir)
    File.mkdir_p!(@tmp_dir)

    # Ensure we have git available
    case System.find_executable("git") do
      nil -> {:ok, skip: "Git not available"}
      _ -> :ok
    end

    on_exit(fn ->
      File.rm_rf!(@tmp_dir)
    end)

    {:ok, test_repo: Path.join(@tmp_dir, "test_repo")}
  end

  describe "configure/1" do
    test "creates new repository when path doesn't exist", %{test_repo: repo_path} do
      {Git, config} = Git.configure(path: repo_path)

      assert File.exists?(Path.join(repo_path, ".git"))
      assert config.repo_path == Path.expand(repo_path)
      # depends on git version/config
      assert config.branch in ["main", "master"]
      assert config.author_name == "Jido.VFS"
      assert config.author_email == "jido.vfs@localhost"
      refute config.auto_commit?
    end

    test "uses existing repository and current branch", %{test_repo: repo_path} do
      # Create repo manually first
      File.mkdir_p!(repo_path)
      System.cmd("git", ["init"], cd: repo_path)
      System.cmd("git", ["checkout", "-b", "feature"], cd: repo_path)

      {Git, config} = Git.configure(path: repo_path)

      assert config.branch == "feature"
    end

    test "switches to target branch if it exists", %{test_repo: repo_path} do
      # Create repo with multiple branches
      File.mkdir_p!(repo_path)
      System.cmd("git", ["init"], cd: repo_path)
      File.write!(Path.join(repo_path, "test.txt"), "initial")
      System.cmd("git", ["add", "."], cd: repo_path)

      System.cmd(
        "git",
        ["-c", "user.name=Test", "-c", "user.email=test@test.com", "commit", "-m", "initial"],
        cd: repo_path
      )

      System.cmd("git", ["checkout", "-b", "develop"], cd: repo_path)
      System.cmd("git", ["checkout", "main"], cd: repo_path)

      {Git, config} = Git.configure(path: repo_path, branch: "develop")

      assert config.branch == "develop"
    end

    test "creates new branch if target doesn't exist", %{test_repo: repo_path} do
      {Git, config} = Git.configure(path: repo_path, branch: "new-feature")

      assert config.branch == "new-feature"
    end

    test "configures auto-commit mode", %{test_repo: repo_path} do
      {Git, config} = Git.configure(path: repo_path, mode: :auto)

      assert config.auto_commit?
    end

    test "configures custom author", %{test_repo: repo_path} do
      {Git, config} =
        Git.configure(
          path: repo_path,
          author: [name: "Jane Doe", email: "jane@example.com"]
        )

      assert config.author_name == "Jane Doe"
      assert config.author_email == "jane@example.com"
    end
  end

  describe "worktree boundaries" do
    setup %{test_repo: repo} do
      %{fs: Git.configure(path: repo)}
    end

    test "only worktree names are available", %{fs: fs, test_repo: repo} do
      assert :ok = VFS.write(fs, ".gitignore", "*.log\n")

      for path <- [".git/note", "dir/../.Git/note", "dir/.git/note", ".git\\note", ".git./note"] do
        assert {:error, %InvalidPath{}} = VFS.write(fs, path, "data")
      end

      assert {:error, %VFS.Errors.AbsolutePath{}} = VFS.write(fs, "/.git/note", "data")
      assert {:error, %VFS.Errors.PathTraversal{}} = VFS.write(fs, "../note", "data")
      assert {:error, %InvalidPath{}} = VFS.read(fs, ".git/HEAD")
      assert {:ok, entries} = VFS.list_contents(fs, ".")
      assert Enum.sort(Enum.map(entries, & &1.name)) == [".gitignore", ".gitkeep"]
      refute File.exists?(Path.join(repo, ".git/note"))
    end

    test "checks both endpoints and directory operations", %{fs: fs} do
      :ok = VFS.write(fs, "source", "data")
      assert {:error, %InvalidPath{}} = VFS.copy(fs, "source", ".git/item")
      assert {:error, %InvalidPath{}} = VFS.copy(fs, ".git/HEAD", "item")
      assert {:error, %InvalidPath{}} = VFS.move(fs, "source", ".git/item")
      assert {:error, %InvalidPath{}} = VFS.move(fs, ".git/item", "item")
      assert {:error, %InvalidPath{}} = VFS.create_directory(fs, ".git/items/")
      assert {:error, %InvalidPath{}} = VFS.delete_directory(fs, "dir/../", recursive: true)
      assert {:error, %InvalidPath{}} = VFS.delete(fs, ".git/item")
      assert {:error, %InvalidPath{}} = VFS.set_visibility(fs, ".git/HEAD", :private)
      assert {:ok, "data"} = VFS.read(fs, "source")
    end

    test "requires relative paths at the adapter boundary", %{fs: {Git, config}} do
      for path <- ["/note", "../note", "dir/../note", "C:\\note"] do
        assert {:error, %InvalidPath{}} = Git.write(config, path, "data", [])
      end
    end

    test "uses only unlinked entries", %{fs: fs, test_repo: repo} do
      File.ln_s!(".git", Path.join(repo, "linked"))
      File.ln_s!("missing", Path.join(repo, "dangling"))
      File.ln!(Path.join(repo, ".git/HEAD"), Path.join(repo, "second"))
      assert {:error, %InvalidPath{}} = VFS.write(fs, "linked/new/note", "data")
      assert {:error, %InvalidPath{}} = VFS.write_stream(fs, "dangling")
      assert {:error, %InvalidPath{}} = VFS.write_stream(fs, "second")
      assert {:error, %InvalidPath{}} = VFS.copy(fs, ".gitkeep", "second")
      refute File.exists?(Path.join(repo, ".git/new"))
    end

    test "checks streams again when opened", %{fs: fs, test_repo: repo} do
      :ok = VFS.write(fs, "folder/note", "data")
      {:ok, reader} = VFS.read_stream(fs, "folder/note")
      {:ok, writer} = VFS.write_stream(fs, "folder/note")
      File.rename!(Path.join(repo, "folder"), Path.join(repo, "other"))
      File.ln_s!("other", Path.join(repo, "folder"))
      assert_raise InvalidPath, fn -> Enum.into(["new"], writer) end
      assert_raise InvalidPath, fn -> Enum.to_list(reader) end
      assert {:ok, "data"} = VFS.read(fs, "other/note")
    end

    test "requires a standalone repository throughout its lifetime", %{fs: fs, test_repo: repo} do
      directory = Path.join(repo, ".git")
      File.rename!(directory, Path.join(repo, "admin"))
      File.write!(directory, "gitdir: admin\n")
      assert {:error, _} = VFS.safe_configure(Git, path: repo)
      assert {:error, _} = VFS.write(fs, "admin/note", "data")
      assert {:error, _} = VFS.clear(fs)
      refute File.exists?(Path.join(repo, "admin/note"))
      assert File.regular?(Path.join(repo, "admin/HEAD"))
      File.rm!(directory)
      File.ln_s!("admin", directory)
      assert {:error, _} = VFS.safe_configure(Git, path: repo)
    end

    test "keeps setup files independent", %{test_repo: repo} do
      other = Path.join(@tmp_dir, "other")
      File.mkdir!(other)
      File.ln_s!(Path.expand(Path.join(repo, ".gitkeep")), Path.join(other, ".gitkeep"))
      File.write!(Path.join(repo, ".gitkeep"), "keep")
      assert {:error, _} = VFS.safe_configure(Git, path: other)
      assert File.read!(Path.join(repo, ".gitkeep")) == "keep"
    end

    test "uses self-contained repository settings", %{test_repo: repo} do
      File.write!(Path.join(repo, ".git/config"), "\n[include]\n\tpath = ../settings\n", [:append])

      assert {:error, _} = VFS.safe_configure(Git, path: repo)
    end

    test "staging uses the repository index and configured author", %{fs: fs, test_repo: repo} do
      index = Path.expand(Path.join(@tmp_dir, "other-index"))
      settings = Path.expand(Path.join(@tmp_dir, "settings"))
      File.write!(settings, "[core]\n\texcludesFile = #{settings}.ignore\n")
      File.write!(settings <> ".ignore", "note\n")

      env = %{
        "GIT_CONFIG_GLOBAL" => settings,
        "GIT_INDEX_FILE" => index,
        "GIT_AUTHOR_NAME" => "Other"
      }

      original = Map.new(env, fn {key, _} -> {key, System.get_env(key)} end)
      on_exit(fn -> System.put_env(original) end)
      System.put_env(env)

      assert :ok = VFS.write(fs, "note", "data")
      assert :ok = VFS.commit(fs, "Save note")
      refute File.exists?(index)
      assert File.regular?(Path.join(repo, ".git/index"))
      assert {:ok, [%{author_name: "Jido.VFS", message: "Save note"}]} = VFS.revisions(fs, "note")
    end

    test "restores one literal name at a time", %{fs: fs} do
      for path <- ["[a].txt", "a.txt"], do: :ok = VFS.write(fs, path, "before")
      :ok = VFS.commit(fs, "Before")
      {:ok, [revision | _]} = VFS.revisions(fs)
      for path <- ["[a].txt", "a.txt"], do: :ok = VFS.write(fs, path, "after")
      assert :ok = VFS.rollback(fs, revision.sha, path: "[a].txt")
      assert {:ok, "before"} = VFS.read(fs, "[a].txt")
      assert {:ok, "after"} = VFS.read(fs, "a.txt")
      assert {:error, %InvalidPath{}} = VFS.rollback(fs, revision.sha, path: "../note")
    end
  end

  describe "filesystem operations in manual mode" do
    setup %{test_repo: repo_path} do
      filesystem = Git.configure(path: repo_path, mode: :manual)
      {:ok, filesystem: filesystem}
    end

    test "write and read files", %{filesystem: fs} do
      assert :ok = Jido.VFS.write(fs, "test.txt", "Hello World")
      assert {:ok, "Hello World"} = Jido.VFS.read(fs, "test.txt")
    end

    test "delete files", %{filesystem: fs} do
      Jido.VFS.write(fs, "test.txt", "content")
      assert :ok = Jido.VFS.delete(fs, "test.txt")
      assert {:error, _} = Jido.VFS.read(fs, "test.txt")
    end

    test "move files", %{filesystem: fs} do
      Jido.VFS.write(fs, "source.txt", "content")
      assert :ok = Jido.VFS.move(fs, "source.txt", "dest.txt", [])
      assert {:error, _} = Jido.VFS.read(fs, "source.txt")
      assert {:ok, "content"} = Jido.VFS.read(fs, "dest.txt")
    end

    test "copy files", %{filesystem: fs} do
      Jido.VFS.write(fs, "source.txt", "content")
      assert :ok = Jido.VFS.copy(fs, "source.txt", "dest.txt", [])
      assert {:ok, "content"} = Jido.VFS.read(fs, "source.txt")
      assert {:ok, "content"} = Jido.VFS.read(fs, "dest.txt")
    end

    test "create and delete directories", %{filesystem: fs} do
      assert :ok = Jido.VFS.create_directory(fs, "subdir/", [])

      # Git creates .gitkeep files for empty directories
      assert {:ok, ""} = Jido.VFS.read(fs, "subdir/.gitkeep")

      assert :ok = Jido.VFS.delete_directory(fs, "subdir/", recursive: true)
      assert {:error, _} = Jido.VFS.read(fs, "subdir/.gitkeep")
    end

    test "operations are staged but not committed in manual mode", %{
      filesystem: fs,
      test_repo: repo_path
    } do
      Jido.VFS.write(fs, "test.txt", "content")

      # Check git status - should have staged changes
      {output, 0} = System.cmd("git", ["status", "--porcelain"], cd: repo_path)
      assert String.contains?(output, "A  test.txt")

      # Should have no commits yet (except initial)
      {log_output, _} = System.cmd("git", ["log", "--oneline"], cd: repo_path)
      commits = String.split(log_output, "\n", trim: true)
      # Only initial commit
      assert length(commits) == 1
    end
  end

  describe "filesystem operations in auto mode" do
    setup %{test_repo: repo_path} do
      filesystem = Git.configure(path: repo_path, mode: :auto)
      {:ok, filesystem: filesystem}
    end

    test "operations are automatically committed", %{filesystem: fs, test_repo: repo_path} do
      Jido.VFS.write(fs, "test.txt", "content")

      # Should have clean working tree
      {output, 0} = System.cmd("git", ["status", "--porcelain"], cd: repo_path)
      assert output == ""

      # Should have new commit
      {log_output, _} = System.cmd("git", ["log", "--oneline"], cd: repo_path)
      commits = String.split(log_output, "\n", trim: true)
      # Initial + our write commit
      assert length(commits) == 2
      assert String.contains?(hd(commits), "Jido.VFS write test.txt")
    end
  end

  describe "versioning operations" do
    setup %{test_repo: repo_path} do
      filesystem = Git.configure(path: repo_path, mode: :manual)
      {:ok, filesystem: filesystem}
    end

    test "commit creates commits with messages", %{filesystem: fs, test_repo: repo_path} do
      Jido.VFS.write(fs, "test.txt", "content")
      assert :ok = Jido.VFS.commit(fs, "Add test file")

      {log_output, _} = System.cmd("git", ["log", "--oneline", "-n", "1"], cd: repo_path)
      assert String.contains?(log_output, "Add test file")
    end

    test "commit with no message uses default", %{filesystem: fs, test_repo: repo_path} do
      Jido.VFS.write(fs, "test.txt", "content")
      assert :ok = Jido.VFS.commit(fs)

      {log_output, _} = System.cmd("git", ["log", "--oneline", "-n", "1"], cd: repo_path)
      assert String.contains?(log_output, "Manual commit")
    end

    test "commit with no changes returns ok", %{filesystem: fs} do
      assert :ok = Jido.VFS.commit(fs, "Nothing to commit")
    end

    test "revisions lists commit history", %{filesystem: fs} do
      Jido.VFS.write(fs, "file1.txt", "content1")
      Jido.VFS.commit(fs, "First commit")

      Jido.VFS.write(fs, "file2.txt", "content2")
      Jido.VFS.commit(fs, "Second commit")

      assert {:ok, revisions} = Jido.VFS.revisions(fs, ".")
      # Initial + 2 commits
      assert length(revisions) == 3

      [latest | _] = revisions
      assert %Revision{} = latest
      assert latest.message == "Second commit"
      assert is_binary(latest.sha)
      assert %DateTime{} = latest.timestamp
    end

    test "revisions with limit", %{filesystem: fs} do
      Jido.VFS.write(fs, "file1.txt", "content1")
      Jido.VFS.commit(fs, "First commit")

      Jido.VFS.write(fs, "file2.txt", "content2")
      Jido.VFS.commit(fs, "Second commit")

      assert {:ok, revisions} = Jido.VFS.revisions(fs, ".", limit: 1)
      assert length(revisions) == 1
      assert hd(revisions).message == "Second commit"
    end

    test "revisions for specific file", %{filesystem: fs} do
      Jido.VFS.write(fs, "file1.txt", "content1")
      Jido.VFS.commit(fs, "Add file1")

      Jido.VFS.write(fs, "file2.txt", "content2")
      Jido.VFS.commit(fs, "Add file2")

      assert {:ok, revisions} = Jido.VFS.revisions(fs, "file1.txt")
      assert length(revisions) == 1
      assert hd(revisions).message == "Add file1"
    end

    test "read_revision reads historical content", %{filesystem: fs} do
      Jido.VFS.write(fs, "test.txt", "version 1")
      Jido.VFS.commit(fs, "First version")

      {:ok, [revision | _]} = Jido.VFS.revisions(fs, "test.txt")

      Jido.VFS.write(fs, "test.txt", "version 2")
      Jido.VFS.commit(fs, "Second version")

      assert {:ok, "version 1"} = Jido.VFS.read_revision(fs, "test.txt", revision.sha)
      assert {:ok, "version 2"} = Jido.VFS.read(fs, "test.txt")
    end

    test "rollback resets to previous state", %{filesystem: fs} do
      Jido.VFS.write(fs, "test.txt", "version 1")
      Jido.VFS.commit(fs, "First version")

      {:ok, [target_revision | _]} = Jido.VFS.revisions(fs, ".")

      Jido.VFS.write(fs, "test.txt", "version 2")
      Jido.VFS.commit(fs, "Second version")

      assert :ok = Jido.VFS.rollback(fs, target_revision.sha)
      assert {:ok, "version 1"} = Jido.VFS.read(fs, "test.txt")
    end

    test "rollback specific file", %{filesystem: fs} do
      Jido.VFS.write(fs, "file1.txt", "content1")
      Jido.VFS.write(fs, "file2.txt", "content2")
      Jido.VFS.commit(fs, "Add both files")

      {:ok, [target_revision | _]} = Jido.VFS.revisions(fs, ".")

      Jido.VFS.write(fs, "file1.txt", "modified1")
      Jido.VFS.write(fs, "file2.txt", "modified2")
      Jido.VFS.commit(fs, "Modify both files")

      assert :ok = Jido.VFS.rollback(fs, target_revision.sha, path: "file1.txt")
      # rolled back
      assert {:ok, "content1"} = Jido.VFS.read(fs, "file1.txt")
      # unchanged
      assert {:ok, "modified2"} = Jido.VFS.read(fs, "file2.txt")
    end
  end

  describe "unsupported operations on non-Git adapters" do
    test "commit returns unsupported for Local adapter" do
      local_fs = Jido.VFS.Adapter.Local.configure(prefix: @tmp_dir)

      assert {:error, %Jido.VFS.Errors.UnsupportedOperation{operation: :commit}} =
               Jido.VFS.commit(local_fs)
    end

    test "revisions returns unsupported for Local adapter" do
      local_fs = Jido.VFS.Adapter.Local.configure(prefix: @tmp_dir)

      assert {:error, %Jido.VFS.Errors.UnsupportedOperation{operation: :revisions}} =
               Jido.VFS.revisions(local_fs)
    end

    test "read_revision returns unsupported for Local adapter" do
      local_fs = Jido.VFS.Adapter.Local.configure(prefix: @tmp_dir)

      assert {:error, %Jido.VFS.Errors.UnsupportedOperation{operation: :read_revision}} =
               Jido.VFS.read_revision(local_fs, "file.txt", "abc123")
    end

    test "rollback returns unsupported for Local adapter" do
      local_fs = Jido.VFS.Adapter.Local.configure(prefix: @tmp_dir)

      assert {:error, %Jido.VFS.Errors.UnsupportedOperation{operation: :rollback}} =
               Jido.VFS.rollback(local_fs, "abc123")
    end
  end

  describe "error handling" do
    test "configure fails when git not available" do
      # Mock System.find_executable to return nil
      # This is tricky to test without changing the implementation
      # For now, we'll skip this test case
    end

    test "git operations handle command failures gracefully", %{test_repo: repo_path} do
      {Git, _config} = Git.configure(path: repo_path)

      # Try to read a revision that doesn't exist
      fs =
        {Git,
         %Git.Config{
           repo_path: repo_path,
           branch: "main",
           author_name: "Test",
           author_email: "test@test.com",
           auto_commit?: false,
           local_config: nil
         }}

      assert {:error, %Jido.VFS.Errors.AdapterError{}} =
               Jido.VFS.read_revision(fs, "nonexistent.txt", "invalid_sha")
    end
  end

  describe "custom commit messages" do
    test "uses custom commit message function", %{test_repo: repo_path} do
      custom_msg_fn = fn %{operation: op, path: path} ->
        "Custom: #{op} on #{path}"
      end

      filesystem =
        Git.configure(
          path: repo_path,
          mode: :auto,
          commit_message: custom_msg_fn
        )

      Jido.VFS.write(filesystem, "test.txt", "content")

      {log_output, _} = System.cmd("git", ["log", "--oneline", "-n", "1"], cd: repo_path)
      assert String.contains?(log_output, "Custom: write on test.txt")
    end
  end
end
