defmodule Jido.VFS.PublicAPITest do
  use Plumbline.APICase, async: true

  public_api Jido.VFS do
    @function append: 3
    @function clear: 1
    @function commit: 1
    @function commit: 2
    @function configure!: 1
    @function copy: 3
    @function copy_between_filesystem: 2
    @function create_directory: 2
    @function delete: 2
    @function delete_directory: 2
    @function file_exists: 2
    @function list_contents: 2
    @function move: 3
    @function read: 2
    @function read_revision: 3
    @function read_stream: 2
    @function revisions: 1
    @function revisions: 2
    @function rollback: 2
    @function safe_configure: 1
    @function write: 3
    @function write_stream: 2
    @spec access(filesystem(), Path.t(), [:read | :write]) :: :ok | {:error, term()}
    @spec append(filesystem(), Path.t(), iodata(), keyword()) :: :ok | {:error, term()}
    @spec apply_edits(filesystem(), term(), list()) :: {:error, term()} | {:ok, term()}
    @spec capture(filesystem()) :: {:error, term()} | {:ok, Jido.VFS.Capture.t(), term()}
    @spec clear(filesystem(), keyword()) :: :ok | {:error, term()}
    @spec commit(filesystem(), String.t() | nil, keyword()) :: :ok | {:error, term()}
    @spec configure!(adapter(), keyword()) :: filesystem()
    @spec copy(filesystem(), Path.t(), Path.t(), keyword()) :: :ok | {:error, term()}
    @spec copy_between_filesystem(
            source :: {filesystem(), Path.t()},
            destination :: {filesystem(), Path.t()},
            keyword()
          ) :: :ok | {:error, term()}
    @spec create_directory(filesystem(), Path.t(), keyword()) :: :ok | {:error, term()}
    @spec delete(filesystem(), Path.t(), keyword()) :: :ok | {:error, term()}
    @spec delete_directory(filesystem(), Path.t(), keyword()) :: :ok | {:error, term()}
    @spec entries(Jido.VFS.Capture.t()) :: {:ok, map()}
    @spec file_exists(filesystem(), Path.t(), keyword()) ::
            {:error, term()} | {:ok, :exists | :missing}
    @spec list_contents(filesystem(), Path.t(), keyword()) ::
            {:error, term()}
            | {:ok,
               [
                 %Jido.VFS.Stat.Dir{mtime: term(), name: term(), size: term(), visibility: term()}
                 | %Jido.VFS.Stat.File{mtime: term(), name: term(), size: term(), visibility: term()}
               ]}
    @spec move(filesystem(), Path.t(), Path.t(), keyword()) :: :ok | {:error, term()}
    @spec read(Jido.VFS.Capture.t() | filesystem(), Path.t(), keyword()) ::
            {:error, term()} | {:ok, binary()}
    @spec read_revision(filesystem(), Path.t(), String.t(), keyword()) ::
            {:error, term()} | {:ok, binary()}
    @spec read_stream(filesystem(), Path.t(), keyword()) :: {:error, term()} | {:ok, Enumerable.t()}
    @spec replace(filesystem(), term(), Jido.VFS.Capture.t()) :: {:error, term()} | {:ok, term()}
    @spec revisions(filesystem(), Path.t(), keyword()) ::
            {:error, term()} | {:ok, [Jido.VFS.Revision.t()]}
    @spec rollback(filesystem(), String.t(), keyword()) :: :ok | {:error, term()}
    @spec safe_configure(adapter(), keyword()) :: {:error, term()} | {:ok, filesystem()}
    @spec set_visibility(filesystem(), Path.t(), Jido.VFS.Visibility.t()) :: :ok | {:error, term()}
    @spec stat(filesystem(), Path.t()) ::
            {:error, term()}
            | {:ok,
               %Jido.VFS.Stat.Dir{mtime: term(), name: term(), size: term(), visibility: term()}
               | %Jido.VFS.Stat.File{mtime: term(), name: term(), size: term(), visibility: term()}}
    @spec supports?(filesystem(), operation()) :: boolean()
    @spec truncate(filesystem(), Path.t(), non_neg_integer()) :: :ok | {:error, term()}
    @spec utime(filesystem(), Path.t(), DateTime.t()) :: :ok | {:error, term()}
    @spec visibility(filesystem(), Path.t()) :: {:error, term()} | {:ok, Jido.VFS.Visibility.t()}
    @spec write(filesystem(), Path.t(), iodata(), keyword()) :: :ok | {:error, term()}
    @spec write_stream(filesystem(), Path.t(), keyword()) :: {:error, term()} | {:ok, Enumerable.t()}
    @type adapter() :: module()
    @type copy_between_strategy() :: :native | :stream | :tempfile
    @type filesystem() :: {module(), Jido.VFS.Adapter.config()}
    @type operation() ::
            :access
            | :append
            | :apply_edits
            | :capture
            | :clear
            | :commit
            | :copy
            | :copy_between
            | :create_directory
            | :delete
            | :delete_directory
            | :file_exists
            | :list_contents
            | :move
            | :read
            | :read_revision
            | :read_stream
            | :replace
            | :revisions
            | :rollback
            | :set_visibility
            | :stat
            | :truncate
            | :utime
            | :visibility
            | :write
            | :write_stream
  end

  public_api Jido.VFS.Adapter do
    @callback access(config(), path(), modes :: [:read | :write]) :: :ok | {:error, term()}
    @callback append(config(), path(), contents :: iodata(), write_opts()) :: :ok | {:error, term()}
    @callback apply_edits(config(), term(), list()) :: {:error, term()} | {:ok, term()}
    @callback capture(config()) :: {:error, term()} | {:ok, Jido.VFS.Capture.t(), term()}
    @callback clear(config()) :: :ok | {:error, term()}
    @callback configure(keyword()) :: {module(), config()}
    @callback copy(
                source_config :: config(),
                source :: path(),
                destination_config :: config(),
                destination :: path(),
                write_opts()
              ) :: :ok | {:error, term()}
    @callback copy(config(), source :: path(), destination :: path(), write_opts()) ::
                :ok | {:error, term()}
    @callback create_directory(config(), path(), write_opts()) :: :ok | {:error, term()}
    @callback delete(config(), path()) :: :ok | {:error, term()}
    @callback delete_directory(config(), path(), directory_delete_opts()) :: :ok | {:error, term()}
    @callback delete_version(config(), path(), version_id :: binary()) :: :ok | {:error, term()}
    @callback file_exists(config(), path()) :: {:error, term()} | {:ok, :exists | :missing}
    @callback get_latest_version(config(), path()) :: {:error, term()} | {:ok, version_id :: binary()}
    @callback list_contents(config(), path()) ::
                {:error, term()}
                | {:ok,
                   [
                     %Jido.VFS.Stat.Dir{mtime: term(), name: term(), size: term(), visibility: term()}
                     | %Jido.VFS.Stat.File{
                         mtime: term(),
                         name: term(),
                         size: term(),
                         visibility: term()
                       }
                   ]}
    @callback list_versions(config(), path()) ::
                {:error, term()} | {:ok, [%{version_id: binary(), timestamp: integer()}]}
    @callback move(config(), source :: path(), destination :: path(), write_opts()) ::
                :ok | {:error, term()}
    @callback read(config(), path()) :: {:error, term()} | {:ok, binary()}
    @callback read_stream(config(), path(), stream_opts()) :: {:error, term()} | {:ok, Enumerable.t()}
    @callback read_version(config(), path(), version_id :: binary()) ::
                {:error, term()} | {:ok, binary()}
    @callback replace(config(), term(), Jido.VFS.Capture.t()) :: {:error, term()} | {:ok, term()}
    @callback restore_version(config(), path(), version_id :: binary()) :: :ok | {:error, term()}
    @callback set_visibility(config(), path(), Jido.VFS.Visibility.t()) :: :ok | {:error, term()}
    @callback starts_processes() :: boolean()
    @callback stat(config(), path()) ::
                {:error, term()}
                | {:ok,
                   %Jido.VFS.Stat.Dir{mtime: term(), name: term(), size: term(), visibility: term()}
                   | %Jido.VFS.Stat.File{
                       mtime: term(),
                       name: term(),
                       size: term(),
                       visibility: term()
                     }}
    @callback truncate(config(), path(), new_size :: non_neg_integer()) :: :ok | {:error, term()}
    @callback unsupported_operations() :: [atom()]
    @callback utime(config(), path(), mtime :: DateTime.t()) :: :ok | {:error, term()}
    @callback versioning_module() :: nil | versioning_module()
    @callback visibility(config(), path()) :: {:error, term()} | {:ok, Jido.VFS.Visibility.t()}
    @callback write(config(), path(), contents :: iodata(), write_opts()) :: :ok | {:error, term()}
    @callback write_stream(config(), path(), stream_opts()) ::
                {:error, term()} | {:ok, Collectable.t()}
    @callback write_version(config(), path(), contents :: iodata(), write_opts()) ::
                {:error, term()} | {:ok, version_id :: binary()}
    @optional_callbacks access: 3
    @optional_callbacks append: 4
    @optional_callbacks apply_edits: 3
    @optional_callbacks capture: 1
    @optional_callbacks delete_version: 3
    @optional_callbacks get_latest_version: 2
    @optional_callbacks list_versions: 2
    @optional_callbacks read_version: 3
    @optional_callbacks replace: 3
    @optional_callbacks restore_version: 3
    @optional_callbacks stat: 2
    @optional_callbacks truncate: 3
    @optional_callbacks utime: 3
    @optional_callbacks write_version: 4
    @type config() :: struct()
    @type directory_delete_opts() :: keyword()
    @type path() :: Path.t()
    @type stream_opts() :: keyword()
    @type versioning_module() :: module()
    @type write_opts() :: keyword()
  end

  public_api Jido.VFS.Adapter.ETS do
    @function child_spec: 1
    @function start_link: 1
  end

  public_api Jido.VFS.Adapter.ETS.Config do
    @struct eternal: :optional, name: :optional, table: :optional, versions_table: :optional
    @type t() :: %Jido.VFS.Adapter.ETS.Config{
            eternal: boolean(),
            name: atom() | module() | pid() | term(),
            table: atom() | nil,
            versions_table: atom() | nil
          }
  end

  public_api Jido.VFS.Adapter.ETS.ETSStream do
    @struct config: :optional, path: :optional
    @type t() :: %Jido.VFS.Adapter.ETS.ETSStream{
            config: Jido.VFS.Adapter.ETS.Config.t() | nil,
            path: String.t() | nil
          }
  end

  public_api Jido.VFS.Adapter.ETS.Versioning do
  end

  public_api Jido.VFS.Adapter.Git do
  end

  public_api Jido.VFS.Adapter.Git.Config do
    @spec default_commit_message(%{operation: term(), path: term()}) :: String.t()
    @struct author_email: :required,
            author_name: :required,
            auto_commit?: :required,
            branch: :required,
            commit_message: :optional,
            local_config: :required,
            repo_path: :required
    @type t() :: %Jido.VFS.Adapter.Git.Config{
            author_email: String.t(),
            author_name: String.t(),
            auto_commit?: boolean(),
            branch: String.t(),
            commit_message: (map() -> String.t()),
            local_config: map(),
            repo_path: String.t()
          }
  end

  public_api Jido.VFS.Adapter.Git.WriteStream do
    @struct path: :required, root: :required, stream: :required
    @type t() :: %Jido.VFS.Adapter.Git.WriteStream{
            path: Path.t(),
            root: Path.t(),
            stream: Collectable.t()
          }
  end

  public_api Jido.VFS.Adapter.GitHub do
    @function configure: 1
    @struct client: :optional,
            commit_info: :optional,
            owner: :optional,
            ref: :optional,
            repo: :optional
    @type config() :: t()
    @type t() :: %Jido.VFS.Adapter.GitHub{
            client: term(),
            commit_info: %{
              message: String.t(),
              committer: %{name: String.t(), email: String.t()},
              author: %{name: String.t(), email: String.t()}
            },
            owner: String.t(),
            ref: String.t(),
            repo: String.t()
          }
  end

  public_api Jido.VFS.Adapter.InMemory do
    @function child_spec: 1
    @function start_link: 1
    @function working_file: 3
    @spec apply_edits(Jido.VFS.Adapter.InMemory.Config.t(), reference(), list()) ::
            {:error, term()} | {:ok, reference()}
    @spec capture(Jido.VFS.Adapter.InMemory.Config.t()) :: {:ok, Jido.VFS.Capture.t(), reference()}
    @spec replace(Jido.VFS.Adapter.InMemory.Config.t(), reference(), Jido.VFS.Capture.t()) ::
            {:error, term()} | {:ok, reference()}
  end

  public_api Jido.VFS.Adapter.InMemory.AgentStream do
    @struct chunk_size: :optional, config: :required, path: :required
    @type t() :: %Jido.VFS.Adapter.InMemory.AgentStream{
            chunk_size: pos_integer(),
            config: map() | nil,
            path: String.t() | nil
          }
  end

  public_api Jido.VFS.Adapter.InMemory.Config do
    @struct name: :optional
    @type t() :: %Jido.VFS.Adapter.InMemory.Config{name: atom() | module() | nil | pid() | term()}
  end

  public_api Jido.VFS.Adapter.InMemory.Versioning do
  end

  public_api Jido.VFS.Adapter.Local do
  end

  public_api Jido.VFS.Adapter.S3 do
    @function reset_visibility_store: 0
  end

  public_api Jido.VFS.Adapter.S3.Config do
    @struct bucket: :optional, config: :optional, prefix: :optional
    @type t() :: %Jido.VFS.Adapter.S3.Config{
            bucket: String.t() | nil,
            config: keyword() | map() | nil,
            prefix: String.t() | nil
          }
  end

  public_api Jido.VFS.Adapter.S3.StreamUpload do
    @struct config: :required, opts: :optional, path: :required
    @type t() :: %Jido.VFS.Adapter.S3.StreamUpload{
            config: Jido.VFS.Adapter.S3.Config.t(),
            opts: keyword(),
            path: String.t()
          }
  end

  public_api Jido.VFS.Adapter.Sprite do
  end

  public_api Jido.VFS.Adapter.Sprite.CommandTransport do
    @function execute: 3
    @spec execute(Jido.VFS.Adapter.Sprite.Config.t(), String.t(), [String.t()], keyword()) ::
            {:error, term()} | {:ok, {binary(), integer()}}
    @spec probe_required_commands(Jido.VFS.Adapter.Sprite.Config.t(), [String.t()] | term()) ::
            :ok | {:error, term()}
  end

  public_api Jido.VFS.Adapter.Sprite.Config do
    @struct base_url: :optional,
            client: :optional,
            encoding: :optional,
            root: :optional,
            sprite: :optional,
            sprite_name: :optional,
            token: :optional
    @type encoding() :: :base64 | :raw
    @type t() :: %Jido.VFS.Adapter.Sprite.Config{
            base_url: String.t(),
            client: module(),
            encoding: encoding(),
            root: String.t(),
            sprite: term(),
            sprite_name: String.t() | nil,
            token: String.t() | nil
          }
  end

  public_api Jido.VFS.Adapter.Sprite.Versioning do
  end

  public_api Jido.VFS.Adapter.Sprite.WriteStream do
    @struct config: :required, opts: :optional, path: :required
    @type t() :: %Jido.VFS.Adapter.Sprite.WriteStream{
            config: Jido.VFS.Adapter.Sprite.Config.t(),
            opts: keyword(),
            path: String.t()
          }
  end

  public_api Jido.VFS.Adapter.Versioning do
    @callback commit(config(), message :: String.t() | nil, opts :: keyword()) ::
                :ok | {:error, term()}
    @callback diff(
                config(),
                from_revision :: revision(),
                to_revision :: revision(),
                opts :: keyword()
              ) :: {:error, term()} | {:ok, String.t()}
    @callback merge(
                config(),
                from_revision :: revision(),
                message :: String.t() | nil,
                opts :: keyword()
              ) :: :ok | {:error, term()}
    @callback read_revision(config(), path :: Path.t(), revision(), opts :: keyword()) ::
                {:error, term()} | {:ok, binary()}
    @callback revisions(config(), path :: Path.t(), opts :: keyword()) ::
                {:error, term()} | {:ok, [revision_info()]}
    @callback rollback(config(), revision(), opts :: keyword()) :: :ok | {:error, term()}
    @optional_callbacks commit: 3
    @optional_callbacks diff: 4
    @optional_callbacks merge: 4
    @optional_callbacks read_revision: 4
    @optional_callbacks revisions: 3
    @optional_callbacks rollback: 3
    @spec supported_operations(module()) :: [atom()]
    @spec versioning_supported?(module()) :: boolean()
    @type config() :: struct()
    @type revision() :: any()
    @type revision_info() :: Jido.VFS.Revision.t()
  end

  public_api Jido.VFS.Application do
    @spec start(Application.start_type(), term()) :: Supervisor.on_start()
  end

  public_api Jido.VFS.Capture do
    @struct entries: :required
    @type t() :: %Jido.VFS.Capture{entries: map()}
  end

  public_api Jido.VFS.Errors do
    @function splode_error?: 2
    @function traverse_errors: 2
    @function unwrap!: 1
    @function unwrap!: 2
    @type class() :: %{
            :__struct__ => class_module(),
            :__exception__ => true,
            :errors => [t()],
            :class => error_class(),
            :bread_crumbs => [String.t()],
            :vars => Keyword.t(),
            :stacktrace => Splode.Stacktrace.t() | nil,
            :context => map(),
            optional(atom()) => any()
          }
    @type class_module() ::
            Jido.VFS.Errors.Adapter
            | Jido.VFS.Errors.Forbidden
            | Jido.VFS.Errors.Invalid
            | Jido.VFS.Errors.NotFound
            | Jido.VFS.Errors.Unknown
    @type error_class() :: :adapter | :forbidden | :invalid | :not_found | :unknown
    @type t() :: %{
            :__struct__ => module(),
            :__exception__ => true,
            :class => error_class(),
            :bread_crumbs => [String.t()],
            :vars => Keyword.t(),
            :stacktrace => Splode.Stacktrace.t() | nil,
            :context => map(),
            optional(atom()) => any()
          }
  end

  public_api Jido.VFS.Errors.AbsolutePath do
    @function exception: 0
    @spec exception(opts :: Keyword.t()) :: %Jido.VFS.Errors.AbsolutePath{
            __exception__: term(),
            absolute_path: term(),
            bread_crumbs: term(),
            class: term(),
            path: term(),
            splode: term(),
            stacktrace: term(),
            vars: term()
          }
    @struct __exception__: :optional,
            absolute_path: :optional,
            bread_crumbs: :optional,
            class: :optional,
            path: :optional,
            splode: :optional,
            stacktrace: :optional,
            vars: :optional
  end

  public_api Jido.VFS.Errors.Adapter do
    @function exception: 0
    @function message: 1
    @spec exception(opts :: Keyword.t()) :: %Jido.VFS.Errors.Adapter{
            __exception__: term(),
            bread_crumbs: term(),
            class: term(),
            errors: term(),
            path: term(),
            splode: term(),
            stacktrace: term(),
            vars: term()
          }
    @struct __exception__: :optional,
            bread_crumbs: :optional,
            class: :optional,
            errors: :optional,
            path: :optional,
            splode: :optional,
            stacktrace: :optional,
            vars: :optional
  end

  public_api Jido.VFS.Errors.AdapterError do
    @function exception: 0
    @spec exception(opts :: Keyword.t()) :: %Jido.VFS.Errors.AdapterError{
            __exception__: term(),
            adapter: term(),
            bread_crumbs: term(),
            class: term(),
            path: term(),
            reason: term(),
            splode: term(),
            stacktrace: term(),
            vars: term()
          }
    @struct __exception__: :optional,
            adapter: :optional,
            bread_crumbs: :optional,
            class: :optional,
            path: :optional,
            reason: :optional,
            splode: :optional,
            stacktrace: :optional,
            vars: :optional
  end

  public_api Jido.VFS.Errors.DirectoryNotEmpty do
    @function exception: 0
    @spec exception(opts :: Keyword.t()) :: %Jido.VFS.Errors.DirectoryNotEmpty{
            __exception__: term(),
            bread_crumbs: term(),
            class: term(),
            dir_path: term(),
            path: term(),
            splode: term(),
            stacktrace: term(),
            vars: term()
          }
    @struct __exception__: :optional,
            bread_crumbs: :optional,
            class: :optional,
            dir_path: :optional,
            path: :optional,
            splode: :optional,
            stacktrace: :optional,
            vars: :optional
  end

  public_api Jido.VFS.Errors.DirectoryNotFound do
    @function exception: 0
    @spec exception(opts :: Keyword.t()) :: %Jido.VFS.Errors.DirectoryNotFound{
            __exception__: term(),
            bread_crumbs: term(),
            class: term(),
            dir_path: term(),
            path: term(),
            splode: term(),
            stacktrace: term(),
            vars: term()
          }
    @struct __exception__: :optional,
            bread_crumbs: :optional,
            class: :optional,
            dir_path: :optional,
            path: :optional,
            splode: :optional,
            stacktrace: :optional,
            vars: :optional
  end

  public_api Jido.VFS.Errors.FileNotFound do
    @function exception: 0
    @spec exception(opts :: Keyword.t()) :: %Jido.VFS.Errors.FileNotFound{
            __exception__: term(),
            bread_crumbs: term(),
            class: term(),
            file_path: term(),
            path: term(),
            splode: term(),
            stacktrace: term(),
            vars: term()
          }
    @struct __exception__: :optional,
            bread_crumbs: :optional,
            class: :optional,
            file_path: :optional,
            path: :optional,
            splode: :optional,
            stacktrace: :optional,
            vars: :optional
  end

  public_api Jido.VFS.Errors.Forbidden do
    @function exception: 0
    @function message: 1
    @spec exception(opts :: Keyword.t()) :: %Jido.VFS.Errors.Forbidden{
            __exception__: term(),
            bread_crumbs: term(),
            class: term(),
            errors: term(),
            path: term(),
            splode: term(),
            stacktrace: term(),
            vars: term()
          }
    @struct __exception__: :optional,
            bread_crumbs: :optional,
            class: :optional,
            errors: :optional,
            path: :optional,
            splode: :optional,
            stacktrace: :optional,
            vars: :optional
  end

  public_api Jido.VFS.Errors.Invalid do
    @function exception: 0
    @function message: 1
    @spec exception(opts :: Keyword.t()) :: %Jido.VFS.Errors.Invalid{
            __exception__: term(),
            bread_crumbs: term(),
            class: term(),
            errors: term(),
            path: term(),
            splode: term(),
            stacktrace: term(),
            vars: term()
          }
    @struct __exception__: :optional,
            bread_crumbs: :optional,
            class: :optional,
            errors: :optional,
            path: :optional,
            splode: :optional,
            stacktrace: :optional,
            vars: :optional
  end

  public_api Jido.VFS.Errors.InvalidPath do
    @function exception: 0
    @spec exception(opts :: Keyword.t()) :: %Jido.VFS.Errors.InvalidPath{
            __exception__: term(),
            bread_crumbs: term(),
            class: term(),
            invalid_path: term(),
            path: term(),
            reason: term(),
            splode: term(),
            stacktrace: term(),
            vars: term()
          }
    @struct __exception__: :optional,
            bread_crumbs: :optional,
            class: :optional,
            invalid_path: :optional,
            path: :optional,
            reason: :optional,
            splode: :optional,
            stacktrace: :optional,
            vars: :optional
  end

  public_api Jido.VFS.Errors.NotDirectory do
    @function exception: 0
    @spec exception(opts :: Keyword.t()) :: %Jido.VFS.Errors.NotDirectory{
            __exception__: term(),
            bread_crumbs: term(),
            class: term(),
            not_dir_path: term(),
            path: term(),
            splode: term(),
            stacktrace: term(),
            vars: term()
          }
    @struct __exception__: :optional,
            bread_crumbs: :optional,
            class: :optional,
            not_dir_path: :optional,
            path: :optional,
            splode: :optional,
            stacktrace: :optional,
            vars: :optional
  end

  public_api Jido.VFS.Errors.NotFound do
    @function exception: 0
    @function message: 1
    @spec exception(opts :: Keyword.t()) :: %Jido.VFS.Errors.NotFound{
            __exception__: term(),
            bread_crumbs: term(),
            class: term(),
            errors: term(),
            path: term(),
            splode: term(),
            stacktrace: term(),
            vars: term()
          }
    @struct __exception__: :optional,
            bread_crumbs: :optional,
            class: :optional,
            errors: :optional,
            path: :optional,
            splode: :optional,
            stacktrace: :optional,
            vars: :optional
  end

  public_api Jido.VFS.Errors.PathTraversal do
    @function exception: 0
    @spec exception(opts :: Keyword.t()) :: %Jido.VFS.Errors.PathTraversal{
            __exception__: term(),
            attempted_path: term(),
            bread_crumbs: term(),
            class: term(),
            path: term(),
            splode: term(),
            stacktrace: term(),
            vars: term()
          }
    @struct __exception__: :optional,
            attempted_path: :optional,
            bread_crumbs: :optional,
            class: :optional,
            path: :optional,
            splode: :optional,
            stacktrace: :optional,
            vars: :optional
  end

  public_api Jido.VFS.Errors.PermissionDenied do
    @function exception: 0
    @spec exception(opts :: Keyword.t()) :: %Jido.VFS.Errors.PermissionDenied{
            __exception__: term(),
            bread_crumbs: term(),
            class: term(),
            operation: term(),
            path: term(),
            splode: term(),
            stacktrace: term(),
            target_path: term(),
            vars: term()
          }
    @struct __exception__: :optional,
            bread_crumbs: :optional,
            class: :optional,
            operation: :optional,
            path: :optional,
            splode: :optional,
            stacktrace: :optional,
            target_path: :optional,
            vars: :optional
  end

  public_api Jido.VFS.Errors.StaleState do
    @function exception: 0
    @spec exception(opts :: Keyword.t()) :: %Jido.VFS.Errors.StaleState{
            __exception__: term(),
            bread_crumbs: term(),
            class: term(),
            path: term(),
            splode: term(),
            stacktrace: term(),
            vars: term()
          }
    @struct __exception__: :optional,
            bread_crumbs: :optional,
            class: :optional,
            path: :optional,
            splode: :optional,
            stacktrace: :optional,
            vars: :optional
  end

  public_api Jido.VFS.Errors.Unknown do
    @function exception: 0
    @function message: 1
    @spec exception(opts :: Keyword.t()) :: %Jido.VFS.Errors.Unknown{
            __exception__: term(),
            bread_crumbs: term(),
            class: term(),
            errors: term(),
            path: term(),
            splode: term(),
            stacktrace: term(),
            vars: term()
          }
    @struct __exception__: :optional,
            bread_crumbs: :optional,
            class: :optional,
            errors: :optional,
            path: :optional,
            splode: :optional,
            stacktrace: :optional,
            vars: :optional
  end

  public_api Jido.VFS.Errors.Unknown.Unknown do
    @function exception: 0
    @spec exception(opts :: Keyword.t()) :: %Jido.VFS.Errors.Unknown.Unknown{
            __exception__: term(),
            bread_crumbs: term(),
            class: term(),
            error: term(),
            path: term(),
            splode: term(),
            stacktrace: term(),
            vars: term()
          }
    @struct __exception__: :optional,
            bread_crumbs: :optional,
            class: :optional,
            error: :optional,
            path: :optional,
            splode: :optional,
            stacktrace: :optional,
            vars: :optional
  end

  public_api Jido.VFS.Errors.UnsupportedOperation do
    @function exception: 0
    @spec exception(opts :: Keyword.t()) :: %Jido.VFS.Errors.UnsupportedOperation{
            __exception__: term(),
            adapter: term(),
            bread_crumbs: term(),
            class: term(),
            operation: term(),
            path: term(),
            splode: term(),
            stacktrace: term(),
            vars: term()
          }
    @struct __exception__: :optional,
            adapter: :optional,
            bread_crumbs: :optional,
            class: :optional,
            operation: :optional,
            path: :optional,
            splode: :optional,
            stacktrace: :optional,
            vars: :optional
  end

  public_api Jido.VFS.Filesystem do
    @callback access(path :: Path.t(), modes :: [:read | :write]) :: :ok | {:error, term()}
    @callback append(path :: Path.t(), contents :: iodata(), opts :: keyword()) ::
                :ok | {:error, term()}
    @callback clear(opts :: keyword()) :: :ok | {:error, term()}
    @callback commit(message :: String.t() | nil, opts :: keyword()) :: :ok | {:error, term()}
    @callback copy(source :: Path.t(), destination :: Path.t(), opts :: keyword()) ::
                :ok | {:error, term()}
    @callback create_directory(path :: Path.t(), opts :: keyword()) :: :ok | {:error, term()}
    @callback delete(path :: Path.t(), opts :: keyword()) :: :ok | {:error, term()}
    @callback delete_directory(path :: Path.t(), opts :: keyword()) :: :ok | {:error, term()}
    @callback file_exists(path :: Path.t(), opts :: keyword()) ::
                {:error, term()} | {:ok, :exists | :missing}
    @callback list_contents(path :: Path.t(), opts :: keyword()) ::
                {:error, term()}
                | {:ok,
                   [
                     %Jido.VFS.Stat.Dir{mtime: term(), name: term(), size: term(), visibility: term()}
                     | %Jido.VFS.Stat.File{
                         mtime: term(),
                         name: term(),
                         size: term(),
                         visibility: term()
                       }
                   ]}
    @callback move(source :: Path.t(), destination :: Path.t(), opts :: keyword()) ::
                :ok | {:error, term()}
    @callback read(path :: Path.t(), opts :: keyword()) :: {:error, term()} | {:ok, binary()}
    @callback read_revision(path :: Path.t(), revision :: String.t(), opts :: keyword()) ::
                {:error, term()} | {:ok, binary()}
    @callback read_stream(path :: Path.t(), opts :: keyword()) ::
                {:error, term()} | {:ok, Enumerable.t()}
    @callback revisions(path :: Path.t(), opts :: keyword()) ::
                {:error, term()} | {:ok, [Jido.VFS.Revision.t()]}
    @callback rollback(revision :: String.t(), opts :: keyword()) :: :ok | {:error, term()}
    @callback set_visibility(path :: Path.t(), visibility :: Jido.VFS.Visibility.t()) ::
                :ok | {:error, term()}
    @callback stat(path :: Path.t()) ::
                {:error, term()}
                | {:ok,
                   %Jido.VFS.Stat.Dir{mtime: term(), name: term(), size: term(), visibility: term()}
                   | %Jido.VFS.Stat.File{
                       mtime: term(),
                       name: term(),
                       size: term(),
                       visibility: term()
                     }}
    @callback truncate(path :: Path.t(), new_size :: non_neg_integer()) :: :ok | {:error, term()}
    @callback utime(path :: Path.t(), mtime :: DateTime.t()) :: :ok | {:error, term()}
    @callback visibility(path :: Path.t()) :: {:error, term()} | {:ok, Jido.VFS.Visibility.t()}
    @callback write(path :: Path.t(), contents :: iodata(), opts :: keyword()) ::
                :ok | {:error, term()}
    @callback write_stream(path :: Path.t(), opts :: keyword()) ::
                {:error, term()} | {:ok, Collectable.t()}
    @macro __using__(Macro.t()) :: Macro.t()
    @spec merge_app_env(keyword(), module()) :: keyword()
    @spec parse_opts(module(), keyword()) :: {module(), keyword()}
  end

  public_api Jido.VFS.Registry do
  end

  public_api Jido.VFS.RelativePath do
    @spec assert_directory(Path.t()) :: {:error, :enotdir} | {:ok, Path.t()}
    @spec expand(t()) :: {:error, term()} | {:ok, t()}
    @spec join_prefix(Path.t(), t()) :: Path.t()
    @spec normalize(binary()) :: {:error, term()} | {:ok, t()}
    @spec relative?(binary()) :: boolean()
    @spec strip_prefix(Path.t(), t()) :: Path.t()
    @type t() :: Path.t()
  end

  public_api Jido.VFS.Revision do
    @struct author_email: :required,
            author_name: :required,
            message: :required,
            sha: :required,
            timestamp: :required
    @type t() :: %Jido.VFS.Revision{
            author_email: String.t(),
            author_name: String.t(),
            message: String.t(),
            sha: String.t(),
            timestamp: DateTime.t()
          }
  end

  public_api Jido.VFS.Stat.Dir do
    @struct mtime: :optional, name: :optional, size: :optional, visibility: :optional
    @type t() :: %Jido.VFS.Stat.Dir{
            mtime: DateTime.t() | nil,
            name: String.t() | nil,
            size: nil | non_neg_integer(),
            visibility: Jido.VFS.Visibility.t() | nil
          }
  end

  public_api Jido.VFS.Stat.File do
    @struct mtime: :optional, name: :optional, size: :optional, visibility: :optional
    @type t() :: %Jido.VFS.Stat.File{
            mtime: DateTime.t() | nil,
            name: String.t() | nil,
            size: nil | non_neg_integer(),
            visibility: Jido.VFS.Visibility.t() | nil
          }
  end

  public_api Jido.VFS.Visibility do
    @spec guard_portable(any()) :: :error | {:ok, portable()}
    @spec portable?(any()) :: boolean()
    @type custom() :: term()
    @type portable() :: :private | :public
    @type t() :: custom() | portable()
  end

  public_api Jido.VFS.Visibility.PortableUnixVisibilityConverter do
  end

  public_api Jido.VFS.Visibility.UnixVisibilityConverter do
    @callback config(keyword()) :: config()
    @callback for_directory(config(), Jido.VFS.Visibility.t()) :: :error | {:ok, permission()}
    @callback for_file(config(), Jido.VFS.Visibility.t()) :: :error | {:ok, permission()}
    @callback from_directory(config(), permission()) :: Jido.VFS.Visibility.t()
    @callback from_file(config(), permission()) :: Jido.VFS.Visibility.t()
    @type config() :: struct()
    @type permission() :: non_neg_integer()
    @type t() :: module()
  end

  public_api Mix.Tasks.JidoVfs.Install do
  end

  public_api Mix.Tasks.JidoVfs.Install.Docs do
    @spec example() :: String.t()
    @spec long_doc() :: String.t()
    @spec short_doc() :: String.t()
  end
end
