defmodule Beam.DataCase do
  @moduledoc """
  Test case template for database-backed `:beam` tests.

  Supports both Ecto SQL Sandbox (for standard isolated tests) and real
  temporary-file SQLite WAL pools via `with_wal_db/1` / `with_wal_db/2` for
  multi-connection `BEGIN IMMEDIATE` concurrency and race tests (`async: false`).
  """

  use ExUnit.CaseTemplate

  using do
    quote do
      alias Beam.Repo

      import Ecto
      import Ecto.Changeset
      import Ecto.Query
      import Beam.DataCase
    end
  end

  setup tags do
    if tags[:wal_db] do
      :ok
    else
      Beam.DataCase.setup_sandbox(tags)
    end

    :ok
  end

  @doc """
  Checks out an Ecto SQL Sandbox connection for `Beam.Repo`.
  """
  def setup_sandbox(tags) do
    pid = Ecto.Adapters.SQL.Sandbox.start_owner!(Beam.Repo, shared: not tags[:async])
    on_exit(fn -> Ecto.Adapters.SQL.Sandbox.stop_owner(pid) end)
  end

  @doc """
  Starts an isolated real temp-file SQLite3 WAL repository pool with the exact
  production pragmas (`journal_mode: :wal`, `foreign_keys: :on`,
  `busy_timeout: 5_000`, `default_transaction_mode: :immediate`,
  `synchronous: :normal`, `temp_store: :memory`), sets it as the caller's
  dynamic repo, invokes `fun.(repo_pid)`, and tears down the pool and temp files.

  Spawned tasks inside `fun` should call `Beam.Repo.put_dynamic_repo(repo_pid)`
  to run true concurrent multi-connection `BEGIN IMMEDIATE` transactions.
  """
  @spec with_wal_db((pid() -> result), keyword()) :: result when result: var
  def with_wal_db(fun, opts \\ []) when is_function(fun, 1) do
    pool_size = Keyword.get(opts, :pool_size, 10)
    busy_timeout = Keyword.get(opts, :busy_timeout, 5_000)
    run_migrations? = Keyword.get(opts, :migrate, true)

    tmp_dir =
      Path.join(
        System.tmp_dir!(),
        "beam_wal_#{System.unique_integer([:positive, :monotonic])}"
      )

    File.mkdir_p!(tmp_dir)
    db_path = Path.join(tmp_dir, "wal_test.db")

    # Pre-initialize WAL journal mode on the fresh file before opening a multi-connection
    # pool: Exqlite sets PRAGMA journal_mode before installing busy_timeout, so concurrent
    # initial connects to an uninitialized file would otherwise race on journal_mode=wal.
    {:ok, init_conn} = Exqlite.Sqlite3.open(db_path)
    :ok = Exqlite.Sqlite3.execute(init_conn, "PRAGMA journal_mode = wal;")
    :ok = Exqlite.Sqlite3.close(init_conn)

    repo_opts = [
      name: nil,
      database: db_path,
      pool: DBConnection.ConnectionPool,
      pool_size: pool_size,
      journal_mode: :wal,
      foreign_keys: :on,
      busy_timeout: busy_timeout,
      default_transaction_mode: :immediate,
      synchronous: :normal,
      temp_store: :memory,
      cache_size: -64_000,
      log: false
    ]

    {:ok, repo_pid} = Beam.Repo.start_link(repo_opts)
    previous_repo = Beam.Repo.get_dynamic_repo()

    try do
      Beam.Repo.put_dynamic_repo(repo_pid)

      if run_migrations? do
        migrations_path = Application.app_dir(:beam, "priv/repo/migrations")

        if File.dir?(migrations_path) do
          migrations = load_cached_migrations(migrations_path)

          if migrations != [] do
            Ecto.Migrator.run(Beam.Repo, migrations, :up,
              all: true,
              dynamic_repo: repo_pid,
              log: false
            )
          end
        end
      end

      fun.(repo_pid)
    after
      Beam.Repo.put_dynamic_repo(previous_repo)

      if Process.alive?(repo_pid) do
        Supervisor.stop(repo_pid, :normal, 5_000)
      end

      File.rm_rf(tmp_dir)
    end
  end

  @doc """
  Transforms changeset errors into a map of messages for test assertions.
  """
  def errors_on(changeset) do
    Ecto.Changeset.traverse_errors(changeset, fn {message, opts} ->
      Regex.replace(~r"%{(\w+)}", message, fn _, key ->
        opts |> Keyword.get(String.to_existing_atom(key), key) |> to_string()
      end)
    end)
  end

  defp load_cached_migrations(migrations_path) do
    cache_key = {__MODULE__, :migrations, migrations_path}

    case :persistent_term.get(cache_key, :not_cached) do
      migrations when is_list(migrations) ->
        migrations

      :not_cached ->
        migrations = compile_migrations_once(migrations_path)
        :persistent_term.put(cache_key, migrations)
        migrations
    end
  end

  defp compile_migrations_once(migrations_path) do
    prev_ignore = Code.get_compiler_option(:ignore_module_conflict)
    Code.put_compiler_option(:ignore_module_conflict, true)

    try do
      Path.join(migrations_path, "*.exs")
      |> Path.wildcard()
      |> Enum.sort()
      |> Enum.flat_map(fn file ->
        case Integer.parse(Path.rootname(Path.basename(file))) do
          {version, "_" <> _name} ->
            case Enum.find(Code.compile_file(file), fn {mod, _bin} ->
                   function_exported?(mod, :__migration__, 0)
                 end) do
              {mod, _bin} -> [{version, mod}]
              nil -> []
            end

          _ ->
            []
        end
      end)
    after
      Code.put_compiler_option(:ignore_module_conflict, prev_ignore)
    end
  end
end
