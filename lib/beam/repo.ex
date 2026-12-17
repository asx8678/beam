defmodule Beam.Repo do
  @moduledoc """
  SQLite3 repository (`Ecto.Adapters.SQLite3`) configured with WAL journal mode,
  enforced foreign keys, busy timeout, and `BEGIN IMMEDIATE` transaction defaults.
  """

  use Ecto.Repo,
    otp_app: :beam,
    adapter: Ecto.Adapters.SQLite3

  @doc """
  Executes `fun_or_multi` inside a SQLite `BEGIN IMMEDIATE` transaction.

  Acquiring the `RESERVED` write lock upfront avoids deferred read-to-write
  upgrade `SQLITE_BUSY_SNAPSHOT` failures under concurrent writers.
  """
  @spec immediate_transaction((-> result) | Ecto.Multi.t(), keyword()) ::
          {:ok, result}
          | {:error, term()}
          | {:error, Ecto.Multi.name(), term(), map()}
        when result: var
  def immediate_transaction(fun_or_multi, opts \\ []) do
    transaction(fun_or_multi, Keyword.put(opts, :mode, :immediate))
  end

  @doc """
  Queries active SQLite connection pragmas for diagnostics and verification.

  Note: `exqlite` 0.44+ enforces `:busy_timeout` via its own cancellable C busy
  handler (`Exqlite.Sqlite3.set_busy_timeout/2`), so SQLite's `PRAGMA busy_timeout`
  reports `0` even when Exqlite's busy timeout is active. Both `busy_timeout`
  (effective configured ms) and `pragma_busy_timeout` (raw SQLite pragma) are
  included for clarity.
  """
  @spec read_pragmas(Ecto.Repo.t() | pid()) :: map()
  def read_pragmas(repo \\ __MODULE__) do
    %{
      journal_mode: single_pragma(repo, "PRAGMA journal_mode"),
      foreign_keys: single_pragma(repo, "PRAGMA foreign_keys"),
      busy_timeout: config()[:busy_timeout] || 2_000,
      pragma_busy_timeout: single_pragma(repo, "PRAGMA busy_timeout"),
      synchronous: single_pragma(repo, "PRAGMA synchronous"),
      temp_store: single_pragma(repo, "PRAGMA temp_store"),
      cache_size: single_pragma(repo, "PRAGMA cache_size")
    }
  end

  defp single_pragma(repo, sql) do
    case Ecto.Adapters.SQL.query!(repo, sql, []) do
      %{rows: [[value | _] | _]} -> value
      _ -> nil
    end
  end
end
