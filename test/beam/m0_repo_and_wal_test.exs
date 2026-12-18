defmodule Beam.M0RepoAndWalTest do
  use Beam.DataCase, async: false

  alias Beam.Repo

  @tag :wal_db
  test "SQLite WAL repo enforces required pragmas and foreign keys" do
    with_wal_db(fn repo_pid ->
      pragmas = Repo.read_pragmas(repo_pid)

      assert String.downcase(to_string(pragmas.journal_mode)) == "wal"
      assert pragmas.foreign_keys == 1
      assert pragmas.busy_timeout >= 5_000
      # SQLite PRAGMA synchronous = 1 corresponds to :normal
      assert pragmas.synchronous == 1
      # SQLite PRAGMA temp_store = 2 corresponds to :memory
      assert pragmas.temp_store == 2

      # Verify foreign_keys = ON actually rejects invalid parent references
      Ecto.Adapters.SQL.query!(
        repo_pid,
        "CREATE TABLE m0_parents (id INTEGER PRIMARY KEY)",
        []
      )

      Ecto.Adapters.SQL.query!(
        repo_pid,
        "CREATE TABLE m0_children (id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL REFERENCES m0_parents(id))",
        []
      )

      assert_raise Exqlite.Error, ~r/FOREIGN KEY constraint failed/i, fn ->
        Ecto.Adapters.SQL.query!(
          repo_pid,
          "INSERT INTO m0_children (id, parent_id) VALUES (1, 999)",
          []
        )
      end

      # Prove Exqlite's busy_timeout handler (5000ms) waits cleanly across an active
      # BEGIN IMMEDIATE lock held by another connection rather than failing immediately.
      Ecto.Adapters.SQL.query!(
        repo_pid,
        "CREATE TABLE m0_busy_check (id INTEGER PRIMARY KEY, val INTEGER NOT NULL)",
        []
      )

      parent = self()

      holder =
        Task.async(fn ->
          Repo.put_dynamic_repo(repo_pid)

          Repo.immediate_transaction(fn ->
            Repo.query!("INSERT INTO m0_busy_check (id, val) VALUES (1, 10)", [])
            send(parent, {:lock_acquired, self()})

            receive do
              :release_lock -> :held
            after
              2_000 -> :timeout
            end
          end)
        end)

      assert_receive {:lock_acquired, holder_pid}, 2_000

      waiter =
        Task.async(fn ->
          Repo.put_dynamic_repo(repo_pid)
          send(parent, :waiter_started)

          Repo.immediate_transaction(fn ->
            Repo.query!("UPDATE m0_busy_check SET val = 20 WHERE id = 1", [])
            :updated
          end)
        end)

      assert_receive :waiter_started, 2_000

      # Confirm waiter is blocked on SQLite's busy_timeout handler while holder holds BEGIN IMMEDIATE
      assert Task.yield(waiter, 60) == nil

      send(holder_pid, :release_lock)

      assert {:ok, :held} = Task.await(holder, 5_000)
      assert {:ok, :updated} = Task.await(waiter, 5_000)
      assert %{rows: [[20]]} = Repo.query!("SELECT val FROM m0_busy_check WHERE id = 1", [])
    end)
  end

  @tag :wal_db
  test "8-writer concurrent temp-file WAL BEGIN IMMEDIATE stress test has zero unhandled SQLITE_BUSY" do
    with_wal_db(
      fn repo_pid ->
        Repo.query!(
          """
          CREATE TABLE m0_wal_counter (
            id INTEGER PRIMARY KEY,
            total INTEGER NOT NULL
          )
          """,
          []
        )

        Repo.query!(
          """
          CREATE TABLE m0_wal_writes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            writer_id INTEGER NOT NULL,
            iter INTEGER NOT NULL
          )
          """,
          []
        )

        Repo.query!("INSERT INTO m0_wal_counter (id, total) VALUES (1, 0)", [])

        writers = 8
        writes_per_writer = 25

        tasks =
          for writer_id <- 1..writers do
            Task.async(fn ->
              Repo.put_dynamic_repo(repo_pid)

              for iter <- 1..writes_per_writer do
                {:ok, :written} =
                  Repo.immediate_transaction(fn ->
                    %{rows: [[current]]} =
                      Repo.query!("SELECT total FROM m0_wal_counter WHERE id = 1", [])

                    Repo.query!(
                      "UPDATE m0_wal_counter SET total = ?1 WHERE id = 1",
                      [current + 1]
                    )

                    Repo.query!(
                      "INSERT INTO m0_wal_writes (writer_id, iter) VALUES (?1, ?2)",
                      [writer_id, iter]
                    )

                    :written
                  end)
              end

              :ok
            end)
          end

        results = Task.await_many(tasks, 30_000)
        assert Enum.all?(results, &(&1 == :ok))

        expected_total = writers * writes_per_writer

        %{rows: [[final_total]]} =
          Repo.query!("SELECT total FROM m0_wal_counter WHERE id = 1", [])

        %{rows: [[row_count]]} =
          Repo.query!("SELECT COUNT(*) FROM m0_wal_writes", [])

        assert final_total == expected_total
        assert row_count == expected_total
      end,
      pool_size: 10
    )
  end

  test "immediate_transaction supports rollback cleanly" do
    assert {:error, :intentional_rollback} =
             Repo.immediate_transaction(fn ->
               Repo.rollback(:intentional_rollback)
             end)
  end
end
