defmodule Beam.Verification.Runner.Slots do
  @moduledoc false
  alias Beam.Verification.Runner.Persistence
  alias Beam.Schemas.Validations
  @default_lease_ttl_sec 300

  # ---------------------------------------------------------------------------
  # Public API
  # ---------------------------------------------------------------------------

  def acquire_sandbox_slot(repo, run_id, task_id, attempt_id, token, now_utc) do
    now_iso = Validations.iso8601_usec(now_utc)

    lease_exp_iso =
      now_utc |> DateTime.add(@default_lease_ttl_sec, :second) |> Validations.iso8601_usec()

    Persistence.run_in_immediate_tx(repo, fn ->
      %{num_rows: changed} =
        repo.query!(
          """
          UPDATE resource_locks
          SET owner_run_id = ?1,
              owner_task_id = ?2,
              owner_attempt_id = ?3,
              owner_token = ?4,
              acquired_at = ?5,
              lease_expires_at = ?6
          WHERE lock_name = 'sandbox_slot' AND owner_attempt_id IS NULL
          """,
          [run_id, task_id, attempt_id, token, now_iso, lease_exp_iso]
        )

      if changed == 1 do
        {:ok, :acquired}
      else
        {:error, {:lock_unavailable, "sandbox_slot"}}
      end
    end)
    |> case do
      {:ok, :acquired} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  def release_sandbox_slot_by_token(repo, token) do
    _ =
      Persistence.run_in_immediate_tx(repo, fn ->
        repo.query!(
          """
          UPDATE resource_locks
          SET owner_run_id = NULL,
              owner_task_id = NULL,
              owner_attempt_id = NULL,
              owner_token = NULL,
              acquired_at = NULL,
              lease_expires_at = NULL
          WHERE lock_name = 'sandbox_slot' AND owner_token = ?1
          """,
          [token]
        )

        {:ok, :released}
      end)

    :ok
  rescue
    _ -> :ok
  end

  def release_sandbox_slot_for_attempt(repo, attempt_id) do
    _ =
      Persistence.run_in_immediate_tx(repo, fn ->
        release_sandbox_slot_for_attempt_in_tx!(repo, attempt_id)
        {:ok, :released}
      end)

    :ok
  rescue
    _ -> :ok
  end

  def release_sandbox_slot_for_attempt_in_tx!(repo, attempt_id) do
    repo.query!(
      """
      UPDATE resource_locks
      SET owner_run_id = NULL,
          owner_task_id = NULL,
          owner_attempt_id = NULL,
          owner_token = NULL,
          acquired_at = NULL,
          lease_expires_at = NULL
      WHERE lock_name = 'sandbox_slot' AND owner_attempt_id = ?1
      """,
      [attempt_id]
    )

    :ok
  end
end
