defmodule Beam.Runs.ActiveSlot do
  @moduledoc false

  alias Beam.Schemas.Run
  @active_statuses Run.active_statuses()

  def check_active_slot_free(repo) do
    case repo.query!(
           "SELECT owner_run_id FROM resource_locks WHERE lock_name = 'active_run_slot'",
           []
         ) do
      %{rows: [[nil]]} ->
        :ok

      %{rows: [[owner_id]]} when is_binary(owner_id) ->
        case repo.get(Run, owner_id) do
          %Run{status: status} when status in @active_statuses ->
            {:error, :active_run_already_in_progress}

          _ ->
            # Stale lock pointing to terminal or deleted run: clear safely
            release_active_run_slot!(repo, owner_id)
            :ok
        end

      %{rows: []} ->
        repo.query!(
          "INSERT OR IGNORE INTO resource_locks (lock_name) VALUES ('active_run_slot')",
          []
        )

        :ok
    end
  end

  def claim_active_run_slot!(repo, run_id, owner_token, now_iso) do
    %{num_rows: changed} =
      repo.query!(
        """
        UPDATE resource_locks
        SET owner_run_id = ?1,
            owner_token = ?2,
            acquired_at = ?3,
            lease_expires_at = NULL
        WHERE lock_name = 'active_run_slot' AND owner_run_id IS NULL
        """,
        [run_id, owner_token, now_iso]
      )

    if changed == 1 do
      :ok
    else
      {:error, :active_run_already_in_progress}
    end
  end

  def release_active_run_slot!(repo, run_id) do
    repo.query!(
      """
      UPDATE resource_locks
      SET owner_run_id = NULL,
          owner_task_id = NULL,
          owner_attempt_id = NULL,
          owner_token = NULL,
          acquired_at = NULL,
          lease_expires_at = NULL
      WHERE lock_name = 'active_run_slot' AND owner_run_id = ?1
      """,
      [run_id]
    )

    :ok
  end
end
