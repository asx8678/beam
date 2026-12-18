defmodule Beam.Runs.RunServer.PlannerCredits do
  @moduledoc false
  alias Beam.Runs.RunServer.Lifecycle
  alias Beam.Budget
  alias Beam.Workers.WorkerServer

  def settle_planner_credits!(repo, run_id, model_id, effort, release_est_micros, usage) do
    case usage do
      %{metering_status: :reported, reported_credits_micros: micros} = u
      when is_integer(micros) ->
        _ =
          Budget.settle_reported_credits(
            run_id,
            %{
              model_id: model_id,
              effort_level: effort || "default",
              reported_credits_micros: micros,
              release_estimate_micros: release_est_micros,
              provider_usage_id: u.provider_usage_id,
              metering_delayed: false
            },
            repo: repo
          )

      _ ->
        _ =
          Budget.settle_reported_credits(
            run_id,
            %{
              model_id: model_id,
              effort_level: effort || "default",
              reported_credits_micros: nil,
              metering_delayed: true
            },
            repo: repo
          )
    end

    :ok
  end

  def release_active_run_slot_if_terminal!(repo, run_id) do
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
  rescue
    _ -> :ok
  end

  def cancel_superseded_workers(attempt_ids) when is_list(attempt_ids) do
    Enum.each(attempt_ids, &WorkerServer.cancel/1)
  end

  def has_proposal_payload?(map) when is_map(map) do
    Map.has_key?(map, "operations") or
      Map.has_key?(map, :operations) or
      Map.has_key?(map, "tasks") or
      Map.has_key?(map, :tasks)
  end

  def has_proposal_payload?(_), do: false

  def cast_if_alive(pid, msg) when is_pid(pid) do
    if Process.alive?(pid), do: GenServer.cast(pid, msg)
    :ok
  end

  def cast_if_alive(run_id, msg) when is_binary(run_id) do
    case Lifecycle.whereis(run_id) do
      nil -> :ok
      pid -> cast_if_alive(pid, msg)
    end
  end

  def server_alive?(pid) when is_pid(pid), do: Process.alive?(pid)

  def server_alive?(name) when is_atom(name), do: Process.whereis(name) != nil

  def server_alive?(_), do: false

  def maybe_put_kw(kw, _k, nil), do: kw

  def maybe_put_kw(kw, k, v), do: Keyword.put(kw, k, v)
end
