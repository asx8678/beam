defmodule Beam.Projects.PolicyChanges do
  @moduledoc false

  import Ecto.Query
  alias Beam.Approvals
  alias Beam.Auth
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Run
  alias Beam.Schemas.Validations

  def invalidate_stale_pending_decisions!(repo, project_id, new_policy_version, actor) do
    now_utc = Validations.utc_now_usec()

    run_ids =
      from(d in PendingDecision,
        join: r in Run,
        on: r.id == d.run_id,
        where:
          r.project_id == ^project_id and
            d.status == "pending" and
            d.policy_version < ^new_policy_version,
        distinct: true,
        order_by: [asc: d.run_id],
        select: d.run_id
      )
      |> repo.all()

    Enum.flat_map(run_ids, fn run_id ->
      case Approvals.invalidate_for_drift(run_id, :project_policy_updated,
             policy_version_lt: new_policy_version,
             actor: actor,
             now_utc: now_utc,
             broadcast: false,
             repo: repo
           ) do
        {:ok, %{events: events}} -> events
        {:error, _} -> []
      end
    end)
  end

  def actor_id(%Auth.Operator{id: id}) when is_binary(id), do: id

  def run_in_tx(repo, fun) do
    if repo.in_transaction?() do
      fun.()
    else
      case repo.transaction(
             fn ->
               case fun.() do
                 {:ok, val} -> val
                 {:error, reason} -> repo.rollback(reason)
               end
             end,
             mode: :immediate
           ) do
        {:ok, val} -> {:ok, val}
        {:error, reason} -> {:error, reason}
      end
    end
  end
end
