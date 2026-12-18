defmodule Beam.Recovery.Reconciler.UncertainActions do
  @moduledoc false
  alias Beam.Recovery.Reconciler.Persistence
  import Ecto.Query
  alias Beam.Schemas.ExternalAction
  alias Beam.Schemas.Validations

  def collect_and_mark_uncertain_actions_in_tx!(repo, run_id_or_nil, now_utc) do
    now_iso = Validations.iso8601_usec(now_utc)

    actions =
      ExternalAction
      |> Persistence.maybe_filter_run(run_id_or_nil)
      |> where(
        [ea],
        ea.status in ["in_flight", "uncertain_needs_reconcile"] or
          (ea.action_kind == "connector_fetch" and ea.status == "planned")
      )
      |> order_by([ea], asc: ea.inserted_at)
      |> repo.all()

    marked =
      Enum.map(actions, fn ea ->
        if ea.status == "in_flight" do
          repo.query!(
            """
            UPDATE external_actions
            SET status = 'uncertain_needs_reconcile',
                updated_at = ?1
            WHERE id = ?2 AND status = 'in_flight'
            """,
            [now_iso, ea.id]
          )

          %{ea | status: "uncertain_needs_reconcile"}
        else
          ea
        end
      end)

    fetches = Enum.filter(marked, &(&1.action_kind == "connector_fetch"))
    publishes = Enum.filter(marked, &(&1.action_kind in ["git_create_pr", "git_push_branch"]))
    {fetches, publishes}
  end
end
