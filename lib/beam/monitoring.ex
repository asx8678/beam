defmodule Beam.Monitoring do
  @moduledoc "Read-only workflow projections for the operator console."
  import Ecto.Query
  alias Beam.Repo
  alias Beam.Schemas.{ACPSession, CreditLedgerEntry, RunEvent, Task}

  def for_run(nil),
    do: %{agents: [], activity: [], models: [], tasks: [], budget: nil, unattributed: 0}

  def for_run(run) do
    {:ok, budget} = Beam.Budget.summary(run.id)

    agents =
      Repo.all(
        from s in ACPSession,
          where: s.run_id == ^run.id,
          order_by: [desc: is_nil(s.finished_at), desc: s.started_at, desc: s.id],
          preload: [:task, :attempt]
      )

    tasks =
      Repo.all(
        from t in Task,
          where: t.run_id == ^run.id,
          order_by: t.logical_key,
          select: %{id: t.id, status: t.status, key: t.logical_key}
      )

    totals =
      Repo.all(
        from c in CreditLedgerEntry,
          where: c.run_id == ^run.id and c.entry_kind == "reported_usage",
          group_by: [c.acp_session_id, c.model_id],
          select: {c.acp_session_id, c.model_id, sum(c.credits_micros)}
      )

    by_session =
      Enum.reduce(totals, %{}, fn {id, _, n}, acc -> Map.update(acc, id, n, &(&1 + n)) end)

    by_model =
      Enum.reduce(totals, %{}, fn {_, model, n}, acc -> Map.update(acc, model, n, &(&1 + n)) end)

    holds =
      Repo.all(
        from c in CreditLedgerEntry,
          where:
            c.run_id == ^run.id and c.entry_kind == "estimate_hold" and
              c.metering_state != "reported_final" and not is_nil(c.acp_session_id),
          select: {c.acp_session_id, c.credits_micros, c.metering_state}
      )
      |> Enum.group_by(&elem(&1, 0))

    agents =
      Enum.map(agents, fn s ->
        held = Map.get(holds, s.id, [])

        %{
          s
          | reported: by_session[s.id],
            outstanding: if(held != [], do: Enum.sum_by(held, &elem(&1, 1))),
            delayed: Enum.any?(held, &(elem(&1, 2) == "delayed_pending"))
        }
      end)

    %{
      agents: agents,
      tasks: tasks,
      models: Enum.sort_by(by_model, &elem(&1, 1), :desc),
      activity: activity(run.id, agents),
      budget: budget,
      unattributed:
        max(0, budget.credits_reported_total_micros - Enum.sum_by(agents, &(&1.reported || 0)))
    }
  end

  defp activity(id, agents) do
    events =
      Repo.all(
        from e in RunEvent,
          where: e.run_id == ^id,
          order_by: [desc: e.seq],
          limit: 100,
          select: %{at: e.occurred_at, label: e.event_type, session: nil, source: "Workflow"}
      )

    # Only fixed tracker labels and event types; never render provider messages or payloads.
    updates =
      for s <- agents,
          %{"at" => at, "label" => label} <- s.timeline,
          {:ok, time, _} <- [DateTime.from_iso8601(at)] do
        %{at: time, label: label, session: s.id, source: s.role}
      end

    (events ++ updates) |> Enum.sort_by(& &1.at, {:desc, DateTime}) |> Enum.take(100)
  end
end
