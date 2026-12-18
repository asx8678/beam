defmodule BeamWeb.RunLive.Telemetry do
  @moduledoc false
  alias BeamWeb.RunLive.Presentation
  import Ecto.Query
  alias Beam.Repo
  alias Beam.Scheduler
  alias Beam.Schemas.CreditLedgerEntry
  use BeamWeb, :html

  def compute_worker_metrics(tasks, attempts, plan_revisions) do
    active = Enum.count(attempts, &(&1.outcome_status == "in_progress"))
    queued = Enum.count(tasks, &(&1.status in ["pending", "ready"]))

    latest_accepted_rev =
      plan_revisions
      |> Enum.filter(&(&1.status == "accepted"))
      |> List.last()

    requested = (latest_accepted_rev && latest_accepted_rev.requested_workers) || 1
    %{active: active, requested: requested, queued: queued}
  end

  def build_escalation_reasons(reservations, events) do
    from_res =
      Enum.map(reservations, fn r ->
        %{
          label: "Opus #{r.purpose} (r#{r.plan_revision})",
          detail: "status=#{r.status} · decision=#{r.decision_id}"
        }
      end)

    from_events =
      events
      |> Enum.filter(
        &(&1.event_type in [
            "risk_reclassified",
            "opus_budget_exhausted",
            "opus_review_expired_no_turns_remaining"
          ])
      )
      |> Enum.map(fn ev ->
        payload = Presentation.decode_json_map(ev.payload_json)

        detail =
          payload["reason"] ||
            payload["new_risk"] ||
            payload["purpose"] ||
            ev.event_type

        %{label: "seq ##{ev.seq} #{ev.event_type}", detail: to_string(detail)}
      end)

    from_res ++ from_events
  end

  def load_reported_credits_by_model(run_id) do
    CreditLedgerEntry
    |> where([c], c.run_id == ^run_id and c.entry_kind == "reported_usage")
    |> Repo.all()
    |> Enum.group_by(& &1.model_id)
    |> Enum.map(fn {model_id, entries} ->
      {model_id, Enum.reduce(entries, 0, fn e, sum -> sum + (e.credits_micros || 0) end)}
    end)
    |> Enum.sort_by(&elem(&1, 0))
  rescue
    _ -> []
  end

  def safe_scheduler_status do
    if Process.whereis(Scheduler) != nil do
      Scheduler.status()
    else
      default_scheduler_status()
    end
  catch
    _, _ -> default_scheduler_status()
  end

  defp default_scheduler_status do
    %{
      admission_limit: 2,
      reserved_verify_slots: 0,
      backpressure_state: :healthy,
      pressure_level: :healthy
    }
  end
end
