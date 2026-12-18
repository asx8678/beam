defmodule Beam.Workflow.FreshReviewer.Accounting do
  @moduledoc false

  alias Beam.Budget
  alias Beam.Redactor
  alias Beam.Schemas.BudgetReservation
  alias Beam.Schemas.EvidenceItem

  def maybe_mark_opus_dispatched(nil, _active_cfg, _budget_opts), do: :ok

  def maybe_mark_opus_dispatched(%BudgetReservation{} = res, active_cfg, budget_opts) do
    opts = Keyword.merge(budget_opts, verified_effort: active_cfg.effort, actor: "fresh_reviewer")

    case Budget.mark_turn_dispatched(res.id, opts) do
      {:ok, _} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  def maybe_complete_opus_reservation(
        nil,
        _input,
        _verdict,
        _prompt_result,
        _active_cfg,
        _budget_opts
      ),
      do: :ok

  def maybe_complete_opus_reservation(
        %BudgetReservation{} = res,
        review_input,
        verdict,
        prompt_result,
        active_cfg,
        budget_opts
      ) do
    cand_sha =
      Map.get(review_input, :candidate_commit_sha) ||
        Map.get(review_input, "candidate_commit_sha") ||
        res.candidate_commit_sha

    _ =
      Budget.complete_opus_turn(
        res.id,
        %{
          usage: prompt_result.usage,
          approved: verdict.certainty == "confirmed",
          candidate_commit_sha: cand_sha,
          verified_effort: active_cfg.effort
        },
        Keyword.put(budget_opts, :actor, "fresh_reviewer")
      )

    :ok
  end

  def maybe_mark_opus_uncertain(nil, _reason, _budget_opts), do: :ok

  def maybe_mark_opus_uncertain(%BudgetReservation{} = res, reason, budget_opts) do
    _ =
      Budget.mark_turn_uncertain(
        res.id,
        Keyword.merge(budget_opts, reason: inspect(reason), actor: "fresh_reviewer")
      )

    :ok
  end

  def maybe_release_opus_reservation(nil, _reason, _budget_opts), do: :ok

  def maybe_release_opus_reservation(%BudgetReservation{} = res, reason, budget_opts) do
    opts =
      budget_opts
      |> Keyword.put(:actor, "fresh_reviewer")
      |> Keyword.put(:reason, inspect(reason))
      |> then(fn kw ->
        case reason do
          %Beam.ACP.Client.Mismatch{} = m -> Keyword.put(kw, :effort_mismatch, m)
          _ -> kw
        end
      end)

    _ = Budget.release_unused_reservation(res.id, opts)
    :ok
  end

  def format_evidence_items([]), do: "None."

  def format_evidence_items(items) when is_list(items) do
    Enum.map_join(items, "\n", fn
      %EvidenceItem{} = ev ->
        "- [#{ev.evidence_kind}/#{ev.certainty}] #{Redactor.redact(ev.summary_redacted)} (source=#{ev.source_ref}, sha=#{ev.commit_sha}, observed=#{ev.observed_at})"

      map when is_map(map) ->
        summary =
          Map.get(map, :summary_redacted) || Map.get(map, "summary_redacted") ||
            Map.get(map, :summary) || Map.get(map, "summary") || ""

        src = Map.get(map, :source_ref) || Map.get(map, "source_ref") || "unspecified"
        cert = Map.get(map, :certainty) || Map.get(map, "certainty") || "unverified"
        "- [#{cert}] #{Redactor.redact(to_string(summary))} (source=#{src})"

      other ->
        "- #{Redactor.redact(to_string(other))}"
    end)
  end

  def format_list_items([]), do: "None."

  def format_list_items(list) when is_list(list) do
    Enum.map_join(list, "\n", fn
      item when is_map(item) -> "- #{item |> Redactor.redact() |> Jason.encode!()}"
      item -> "- #{Redactor.redact(to_string(item))}"
    end)
  end

  def valid_evidence_entry?(val) when is_binary(val), do: String.trim(val) != ""

  def valid_evidence_entry?(val) when is_map(val) do
    evidence_keys = [
      :source_ref,
      "source_ref",
      :source,
      "source",
      :metric,
      "metric",
      :measurement,
      "measurement",
      :url,
      "url",
      :file,
      "file",
      :path,
      "path",
      :evidence_id,
      "evidence_id",
      :baseline,
      "baseline",
      :candidate,
      "candidate",
      :value,
      "value"
    ]

    Enum.any?(evidence_keys, fn k ->
      case Map.get(val, k) do
        v when is_binary(v) -> String.trim(v) != ""
        v when is_number(v) -> true
        _ -> false
      end
    end)
  end

  def valid_evidence_entry?(_), do: false

  def ensure_list(list) when is_list(list), do: list

  def ensure_list(_), do: []

  def default_uncertainty_note("disputed"),
    do:
      "Disputed by independent reviewer; new measurements or authoritative sources are required to resolve."

  def default_uncertainty_note("unknown"),
    do: "Insufficient live telemetry or authoritative source available to confirm claim."

  def default_uncertainty_note(_), do: nil

  def maybe_put_scenario(meta, nil), do: meta

  def maybe_put_scenario(meta, scenario), do: Map.put(meta, :scenario, scenario)
end
