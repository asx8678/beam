defmodule BeamWeb.ReviewLive.Findings do
  @moduledoc false
  alias BeamWeb.ReviewLive.Presentation
  alias Beam.Schemas.Validations
  alias Beam.Verification.Runner, as: VerificationRunner
  use BeamWeb, :html

  def build_evidence_rows(evidence_items, tasks, run, project, active_sha, now_utc) do
    tasks_by_id = Map.new(tasks, &{&1.id, &1})

    evidence_items
    |> Enum.filter(fn ev ->
      ev.evidence_kind in [
        "reproduction_failure",
        "verification_check",
        "reviewer_verdict",
        "diff_measurement"
      ]
    end)
    |> Enum.map(fn ev ->
      task = Map.get(tasks_by_id, ev.task_id)
      payload = Presentation.decode_json_map(ev.structured_payload_json)
      check_name = payload["check_name"] || (task && task.check_name) || ev.source_ref

      applicability =
        VerificationRunner.evidence_applicability(ev, project,
          run: run,
          commit_sha: active_sha,
          now_utc: now_utc,
          check_name: check_name
        )

      {applicable?, invalidation_reason} =
        case applicability do
          :applicable -> {true, nil}
          {:invalidated, reason} -> {false, Atom.to_string(reason)}
        end

      stage =
        cond do
          ev.evidence_kind == "reproduction_failure" ->
            :baseline

          ev.commit_sha == run.base_commit_sha and run.candidate_commit_sha != run.base_commit_sha ->
            :baseline

          true ->
            :candidate
        end

      %{
        evidence: ev,
        task: task,
        check_name: check_name,
        stage: stage,
        applicable?: applicable?,
        invalidation_reason: invalidation_reason,
        is_reproducer?:
          ev.evidence_kind == "reproduction_failure" or
            (is_binary(run.frozen_reproducer_digest) and
               ev.frozen_reproducer_digest == run.frozen_reproducer_digest)
      }
    end)
  end

  def build_reproducer_transition(evidence_rows, run) do
    baseline =
      Enum.find(evidence_rows, fn row ->
        row.evidence.evidence_kind == "reproduction_failure" and
          row.evidence.commit_sha == run.base_commit_sha
      end)

    candidate =
      evidence_rows
      |> Enum.reverse()
      |> Enum.find(fn row ->
        row.evidence.evidence_kind == "verification_check" and
          is_binary(run.candidate_commit_sha) and
          row.evidence.commit_sha == run.candidate_commit_sha and
          (is_nil(run.frozen_reproducer_digest) or
             row.evidence.frozen_reproducer_digest == run.frozen_reproducer_digest)
      end)

    if baseline || candidate do
      %{
        frozen_digest: run.frozen_reproducer_digest,
        baseline: baseline,
        candidate: candidate,
        verified_fix?:
          baseline != nil and candidate != nil and
            baseline.evidence.assertions_passed == false and
            candidate.evidence.assertions_passed == true and
            candidate.applicable?
      }
    else
      nil
    end
  end

  def compute_review_composite_digest(_rows, nil), do: nil

  def compute_review_composite_digest(evidence_rows, candidate_sha) do
    valid_digests =
      evidence_rows
      |> Enum.filter(fn row ->
        row.evidence.evidence_kind == "verification_check" and
          row.evidence.commit_sha == candidate_sha and
          row.evidence.assertions_passed == true and
          row.applicable?
      end)
      |> Enum.map(& &1.evidence.composite_binding_digest)
      |> Enum.uniq()
      |> Enum.sort()

    case valid_digests do
      [] -> nil
      [single] -> single
      many -> Validations.sha256_hex(Enum.join(many, ":"))
    end
  end

  def build_risk_citations(evidence_items) do
    evidence_items
    |> Enum.filter(fn ev ->
      ev.evidence_kind in ["investigation_finding", "reviewer_verdict", "diff_measurement"]
    end)
    |> Enum.map(fn ev ->
      payload = Presentation.decode_json_map(ev.structured_payload_json)
      severity = resolve_severity(payload["severity"], ev.certainty)

      %{
        evidence: ev,
        severity: severity,
        rank: severity_rank(severity)
      }
    end)
    |> Enum.sort_by(fn item -> {item.rank, item.evidence.source_ref} end)
  end

  defp resolve_severity(raw, certainty) do
    case raw && String.downcase(to_string(raw)) do
      s when s in ["critical", "high", "medium", "low", "info"] ->
        s

      _ ->
        case certainty do
          "disputed" -> "high"
          "unknown" -> "medium"
          _ -> "low"
        end
    end
  end

  defp severity_rank("critical"), do: 0

  defp severity_rank("high"), do: 1

  defp severity_rank("medium"), do: 2

  defp severity_rank("low"), do: 3

  defp severity_rank(_), do: 4

  def build_open_unknowns(tasks, evidence_items) do
    task_unknowns =
      tasks
      |> Enum.filter(&(&1.finding_status == "accepted_unknown"))
      |> Enum.map(fn t ->
        %{
          kind: :task,
          title: t.logical_key,
          detail: t.objective,
          status: t.finding_status
        }
      end)

    ev_unknowns =
      evidence_items
      |> Enum.filter(&(&1.certainty == "unknown"))
      |> Enum.map(fn ev ->
        %{
          kind: :evidence,
          title: ev.source_ref,
          detail: ev.uncertainty_notes || ev.summary_redacted,
          status: "unknown"
        }
      end)

    task_unknowns ++ ev_unknowns
  end

  def build_unverified_checks(tasks, pending_decisions) do
    unverified_tasks =
      tasks
      |> Enum.filter(fn t ->
        t.finding_status == "unverified" or t.status in ["blocked", "awaiting_approval", "failed"]
      end)
      |> Enum.map(fn t ->
        %{
          source: :task,
          label: t.check_name || t.logical_key,
          status: "#{t.status} / #{t.finding_status}",
          detail: t.objective
        }
      end)

    blocked_or_denied_decisions =
      pending_decisions
      |> Enum.filter(&(&1.status in ["denied", "expired", "blocked_no_override", "pending"]))
      |> Enum.map(fn d ->
        %{
          source: :decision,
          label: d.check_name || d.decision_kind,
          status: d.status,
          detail: d.blocker_remediation || d.exact_operation
        }
      end)

    unverified_tasks ++ blocked_or_denied_decisions
  end

  def find_published_pr(external_actions, candidate_sha, restored_pr_id) do
    matching =
      external_actions
      |> Enum.filter(&(&1.action_kind == "git_create_pr" and &1.status == "succeeded"))
      |> Enum.sort_by(
        fn ea ->
          ts = ea.completed_at || ea.updated_at || ea.inserted_at
          if match?(%DateTime{}, ts), do: DateTime.to_unix(ts, :microsecond), else: 0
        end,
        :desc
      )

    selected =
      (is_binary(candidate_sha) and
         Enum.find(matching, &(&1.candidate_commit_sha == candidate_sha))) ||
        List.first(matching)

    case selected do
      nil ->
        nil

      ea ->
        params = Presentation.decode_json_map(ea.target_params_json)
        head_sha = params["head_sha"] || ea.candidate_commit_sha
        outdated? = is_binary(candidate_sha) and is_binary(head_sha) and head_sha != candidate_sha

        %{
          id: params["pr_id"],
          number: params["pr_number"],
          url: ea.external_ref || params["pr_url"],
          head_branch: params["remote_branch"] || params["head_branch"],
          base_branch: params["base_branch"],
          head_sha: head_sha,
          outdated?: outdated?,
          restored?:
            not is_nil(ea.reconciled_at) or
              (is_binary(restored_pr_id) and params["pr_id"] == restored_pr_id),
          idempotency_key: ea.idempotency_key
        }
    end
  end

  def find_local_branch_delivery(events, candidate_sha) do
    events
    |> Enum.reverse()
    |> Enum.find(&(&1.event_type == "local_branch_delivered"))
    |> case do
      nil ->
        nil

      ev ->
        payload = Presentation.decode_json_map(ev.payload_json)
        delivered_sha = payload["candidate_commit_sha"]

        outdated? =
          is_binary(candidate_sha) and is_binary(delivered_sha) and delivered_sha != candidate_sha

        %{
          local_branch: payload["local_branch"],
          run_branch: payload["run_branch"],
          candidate_commit_sha: delivered_sha,
          outdated?: outdated?
        }
    end
  end
end
