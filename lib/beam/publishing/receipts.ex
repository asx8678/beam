defmodule Beam.Publishing.Receipts do
  @moduledoc false
  alias Beam.Publishing.PublicationContext
  alias Beam.Events
  alias Beam.Git.Publisher.PRIdentity
  alias Beam.Git.Safety.Decision, as: SafetyDecision
  alias Beam.Schemas.ExternalAction

  def pr_identity_from_external_action(%ExternalAction{} = ea) do
    params = PublicationContext.decode_json_map(ea.target_params_json)

    %PRIdentity{
      id: params["pr_id"],
      number: params["pr_number"],
      url: ea.external_ref || params["pr_url"],
      repo: params["repo"],
      head_branch: params["remote_branch"] || params["head_branch"],
      head_sha: params["head_sha"] || ea.candidate_commit_sha,
      base_branch: params["base_branch"],
      title: params["title"],
      body: params["body"],
      idempotency_key: ea.idempotency_key,
      draft: params["draft"] != false,
      status: params["status"] || "open"
    }
  end

  def replay_local_branch_receipt(receipt) do
    decoded =
      case Events.decode_receipt_response(receipt) do
        {:ok, map} when is_map(map) -> map
        _ -> %{}
      end

    if receipt.outcome == "accepted" do
      {:ok,
       %{
         run_branch: decoded["run_branch"],
         local_branch: decoded["local_branch"],
         candidate_commit_sha: decoded["candidate_commit_sha"],
         replayed: true
       }}
    else
      {:error, decode_publish_error(decoded)}
    end
  end

  def replay_draft_pr_receipt(receipt) do
    decoded =
      case Events.decode_receipt_response(receipt) do
        {:ok, map} when is_map(map) -> map
        _ -> %{}
      end

    if receipt.outcome == "accepted" do
      pr = %PRIdentity{
        id: decoded["pr_id"],
        number: decoded["pr_number"],
        url: decoded["pr_url"],
        head_branch: decoded["head_branch"],
        head_sha: decoded["head_sha"],
        base_branch: decoded["base_branch"],
        draft: true,
        status: "open"
      }

      {:ok, %{pr: pr, remote_branch: pr.head_branch, restored?: true, replayed: true}}
    else
      {:error, decode_publish_error(decoded)}
    end
  end

  defp decode_publish_error(%{"error" => "read_only_review_run"}), do: :read_only_review_run

  defp decode_publish_error(%{"error" => "no_candidate_commit"}), do: :no_candidate_commit

  defp decode_publish_error(%{"error" => "candidate_commit_mismatch"}),
    do: :candidate_commit_mismatch

  defp decode_publish_error(%{"error" => "verification_checks_not_valid"}),
    do: :verification_checks_not_valid

  defp decode_publish_error(%{"error" => "critical_review_required"}),
    do: :critical_review_required

  defp decode_publish_error(%{"error" => "unauthorized_target_repo"}),
    do: :unauthorized_target_repo

  defp decode_publish_error(%{"error" => "invalid_publish_decision"}),
    do: :invalid_publish_decision

  defp decode_publish_error(%{
         "error" => "local_branch_only",
         "blocker_code" => code,
         "local_branch" => branch
       }),
       do:
         {:local_branch_only,
          %SafetyDecision{
            allowed: false,
            delivery_mode: :local_branch_only,
            blocker_code: safe_blocker_atom(code),
            local_branch: branch
          }}

  defp decode_publish_error(%{"error" => err}), do: {:rejected, err}

  defp decode_publish_error(_), do: :rejected

  defp safe_blocker_atom("production_reachability_uncertain"),
    do: :production_reachability_uncertain

  defp safe_blocker_atom("production_automation_reaches_prod"),
    do: :production_automation_reaches_prod

  defp safe_blocker_atom("protected_branch_pattern"), do: :protected_branch_pattern

  defp safe_blocker_atom("unsafe_branch_prefix"), do: :unsafe_branch_prefix

  defp safe_blocker_atom("draft_pr_required"), do: :draft_pr_required

  defp safe_blocker_atom("read_only_mode"), do: :read_only_mode

  defp safe_blocker_atom(_), do: :safety_blocked
end
