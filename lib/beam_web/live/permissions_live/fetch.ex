defmodule BeamWeb.PermissionsLive.Fetch do
  @moduledoc false
  alias BeamWeb.PermissionsLive.Presentation
  alias Beam.Approvals
  alias Beam.Schemas.ExternalAction
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Validations
  use BeamWeb, :html

  def maybe_dispatch_planned_fetch(
        :fetch_once,
        decision_id,
        %{external_action: %ExternalAction{status: "planned"}} = res
      ) do
    case Approvals.execute_approved_fetch(decision_id) do
      {:ok, fetch_info} ->
        {:ok,
         res
         |> Map.put(:external_action, fetch_info.external_action)
         |> Map.put(:artifact, fetch_info[:artifact])
         |> Map.put(:fetch_result, fetch_info[:fetch_result])}

      {:error, {:fetch_failed, reason}} ->
        {:error, {:fetch_failed, reason}}

      {:error, reason} ->
        {:error, {:fetch_failed, reason}}
    end
  end

  def maybe_dispatch_planned_fetch(:fetch_once, _decision_id, %{
        external_action: %ExternalAction{status: "failed", error_summary: err}
      }) do
    {:error, {:fetch_failed, err || :fetch_failed}}
  end

  def maybe_dispatch_planned_fetch(_action, _decision_id, res), do: {:ok, res}

  def success_flash_message(:fetch_once, result) do
    sha =
      cond do
        match?(%{artifact: %{sha256_digest: s}} when is_binary(s), result) ->
          result.artifact.sha256_digest

        match?(%{external_action: %{payload_digest: s}} when is_binary(s), result) ->
          result.external_action.payload_digest

        true ->
          nil
      end

    if is_binary(sha) do
      "Approved and fetched read-only fixture once (SHA-256 #{String.slice(sha, 0, 12)}…)."
    else
      "Approved and consumed single-use fetch request."
    end
  end

  def success_flash_message(:deny, _result) do
    "Request denied. Dependent check stays unverified while independent work continues; attach an approved local snapshot below if available."
  end

  def success_flash_message(:approve_once, _result) do
    "Single-use decision approved and recorded."
  end

  def maybe_prompt_snapshot_after_deny(socket, :deny, %PendingDecision{} = decision) do
    maybe_prompt_snapshot_for_decision(socket, decision)
  end

  def maybe_prompt_snapshot_after_deny(socket, _action, _decision), do: socket

  def maybe_prompt_snapshot_for_decision(socket, %PendingDecision{} = decision) do
    req_id = Validations.uuid7()

    socket
    |> assign(:snapshot_target_run_id, decision.run_id)
    |> assign(:snapshot_target_decision_id, decision.id)
    |> assign(:snapshot_request_id, req_id)
    |> assign(:snapshot_scroll_trigger, req_id)
    |> assign(:snapshot_form, Presentation.default_snapshot_form())
  end

  def maybe_prompt_snapshot_for_decision(socket, _), do: socket

  def clear_decision_note(socket, decision_id) do
    assign(socket, :decision_notes, Map.delete(socket.assigns.decision_notes, decision_id))
  end

  def rotate_request_id(socket, decision_id) do
    updated = Map.put(socket.assigns.request_ids, decision_id, Validations.uuid7())
    assign(socket, :request_ids, updated)
  end
end
