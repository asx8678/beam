defmodule BeamWeb.RunComponents.Formatting do
  @moduledoc false

  def short_sha(sha) when is_binary(sha) and byte_size(sha) >= 7, do: String.slice(sha, 0, 7)

  def short_sha(sha) when is_binary(sha), do: sha

  def short_sha(_), do: "—"

  def short_id(id) when is_binary(id) and byte_size(id) >= 8, do: String.slice(id, 0, 8)

  def short_id(id) when is_binary(id), do: id

  def short_id(_), do: "—"

  def format_credits(micros) when is_integer(micros) do
    sign = if micros < 0, do: "-", else: ""
    abs_m = abs(micros)
    whole = div(abs_m, 1_000_000)
    frac = abs_m |> rem(1_000_000) |> div(100)
    frac_str = frac |> Integer.to_string() |> String.pad_leading(4, "0")
    "#{sign}#{whole}.#{frac_str} cr"
  end

  def format_credits(_), do: "0.0000 cr"

  def format_bps_pct(bps) when is_integer(bps) do
    whole = div(bps, 100)
    tenth = div(rem(bps, 100), 10)
    if tenth == 0, do: "#{whole}%", else: "#{whole}.#{tenth}%"
  end

  def format_bps_pct(_), do: "90%"

  def planner_label("haiku_5_5"), do: "Haiku 5.5"

  def planner_label("haiku_max"), do: "Haiku Max"

  def planner_label("opus_5_5"), do: "Opus 5.5"

  def planner_label(other) when is_binary(other) and other != "", do: other

  def planner_label(_), do: "Haiku 5.5"

  def format_utc(%DateTime{} = dt) do
    dt
    |> DateTime.truncate(:second)
    |> DateTime.to_iso8601()
    |> String.replace("T", " ")
    |> String.replace("Z", " UTC")
  end

  def format_utc(%NaiveDateTime{} = ndt) do
    ndt
    |> NaiveDateTime.truncate(:second)
    |> NaiveDateTime.to_iso8601()
    |> String.replace("T", " ")
    |> Kernel.<>(" UTC")
  end

  def format_utc(str) when is_binary(str) and str != "" do
    case DateTime.from_iso8601(str) do
      {:ok, dt, _offset} -> format_utc(dt)
      _ -> str
    end
  end

  def format_utc(_), do: "—"

  def format_countdown(sec) when is_integer(sec) and sec <= 0, do: "Expired"

  def format_countdown(sec) when is_integer(sec) do
    mins = div(sec, 60)
    rem_sec = rem(sec, 60)

    if mins > 0 do
      "#{mins}m #{String.pad_leading(Integer.to_string(rem_sec), 2, "0")}s remaining"
    else
      "#{rem_sec}s remaining"
    end
  end

  def format_countdown(_), do: "Expired"

  def format_blocker_atom(code) when is_atom(code) and not is_nil(code) do
    code |> Atom.to_string() |> format_blocker_atom()
  end

  def format_blocker_atom("read_only_mode"),
    do: "Read-only PR review mode (publishing disabled)"

  def format_blocker_atom("read_only_review_run"),
    do: "Read-only PR review mode (publishing disabled)"

  def format_blocker_atom("no_candidate_commit"),
    do: "No candidate commit produced yet"

  def format_blocker_atom("candidate_commit_mismatch"),
    do: "Candidate commit changed since review loaded"

  def format_blocker_atom("missing_valid_verification_checks"),
    do: "No passing verification checks on current candidate commit"

  def format_blocker_atom("required_verify_tasks_incomplete"),
    do: "Required verification tasks are incomplete"

  def format_blocker_atom("frozen_reproducer_not_verified_on_candidate"),
    do: "Frozen reproducer check has not passed on current candidate"

  def format_blocker_atom("verification_checks_not_valid"),
    do: "Verification checks are missing or invalidated"

  def format_blocker_atom("critical_review_required"),
    do: "Critical final review is required for current candidate commit"

  def format_blocker_atom("draft_pr_required"),
    do: "Only Draft pull requests are permitted"

  def format_blocker_atom("production_automation_reaches_prod"),
    do: "Remote push blocked: PR automation can reach production"

  def format_blocker_atom("production_reachability_uncertain"),
    do: "Remote push blocked: production reachability is unknown (local branch fallback active)"

  def format_blocker_atom("invalid_safe_branch_prefix"),
    do: "Project safe publish branch prefix is missing or invalid"

  def format_blocker_atom("invalid_target_branch"),
    do: "Target branch name is empty or contains invalid Git ref characters"

  def format_blocker_atom("unsafe_branch_prefix"),
    do: "Target branch must start with the configured safe publish prefix"

  def format_blocker_atom("invalid_production_branch_patterns"),
    do: "Project production branch patterns are invalid (fail-closed)"

  def format_blocker_atom("protected_branch_pattern"),
    do: "Target branch matches a protected production branch pattern"

  def format_blocker_atom("safety_blocked"),
    do: "Blocked by production-reachability safety policy"

  def format_blocker_atom("production_access_prohibited"),
    do: "Production access is prohibited by policy"

  def format_blocker_atom("approved_consumed"), do: "Approved and consumed"

  def format_blocker_atom("blocked_no_override"), do: "Blocked (no override permitted)"

  def format_blocker_atom("denied"), do: "Denied"

  def format_blocker_atom("expired"), do: "Expired"

  def format_blocker_atom("invalidated"), do: "Invalidated"

  def format_blocker_atom("invalidated_commit_changed"), do: "Invalidated: commit changed"

  def format_blocker_atom("invalidated_inputs_changed"), do: "Invalidated: inputs changed"

  def format_blocker_atom("invalidated_check_changed"),
    do: "Invalidated: check definition changed"

  def format_blocker_atom("invalidated_env_changed"), do: "Invalidated: environment changed"

  def format_blocker_atom("invalidated_superseded"), do: "Invalidated: superseded"

  def format_blocker_atom("policy_version_changed"), do: "Project policy version changed"

  def format_blocker_atom("check_definition_changed"), do: "Check definition changed"

  def format_blocker_atom(code) when is_binary(code) and code != "" do
    code
    |> String.replace("_", " ")
    |> String.trim()
    |> String.capitalize()
  end

  def format_blocker_atom(_), do: "Blocked by policy gate"

  def format_reason(nil), do: "Operation could not be completed."

  def format_reason(msg) when is_binary(msg) do
    trimmed = String.trim(msg)
    if trimmed == "", do: "Operation could not be completed.", else: trimmed
  end

  def format_reason(%Ecto.Changeset{} = changeset) do
    changeset
    |> Ecto.Changeset.traverse_errors(&translate_error/1)
    |> Enum.flat_map(fn {field, msgs} ->
      label = field |> Atom.to_string() |> String.replace("_", " ")
      Enum.map(msgs, &"#{label} #{&1}")
    end)
    |> Enum.join("; ")
    |> case do
      "" -> "Validation failed."
      text -> text
    end
  end

  def format_reason(:run_not_found), do: "Run was not found."

  def format_reason(:project_not_found), do: "Project was not found."

  def format_reason(:attempt_not_found), do: "Task attempt was not found."

  def format_reason(:reservation_not_found), do: "Budget reservation was not found."

  def format_reason(:project_has_runs),
    do: "Project cannot be deleted while existing runs reference it."

  def format_reason(:active_run_already_in_progress),
    do: "An active run is already in progress. Finish, pause, or cancel it first."

  def format_reason(:request_id_conflict),
    do: "Duplicate request ID was submitted with a different payload."

  def format_reason(:policy_blocked_no_override),
    do: "Policy blocked (no override permitted)."

  def format_reason(:decision_expired),
    do: "Approval request expired before it was decided."

  def format_reason(:decision_invalidated_drift),
    do: "Approval request was invalidated because the run state or policy changed."

  def format_reason(:reconcile_uncertain_fetch_first),
    do: "Reconcile the uncertain external fetch before issuing a new request."

  def format_reason(:reconciliation_required),
    do: "Pending Opus delivery reconciliation must finish before continuing."

  def format_reason(:credit_threshold_reached),
    do: "Run reached its configured credit stop threshold."

  def format_reason(:opus_allowance_exhausted),
    do: "Opus turn allowance is exhausted; approve +1 turn or record human review."

  def format_reason(:reserved_for_final_review),
    do: "Remaining Opus turn is reserved for Critical final review."

  def format_reason(:not_paused), do: "Run is not currently paused."

  def format_reason(:already_paused), do: "Run is already paused."

  def format_reason(:run_terminal), do: "Run has already reached a terminal state."

  def format_reason(:not_a_publish_task), do: "Selected task is not a publish task."

  def format_reason(:attempt_superseded), do: "This attempt has already been superseded."

  def format_reason(:invalid_purpose), do: "Invalid budget reservation purpose."

  def format_reason(:invalid_status_transition), do: "Invalid run status transition."

  def format_reason(:invalid_patterns), do: "Invalid branch pattern configuration."

  def format_reason(:unauthorized), do: "Operator session is no longer authorized."

  def format_reason(atom) when is_atom(atom), do: format_blocker_atom(atom)

  def format_reason({:already_decided, status}),
    do: "Request was already decided (#{format_blocker_atom(status)})."

  def format_reason({:stale_plan_revision, %{current: current, expected: expected}}),
    do:
      "Plan revision changed (expected rev #{expected}, current rev #{current}). Refresh and retry."

  def format_reason({:stale_plan_revision, _}),
    do: "Plan revision changed while submitting. Refresh and retry."

  def format_reason({:local_branch_only, %{message: msg}}) when is_binary(msg), do: msg

  def format_reason({:local_branch_only, _}),
    do: "Remote push is blocked by project safety policy; use local branch delivery instead."

  def format_reason({:fetch_failed, inner}),
    do: "External fixture fetch failed: #{format_reason(inner)}"

  def format_reason({:local_ref_update_failed, inner}),
    do: "Could not update local Git branch ref: #{format_reason(inner)}"

  def format_reason({:invalid_reservation_transition, from, to}),
    do: "Budget reservation cannot transition from #{from} to #{to}."

  def format_reason({:git_error, detail}) when is_binary(detail),
    do: "Git operation failed: #{detail}"

  def format_reason({tag, detail}) when is_atom(tag) and is_binary(detail) do
    "#{format_blocker_atom(tag)}: #{detail}"
  end

  def format_reason({tag, detail}) when is_atom(tag) do
    "#{format_blocker_atom(tag)}: #{format_reason(detail)}"
  end

  def format_reason(%{message: msg}) when is_binary(msg) and msg != "", do: msg

  def format_reason(%{"message" => msg}) when is_binary(msg) and msg != "", do: msg

  def format_reason(_other),
    do: "Unexpected operation error (check server logs for details)."

  def format_adapter_name(Beam.ACP.FakePeer), do: "FakePeer (Test Stub)"

  def format_adapter_name(Beam.ACP.KiroPort), do: "Kiro CLI (ACP Port)"

  def format_adapter_name(Beam.Sandbox.Runners.FakeRunner), do: "FakeRunner (Test Stub)"

  def format_adapter_name(Beam.Sandbox.Runners.BlockedLocal), do: "BlockedLocal (Fail-Closed)"

  def format_adapter_name(Beam.Sandbox.Runners.LinuxBwrap), do: "ExSandbox · Linux Bubblewrap"

  def format_adapter_name(mod) when is_atom(mod) and not is_nil(mod) do
    mod
    |> Atom.to_string()
    |> String.replace_prefix("Elixir.", "")
    |> String.split(".")
    |> List.last()
  end

  def format_adapter_name(name) when is_binary(name) and name != "" do
    name
    |> String.replace_prefix("Elixir.", "")
    |> String.split(".")
    |> List.last()
  end

  def format_adapter_name(_), do: "Unconfigured"

  def translate_error({msg, opts}) do
    Enum.reduce(opts, msg, fn {key, value}, acc ->
      String.replace(acc, "%{#{key}}", fn _ -> format_error_opt(value) end)
    end)
  end

  defp format_error_opt(value) when is_list(value), do: Enum.map_join(value, ", ", &to_string/1)

  defp format_error_opt(value), do: to_string(value)
end
