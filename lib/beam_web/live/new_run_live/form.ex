defmodule BeamWeb.NewRunLive.Form do
  @moduledoc false
  alias BeamWeb.NewRunLive.Input
  alias Beam.Projects
  alias Beam.Preflight.Report
  alias Beam.Schemas.Project
  @default_time_limit_sec 3_600
  @default_credit_limit_micros 10_000_000
  @default_stop_threshold_bps 9_000
  use BeamWeb, :html

  def normalize_form_data(
        prev,
        incoming,
        projects,
        prev_mode_locked?,
        prev_auto_notice,
        prev_auto_pr_url,
        target
      ) do
    project_id = Map.get(incoming, "project_id", prev["project_id"]) || ""
    project = Enum.find(projects, &(&1.id == project_id))
    project_changed? = project_id != prev["project_id"]

    goal = Map.get(incoming, "goal", prev["goal"]) || ""
    incoming_pr_url = Map.get(incoming, "pr_url", prev["pr_url"]) || ""
    extracted_from_goal = Input.extract_pr_url(goal)
    user_editing_pr_url? = target == ["run", "pr_url"]

    {resolved_pr_url, next_auto_pr_url} =
      cond do
        user_editing_pr_url? ->
          {incoming_pr_url, nil}

        is_binary(extracted_from_goal) and
            (String.trim(incoming_pr_url) == "" or
               (is_binary(prev_auto_pr_url) and incoming_pr_url == prev_auto_pr_url)) ->
          {extracted_from_goal, extracted_from_goal}

        true ->
          {incoming_pr_url, prev_auto_pr_url}
      end

    incoming_mode = Map.get(incoming, "mode")
    requested_mode = incoming_mode || prev["mode"] || "goal"

    user_changed_mode? =
      (is_binary(incoming_mode) and incoming_mode != prev["mode"]) or target == ["run", "mode"]

    mode_locked? = prev_mode_locked? or user_changed_mode?

    {resolved_mode, next_auto_notice} =
      cond do
        user_changed_mode? ->
          {requested_mode, nil}

        not mode_locked? and prev["mode"] == "goal" and requested_mode == "goal" and
            Input.looks_like_pr_link?(goal, resolved_pr_url) ->
          {"pr_review",
           "PR detected. Review is read-only. Choose Investigate or Bug fix to change modes."}

        true ->
          {requested_mode, prev_auto_notice}
      end

    default_base_ref =
      cond do
        project_changed? and project != nil -> project.default_branch || "main"
        true -> Map.get(incoming, "base_ref", prev["base_ref"]) || ""
      end

    default_effort_policy =
      cond do
        project_changed? and project != nil ->
          project.effort_fallback_policy || "block_and_ask"

        true ->
          Map.get(incoming, "effort_fallback_policy", prev["effort_fallback_policy"]) ||
            "block_and_ask"
      end

    {credit_limit_str, credit_limit_micros_str} =
      normalize_credit_fields(prev, incoming)

    {stop_pct_str, stop_bps_str} =
      normalize_threshold_fields(prev, incoming)

    companions =
      if project_changed? do
        []
      else
        incoming |> Map.get("companion_repos", []) |> List.wrap() |> Enum.filter(&is_binary/1)
      end

    connectors =
      if project_changed? do
        []
      else
        incoming |> Map.get("enabled_connectors", []) |> List.wrap() |> Enum.filter(&is_binary/1)
      end

    merged = %{
      "goal" => goal,
      "pr_url" => resolved_pr_url,
      "pr_ref" => Map.get(incoming, "pr_ref", prev["pr_ref"]) || "",
      "base_ref" => default_base_ref,
      "mode" => resolved_mode,
      "project_id" => project_id,
      "time_limit_sec" =>
        Map.get(incoming, "time_limit_sec", prev["time_limit_sec"]) ||
          Integer.to_string(@default_time_limit_sec),
      "credit_limit" => credit_limit_str,
      "credit_limit_micros" => credit_limit_micros_str,
      "credit_stop_threshold_pct" => stop_pct_str,
      "credit_stop_threshold_bps" => stop_bps_str,
      "effort_fallback_policy" => default_effort_policy,
      "companion_repos" => companions,
      "include_snapshot" =>
        if(Map.get(incoming, "include_snapshot") == "true", do: "true", else: "false"),
      "snapshot_name" => Map.get(incoming, "snapshot_name", prev["snapshot_name"]) || "",
      "snapshot_ref" => Map.get(incoming, "snapshot_ref", prev["snapshot_ref"]) || "",
      "enabled_connectors" => connectors
    }

    {merged, mode_locked?, next_auto_notice, next_auto_pr_url}
  end

  defp normalize_credit_fields(prev, incoming) do
    cond do
      Map.has_key?(incoming, "credit_limit") ->
        raw = to_string(incoming["credit_limit"] || "")

        micros =
          Input.parse_credits_to_micros(raw, @default_credit_limit_micros)

        {raw, Integer.to_string(micros)}

      Map.has_key?(incoming, "credit_limit_micros") ->
        raw_micros = to_string(incoming["credit_limit_micros"] || "")

        micros =
          Input.parse_non_neg_int(raw_micros, @default_credit_limit_micros)

        {Input.format_micros_as_credits(micros), Integer.to_string(micros)}

      true ->
        {
          prev["credit_limit"] ||
            Input.format_micros_as_credits(@default_credit_limit_micros),
          prev["credit_limit_micros"] || Integer.to_string(@default_credit_limit_micros)
        }
    end
  end

  defp normalize_threshold_fields(prev, incoming) do
    cond do
      Map.has_key?(incoming, "credit_stop_threshold_pct") ->
        raw = to_string(incoming["credit_stop_threshold_pct"] || "")
        bps = Input.parse_pct_to_bps(raw, @default_stop_threshold_bps)
        {raw, Integer.to_string(bps)}

      Map.has_key?(incoming, "credit_stop_threshold_bps") ->
        raw_bps = to_string(incoming["credit_stop_threshold_bps"] || "")

        bps =
          Input.parse_int_clamped(
            raw_bps,
            @default_stop_threshold_bps,
            1_000,
            10_000
          )

        {Input.format_bps_as_pct(bps), Integer.to_string(bps)}

      true ->
        {
          prev["credit_stop_threshold_pct"] ||
            Input.format_bps_as_pct(@default_stop_threshold_bps),
          prev["credit_stop_threshold_bps"] || Integer.to_string(@default_stop_threshold_bps)
        }
    end
  end

  def compute_suggestion(form_data, projects) do
    combined =
      [form_data["pr_url"], form_data["goal"]]
      |> Enum.filter(&(is_binary(&1) and String.trim(&1) != ""))
      |> Enum.join(" ")

    Projects.suggest_for_input(combined, projects: projects)
  end

  def build_data_sources(%Project{} = project, form_data) do
    primary = [
      %{
        "kind" => "primary_repo",
        "repo_url" => project.repo_url,
        "branch" => Input.blank_to_nil(form_data["base_ref"]) || project.default_branch
      }
    ]

    companions =
      Enum.map(form_data["companion_repos"] || [], fn repo_url ->
        %{"kind" => "companion_repo", "repo_url" => repo_url}
      end)

    snapshots =
      if form_data["include_snapshot"] == "true" do
        name =
          Input.blank_to_nil(form_data["snapshot_name"]) ||
            "sanitized-snapshot"

        raw_ref = Input.blank_to_nil(form_data["snapshot_ref"])
        ref = raw_ref || "snapshot://local/#{name}"

        entry = %{"kind" => "imported_snapshot", "name" => name, "source_ref" => ref}

        entry =
          if is_binary(raw_ref) and not String.contains?(raw_ref, "://") do
            Map.put(entry, "host_path", raw_ref)
          else
            entry
          end

        [entry]
      else
        []
      end

    connectors =
      Enum.map(form_data["enabled_connectors"] || [], fn conn_val ->
        %{"kind" => "read_only_connector", "connector" => conn_val}
      end)

    primary ++ companions ++ snapshots ++ connectors
  end

  def decode_companion_options(nil), do: []

  def decode_companion_options(%Project{allowed_companion_repos_json: json}) do
    case Jason.decode(json || "[]") do
      {:ok, list} when is_list(list) ->
        Enum.flat_map(list, fn
          url when is_binary(url) ->
            [%{value: url, label: url}]

          %{} = map ->
            url = map["repo_url"] || map["url"]

            if is_binary(url) and url != "" do
              label =
                if is_binary(map["name"]) and map["name"] != "",
                  do: "#{map["name"]} (#{url})",
                  else: url

              [%{value: url, label: label}]
            else
              []
            end

          _ ->
            []
        end)

      _ ->
        []
    end
  end

  def decode_connector_options(nil), do: []

  def decode_connector_options(%Project{permitted_connectors_json: json}) do
    case Jason.decode(json || "[]") do
      {:ok, list} when is_list(list) ->
        list
        |> Enum.filter(&is_map/1)
        |> Enum.with_index()
        |> Enum.map(fn {c, idx} ->
          connector = c["connector"] || "connector_#{idx}"

          scope_parts =
            [c["organization"], c["project"], c["repository"], c["scope"]]
            |> Enum.filter(&(is_binary(&1) and String.trim(&1) != ""))

          scope = if scope_parts == [], do: "read_only", else: Enum.join(scope_parts, "/")
          %{index: idx, value: "#{connector}:#{scope}", connector: connector, scope: scope}
        end)

      _ ->
        []
    end
  end

  def safe_list_projects do
    Projects.list_projects()
  rescue
    _ -> []
  end

  def placeholder_preflight do
    %Report{
      checked_at: DateTime.utc_now(),
      environment_digest: String.duplicate("0", 64),
      git: %{
        status: :pending,
        executable: nil,
        version: nil,
        worktree_supported: false,
        message: "Checking Git..."
      },
      kiro: %{
        status: :pending,
        adapter: Beam.ACP.Client.adapter(),
        version: nil,
        protocol_version: nil,
        auth_status: :checking,
        models: [],
        efforts: [],
        message: "Checking Kiro ACP..."
      },
      sandbox: %{
        status: :pending,
        profile: "ex_sandbox_bwrap_offline",
        runner: Beam.Sandbox.Runner.adapter(),
        ex_sandbox_version: nil,
        host_fallback_allowed: false,
        message: "Checking Linux sandbox worker..."
      },
      preapproved_checks: [],
      permitted_connectors: [],
      host_os: "checking"
    }
  end
end
