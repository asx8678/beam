defmodule Beam.Verification.Runner.Definitions do
  @moduledoc false
  alias Beam.Verification.Runner.Persistence
  alias Beam.Sandbox.Policy
  alias Beam.Sandbox.Runner.RunResult
  alias Beam.Schemas.Validations

  def resolve_check_definition(_project, nil), do: {:error, :missing_check_name}

  def resolve_check_definition(project, check_name) when is_binary(check_name) do
    checks = Persistence.decode_json_list(project.named_checks_json)

    case Enum.find(checks, fn c ->
           is_map(c) and Persistence.fetch_str(c, :name) == check_name
         end) do
      nil -> {:error, {:unregistered_check, check_name}}
      check -> {:ok, check}
    end
  end

  def check_definition_drift(_project, _check_name, nil), do: :ok

  def check_definition_drift(_project, nil, _ev_check_digest), do: :ok

  def check_definition_drift(project, check_name, ev_check_digest) do
    checks =
      case Persistence.fetch_any(project, :named_checks) do
        list when is_list(list) ->
          list

        _ ->
          Persistence.decode_json_list(Persistence.fetch_str(project, :named_checks_json))
      end

    case Enum.find(checks, fn c ->
           is_map(c) and Persistence.fetch_str(c, :name) == check_name
         end) do
      nil ->
        {:invalidated, :invalidated_check_changed}

      check ->
        if Policy.compute_check_digest(check) == ev_check_digest do
          :ok
        else
          {:invalidated, :invalidated_check_changed}
        end
    end
  end

  def extract_check_name_from_evidence(evidence_item) do
    payload =
      evidence_item
      |> Persistence.fetch_str(:structured_payload_json)
      |> Persistence.decode_json_map()

    payload["check_name"]
  end

  def stale_by_ttl?(%DateTime{} = observed_at, ttl_sec, %DateTime{} = now_utc)
      when is_integer(ttl_sec) and ttl_sec > 0 do
    DateTime.diff(now_utc, observed_at, :second) > ttl_sec
  end

  def stale_by_ttl?(observed_iso, ttl_sec, now_utc)
      when is_binary(observed_iso) and is_integer(ttl_sec) and ttl_sec > 0 do
    case Validations.parse_utc_datetime(observed_iso) do
      {:ok, %DateTime{} = dt} -> stale_by_ttl?(dt, ttl_sec, now_utc)
      _ -> false
    end
  end

  def stale_by_ttl?(_, _, _), do: false

  def safe_status_atom("stale_age"), do: :stale_age

  def safe_status_atom("invalidated_commit_changed"), do: :invalidated_commit_changed

  def safe_status_atom("invalidated_inputs_changed"), do: :invalidated_inputs_changed

  def safe_status_atom("invalidated_check_changed"), do: :invalidated_check_changed

  def safe_status_atom("invalidated_env_changed"), do: :invalidated_env_changed

  def safe_status_atom("invalidated_superseded"), do: :invalidated_superseded

  def safe_status_atom(_), do: :invalidated

  def process_status_for_run_result(%RunResult{status: :passed}), do: "exited_ok"

  def process_status_for_run_result(%RunResult{status: :timed_out}), do: "timed_out"

  def process_status_for_run_result(%RunResult{status: :cancelled}), do: "cancelled"

  def process_status_for_run_result(_), do: "exited_error"

  def format_sandbox_output(%RunResult{} = res) do
    [
      "status: #{res.status}",
      "exit_code: #{inspect(res.exit_code)}",
      "--- STDOUT ---",
      res.stdout || "",
      "--- STDERR ---",
      res.stderr || ""
    ]
    |> Enum.join("\n")
  end

  def excerpt(text) when is_binary(text) do
    text
    |> String.trim()
    |> String.replace(~r/\s+/, " ")
    |> String.slice(0, 300)
  end

  def default_artifacts_dir do
    data_dir =
      Application.get_env(:beam, :data_dir) ||
        Path.join(System.tmp_dir!(), "beam_data")

    Path.join(data_dir, "artifacts")
  end
end
