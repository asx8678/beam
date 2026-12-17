defmodule Beam.Sandbox.Runners.FakeRunner do
  @moduledoc """
  `:test`-only deterministic sandbox runner implementing `Beam.Sandbox.Runner`.

  Capabilities for deterministic macOS/CI contract verification:
  - Refuses execution outside `:test` (`{:error, :fake_runner_test_only}`).
  - Supports scripted pass/fail outcomes, delays, timeouts, crashes, and
    cleanup-failure injections without running untrusted project code on host.
  - Supports explicit controlled fixture evaluators (read-only checks against
    disposable test fixture files under `System.tmp_dir!/0` only).
  - Tracks `active_count` and `peak_concurrent` atomically so tests can assert
    that `Beam.Sandbox.Manager` never runs more than 1 sandbox at a time.
  - Applies `Beam.Redactor.redact_and_truncate/2` to stdout and stderr.
  """

  alias Beam.Redactor
  alias Beam.Sandbox.Runner
  alias Beam.Sandbox.Runner.{CapabilityReport, CleanupReceipt, RunResult, RunSpec}

  @behaviour Beam.Sandbox.Runner

  @table :beam_fake_runner_state
  @profile "ex_sandbox_bwrap_offline"
  @default_max_output_bytes 262_144

  # ---------------------------------------------------------------------------
  # Test Control & Inspection API
  # ---------------------------------------------------------------------------

  @doc """
  Resets all scripted outcomes, capability overrides, concurrency stats,
  execution history, and cleanup-failure injections.
  """
  @spec reset() :: :ok
  def reset do
    ensure_table()
    :ets.delete_all_objects(@table)
    :ets.insert(@table, {:active_count, 0})
    :ets.insert(@table, {:peak_concurrent, 0})
    :ets.insert(@table, {:total_runs, 0})
    :ets.insert(@table, {:scripts, []})
    :ets.insert(@table, {:default_outcome, %{status: :passed, exit_code: 0, stdout: "ok\n", stderr: ""}})
    :ets.insert(@table, {:capability_override, nil})
    :ets.insert(@table, {:cleanup_failures, %{}})
    :ets.insert(@table, {:history, []})
    :ok
  end

  @doc """
  Overrides the `CapabilityReport` returned by `capabilities/1` (pass a
  `%CapabilityReport{}`, a keyword list / map of overrides, or `nil` to restore
  the healthy default).
  """
  @spec set_capabilities(CapabilityReport.t() | map() | keyword() | nil) :: :ok
  def set_capabilities(override) do
    ensure_initialized()
    :ets.insert(@table, {:capability_override, override})
    :ok
  end

  @doc """
  Sets the default outcome used when no specific script matcher matches a
  `RunSpec`.
  """
  @spec set_default_outcome(term()) :: :ok
  def set_default_outcome(outcome) do
    ensure_initialized()
    :ets.insert(@table, {:default_outcome, outcome})
    :ok
  end

  @doc """
  Registers a scripted outcome for matching `RunSpec`s (newest registration
  takes precedence).

  Supported matchers:
  - `:any`
  - `check_name` (String)
  - `{check_name, commit_sha}`
  - `fn %RunSpec{} -> boolean() end`

  Supported outcomes:
  - `%{status: :passed | :failed, exit_code: integer(), stdout: binary(), stderr: binary(), delay_ms: non_neg_integer()}`
  - `{:sleep, ms, inner_outcome}`
  - `:hang` (sleeps until cancelled or timed out)
  - `{:error, reason}`
  - `:crash` (raises inside runner)
  - `fn %RunSpec{} -> outcome end` (controlled evaluator)
  """
  @spec script_outcome(term(), term()) :: :ok
  def script_outcome(matcher, outcome) do
    ensure_initialized()

    existing =
      case :ets.lookup(@table, :scripts) do
        [{:scripts, list}] -> list
        _ -> []
      end

    :ets.insert(@table, {:scripts, [{matcher, outcome} | existing]})
    :ok
  end

  @doc """
  Injects a cleanup verification failure for `execution_id` (or `:all` /
  `:next`).
  """
  @spec inject_cleanup_failure(String.t() | :all | :next, term()) :: :ok
  def inject_cleanup_failure(target, reason \\ :work_dir_locked) do
    ensure_initialized()

    current =
      case :ets.lookup(@table, :cleanup_failures) do
        [{:cleanup_failures, map}] -> map
        _ -> %{}
      end

    :ets.insert(@table, {:cleanup_failures, Map.put(current, target, reason)})
    :ok
  end

  @doc """
  Clears all injected cleanup failures.
  """
  @spec clear_cleanup_failures() :: :ok
  def clear_cleanup_failures do
    ensure_initialized()
    :ets.insert(@table, {:cleanup_failures, %{}})
    :ok
  end

  @doc """
  Returns concurrency and invocation counters (`active_count`, `peak_concurrent`,
  `total_runs`).
  """
  @spec stats() :: %{
          active_count: non_neg_integer(),
          peak_concurrent: non_neg_integer(),
          total_runs: non_neg_integer()
        }
  def stats do
    ensure_initialized()

    %{
      active_count: lookup_int(:active_count, 0),
      peak_concurrent: lookup_int(:peak_concurrent, 0),
      total_runs: lookup_int(:total_runs, 0)
    }
  end

  @doc """
  Returns recorded execution history entries (oldest first).
  """
  @spec history() :: [map()]
  def history do
    ensure_initialized()

    case :ets.lookup(@table, :history) do
      [{:history, entries}] -> Enum.reverse(entries)
      _ -> []
    end
  end

  @doc """
  Controlled deterministic fixture-file check evaluator for test hooks.

  Reads ONLY disposable files inside `System.tmp_dir!/0` and runs an explicit
  Elixir assertion function `evaluator.(file_contents_map)` without ever
  spawning host OS shell commands.
  """
  @spec evaluate_disposable_fixtures(RunSpec.t(), (map() -> {:pass | :fail, String.t()})) ::
          map()
  def evaluate_disposable_fixtures(%RunSpec{} = spec, evaluator)
      when is_function(evaluator, 1) do
    tmp_root = Path.expand(System.tmp_dir!())

    contents =
      Enum.reduce_while(spec.fixtures || [], {:ok, %{}}, fn fixture, {:ok, acc} ->
        host_path = Path.expand(Map.get(fixture, :host_path) || Map.get(fixture, "host_path") || "")
        mount_as = Map.get(fixture, :mount_as) || Map.get(fixture, "mount_as") || host_path

        if String.starts_with?(host_path, tmp_root <> "/") and File.regular?(host_path) do
          {:cont, {:ok, Map.put(acc, mount_as, File.read!(host_path))}}
        else
          {:halt, {:error, {:non_disposable_fixture_rejected, host_path}}}
        end
      end)

    case contents do
      {:ok, map} ->
        case evaluator.(map) do
          {:pass, msg} -> %{status: :passed, exit_code: 0, stdout: msg, stderr: ""}
          {:fail, msg} -> %{status: :failed, exit_code: 1, stdout: "", stderr: msg}
        end

      {:error, reason} ->
        %{status: :error, exit_code: nil, stdout: "", stderr: inspect(reason), reason: reason}
    end
  end

  # ---------------------------------------------------------------------------
  # Beam.Sandbox.Runner Callbacks
  # ---------------------------------------------------------------------------

  @impl Runner
  def capabilities(_opts \\ []) do
    if not test_env?() do
      {:error, :fake_runner_test_only}
    else
      ensure_initialized()
      {:ok, build_capability_report()}
    end
  end

  @impl Runner
  def preflight(opts \\ []) do
    case capabilities(opts) do
      {:ok, %CapabilityReport{available?: true} = report} -> {:ok, Map.from_struct(report)}
      {:ok, %CapabilityReport{reason: reason}} -> {:error, reason || :linux_isolation_unavailable}
      {:error, reason} -> {:error, reason}
    end
  end

  @impl Runner
  def run_check(%RunSpec{} = spec, opts \\ []) do
    if not test_env?() do
      {:error, :fake_runner_test_only}
    else
      ensure_initialized()
      execution_id = spec.execution_id || generate_execution_id()
      spec = %{spec | execution_id: execution_id}

      with :ok <- validate_spec_offline(spec),
           {:ok, %CapabilityReport{} = report} <- capabilities(opts),
           :ok <- ensure_capable(report) do
        execute_fake_run(spec, report, opts)
      end
    end
  end

  @impl Runner
  def cancel(execution_id, _opts \\ []) when is_binary(execution_id) do
    if not test_env?() do
      {:error, :fake_runner_test_only}
    else
      ensure_initialized()

      case :ets.lookup(@table, {:active, execution_id}) do
        [{{:active, ^execution_id}, pid}] when is_pid(pid) ->
          :ets.insert(@table, {{:cancelled, execution_id}, true})
          send(pid, {:fake_cancel, execution_id})
          :ok

        _ ->
          :ets.insert(@table, {{:cancelled, execution_id}, true})
          :ok
      end
    end
  end

  @impl Runner
  def verify_cleanup(execution_id, _opts \\ []) when is_binary(execution_id) do
    if not test_env?() do
      {:error, :fake_runner_test_only}
    else
      ensure_initialized()

      case :ets.lookup(@table, {:cleanup_receipt, execution_id}) do
        [{{:cleanup_receipt, ^execution_id}, %CleanupReceipt{} = cached}] ->
          {:ok, cached}

        [] ->
          failures =
            case :ets.lookup(@table, :cleanup_failures) do
              [{:cleanup_failures, map}] -> map
              _ -> %{}
            end

          failure_reason =
            cond do
              Map.has_key?(failures, execution_id) ->
                Map.get(failures, execution_id)

              Map.has_key?(failures, :next) ->
                reason = Map.get(failures, :next)
                :ets.insert(@table, {:cleanup_failures, Map.delete(failures, :next)})
                reason

              Map.has_key?(failures, :all) ->
                Map.get(failures, :all)

              true ->
                nil
            end

          receipt =
            if is_nil(failure_reason) do
              %CleanupReceipt{
                execution_id: execution_id,
                cleaned?: true,
                work_dir: "/tmp/fake_sandbox/#{execution_id}",
                work_dir_removed?: true,
                processes_terminated?: true,
                remaining_pids: [],
                cgroup_cleaned?: true,
                reason: nil,
                verified_at: DateTime.utc_now()
              }
            else
              %CleanupReceipt{
                execution_id: execution_id,
                cleaned?: false,
                work_dir: "/tmp/fake_sandbox/#{execution_id}",
                work_dir_removed?: false,
                processes_terminated?: false,
                remaining_pids: [99_999],
                cgroup_cleaned?: false,
                reason: failure_reason,
                verified_at: DateTime.utc_now()
              }
            end

          :ets.insert(@table, {{:cleanup_receipt, execution_id}, receipt})
          {:ok, receipt}
      end
    end
  end

  # ---------------------------------------------------------------------------
  # Internal Helpers
  # ---------------------------------------------------------------------------

  defp execute_fake_run(spec, report, opts) do
    execution_id = spec.execution_id
    started_at = DateTime.utc_now()
    started_mono = System.monotonic_time(:millisecond)
    max_output_bytes = get_in(spec.limits || %{}, [:max_output_bytes]) || @default_max_output_bytes
    timeout_ms = Keyword.get(opts, :timeout_ms, (get_in(spec.limits || %{}, [:wall_timeout_sec]) || 120) * 1_000)

    :ets.insert(@table, {{:active, execution_id}, self()})
    active_now = :ets.update_counter(@table, :active_count, {2, 1}, {:active_count, 0})
    :ets.update_counter(@table, :total_runs, {2, 1}, {:total_runs, 0})
    update_peak(active_now)

    try do
      outcome_spec = resolve_outcome(spec)
      eval_result = evaluate_outcome(outcome_spec, spec, execution_id, timeout_ms)

      case eval_result do
        {:error, reason} ->
          record_history(spec, :error, reason)
          {:error, reason}

        {:ok, map} ->
          stdout_r = Redactor.redact_and_truncate(to_string(Map.get(map, :stdout, "")), max_output_bytes)
          stderr_r = Redactor.redact_and_truncate(to_string(Map.get(map, :stderr, "")), max_output_bytes)
          {:ok, receipt} = verify_cleanup(execution_id, opts)

          result = %RunResult{
            execution_id: execution_id,
            status: Map.get(map, :status, :passed),
            exit_code: Map.get(map, :exit_code),
            stdout: stdout_r.content,
            stderr: stderr_r.content,
            stdout_truncated: stdout_r.was_truncated,
            stderr_truncated: stderr_r.was_truncated,
            duration_ms: max(System.monotonic_time(:millisecond) - started_mono, 0),
            cleanup_receipt: receipt,
            reason: Map.get(map, :reason),
            runner: __MODULE__,
            profile: @profile,
            environment_digest: report.environment_digest,
            started_at: started_at,
            finished_at: DateTime.utc_now(),
            metadata: Map.get(map, :metadata, %{})
          }

          record_history(spec, result.status, result.reason)
          {:ok, result}
      end
    after
      :ets.delete(@table, {:active, execution_id})
      :ets.update_counter(@table, :active_count, {2, -1, 0, 0}, {:active_count, 0})
    end
  end

  defp evaluate_outcome(fun, spec, execution_id, timeout_ms) when is_function(fun, 1) do
    evaluate_outcome(fun.(spec), spec, execution_id, timeout_ms)
  end

  defp evaluate_outcome(:crash, _spec, _execution_id, _timeout_ms) do
    raise RuntimeError, message: "simulated fake runner crash"
  end

  defp evaluate_outcome({:error, reason}, _spec, _execution_id, _timeout_ms) do
    {:error, reason}
  end

  defp evaluate_outcome(:hang, _spec, execution_id, timeout_ms) do
    case wait_interruptible(execution_id, timeout_ms) do
      :cancelled ->
        {:ok, %{status: :cancelled, exit_code: nil, stdout: "", stderr: "", reason: :cancelled}}

      :timed_out ->
        {:ok, %{status: :timed_out, exit_code: nil, stdout: "", stderr: "", reason: :timed_out}}
    end
  end

  defp evaluate_outcome({:sleep, delay_ms, inner}, spec, execution_id, timeout_ms)
       when is_integer(delay_ms) and delay_ms >= 0 do
    wait_ms = min(delay_ms, timeout_ms)

    case wait_interruptible(execution_id, wait_ms) do
      :cancelled ->
        {:ok, %{status: :cancelled, exit_code: nil, stdout: "", stderr: "", reason: :cancelled}}

      :timed_out when delay_ms > timeout_ms ->
        {:ok, %{status: :timed_out, exit_code: nil, stdout: "", stderr: "", reason: :timed_out}}

      :timed_out ->
        evaluate_outcome(inner, spec, execution_id, max(timeout_ms - wait_ms, 0))
    end
  end

  defp evaluate_outcome(map, spec, execution_id, timeout_ms) when is_map(map) do
    delay_ms = Map.get(map, :delay_ms, 0)

    if is_integer(delay_ms) and delay_ms > 0 do
      evaluate_outcome({:sleep, delay_ms, Map.delete(map, :delay_ms)}, spec, execution_id, timeout_ms)
    else
      if cancelled?(execution_id) do
        {:ok, %{status: :cancelled, exit_code: nil, stdout: "", stderr: "", reason: :cancelled}}
      else
        {:ok, map}
      end
    end
  end

  defp wait_interruptible(execution_id, duration_ms) do
    if cancelled?(execution_id) do
      :cancelled
    else
      receive do
        {:fake_cancel, ^execution_id} -> :cancelled
      after
        duration_ms -> :timed_out
      end
    end
  end

  defp cancelled?(execution_id) do
    match?([{{:cancelled, ^execution_id}, true}], :ets.lookup(@table, {:cancelled, execution_id}))
  end

  defp resolve_outcome(%RunSpec{} = spec) do
    scripts =
      case :ets.lookup(@table, :scripts) do
        [{:scripts, list}] -> list
        _ -> []
      end

    case Enum.find(scripts, fn {matcher, _outcome} -> matches?(matcher, spec) end) do
      {_matcher, outcome} ->
        outcome

      nil ->
        case :ets.lookup(@table, :default_outcome) do
          [{:default_outcome, outcome}] -> outcome
          _ -> %{status: :passed, exit_code: 0, stdout: "ok\n", stderr: ""}
        end
    end
  end

  defp matches?(:any, _spec), do: true
  defp matches?(check_name, %RunSpec{check_name: check_name}) when is_binary(check_name), do: true

  defp matches?({check_name, commit_sha}, %RunSpec{check_name: check_name, commit_sha: commit_sha}),
    do: true

  defp matches?(pred, %RunSpec{} = spec) when is_function(pred, 1), do: pred.(spec) == true
  defp matches?(_, _), do: false

  defp build_capability_report do
    default_digest =
      :crypto.hash(:sha256, Jason.encode!(%{runner: inspect(__MODULE__), profile: @profile}))
      |> Base.encode16(case: :lower)

    base = %CapabilityReport{
      runner: __MODULE__,
      available?: true,
      status: :ok,
      profile: @profile,
      host_os: "test/fake_linux",
      host_fallback_allowed: false,
      docker_excluded: true,
      bwrap_version: "bubblewrap 0.9.0 (fake)",
      ex_sandbox_version: ex_sandbox_version(),
      hardening_tier: "fake_test_confinement; network layer offline",
      userns_ok: true,
      netns_ok: true,
      cgroup_v2_ok: true,
      ex_sandbox_capabilities: [
        %{name: :filesystem_confinement, available?: true, detail: nil},
        %{name: :resource_limits, available?: true, detail: nil},
        %{name: :memory_cap, available?: true, detail: nil},
        %{name: :cpu_cap, available?: true, detail: nil}
      ],
      environment_digest: default_digest,
      reason: nil,
      message: "Test FakeRunner active (host execution still prohibited)",
      checked_at: DateTime.utc_now()
    }

    case :ets.lookup(@table, :capability_override) do
      [{:capability_override, nil}] ->
        base

      [{:capability_override, %CapabilityReport{} = rep}] ->
        %{rep | host_fallback_allowed: false, docker_excluded: true}

      [{:capability_override, overrides}] when is_list(overrides) ->
        struct(base, overrides)
        |> Map.put(:host_fallback_allowed, false)
        |> Map.put(:docker_excluded, true)

      [{:capability_override, overrides}] when is_map(overrides) ->
        struct(base, overrides)
        |> Map.put(:host_fallback_allowed, false)
        |> Map.put(:docker_excluded, true)

      _ ->
        base
    end
  end

  defp validate_spec_offline(%RunSpec{profile: profile, network: network}) do
    cond do
      String.contains?(String.downcase(to_string(profile || "")), "docker") ->
        {:error, :docker_explicitly_excluded}

      network not in [nil, :none] ->
        {:error, :non_offline_network_prohibited}

      true ->
        :ok
    end
  end

  defp ensure_capable(%CapabilityReport{available?: true}), do: :ok
  defp ensure_capable(%CapabilityReport{reason: reason}), do: {:error, reason || :linux_isolation_unavailable}

  defp update_peak(current) do
    peak = lookup_int(:peak_concurrent, 0)

    if current > peak do
      :ets.insert(@table, {:peak_concurrent, current})
    end

    :ok
  end

  defp record_history(spec, status, reason) do
    entry = %{
      execution_id: spec.execution_id,
      check_name: spec.check_name,
      commit_sha: spec.commit_sha,
      status: status,
      reason: reason,
      recorded_at: DateTime.utc_now()
    }

    existing =
      case :ets.lookup(@table, :history) do
        [{:history, list}] -> list
        _ -> []
      end

    :ets.insert(@table, {:history, [entry | existing]})
    :ok
  end

  defp lookup_int(key, default) do
    case :ets.lookup(@table, key) do
      [{^key, val}] when is_integer(val) -> val
      _ -> default
    end
  end

  defp test_env? do
    Code.ensure_loaded?(Mix) and function_exported?(Mix, :env, 0) and apply(Mix, :env, []) == :test
  end

  defp ex_sandbox_version do
    case Application.spec(:ex_sandbox, :vsn) do
      vsn when is_list(vsn) -> List.to_string(vsn)
      _ -> nil
    end
  end

  defp generate_execution_id do
    "fake_sbx_#{System.unique_integer([:positive, :monotonic])}"
  end

  defp ensure_initialized do
    ensure_table()

    if :ets.lookup(@table, :active_count) == [] do
      reset()
    end

    :ok
  end

  defp ensure_table do
    case :ets.whereis(@table) do
      :undefined ->
        try do
          :ets.new(@table, [:named_table, :public, :set, read_concurrency: true])
        rescue
          ArgumentError -> @table
        end

      tid ->
        tid
    end
  end
end
