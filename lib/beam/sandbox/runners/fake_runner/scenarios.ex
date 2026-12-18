defmodule Beam.Sandbox.Runners.FakeRunner.Scenarios do
  @moduledoc false
  alias Beam.Sandbox.Runners.FakeRunner.Store
  alias Beam.Redactor
  alias Beam.Sandbox.Runner.CapabilityReport
  alias Beam.Sandbox.Runner.CleanupReceipt
  alias Beam.Sandbox.Runner.RunResult
  alias Beam.Sandbox.Runner.RunSpec
  @table :beam_fake_runner_state
  @profile "ex_sandbox_bwrap_offline"
  @default_max_output_bytes 262_144

  # ---------------------------------------------------------------------------
  # Test Control & Inspection API
  # ---------------------------------------------------------------------------

  def reset do
    Store.ensure_table()
    :ets.delete_all_objects(@table)
    :ets.insert(@table, {:active_count, 0})
    :ets.insert(@table, {:peak_concurrent, 0})
    :ets.insert(@table, {:total_runs, 0})
    :ets.insert(@table, {:scripts, []})

    :ets.insert(
      @table,
      {:default_outcome, %{status: :passed, exit_code: 0, stdout: "ok\n", stderr: ""}}
    )

    :ets.insert(@table, {:capability_override, nil})
    :ets.insert(@table, {:cleanup_failures, %{}})
    :ets.insert(@table, {:history, []})
    :ok
  end

  def set_capabilities(override) do
    Store.ensure_initialized()
    :ets.insert(@table, {:capability_override, override})
    :ok
  end

  def set_default_outcome(outcome) do
    Store.ensure_initialized()
    :ets.insert(@table, {:default_outcome, outcome})
    :ok
  end

  def script_outcome(matcher, outcome) do
    Store.ensure_initialized()

    existing =
      case :ets.lookup(@table, :scripts) do
        [{:scripts, list}] -> list
        _ -> []
      end

    :ets.insert(@table, {:scripts, [{matcher, outcome} | existing]})
    :ok
  end

  def inject_cleanup_failure(target, reason \\ :work_dir_locked) do
    Store.ensure_initialized()

    current =
      case :ets.lookup(@table, :cleanup_failures) do
        [{:cleanup_failures, map}] -> map
        _ -> %{}
      end

    :ets.insert(@table, {:cleanup_failures, Map.put(current, target, reason)})
    :ok
  end

  def clear_cleanup_failures do
    Store.ensure_initialized()
    :ets.insert(@table, {:cleanup_failures, %{}})
    :ok
  end

  def stats do
    Store.ensure_initialized()

    %{
      active_count: Store.lookup_int(:active_count, 0),
      peak_concurrent: Store.lookup_int(:peak_concurrent, 0),
      total_runs: Store.lookup_int(:total_runs, 0)
    }
  end

  def history do
    Store.ensure_initialized()

    case :ets.lookup(@table, :history) do
      [{:history, entries}] -> Enum.reverse(entries)
      _ -> []
    end
  end

  def evaluate_disposable_fixtures(%RunSpec{} = spec, evaluator)
      when is_function(evaluator, 1) do
    tmp_root = Path.expand(System.tmp_dir!())

    contents =
      Enum.reduce_while(spec.fixtures || [], {:ok, %{}}, fn fixture, {:ok, acc} ->
        host_path =
          Path.expand(Map.get(fixture, :host_path) || Map.get(fixture, "host_path") || "")

        mount_as = Map.get(fixture, :mount_as) || Map.get(fixture, "mount_as") || host_path

        if String.starts_with?(host_path, tmp_root <> "/") and
             match?({:ok, %File.Stat{type: :regular}}, File.lstat(host_path)) do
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

  def capabilities(_opts \\ []) do
    if not Store.test_env?() do
      {:error, :fake_runner_test_only}
    else
      Store.ensure_initialized()
      {:ok, Store.build_capability_report()}
    end
  end

  def preflight(opts \\ []) do
    case capabilities(opts) do
      {:ok, %CapabilityReport{available?: true} = report} -> {:ok, Map.from_struct(report)}
      {:ok, %CapabilityReport{reason: reason}} -> {:error, reason || :linux_isolation_unavailable}
      {:error, reason} -> {:error, reason}
    end
  end

  def run_check(%RunSpec{} = spec, opts \\ []) do
    if not Store.test_env?() do
      {:error, :fake_runner_test_only}
    else
      Store.ensure_initialized()

      execution_id =
        spec.execution_id || Store.generate_execution_id()

      spec = %{spec | execution_id: execution_id}

      with :ok <- Store.validate_spec_offline(spec),
           {:ok, %CapabilityReport{} = report} <- capabilities(opts),
           :ok <- Store.ensure_capable(report) do
        execute_fake_run(spec, report, opts)
      end
    end
  end

  def cancel(execution_id, _opts \\ []) when is_binary(execution_id) do
    if not Store.test_env?() do
      {:error, :fake_runner_test_only}
    else
      Store.ensure_initialized()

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

  def verify_cleanup(execution_id, _opts \\ []) when is_binary(execution_id) do
    if not Store.test_env?() do
      {:error, :fake_runner_test_only}
    else
      Store.ensure_initialized()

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

    max_output_bytes =
      get_in(spec.limits || %{}, [:max_output_bytes]) || @default_max_output_bytes

    timeout_ms =
      Keyword.get(
        opts,
        :timeout_ms,
        (get_in(spec.limits || %{}, [:wall_timeout_sec]) || 120) * 1_000
      )

    :ets.insert(@table, {{:active, execution_id}, self()})
    active_now = :ets.update_counter(@table, :active_count, {2, 1}, {:active_count, 0})
    :ets.update_counter(@table, :total_runs, {2, 1}, {:total_runs, 0})
    Store.update_peak(active_now)

    try do
      outcome_spec = resolve_outcome(spec)
      eval_result = evaluate_outcome(outcome_spec, spec, execution_id, timeout_ms)

      case eval_result do
        {:error, reason} ->
          Store.record_history(spec, :error, reason)
          {:error, reason}

        {:ok, map} ->
          stdout_r =
            Redactor.redact_and_truncate(to_string(Map.get(map, :stdout, "")), max_output_bytes)

          stderr_r =
            Redactor.redact_and_truncate(to_string(Map.get(map, :stderr, "")), max_output_bytes)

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
            runner: Beam.Sandbox.Runners.FakeRunner,
            profile: @profile,
            environment_digest: report.environment_digest,
            started_at: started_at,
            finished_at: DateTime.utc_now(),
            metadata: Map.get(map, :metadata, %{})
          }

          Store.record_history(spec, result.status, result.reason)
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
      evaluate_outcome(
        {:sleep, delay_ms, Map.delete(map, :delay_ms)},
        spec,
        execution_id,
        timeout_ms
      )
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
end
