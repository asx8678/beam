defmodule Beam.Sandbox.Runners.FakeRunner.Store do
  @moduledoc false
  alias Beam.Sandbox.Runners.FakeRunner.Scenarios
  alias Beam.Sandbox.Runner.CapabilityReport
  alias Beam.Sandbox.Runner.RunSpec
  @table :beam_fake_runner_state
  @profile "ex_sandbox_bwrap_offline"

  def build_capability_report do
    default_digest =
      :crypto.hash(
        :sha256,
        Jason.encode!(%{runner: inspect(Beam.Sandbox.Runners.FakeRunner), profile: @profile})
      )
      |> Base.encode16(case: :lower)

    base = %CapabilityReport{
      runner: Beam.Sandbox.Runners.FakeRunner,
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

  def validate_spec_offline(%RunSpec{profile: profile, network: network}) do
    cond do
      String.contains?(String.downcase(to_string(profile || "")), "docker") ->
        {:error, :docker_explicitly_excluded}

      network not in [nil, :none] ->
        {:error, :non_offline_network_prohibited}

      true ->
        :ok
    end
  end

  def ensure_capable(%CapabilityReport{available?: true}), do: :ok

  def ensure_capable(%CapabilityReport{reason: reason}),
    do: {:error, reason || :linux_isolation_unavailable}

  def update_peak(current) do
    peak = lookup_int(:peak_concurrent, 0)

    if current > peak do
      :ets.insert(@table, {:peak_concurrent, current})
    end

    :ok
  end

  def record_history(spec, status, reason) do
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

  def lookup_int(key, default) do
    case :ets.lookup(@table, key) do
      [{^key, val}] when is_integer(val) -> val
      _ -> default
    end
  end

  def test_env? do
    Code.ensure_loaded?(Mix) and function_exported?(Mix, :env, 0) and
      apply(Mix, :env, []) == :test
  end

  defp ex_sandbox_version do
    case Application.spec(:ex_sandbox, :vsn) do
      vsn when is_list(vsn) -> List.to_string(vsn)
      _ -> nil
    end
  end

  def generate_execution_id do
    "fake_sbx_#{System.unique_integer([:positive, :monotonic])}"
  end

  def ensure_initialized do
    ensure_table()

    if :ets.lookup(@table, :active_count) == [] do
      Scenarios.reset()
    end

    :ok
  end

  def ensure_table do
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
