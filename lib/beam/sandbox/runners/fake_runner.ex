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
  alias Beam.Sandbox.Runner
  alias Beam.Sandbox.Runner.CapabilityReport
  alias Beam.Sandbox.Runner.RunSpec
  @behaviour Beam.Sandbox.Runner

  @doc """
  Resets all scripted outcomes, capability overrides, concurrency stats,
  execution history, and cleanup-failure injections.
  """
  @spec reset() :: :ok
  defdelegate reset(), to: Beam.Sandbox.Runners.FakeRunner.Scenarios

  @doc """
  Overrides the `CapabilityReport` returned by `capabilities/1` (pass a
  `%CapabilityReport{}`, a keyword list / map of overrides, or `nil` to restore
  the healthy default).
  """
  @spec set_capabilities(CapabilityReport.t() | map() | keyword() | nil) :: :ok
  defdelegate set_capabilities(override), to: Beam.Sandbox.Runners.FakeRunner.Scenarios

  @doc """
  Sets the default outcome used when no specific script matcher matches a
  `RunSpec`.
  """
  @spec set_default_outcome(term()) :: :ok
  defdelegate set_default_outcome(outcome), to: Beam.Sandbox.Runners.FakeRunner.Scenarios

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
  defdelegate script_outcome(matcher, outcome), to: Beam.Sandbox.Runners.FakeRunner.Scenarios

  @doc """
  Injects a cleanup verification failure for `execution_id` (or `:all` /
  `:next`).
  """
  @spec inject_cleanup_failure(String.t() | :all | :next, term()) :: :ok
  defdelegate inject_cleanup_failure(target, reason \\ :work_dir_locked),
    to: Beam.Sandbox.Runners.FakeRunner.Scenarios

  @doc """
  Clears all injected cleanup failures.
  """
  @spec clear_cleanup_failures() :: :ok
  defdelegate clear_cleanup_failures(), to: Beam.Sandbox.Runners.FakeRunner.Scenarios

  @doc """
  Returns concurrency and invocation counters (`active_count`, `peak_concurrent`,
  `total_runs`).
  """
  @spec stats() :: %{
          active_count: non_neg_integer(),
          peak_concurrent: non_neg_integer(),
          total_runs: non_neg_integer()
        }
  defdelegate stats(), to: Beam.Sandbox.Runners.FakeRunner.Scenarios

  @doc """
  Returns recorded execution history entries (oldest first).
  """
  @spec history() :: [map()]
  defdelegate history(), to: Beam.Sandbox.Runners.FakeRunner.Scenarios

  @doc """
  Controlled deterministic fixture-file check evaluator for test hooks.

  Reads ONLY disposable files inside `System.tmp_dir!/0` and runs an explicit
  Elixir assertion function `evaluator.(file_contents_map)` without ever
  spawning host OS shell commands.
  """
  @spec evaluate_disposable_fixtures(RunSpec.t(), (map() -> {:pass | :fail, String.t()})) ::
          map()
  defdelegate evaluate_disposable_fixtures(spec, evaluator),
    to: Beam.Sandbox.Runners.FakeRunner.Scenarios

  @impl Runner
  defdelegate capabilities(opts \\ []), to: Beam.Sandbox.Runners.FakeRunner.Scenarios

  @impl Runner
  defdelegate preflight(opts \\ []), to: Beam.Sandbox.Runners.FakeRunner.Scenarios

  @impl Runner
  defdelegate run_check(spec, opts \\ []), to: Beam.Sandbox.Runners.FakeRunner.Scenarios

  @impl Runner
  defdelegate cancel(execution_id, opts \\ []), to: Beam.Sandbox.Runners.FakeRunner.Scenarios

  @impl Runner
  defdelegate verify_cleanup(execution_id, opts \\ []),
    to: Beam.Sandbox.Runners.FakeRunner.Scenarios
end
