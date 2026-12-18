defmodule Beam.Workflow.LoopGuard do
  @moduledoc """
  Anti-runaway controls for dynamic workflow expansion and investigation loops
  (`IMPLEMENTATION_PLAN.md` §4.3, M5):

  1. Canonical `query_fingerprint` duplicate task rejection.
  2. Subplan depth cap (`max_subplan_depth = 3`) and task fan-out caps
     (`max_tasks_per_revision = 20`, `max_tasks_per_run = 50`).
  3. Zero-new-evidence stall detection (`no_new_evidence_streak >= 2`, max
     attempts, or task deadline) returning concrete, actionable blocker details.
  """

  alias Beam.Schemas.{Task, Validations}
  alias Beam.Workflow.ProposalSchema

  @max_subplan_depth 3
  @max_tasks_per_revision 20
  @max_tasks_per_run 50
  @stall_streak_threshold 2

  @spec max_subplan_depth() :: pos_integer()
  def max_subplan_depth, do: @max_subplan_depth

  @spec max_tasks_per_revision() :: pos_integer()
  def max_tasks_per_revision, do: @max_tasks_per_revision

  @spec max_tasks_per_run() :: pos_integer()
  def max_tasks_per_run, do: @max_tasks_per_run

  @spec stall_streak_threshold() :: pos_integer()
  def stall_streak_threshold, do: @stall_streak_threshold

  @doc """
  Computes the canonical 64-char SHA-256 `query_fingerprint` for `task_spec`.
  """
  @spec query_fingerprint(map()) :: String.t()
  def query_fingerprint(task_spec) when is_map(task_spec) do
    ProposalSchema.query_fingerprint(task_spec)
  end

  @doc """
  Checks whether `task_spec`'s `query_fingerprint` matches any active
  (non-superseded, non-cancelled, non-failed) task in `existing_tasks` or
  already-seen `fingerprints_map`.
  """
  @spec check_duplicate(map(), [Task.t()] | %{optional(String.t()) => map() | Task.t()}) ::
          :ok | {:duplicate, map()}
  def check_duplicate(task_spec, existing_by_fp) when is_map(existing_by_fp) do
    fp = Map.get(task_spec, "query_fingerprint") || query_fingerprint(task_spec)

    case Map.get(existing_by_fp, fp) do
      nil ->
        :ok

      existing ->
        {:duplicate,
         %{
           query_fingerprint: fp,
           proposed_logical_key: Map.get(task_spec, "logical_key") || Map.get(task_spec, "id"),
           existing_task_id: Map.get(existing, :id) || Map.get(existing, "id"),
           existing_logical_key:
             Map.get(existing, :logical_key) || Map.get(existing, "logical_key")
         }}
    end
  end

  def check_duplicate(task_spec, existing_tasks) when is_list(existing_tasks) do
    index = build_active_fingerprint_index(existing_tasks)
    check_duplicate(task_spec, index)
  end

  @doc """
  Indexes active (`status not in ["superseded", "cancelled", "failed"]`) tasks
  by `query_fingerprint`.
  """
  @spec build_active_fingerprint_index([Task.t() | map()]) :: %{
          optional(String.t()) => Task.t() | map()
        }
  def build_active_fingerprint_index(tasks) when is_list(tasks) do
    tasks
    |> Enum.reject(fn t ->
      status = Map.get(t, :status) || Map.get(t, "status")
      status in ["superseded", "cancelled", "failed"]
    end)
    |> Map.new(fn t ->
      fp = Map.get(t, :query_fingerprint) || Map.get(t, "query_fingerprint")
      {fp, t}
    end)
  end

  @doc """
  Enforces subplan depth cap (`<= 3` by default).
  """
  @spec check_depth(non_neg_integer(), keyword()) :: :ok | {:error, map()}
  def check_depth(depth, opts \\ []) when is_integer(depth) and depth >= 0 do
    max_depth = Keyword.get(opts, :max_subplan_depth, @max_subplan_depth)

    if depth <= max_depth do
      :ok
    else
      {:error,
       %{
         code: :max_subplan_depth_exceeded,
         reason: "Subplan depth #{depth} exceeds maximum allowed depth #{max_depth}",
         details: %{depth: depth, max_subplan_depth: max_depth}
       }}
    end
  end

  @doc """
  Enforces per-revision and per-run task fan-out caps.
  """
  @spec check_fanout(non_neg_integer(), non_neg_integer(), keyword()) :: :ok | {:error, map()}
  def check_fanout(new_task_count, existing_active_count, opts \\ []) do
    max_per_rev = Keyword.get(opts, :max_tasks_per_revision, @max_tasks_per_revision)
    max_per_run = Keyword.get(opts, :max_tasks_per_run, @max_tasks_per_run)

    cond do
      new_task_count > max_per_rev ->
        {:error,
         %{
           code: :max_tasks_per_revision_exceeded,
           reason:
             "Revision proposes #{new_task_count} tasks, exceeding cap of #{max_per_rev} per revision",
           details: %{proposed: new_task_count, max_tasks_per_revision: max_per_rev}
         }}

      existing_active_count + new_task_count > max_per_run ->
        {:error,
         %{
           code: :max_tasks_per_run_exceeded,
           reason:
             "Total active tasks (#{existing_active_count + new_task_count}) would exceed run cap of #{max_per_run}",
           details: %{
             existing_active: existing_active_count,
             proposed: new_task_count,
             max_tasks_per_run: max_per_run
           }
         }}

      true ->
        :ok
    end
  end

  @doc """
  Evaluates an investigation attempt's evidence yield against the stall
  threshold (`no_new_evidence_streak >= 2`), `max_attempts`, and `deadline_at`.

  Returns:
  - `{:continue, %{no_new_evidence_streak: non_neg_integer()}}`
  - `{:stalled, %{reason: atom(), no_new_evidence_streak: non_neg_integer(), blocker_summary: String.t(), next_steps: [String.t()]}}`
  """
  @spec evaluate_stall(Task.t() | map(), non_neg_integer(), keyword()) ::
          {:continue, map()} | {:stalled, map()}
  def evaluate_stall(task, new_evidence_count, opts \\ [])
      when is_map(task) and is_integer(new_evidence_count) and new_evidence_count >= 0 do
    threshold = Keyword.get(opts, :stall_streak_threshold, @stall_streak_threshold)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    current_streak =
      Map.get(task, :no_new_evidence_streak) || Map.get(task, "no_new_evidence_streak") || 0

    attempt_count = Map.get(task, :attempt_count) || Map.get(task, "attempt_count") || 0
    max_attempts = Map.get(task, :max_attempts) || Map.get(task, "max_attempts") || 3
    deadline_at = Map.get(task, :deadline_at) || Map.get(task, "deadline_at")
    logical_key = Map.get(task, :logical_key) || Map.get(task, "logical_key") || "task"
    objective = Map.get(task, :objective) || Map.get(task, "objective") || logical_key

    next_streak = if new_evidence_count > 0, do: 0, else: current_streak + 1
    deadline_exceeded? = deadline_passed?(deadline_at, now_utc)

    cond do
      next_streak >= threshold ->
        {:stalled,
         %{
           reason: :no_new_evidence_streak,
           no_new_evidence_streak: next_streak,
           blocker_summary:
             "Investigation `#{logical_key}` stalled after #{next_streak} consecutive attempts yielded zero new verified evidence for: #{objective}",
           next_steps: [
             "Attach a newer sanitized snapshot or missing telemetry artifact to the run",
             "Approve a narrow read-only connector file fetch if required facts live in an external repository",
             "Queue a focused operator correction narrowing the investigation scope or marking the item accepted_unknown"
           ]
         }}

      deadline_exceeded? ->
        {:stalled,
         %{
           reason: :deadline_exceeded,
           no_new_evidence_streak: next_streak,
           blocker_summary:
             "Task `#{logical_key}` reached its execution deadline before producing confirmed evidence.",
           next_steps: [
             "Review partial findings recorded so far",
             "Create a narrower follow-up task with an explicit input snapshot or extend the deadline"
           ]
         }}

      attempt_count >= max_attempts and new_evidence_count == 0 ->
        {:stalled,
         %{
           reason: :max_attempts_reached,
           no_new_evidence_streak: next_streak,
           blocker_summary:
             "Task `#{logical_key}` exhausted all #{max_attempts} allowed attempts without producing confirmed evidence.",
           next_steps: [
             "Inspect recorded attempt errors and partial findings",
             "Supply missing source data or queue an operator correction"
           ]
         }}

      true ->
        {:continue, %{no_new_evidence_streak: next_streak}}
    end
  end

  @doc """
  Checks whether a task is already in a runaway/stalled state before spawning
  new child tasks or retries.
  """
  @spec check_task_runaway(Task.t() | map(), keyword()) :: :ok | {:stalled, map()}
  def check_task_runaway(task, opts \\ []) when is_map(task) do
    threshold = Keyword.get(opts, :stall_streak_threshold, @stall_streak_threshold)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    streak =
      Map.get(task, :no_new_evidence_streak) || Map.get(task, "no_new_evidence_streak") || 0

    attempt_count = Map.get(task, :attempt_count) || Map.get(task, "attempt_count") || 0
    max_attempts = Map.get(task, :max_attempts) || Map.get(task, "max_attempts") || 3
    deadline_at = Map.get(task, :deadline_at) || Map.get(task, "deadline_at")
    logical_key = Map.get(task, :logical_key) || Map.get(task, "logical_key") || "task"

    cond do
      streak >= threshold ->
        {:stalled,
         %{
           reason: :no_new_evidence_streak,
           no_new_evidence_streak: streak,
           blocker_summary:
             "Stopped spawning further work for `#{logical_key}`: no_new_evidence_streak=#{streak} reached stall limit (#{threshold}).",
           next_steps: [
             "Attach an updated local snapshot or authorize a scoped read-only connector read",
             "Queue an operator correction to redirect or close this branch"
           ]
         }}

      attempt_count >= max_attempts ->
        {:stalled,
         %{
           reason: :max_attempts_reached,
           no_new_evidence_streak: streak,
           blocker_summary:
             "Stopped retrying `#{logical_key}`: attempt_count=#{attempt_count} reached max_attempts=#{max_attempts}.",
           next_steps: ["Inspect attempt error summaries and queue a corrected plan revision"]
         }}

      deadline_passed?(deadline_at, now_utc) ->
        {:stalled,
         %{
           reason: :deadline_exceeded,
           no_new_evidence_streak: streak,
           blocker_summary: "Stopped `#{logical_key}`: task deadline exceeded.",
           next_steps: ["Review partial findings and start a narrower follow-up if needed"]
         }}

      true ->
        :ok
    end
  end

  defp deadline_passed?(%DateTime{} = dl, %DateTime{} = now) do
    DateTime.compare(now, dl) != :lt
  end

  defp deadline_passed?(iso, %DateTime{} = now) when is_binary(iso) do
    case Validations.parse_utc_datetime(iso) do
      {:ok, %DateTime{} = dl} -> DateTime.compare(now, dl) != :lt
      _ -> false
    end
  end

  defp deadline_passed?(_, _), do: false
end
