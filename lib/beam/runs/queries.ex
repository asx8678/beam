defmodule Beam.Runs.Queries do
  @moduledoc false
  alias Beam.Runs.Persistence
  import Ecto.Query
  alias Beam.Budget
  alias Beam.Events
  alias Beam.Repo
  alias Beam.Schemas.EvidenceItem
  alias Beam.Schemas.ExternalAction
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.PlanRevision
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.RunEvent
  alias Beam.Schemas.Task
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.TaskDependency
  @active_statuses Run.active_statuses()

  def get_run(run_id, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)

    Persistence.with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      repo.get(Run, run_id)
    end)
  end

  def get_run!(run_id, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)

    Persistence.with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      repo.get!(Run, run_id)
    end)
  end

  def get_run_state(run_id, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)

    Persistence.with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      case repo.get(Run, run_id) do
        nil ->
          {:error, :run_not_found}

        %Run{} = run ->
          project = repo.get!(Project, run.project_id)

          tasks =
            Task
            |> where([t], t.run_id == ^run_id)
            |> order_by([t], asc: t.priority, asc: t.inserted_at)
            |> repo.all()

          dependencies =
            TaskDependency
            |> where([d], d.run_id == ^run_id)
            |> repo.all()

          attempts =
            TaskAttempt
            |> where([a], a.run_id == ^run_id)
            |> order_by([a], asc: a.started_at)
            |> repo.all()

          evidence_items =
            EvidenceItem
            |> where([e], e.run_id == ^run_id)
            |> order_by([e], asc: e.created_at)
            |> repo.all()

          pending_decisions =
            PendingDecision
            |> where([d], d.run_id == ^run_id)
            |> order_by([d], desc: d.inserted_at)
            |> repo.all()

          plan_revisions =
            PlanRevision
            |> where([p], p.run_id == ^run_id)
            |> order_by([p], asc: p.created_at)
            |> repo.all()

          external_actions =
            ExternalAction
            |> where([ea], ea.run_id == ^run_id)
            |> order_by([ea], desc: ea.inserted_at)
            |> repo.all()

          event_limit = Keyword.get(opts, :event_limit, 200)

          recent_events =
            RunEvent
            |> where([e], e.run_id == ^run_id)
            |> order_by([e], desc: e.seq)
            |> limit(^event_limit)
            |> repo.all()

          critical_event_types = [
            "local_branch_delivered",
            "path_reservation_violation",
            "reproducer_tampered",
            "draft_pr_published"
          ]

          critical_events =
            RunEvent
            |> where([e], e.run_id == ^run_id and e.event_type in ^critical_event_types)
            |> order_by([e], asc: e.seq)
            |> repo.all()

          events =
            (recent_events ++ critical_events)
            |> Enum.uniq_by(& &1.id)
            |> Enum.sort_by(& &1.seq)

          {:ok, budget_summary} = Budget.summary(run_id, repo: repo)

          {:ok,
           %{
             run: run,
             project: project,
             tasks: tasks,
             dependencies: dependencies,
             attempts: attempts,
             evidence_items: evidence_items,
             pending_decisions: pending_decisions,
             plan_revisions: plan_revisions,
             external_actions: external_actions,
             budget_summary: budget_summary,
             events: events,
             last_event_seq: run.last_event_seq
           }}
      end
    end)
  end

  def get_run_snapshot(run_id, opts \\ []) when is_binary(run_id) do
    case get_run_state(run_id, opts) do
      {:ok, snapshot} -> {:ok, {snapshot, snapshot.last_event_seq}}
      {:error, reason} -> {:error, reason}
    end
  end

  def list_events_since(run_id, after_seq \\ 0, limit \\ 200, opts \\ []) do
    Events.list_events_since(run_id, after_seq, limit, opts)
  end

  def list_runs(opts \\ []) do
    repo = Keyword.get(opts, :repo, Repo)

    Persistence.with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      Run
      |> Persistence.maybe_filter_eq(:project_id, Keyword.get(opts, :project_id))
      |> Persistence.maybe_filter_eq(:status, Keyword.get(opts, :status))
      |> Persistence.maybe_filter_eq(:risk_category, Keyword.get(opts, :risk_category))
      |> Persistence.maybe_filter_eq(:mode, Keyword.get(opts, :mode))
      |> order_by([r], desc: r.inserted_at)
      |> Persistence.maybe_limit(Keyword.get(opts, :limit))
      |> repo.all()
    end)
  end

  def get_active_run(opts \\ []) do
    repo = Keyword.get(opts, :repo, Repo)

    Persistence.with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      case repo.query(
             "SELECT owner_run_id FROM resource_locks WHERE lock_name = 'active_run_slot'",
             []
           ) do
        {:ok, %{rows: [[owner_id]]}} when is_binary(owner_id) ->
          case repo.get(Run, owner_id) do
            %Run{status: status} = run when status in @active_statuses -> run
            _ -> Persistence.find_any_active_run(repo)
          end

        _ ->
          Persistence.find_any_active_run(repo)
      end
    end)
  end
end
