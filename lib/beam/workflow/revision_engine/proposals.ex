defmodule Beam.Workflow.RevisionEngine.Proposals do
  @moduledoc false
  alias Beam.Workflow.RevisionEngine.Completion
  alias Beam.Workflow.RevisionEngine.RevisionContext
  alias Beam.Workflow.RevisionEngine.Revisions
  import Ecto.Query
  alias Beam.Events
  alias Beam.Repo
  alias Beam.Schemas.PlanRevision
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Task
  alias Beam.Schemas.TaskDependency
  alias Beam.Schemas.Validations
  alias Beam.Workflow.Validator

  def apply_proposal(run_id, raw_proposal, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    RevisionContext.with_optional_dynamic_repo(
      repo,
      Keyword.get(opts, :dynamic_repo),
      fn ->
        now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
        now_iso = Validations.iso8601_usec(now_utc)
        planner_model = opts |> Keyword.get(:planner_model, "haiku_max") |> to_string()

        default_effort =
          RevisionContext.default_effort_for_planner(planner_model)

        planner_effort = opts |> Keyword.get(:planner_effort, default_effort) |> to_string()
        actor = opts |> Keyword.get(:actor, planner_model) |> to_string()

        # Probe Sandbox.Runner capabilities strictly OUTSIDE SQLite BEGIN IMMEDIATE
        # whenever the proposal evaluates sandbox policies and no pre-probed report was passed.
        preprobed_caps =
          Keyword.get(opts, :runner_capabilities) ||
            Keyword.get(Keyword.get(opts, :validator_opts, []), :runner_capabilities) ||
            RevisionContext.maybe_probe_runner_capabilities_outside_tx(
              raw_proposal,
              opts
            )

        tx_res =
          RevisionContext.run_in_immediate_tx(repo, fn ->
            case repo.get(Run, run_id) do
              nil ->
                {:error, :run_not_found}

              %Run{} = run ->
                project = repo.get!(Project, run.project_id)

                tasks =
                  Task
                  |> where([t], t.run_id == ^run_id)
                  |> order_by([t], asc: t.inserted_at)
                  |> repo.all()

                deps =
                  TaskDependency
                  |> where([d], d.run_id == ^run_id)
                  |> repo.all()

                val_opts =
                  opts
                  |> Keyword.get(:validator_opts, [])
                  |> Keyword.put_new(:now_utc, now_utc)
                  |> RevisionContext.maybe_put_kw(
                    :runner_capabilities,
                    preprobed_caps
                  )

                state = %{run: run, project: project, tasks: tasks, dependencies: deps}

                case Validator.validate(raw_proposal, state, val_opts) do
                  {:error, err} ->
                    persist_rejected_revision(
                      repo,
                      run,
                      raw_proposal,
                      err,
                      planner_model,
                      planner_effort,
                      actor,
                      now_utc,
                      opts
                    )

                  {:ok, validated} ->
                    Revisions.persist_accepted_revision(
                      repo,
                      run,
                      project,
                      tasks,
                      validated,
                      planner_model,
                      planner_effort,
                      actor,
                      now_utc,
                      now_iso,
                      opts
                    )
                end
            end
          end)

        case tx_res do
          {:ok, {:accepted, result, events}} ->
            RevisionContext.maybe_broadcast(repo, broadcast?, events)
            {:ok, result}

          {:ok, {:rejected, err, events}} ->
            RevisionContext.maybe_broadcast(repo, broadcast?, events)
            {:error, err}

          {:error, reason} ->
            {:error, reason}
        end
      end
    )
  end

  def record_task_completion(task_id, attempt_id, completion, opts \\ [])
      when is_binary(task_id) and is_binary(attempt_id) and is_map(completion) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    RevisionContext.with_optional_dynamic_repo(
      repo,
      Keyword.get(opts, :dynamic_repo),
      fn ->
        now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
        now_iso = Validations.iso8601_usec(now_utc)
        actor = opts |> Keyword.get(:actor, "worker") |> to_string()

        tx_res =
          RevisionContext.run_in_immediate_tx(repo, fn ->
            Completion.do_record_task_completion(
              repo,
              task_id,
              attempt_id,
              completion,
              actor,
              now_utc,
              now_iso,
              opts
            )
          end)

        case tx_res do
          {:ok, {:late_ignored, attempt, events}} ->
            RevisionContext.maybe_broadcast(repo, broadcast?, events)
            {:ok, :late_ignored, attempt}

          {:ok, {:recorded, result, events}} ->
            RevisionContext.maybe_broadcast(repo, broadcast?, events)
            {:ok, result}

          {:error, reason} ->
            {:error, reason}
        end
      end
    )
  end

  # ---------------------------------------------------------------------------
  # Rejected Revision Persistence
  # ---------------------------------------------------------------------------

  defp persist_rejected_revision(
         repo,
         run,
         raw_proposal,
         err,
         planner_model,
         planner_effort,
         actor,
         now_utc,
         opts
       ) do
    based_on =
      RevisionContext.extract_based_on_revision(
        raw_proposal,
        run.current_plan_revision
      )

    proposal_json = RevisionContext.encode_raw_proposal(raw_proposal)
    kind = RevisionContext.resolve_revision_kind(opts, based_on)

    rev =
      %PlanRevision{}
      |> PlanRevision.changeset(%{
        id: Validations.uuid7(),
        run_id: run.id,
        revision_number: nil,
        based_on_revision: based_on,
        kind: kind,
        planner_model: planner_model,
        planner_effort: planner_effort,
        reason: err.reason,
        requested_workers: 0,
        proposal_json: proposal_json,
        operations_summary_json: "[]",
        budget_reservation_id: Keyword.get(opts, :budget_reservation_id),
        status: "rejected",
        rejection_reason: "#{err.code}: #{err.reason}",
        created_at: now_utc
      })
      |> repo.insert!()

    dup_events =
      if err.code == :duplicate_task_rejected do
        [
          Events.append_event!(
            run.id,
            %{
              event_type: "duplicate_task_rejected",
              entity_type: "plan_revision",
              entity_id: rev.id,
              actor: actor,
              occurred_at: now_utc,
              payload: %{
                plan_revision_id: rev.id,
                duplicates: Map.get(err.details, :duplicates, [])
              }
            },
            repo: repo
          )
        ]
      else
        []
      end

    rej_event =
      Events.append_event!(
        run.id,
        %{
          event_type: "plan_revision_rejected",
          entity_type: "plan_revision",
          entity_id: rev.id,
          actor: actor,
          occurred_at: now_utc,
          payload: %{
            plan_revision_id: rev.id,
            based_on_revision: based_on,
            current_plan_revision: run.current_plan_revision,
            code: to_string(err.code),
            reason: err.reason
          }
        },
        repo: repo
      )

    {:ok, {:rejected, Map.put(err, :plan_revision_id, rev.id), dup_events ++ [rej_event]}}
  end
end
