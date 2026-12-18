defmodule BeamWeb.PermissionsLive.Inbox do
  @moduledoc false

  import Ecto.Query
  import BeamWeb.RunComponents, only: [short_id: 1]
  alias Beam.Approvals
  alias Beam.Events
  alias Beam.Projects
  alias Beam.Repo
  alias Beam.Runs
  alias Beam.Schemas.ExternalAction
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Task
  alias Beam.Schemas.Validations
  alias BeamWeb.NavHooks
  @history_limit 100
  @blocked_limit 100
  use BeamWeb, :html
  import Phoenix.LiveView

  def ensure_subscriptions(socket, run_id) do
    # NavHooks already subscribes connected sockets to Events.approvals_topic/0
    # and Events.runs_index_topic/0; subscribe here only to the scoped run topic.
    if connected?(socket) and is_binary(run_id) do
      topic = Events.run_topic(run_id)

      if MapSet.member?(socket.assigns.subscribed_topics, topic) do
        socket
      else
        Phoenix.PubSub.subscribe(Beam.PubSub, topic)
        assign(socket, :subscribed_topics, MapSet.put(socket.assigns.subscribed_topics, topic))
      end
    else
      socket
    end
  end

  def load_permissions_state(socket, opts \\ []) do
    run_id = socket.assigns.run_id
    sweep_expired? = Keyword.get(opts, :sweep_expired?, true)

    {socket, swept_count} =
      if sweep_expired? do
        sweep_opts =
          [broadcast: connected?(socket)]
          |> then(fn kw ->
            if is_binary(run_id), do: Keyword.put(kw, :run_id, run_id), else: kw
          end)

        case Approvals.expire_stale_decisions(sweep_opts) do
          {:ok, %{count: count, events: [_ | _] = evs}} when count > 0 ->
            last = List.last(evs)
            {assign(socket, :last_reloaded_event_key, {last.run_id, last.seq}), count}

          {:ok, %{count: count}} ->
            {socket, count}

          _ ->
            {socket, 0}
        end
      else
        {socket, 0}
      end

    now_utc = DateTime.utc_now()

    {run, project, run_not_found?} =
      if is_binary(run_id) do
        case Runs.get_run(run_id) do
          %Run{} = found_run ->
            {found_run, Projects.get_project(found_run.project_id), false}

          nil ->
            {nil, nil, true}
        end
      else
        {nil, nil, false}
      end

    {pending_decisions, blocked_decisions, history_decisions} =
      if run_not_found? do
        {[], [], []}
      else
        scope_arg = run_id || :all
        pending_opts = if is_binary(run_id), do: [run_id: run_id], else: []

        pending = Approvals.list_pending(pending_opts)

        blocked =
          PendingDecision
          |> maybe_scope_decisions(scope_arg)
          |> where([d], d.status == "blocked_no_override" or d.policy_outcome == "blocked")
          |> order_by([d], desc: d.inserted_at, desc: d.id)
          |> limit(@blocked_limit)
          |> Repo.all()

        history =
          PendingDecision
          |> maybe_scope_decisions(scope_arg)
          |> where([d], d.status in ["approved_consumed", "denied", "expired", "invalidated"])
          |> order_by(
            [d],
            desc: fragment("COALESCE(?, ?, ?)", d.decided_at, d.updated_at, d.inserted_at),
            desc: d.id
          )
          |> limit(@history_limit)
          |> Repo.all()

        {pending, blocked, history}
      end

    decisions = pending_decisions ++ blocked_decisions ++ history_decisions

    {runs_by_id, projects_by_id, tasks_by_id, external_actions_by_decision_id} =
      load_related_records(decisions)

    request_ids =
      Enum.reduce(pending_decisions, socket.assigns.request_ids, fn d, acc ->
        Map.put_new_lazy(acc, d.id, &Validations.uuid7/0)
      end)

    page_title =
      case {run, project} do
        {%Run{}, %Project{name: name}} -> "Test Permissions · #{name}"
        {%Run{}, _} -> "Test Permissions · #{short_id(run.id)}"
        _ -> "Test Permissions"
      end

    socket =
      socket
      |> assign(:page_title, page_title)
      |> assign(:run, run)
      |> assign(:project, project)
      |> assign(:run_not_found?, run_not_found?)
      |> assign(:pending_decisions, pending_decisions)
      |> assign(:blocked_decisions, blocked_decisions)
      |> assign(:history_decisions, history_decisions)
      |> assign(:runs_by_id, runs_by_id)
      |> assign(:projects_by_id, projects_by_id)
      |> assign(:tasks_by_id, tasks_by_id)
      |> assign(:external_actions_by_decision_id, external_actions_by_decision_id)
      |> assign(:request_ids, request_ids)
      |> assign(:now_utc, now_utc)

    if swept_count > 0 do
      NavHooks.refresh_nav_assigns(socket)
    else
      socket
    end
  end

  defp maybe_scope_decisions(query, :all), do: query

  defp maybe_scope_decisions(query, run_id) when is_binary(run_id),
    do: where(query, [d], d.run_id == ^run_id)

  def pubsub_event_key(%{run_id: run_id, seq: seq}) when is_binary(run_id) and is_integer(seq),
    do: {run_id, seq}

  def pubsub_event_key(_), do: nil

  defp load_related_records([]), do: {%{}, %{}, %{}, %{}}

  defp load_related_records(decisions) do
    run_ids = decisions |> Enum.map(& &1.run_id) |> Enum.reject(&is_nil/1) |> Enum.uniq()
    task_ids = decisions |> Enum.map(& &1.task_id) |> Enum.reject(&is_nil/1) |> Enum.uniq()
    decision_ids = Enum.map(decisions, & &1.id)

    runs =
      if run_ids == [] do
        []
      else
        Repo.all(from r in Run, where: r.id in ^run_ids)
      end

    runs_by_id = Map.new(runs, &{&1.id, &1})

    project_ids = runs |> Enum.map(& &1.project_id) |> Enum.reject(&is_nil/1) |> Enum.uniq()

    projects_by_id =
      if project_ids == [] do
        %{}
      else
        Repo.all(from p in Project, where: p.id in ^project_ids)
        |> Map.new(&{&1.id, &1})
      end

    tasks_by_id =
      if task_ids == [] do
        %{}
      else
        Repo.all(from t in Task, where: t.id in ^task_ids)
        |> Map.new(&{&1.id, &1})
      end

    external_actions =
      Repo.all(
        from ea in ExternalAction,
          where: ea.pending_decision_id in ^decision_ids,
          order_by: [desc: ea.inserted_at]
      )

    external_actions_by_decision_id =
      Enum.reduce(external_actions, %{}, fn ea, acc ->
        Map.put_new(acc, ea.pending_decision_id, ea)
      end)

    {runs_by_id, projects_by_id, tasks_by_id, external_actions_by_decision_id}
  end
end
