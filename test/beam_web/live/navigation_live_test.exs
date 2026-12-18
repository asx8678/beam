defmodule BeamWeb.NavigationLiveTest do
  use BeamWeb.ConnCase, async: false
  alias Beam.Schemas.{ACPSession, Validations}

  @pages ~w(/overview /agents /activity /usage /settings)

  test "all new destinations require operator authentication", %{conn: conn} do
    for path <- @pages do
      assert redirected_to(get(conn, path)) == "/unlock"
    end
  end

  test "sidebar and jump menu both navigate to mounted destinations without a run", %{conn: conn} do
    conn = log_in_operator(conn)
    {:ok, view, html} = live(conn, "/overview")
    assert has_element?(view, "#monitor-empty")
    refute has_element?(view, "#side-nav a[href='/history'][aria-label='Review']")
    assert has_element?(view, "#side-nav #compose-link[href='/runs/new']")
    {:ok, new_run, _} = live(conn, "/runs/new")
    assert has_element?(new_run, ".first-project a[href='/setup']", "Add project")
    refute has_element?(new_run, "#start-run-submit")

    for selector <- ["#side-nav", "#jump-menu"] do
      paths =
        html
        |> Floki.parse_document!()
        |> Floki.find(selector <> " a[href]")
        |> Floki.attribute("href")
        |> Enum.uniq()

      assert @pages -- paths == []

      for path <- paths do
        {:ok, target, _} = live(conn, path)
        assert has_element?(target, "#main-content")
      end
    end
  end

  test "workflow menus show persisted sessions, scoped details and safe activity", %{conn: conn} do
    %{conn: conn, operator: op} = register_and_log_in_operator(%{conn: conn})

    {:ok, project} =
      Beam.Projects.create_project(
        %{name: "console-test", repo_url: "https://github.com/acme/ui-test.git"},
        op
      )

    {:ok, run} =
      Beam.Runs.create_and_start_run(
        %{
          project_id: project.id,
          goal: "Check navigation",
          mode: "goal",
          base_commit_sha: String.duplicate("a", 40),
          head_commit_sha: String.duplicate("b", 40),
          environment_digest: String.duplicate("e", 64),
          creation_request_id: Validations.uuid7()
        },
        op,
        start_server: false
      )

    now = Validations.utc_now_usec()

    s =
      Beam.Repo.insert!(%ACPSession{
        id: Validations.uuid7(),
        run_id: run.id,
        role: "planner",
        adapter: "Test adapter",
        provider_id: "fake-provider",
        status: "running",
        activity: "Updating plan",
        timeline: [%{"at" => DateTime.to_iso8601(now), "label" => "Updating plan"}],
        started_at: now,
        updated_at: now,
        plan_revision: 0
      })

    for path <- ~w(/overview /activity /usage /agents) do
      {:ok, view, html} = live(conn, path)
      assert html =~ "Check navigation"
      assert html =~ "Updating plan"
      assert has_element?(view, "nav a[aria-current='page'][href='#{path}']")
    end

    {:ok, overview, _} = live(conn, "/overview?run=#{run.id}")

    for page <- ~w(agents usage activity) do
      assert has_element?(overview, "#side-nav a[href='/#{page}?run=#{run.id}']")
      assert has_element?(overview, "#jump-menu a[href='/#{page}?run=#{run.id}']")
    end

    {:ok, workspace, _} = live(conn, "/runs/#{run.id}")
    assert has_element?(workspace, "h1", run.goal)
    assert has_element?(workspace, "#run-stats summary progress[value='0']")
    refute has_element?(workspace, "#run-stats[open]")
    assert has_element?(workspace, "#view-toggle-list[aria-current=page]")

    {:ok, agents, _} = live(conn, "/agents")
    agents |> element("#session-#{s.id}") |> render_click()
    assert has_element?(agents, "#session-inspector", "fake-provider")
    {:ok, _, missing} = live(conn, "/usage?run=invalid")
    assert missing =~ "Workflow not found"
  end
end
