defmodule Beam.M0PreflightAndGitFixtureTest do
  use ExUnit.Case, async: false

  alias Beam.Preflight
  alias Beam.Preflight.Report
  alias Beam.TestSupport.GitFixture

  test "Preflight runs diagnostics, broadcasts on system:preflight, and reports fail-closed sandbox" do
    Phoenix.PubSub.subscribe(Beam.PubSub, Preflight.topic())

    original_runner = Application.get_env(:beam, :sandbox_runner)

    try do
      Application.put_env(:beam, :sandbox_runner, Beam.Sandbox.Runners.BlockedLocal)

      report = Preflight.run()
      assert %Report{} = report
      assert_receive {:preflight_updated, ^report}

      assert report.git.status == :ok
      assert report.git.worktree_supported == true
      assert is_binary(report.git.version)

      assert report.sandbox.status == :blocked_fail_closed
      assert report.sandbox.profile == "ex_sandbox_bwrap_offline"
      assert report.sandbox.host_fallback_allowed == false
      assert String.length(report.environment_digest) == 64

      # Verify ex_sandbox compiled cleanly on OTP 29 and exposes public capabilities API
      assert is_list(Application.spec(:ex_sandbox, :vsn))
      assert is_list(ExSandbox.capabilities())
    after
      Application.put_env(:beam, :sandbox_runner, original_runner)
    end
  end

  test "GitFixture supports git init, commits, branches, detached worktree add/remove, and bug fixture" do
    fixture = GitFixture.create_repo()

    try do
      assert File.dir?(fixture.bare_path)
      assert File.dir?(fixture.work_path)
      assert byte_size(fixture.base_sha) == 40

      {:ok, sha2} =
        GitFixture.commit_files(
          fixture.work_path,
          %{"lib/extra.ex" => "defmodule Extra, do: def(ok, do: true)\n"},
          "Add extra module"
        )

      assert byte_size(sha2) == 40
      refute sha2 == fixture.base_sha

      assert :ok == GitFixture.create_branch(fixture.work_path, "feature/demo", sha2)

      wt_path = Path.join(fixture.root_dir, "wt_check")
      assert {:ok, ^wt_path} = GitFixture.add_worktree(fixture.work_path, wt_path, sha2)
      assert File.exists?(Path.join(wt_path, "lib/extra.ex"))

      assert :ok == GitFixture.remove_worktree(fixture.work_path, wt_path)
      refute File.exists?(wt_path)
    after
      GitFixture.cleanup(fixture)
    end

    refute File.exists?(fixture.root_dir)
  end

  test "GitFixture.create_bug_fixture seeds a deterministic failing baseline reproducer" do
    fixture = GitFixture.create_bug_fixture()

    try do
      reproducer = Path.join(fixture.work_path, "test/reproducer.exs")
      assert File.exists?(reproducer)

      {output, status} =
        System.cmd(System.find_executable("elixir"), [reproducer], stderr_to_stdout: true)

      assert status == 1
      assert output =~ "FAIL: expected 900, got 899"
    after
      GitFixture.cleanup(fixture)
    end
  end

  test "zero-Node static assets exist and bundle Phoenix LiveView JS and CSS" do
    js_path = Path.expand("../../priv/static/assets/app.js", __DIR__)
    css_path = Path.expand("../../priv/static/assets/app.css", __DIR__)

    assert File.exists?(js_path), "expected #{js_path} to be built without Node/npm"
    assert File.exists?(css_path), "expected #{css_path} to be built without Node/npm"

    js = File.read!(js_path)
    css = File.read!(css_path)

    assert byte_size(js) > 10_000
    assert String.contains?(js, "LiveSocket")
    assert byte_size(css) > 1_000
  end
end
