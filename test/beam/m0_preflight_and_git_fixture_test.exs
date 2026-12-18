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
      # Single-source adapter truth: Preflight and Sandbox.Runner resolve the exact same module
      assert report.sandbox.runner == Beam.Sandbox.Runners.BlockedLocal
      assert Beam.Sandbox.Runner.adapter() == Beam.Sandbox.Runners.BlockedLocal
      assert report.kiro.adapter == Beam.ACP.Client.adapter()
      assert String.length(report.environment_digest) == 64

      # Verify ex_sandbox compiled cleanly on OTP 29 and exposes public capabilities API
      assert is_list(Application.spec(:ex_sandbox, :vsn))
      assert is_list(ExSandbox.capabilities())
    after
      Application.put_env(:beam, :sandbox_runner, original_runner)
    end
  end

  test "Preflight.run(probe_acp: true) probes Kiro ACP auth/protocol/models/efforts and scrubs parent secrets" do
    original_acp = Application.get_env(:beam, :acp_client)
    fake_stdio_script = Path.expand("../support/fake_acp_stdio.exs", __DIR__)
    elixir_bin = System.find_executable("elixir") || raise "elixir not found"

    # Seed a temporary parent secret to prove Preflight subprocesses scrub parent env
    System.put_env("AWS_ACCESS_KEY_ID", "AKIA_PREFLIGHT_SHOULD_BE_SCRUBBED")

    try do
      Application.put_env(:beam, :acp_client, Beam.ACP.KiroPort)

      report =
        Preflight.run(
          broadcast: false,
          probe_acp: true,
          acp_probe_opts: [
            executable: elixir_bin,
            version_args: ["--version"],
            args: [fake_stdio_script, "--mode=v3"],
            timeout_ms: 10_000
          ]
        )

      assert report.kiro.adapter == Beam.ACP.KiroPort
      assert Beam.ACP.Client.adapter() == Beam.ACP.KiroPort
      assert report.kiro.status == :ok
      assert report.kiro.auth_status == :authenticated
      assert report.kiro.protocol_version == :v3
      assert "haiku_5_5" in report.kiro.models
      assert "max" in report.kiro.efforts
      assert report.kiro.effort_config_id == "reasoning_effort"
    after
      System.delete_env("AWS_ACCESS_KEY_ID")
      Application.put_env(:beam, :acp_client, original_acp)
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
