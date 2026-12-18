defmodule Beam.ACPProtocolAndPortTest do
  use ExUnit.Case, async: false

  alias Beam.ACP.{BriefBuilder, Client, FakePeer, KiroPort, Preflight, Protocol, UsageReport}

  alias Beam.ACP.Client.{
    ActiveConfig,
    Capabilities,
    ConfigTarget,
    Mismatch,
    PromptRequest,
    PromptResult,
    SessionSpec
  }

  alias Beam.ACP.Supervisor, as: ACPSupervisor
  alias Beam.Redactor

  @fake_stdio_script Path.expand("../support/fake_acp_stdio.exs", __DIR__)

  defp elixir_bin do
    System.find_executable("elixir") || raise "elixir executable not found on PATH"
  end

  defp stdio_spec(extra_flags, overrides \\ []) do
    base = [
      role: :investigate,
      executable: elixir_bin(),
      args: [@fake_stdio_script | extra_flags],
      allow_workspace_write: false,
      initialize_timeout_ms: 10_000,
      configure_timeout_ms: 10_000,
      idle_stream_timeout_ms: 10_000,
      turn_hard_timeout_ms: 15_000,
      cancel_grace_ms: 200,
      sigterm_grace_ms: 200
    ]

    struct!(SessionSpec, Keyword.merge(base, overrides))
  end

  # ---------------------------------------------------------------------------
  # 1. Pure NDJSON Protocol Framing & Validation
  # ---------------------------------------------------------------------------

  describe "Beam.ACP.Protocol NDJSON framing" do
    test "accumulates split chunks, handles CRLF, and correlates multiple frames in order" do
      buf = Protocol.new_buffer()

      line1 = ~s({"jsonrpc":"2.0","id":1,"result":{"ok":true}}\r\n)
      line2 = ~s({"jsonrpc":"2.0","method":"session/update","params":{"text":"hello"}}\n)
      combined = line1 <> line2

      # Feed 3-byte chunks to simulate arbitrary TCP/pipe splits
      {messages, final_buf} =
        combined
        |> :binary.bin_to_list()
        |> Enum.chunk_every(3)
        |> Enum.map(&:binary.list_to_bin/1)
        |> Enum.reduce({[], buf}, fn chunk, {acc, b} ->
          assert {:ok, msgs, next_b} = Protocol.feed(b, chunk)
          {acc ++ msgs, next_b}
        end)

      assert final_buf.data == ""

      assert [
               {:response, 1, %{"ok" => true}},
               {:notification, "session/update", %{"text" => "hello"}}
             ] = messages
    end

    test "rejects oversized lines both with and without trailing newline" do
      buf = Protocol.new_buffer(max_line_bytes: 64)

      # Incomplete line exceeding max_line_bytes immediately rejected (OOM guard)
      big_incomplete = String.duplicate("x", 65)
      assert {:error, {:frame_too_large, 65, 64}, new_buf} = Protocol.feed(buf, big_incomplete)
      assert new_buf.data == ""

      # Complete line exceeding max_line_bytes
      big_complete = ~s({"jsonrpc":"2.0","id":1,"result":{"v":"#{String.duplicate("a", 80)}"}}\n)
      assert {:error, {:frame_too_large, size, 64}, _} = Protocol.feed(buf, big_complete)
      assert size > 64
    end

    test "rejects corrupt non-JSON stdout immediately with redacted preview" do
      Redactor.register_secret("super_secret_corrupt_token_999")
      buf = Protocol.new_buffer()

      corrupt = "DEBUG warning Authorization: Bearer super_secret_corrupt_token_999\n"

      assert {:error, {:protocol_error, {:corrupt_stdout, preview}}, _} =
               Protocol.feed(buf, corrupt)

      refute preview =~ "super_secret_corrupt_token_999"
      assert preview =~ "[REDACTED]"
    end

    test "rejects non-object JSON stdout values as corrupt stdout" do
      buf = Protocol.new_buffer()

      assert {:error, {:protocol_error, {:corrupt_stdout, "42"}}, _} =
               Protocol.feed(buf, "42\n")
    end
  end

  describe "Beam.ACP.Protocol v2 vs v3 capability & usage normalization" do
    test "parses CLI v3 configOptions with dynamic effort configId and extracts usage" do
      init_result = %{
        "agentInfo" => %{"name" => "kiro-cli", "version" => "3.1.0"},
        "agentCapabilities" => %{
          "_meta" => %{
            "kiro" => %{
              "engineVersion" => "v3",
              "extensionMethods" => ["session/set_config_option"]
            }
          }
        }
      }

      session_new_result = %{
        "sessionId" => "sess-v3-1",
        "configOptions" => [
          %{
            "id" => "model",
            "category" => "model",
            "currentValue" => "claude-haiku-5.5",
            "options" => [%{"value" => "claude-haiku-5.5"}, %{"value" => "claude-opus-5.5"}]
          },
          %{
            "id" => "thought_level",
            "category" => "thought_level",
            "currentValue" => "default",
            "options" => [%{"value" => "default"}, %{"value" => "low"}, %{"value" => "max"}]
          }
        ]
      }

      caps = Protocol.parse_capabilities(init_result, session_new_result)
      assert caps.protocol_version == :v3
      assert caps.supports_config_options == true
      assert caps.effort_config_id == "thought_level"
      assert caps.available_models == ["claude-haiku-5.5", "claude-opus-5.5"]
      assert caps.available_efforts == ["default", "low", "max"]

      assert {:ok, "claude-haiku-5.5"} =
               Protocol.resolve_wire_model("haiku_5_5", caps.available_models)

      assert {:ok, "claude-opus-5.5"} =
               Protocol.resolve_wire_model("opus_5_5", caps.available_models)

      usage =
        Protocol.extract_usage(%{
          "usage" => %{
            "inputTokens" => 1200,
            "outputTokens" => 400,
            "credits" => 0.15,
            "usageId" => "u-123"
          }
        })

      assert %UsageReport{
               input_tokens: 1200,
               output_tokens: 400,
               reported_credits_micros: 150_000,
               provider_usage_id: "u-123",
               metering_status: :reported
             } = usage
    end

    test "parses CLI v2 capabilities and _kiro.dev/metadata usage" do
      init_result = %{
        "agentInfo" => %{"name" => "kiro-cli", "version" => "2.4.0"},
        "agentCapabilities" => %{
          "_meta" => %{"kiro" => %{"extensionMethods" => ["session/set_model"]}}
        }
      }

      session_new_result = %{
        "sessionId" => "sess-v2-1",
        "models" => %{
          "currentModelId" => "haiku_5_5",
          "availableModels" => [%{"modelId" => "haiku_5_5"}, %{"modelId" => "opus_5_5"}]
        }
      }

      caps = Protocol.parse_capabilities(init_result, session_new_result)
      assert caps.protocol_version == :v2
      assert caps.supports_set_model == true
      assert caps.supports_config_options == false
      assert caps.effort_config_id == nil
      assert caps.available_models == ["haiku_5_5", "opus_5_5"]

      usage =
        Protocol.extract_usage(%{
          "inputTokens" => 100,
          "outputTokens" => 50,
          "meteringDelayed" => true
        })

      assert %UsageReport{metering_status: :pending, input_tokens: 100, output_tokens: 50} = usage
    end
  end

  # ---------------------------------------------------------------------------
  # 2. BriefBuilder Caps, Secret Scrubbing & Transcript Exclusion
  # ---------------------------------------------------------------------------

  describe "Beam.ACP.BriefBuilder" do
    test "builds compact 7-section Opus brief, enforces byte cap, and scrubs secrets" do
      Redactor.register_secret("ado_pat_secret_brief_98765")

      {:ok, brief} =
        BriefBuilder.build_opus_brief(
          %{
            decision: "Choose whether to keep legacy ALB target group",
            constraints: ["Zero downtime", "No prod deploys without approval"],
            alternatives: ["Keep target group until DNS cutover", "Remove immediately"],
            relevant_diff: %{
              commit_sha: String.duplicate("a", 40),
              diff: String.duplicate("+line of diff with ado_pat_secret_brief_98765\n", 500)
            },
            measurements: ["Baseline p99=12ms", "Candidate p99=11ms"],
            conflicting_findings: ["Infra removes ALB; DNS export still references ALB"],
            evidence_links: [
              %{
                id: "ev-1",
                source_ref: "infra/alb.tf:42",
                commit_sha: String.duplicate("a", 40),
                observed_at: "2026-12-17T00:00:00Z",
                certainty: "confirmed"
              }
            ]
          },
          max_bytes: 4_000
        )

      assert byte_size(brief.text) <= 4_000
      assert brief.byte_size == byte_size(brief.text)
      assert byte_size(brief.brief_sha256) == 64
      assert brief.was_truncated == true
      refute brief.text =~ "ado_pat_secret_brief_98765"
      assert brief.text =~ "1. Decision"
      assert brief.text =~ "2. Constraints"
      assert brief.text =~ "3. Alternatives"
      assert brief.text =~ "4. Relevant Diff"
      assert brief.text =~ "5. Measurements"
      assert brief.text =~ "6. Conflicting Findings"
      assert brief.text =~ "7. Underlying Evidence Links"
    end

    test "rejects raw transcripts by default and strips them when reject_transcripts: false" do
      input = %{
        decision: "Approve migration?",
        raw_transcript: "User: hello\nAssistant: full 100k transcript...",
        worker_transcript: "raw dump"
      }

      assert {:error, {:prohibited_transcript_input, ["raw_transcript", "worker_transcript"]}} =
               BriefBuilder.build_opus_brief(input)

      assert {:ok, stripped} = BriefBuilder.build_opus_brief(input, reject_transcripts: false)
      assert stripped.stripped_fields == ["raw_transcript", "worker_transcript"]
      refute stripped.text =~ "full 100k transcript"
    end

    test "builds isolated public research Haiku prompt without private context" do
      {:ok, prompt} =
        BriefBuilder.build_haiku_assignment(%{
          kind: "public_research",
          question: "Does Erlang/OTP 29 support built-in JSON.decode/1?",
          commit_sha: "should_not_leak_commit_sha",
          write_paths: ["lib/private.ex"]
        })

      assert prompt.text =~ "Public Research Question"
      assert prompt.text =~ "Erlang/OTP 29"
      refute prompt.text =~ "should_not_leak_commit_sha"
      refute prompt.text =~ "lib/private.ex"
    end
  end

  # ---------------------------------------------------------------------------
  # 3. ACP.Supervisor temporary-only restart policy
  # ---------------------------------------------------------------------------

  describe "Beam.ACP.Supervisor" do
    test "enforces restart: :temporary and never restarts crashed sessions" do
      {:ok, sup} = ACPSupervisor.start_link(name: nil)

      child_spec =
        ACPSupervisor.child_spec_for(FakePeer, %SessionSpec{role: :investigate},
          restart: :permanent
        )

      assert child_spec.restart == :temporary

      {:ok, pid, _caps} =
        ACPSupervisor.start_session(sup, %SessionSpec{role: :investigate}, adapter: FakePeer)

      assert ACPSupervisor.count_sessions(sup) == 1
      ref = Process.monitor(pid)
      Process.exit(pid, :kill)
      assert_receive {:DOWN, ^ref, :process, ^pid, :killed}

      # Synchronize with the DynamicSupervisor mailbox instead of sleeping
      _ = :sys.get_state(sup)
      assert ACPSupervisor.count_sessions(sup) == 0
      Supervisor.stop(sup)
    end
  end

  # ---------------------------------------------------------------------------
  # 4. Deterministic FakePeer Scenarios & Per-Test Isolation
  # ---------------------------------------------------------------------------

  describe "Beam.ACP.FakePeer" do
    test "blocks send_prompt before verification and rejects missing effort with 0 dispatches" do
      scenario = %{
        protocol_version: :v3,
        available_models: ["haiku_5_5", "opus_5_5"],
        available_efforts: ["default"]
      }

      {:ok, pid, caps} =
        FakePeer.start_session(%SessionSpec{role: :planner},
          scenario: scenario,
          use_default_supervisor: false
        )

      assert caps.protocol_version == :v3

      assert {:error, :session_not_verified} =
               FakePeer.send_prompt(pid, %PromptRequest{prompt: "hi"})

      assert {:error,
              {:config_mismatch,
               %Mismatch{reason: :effort_not_advertised, requested_effort: "max"}}} =
               FakePeer.configure_session(pid, %ConfigTarget{model: "haiku_max"})

      assert {:error,
              {:config_mismatch,
               %Mismatch{reason: :effort_not_advertised, requested_effort: "low"}}} =
               FakePeer.configure_session(pid, %ConfigTarget{model: "opus_5_5", effort: "low"})

      assert {:error, :session_not_verified} =
               FakePeer.send_prompt(pid, %PromptRequest{prompt: "still blocked"})

      assert FakePeer.prompt_dispatch_count(pid) == 0
      assert :ok = FakePeer.stop_session(pid)
    end

    test "supports scripted proposals, 429 throttle, stall timeout, crash drop, and history" do
      test_pid = self()

      scenario = %{
        protocol_version: :v3,
        on_throttle: fn event -> send(test_pid, {:throttle_cb, event}) end,
        responses: [
          {:ok, %{"proposal_type" => "initial", "tasks" => [%{"id" => "t1"}]}},
          {:throttled, 300},
          {:stall, 5_000},
          :crash
        ]
      }

      {:ok, pid, _caps} =
        FakePeer.start_session(%SessionSpec{role: :planner, idle_stream_timeout_ms: 80},
          scenario: scenario,
          use_default_supervisor: false
        )

      {:ok, %ActiveConfig{model: "haiku_5_5", effort: "max"}} =
        FakePeer.configure_session(pid, %ConfigTarget{model: "haiku_max"})

      # 1. Scripted structured proposal
      assert {:ok, %PromptResult{structured: %{"proposal_type" => "initial"}}} =
               FakePeer.send_prompt(pid, %PromptRequest{prompt: "plan"})

      # 2. 429 throttling
      assert {:error, {:throttled, 300, %{"code" => 429}}} =
               FakePeer.send_prompt(pid, %PromptRequest{prompt: "retry"})

      assert_receive {:throttle_cb, {:throttled, 300}}

      # 3. Stall -> idle timeout
      assert {:error, :idle_stream_timeout} =
               FakePeer.send_prompt(pid, %PromptRequest{prompt: "stalled", idle_timeout_ms: 60})

      assert FakePeer.prompt_dispatch_count(pid) == 3
      assert length(FakePeer.history(pid)) >= 5

      # 4. Transport crash/drop
      assert {:error, {:transport_dropped, :simulated_transport_drop}} =
               FakePeer.send_prompt(pid, %PromptRequest{prompt: "boom"})
    end

    test "isolates registered scenarios per test key and resolves configured Client adapter" do
      assert Client.adapter() == Beam.ACP.FakePeer

      key = {:isolated_test, make_ref()}
      FakePeer.register_scenario(key, %{responses: [{:ok, "isolated_reply"}]})

      try do
        {:ok, pid, _} =
          Client.start_session(%SessionSpec{role: :investigate, metadata: %{scenario_key: key}},
            use_default_supervisor: false
          )

        {:ok, _} =
          Client.configure_session(pid, %ConfigTarget{model: "haiku_5_5", effort: "default"})

        {:ok, %PromptResult{text: "isolated_reply"}} =
          Client.send_prompt(pid, %PromptRequest{prompt: "q"})

        :ok = Client.stop_session(pid)
      after
        FakePeer.clear_scenario(key)
      end
    end

    test "scopes provider_usage_id uniquely per session/turn and enforces canonical worktree containment on scripted file_edits" do
      {:ok, p1, _} =
        FakePeer.start_session(%SessionSpec{role: :investigate},
          scenario: %{responses: [{:ok, "r1"}]},
          use_default_supervisor: false
        )

      {:ok, p2, _} =
        FakePeer.start_session(%SessionSpec{role: :investigate},
          scenario: %{responses: [{:ok, "r2"}]},
          use_default_supervisor: false
        )

      {:ok, _} =
        FakePeer.configure_session(p1, %ConfigTarget{model: "haiku_5_5", effort: "default"})

      {:ok, _} =
        FakePeer.configure_session(p2, %ConfigTarget{model: "haiku_5_5", effort: "default"})

      {:ok, res1} = FakePeer.send_prompt(p1, %PromptRequest{prompt: "q1"})
      {:ok, res2} = FakePeer.send_prompt(p2, %PromptRequest{prompt: "q2"})

      assert is_binary(res1.usage.provider_usage_id)
      assert is_binary(res2.usage.provider_usage_id)
      refute res1.usage.provider_usage_id == res2.usage.provider_usage_id

      :ok = FakePeer.stop_session(p1)
      :ok = FakePeer.stop_session(p2)

      # Scripted file_edits inside FakePeer with canonical containment
      wt_dir =
        Path.join(
          System.tmp_dir!(),
          "fake_peer_edits_#{System.unique_integer([:positive, :monotonic])}"
        )

      outside_file =
        Path.join(
          System.tmp_dir!(),
          "fake_peer_outside_#{System.unique_integer([:positive, :monotonic])}"
        )

      File.mkdir_p!(Path.join(wt_dir, "lib"))
      File.ln_s!(outside_file, Path.join(wt_dir, "lib/evil_link"))

      on_exit(fn ->
        File.rm_rf(wt_dir)
        File.rm(outside_file)
      end)

      {:ok, ep, _} =
        FakePeer.start_session(
          %SessionSpec{role: :edit, cwd: wt_dir, allow_workspace_write: true},
          scenario: %{
            responses: [
              {:ok, %{"file_edits" => %{"lib/ok.ex" => "ok_content"}}},
              {:ok, %{"file_edits" => %{"../escape.txt" => "pwned"}}},
              {:ok, %{"file_edits" => %{outside_file => "pwned"}}},
              {:ok, %{"file_edits" => %{".GIT/config" => "pwned"}}},
              {:ok, %{"file_edits" => %{"lib/evil_link" => "pwned"}}}
            ]
          },
          use_default_supervisor: false
        )

      {:ok, _} =
        FakePeer.configure_session(ep, %ConfigTarget{model: "haiku_5_5", effort: "default"})

      assert {:ok, _} =
               FakePeer.send_prompt(ep, %PromptRequest{
                 prompt: "edit ok",
                 metadata: %{worktree_path: wt_dir}
               })

      assert File.read!(Path.join(wt_dir, "lib/ok.ex")) == "ok_content"

      assert {:error, {:invalid_scripted_file_edit, "../escape.txt", :path_traversal_not_allowed}} =
               FakePeer.send_prompt(ep, %PromptRequest{
                 prompt: "escape",
                 metadata: %{worktree_path: wt_dir}
               })

      assert {:error, {:invalid_scripted_file_edit, ^outside_file, :absolute_path_not_allowed}} =
               FakePeer.send_prompt(ep, %PromptRequest{
                 prompt: "abs",
                 metadata: %{worktree_path: wt_dir}
               })

      assert {:error, {:invalid_scripted_file_edit, ".GIT/config", :git_control_path_not_allowed}} =
               FakePeer.send_prompt(ep, %PromptRequest{
                 prompt: "git",
                 metadata: %{worktree_path: wt_dir}
               })

      assert {:error, {:invalid_scripted_file_edit, "lib/evil_link", :symlink_not_allowed}} =
               FakePeer.send_prompt(ep, %PromptRequest{
                 prompt: "sym",
                 metadata: %{worktree_path: wt_dir}
               })

      refute File.exists?(outside_file)
      :ok = FakePeer.stop_session(ep)
    end
  end

  # ---------------------------------------------------------------------------
  # 5. Real KiroPort + fake_acp_stdio.exs over real OS Port & pgroup_exec
  # ---------------------------------------------------------------------------

  describe "Beam.ACP.KiroPort with real OS Port and fake_acp_stdio.exs" do
    test "completes v3 probe, effort verification, prompt roundtrip, usage, env sanitization, and stderr isolation" do
      Redactor.register_secret("leak_in_stderr_secret_777")

      spec =
        stdio_spec(
          [
            "--mode=v3",
            "--dump-env",
            "--write-stderr=stderr noise token=leak_in_stderr_secret_777"
          ],
          env: [
            {"SAFE_TEST_VAR", "hello_safe"},
            {"AZURE_DEVOPS_PAT", "should_be_stripped_pat"},
            {"OPERATOR_TOKEN", "should_be_stripped_op"},
            {"GIT_ASKPASS", "/bin/true"}
          ]
        )

      {:ok, pid, %Capabilities{protocol_version: :v3, effort_config_id: "reasoning_effort"}} =
        KiroPort.start_session(spec, use_default_supervisor: false)

      {:ok, pgid} = KiroPort.pgid(pid)
      assert is_integer(pgid) and pgid > 0
      assert KiroPort.pgid_alive?(pgid)

      # Pre-verification prompt MUST be rejected
      assert {:error, :session_not_verified} =
               KiroPort.send_prompt(pid, %PromptRequest{prompt: "too early"})

      # Configure Haiku Max
      assert {:ok, %ActiveConfig{protocol_version: :v3, model: "haiku_5_5", effort: "max"}} =
               KiroPort.configure_session(pid, %ConfigTarget{model: "haiku_max"})

      assert {:ok, %PromptResult{} = result} =
               KiroPort.send_prompt(pid, %PromptRequest{prompt: "inspect env"})

      assert result.structured["model"] == "haiku_5_5"
      assert result.structured["effort"] == "max"
      assert result.structured["env_check"]["SAFE_TEST_VAR"] == "hello_safe"
      assert result.structured["env_check"]["GIT_TERMINAL_PROMPT"] == "0"
      assert result.structured["env_check"]["NO_COLOR"] == "1"
      assert result.structured["env_check"]["AZURE_DEVOPS_PAT"] == nil
      assert result.structured["env_check"]["OPERATOR_TOKEN"] == nil
      assert result.structured["env_check"]["GIT_ASKPASS"] == nil

      assert %UsageReport{metering_status: :reported, reported_credits_micros: 25_000} =
               result.usage

      # Stderr never polluted stdout and is redacted when read
      {:ok, stderr_info} = KiroPort.stderr_log(pid)
      assert stderr_info.content =~ "[REDACTED]"
      refute stderr_info.content =~ "leak_in_stderr_secret_777"

      :ok = KiroPort.stop_session(pid)
      refute KiroPort.pgid_alive?(pgid)
    end

    test "supports v2 set_model and rejects non-default effort on v2 and missing effort on v3" do
      # v2 mode
      {:ok, v2_pid, %Capabilities{protocol_version: :v2}} =
        KiroPort.start_session(stdio_spec(["--mode=v2"]), use_default_supervisor: false)

      assert {:error, {:config_mismatch, %Mismatch{reason: :v2_lacks_effort_control}}} =
               KiroPort.configure_session(v2_pid, %ConfigTarget{model: "haiku_max"})

      assert {:ok, %ActiveConfig{protocol_version: :v2, model: "haiku_5_5", effort: "default"}} =
               KiroPort.configure_session(v2_pid, %ConfigTarget{
                 model: "haiku_5_5",
                 effort: "default"
               })

      assert {:ok, %PromptResult{usage: %UsageReport{reported_credits_micros: 10_000}}} =
               KiroPort.send_prompt(v2_pid, %PromptRequest{prompt: "v2 hello"})

      :ok = KiroPort.stop_session(v2_pid)

      # v3 missing max effort
      {:ok, v3_pid, %Capabilities{protocol_version: :v3, available_efforts: efforts}} =
        KiroPort.start_session(stdio_spec(["--mode=v3", "--omit-effort=max"]),
          use_default_supervisor: false
        )

      refute "max" in efforts

      assert {:error, {:config_mismatch, %Mismatch{reason: :effort_not_advertised}}} =
               KiroPort.configure_session(v3_pid, %ConfigTarget{model: "haiku_max"})

      assert {:error, :session_not_verified} =
               KiroPort.send_prompt(v3_pid, %PromptRequest{prompt: "must not dispatch"})

      :ok = KiroPort.stop_session(v3_pid)
    end

    test "aborts immediately on corrupt stdout over real OS Port and cleans up process group" do
      {:ok, pid, _caps} =
        KiroPort.start_session(stdio_spec(["--corrupt-stdout"]), use_default_supervisor: false)

      {:ok, pgid} = KiroPort.pgid(pid)

      {:ok, _} =
        KiroPort.configure_session(pid, %ConfigTarget{model: "haiku_5_5", effort: "default"})

      assert {:error, {:protocol_error, {:corrupt_stdout, preview}}} =
               KiroPort.send_prompt(pid, %PromptRequest{prompt: "trigger corrupt"})

      assert preview =~ "RAW_LOG_CORRUPT_STDOUT"
      refute preview =~ "ghp_1234567890abcdefghij123456"
      assert preview =~ "[REDACTED]"
      refute KiroPort.pgid_alive?(pgid)
    end

    test "handles cooperative session/cancel cleanly within grace period" do
      {:ok, pid, _caps} =
        KiroPort.start_session(stdio_spec(["--prompt-delay-ms=5000"]),
          use_default_supervisor: false
        )

      {:ok, _} =
        KiroPort.configure_session(pid, %ConfigTarget{model: "haiku_5_5", effort: "default"})

      prompt_task =
        Task.async(fn ->
          KiroPort.send_prompt(pid, %PromptRequest{turn_id: "cancel-coop-1", prompt: "slow"})
        end)

      wait_until_state!(pid, :in_turn, 2_000)
      assert :ok = KiroPort.cancel_turn(pid, "cancel-coop-1")
      assert {:error, :cancelled} = Task.await(prompt_task, 5_000)

      # Session remains alive and ready after cooperative cancel
      assert KiroPort.state_name(pid) == :ready
      :ok = KiroPort.stop_session(pid)
    end

    test "escalates hung --hang-on-cancel + --trap-sigterm to -PGID SIGKILL with zero orphan children (ESRCH)" do
      child_pid_file =
        Path.join(
          System.tmp_dir!(),
          "beam_nested_child_#{System.unique_integer([:positive, :monotonic])}.pid"
        )

      try do
        # Launch a real POSIX process tree inside pgroup_exec's process group:
        # 1. A nested `/bin/sleep 60` subprocess that ignores SIGTERM (same PGID)
        # 2. `exec elixir fake_acp_stdio.exs --hang-on-cancel --trap-sigterm` (same PGID)
        # Both survive session/cancel and SIGTERM, proving SIGKILL against -PGID kills the entire tree.
        sh_script = """
        (trap '' TERM; exec /bin/sleep 60) &
        child=$!
        printf '%s\\n' "$child" > "$1.tmp"
        mv "$1.tmp" "$1"
        exec "$2" "$3" --hang-on-cancel --trap-sigterm
        """

        spec = %SessionSpec{
          role: :investigate,
          executable: "/bin/sh",
          args: ["-c", sh_script, "_", child_pid_file, elixir_bin(), @fake_stdio_script],
          allow_workspace_write: false,
          initialize_timeout_ms: 10_000,
          configure_timeout_ms: 10_000,
          idle_stream_timeout_ms: 10_000,
          turn_hard_timeout_ms: 15_000,
          cancel_grace_ms: 150,
          sigterm_grace_ms: 150
        }

        {:ok, pid, _caps} = KiroPort.start_session(spec, use_default_supervisor: false)
        {:ok, pgid} = KiroPort.pgid(pid)

        {:ok, _} =
          KiroPort.configure_session(pid, %ConfigTarget{model: "haiku_5_5", effort: "default"})

        test_pid = self()

        prompt_task =
          Task.async(fn ->
            KiroPort.send_prompt(pid, %PromptRequest{
              turn_id: "hang-1",
              prompt: "hang forever",
              stream_callback: fn ev -> send(test_pid, {:hang_stream_started, ev}) end
            })
          end)

        # Wait until nested /bin/sleep child PID is written and alive in the same process group
        child_pid = wait_for_pid_file!(child_pid_file, 5_000)
        assert KiroPort.pid_alive?(child_pid)
        assert KiroPort.pgid_alive?(pgid)

        # Wait deterministically for the peer's initial session/update notification
        assert_receive {:hang_stream_started, _}, 5_000

        # Cancel must escalate past session/cancel and SIGTERM to SIGKILL -PGID
        assert :ok = KiroPort.cancel_turn(pid, "hang-1", cancel_grace_ms: 150)
        assert {:error, :cancelled} = Task.await(prompt_task, 5_000)

        # Verify ESRCH on both the process group AND the nested child process (0 orphans)
        refute KiroPort.pgid_alive?(pgid)
        refute KiroPort.pid_alive?(child_pid)
      after
        _ = File.rm(child_pid_file)
      end
    end

    test "enforces v2 empty-model rejection, v3 fresh configOptions, wrong-effort drop to :probed, and default-effort reset" do
      # 1. v2 empty model echo `{}` MUST fail closed (never fall back to op.wire_model)
      {:ok, v2_pid, _} =
        KiroPort.start_session(stdio_spec(["--mode=v2", "--v2-empty-model-echo"]),
          use_default_supervisor: false
        )

      assert {:error, {:config_mismatch, %Mismatch{reason: :model_not_echoed}}} =
               KiroPort.configure_session(v2_pid, %ConfigTarget{
                 model: "haiku_5_5",
                 effort: "default"
               })

      assert KiroPort.state_name(v2_pid) == :probed

      assert {:error, :session_not_verified} =
               KiroPort.send_prompt(v2_pid, %PromptRequest{prompt: "blocked"})

      :ok = KiroPort.stop_session(v2_pid)

      # 2. v3 omitted configOptions `{}` MUST fail closed
      {:ok, omit_pid, _} =
        KiroPort.start_session(stdio_spec(["--mode=v3", "--v3-omit-config-options"]),
          use_default_supervisor: false
        )

      assert {:error, {:config_mismatch, %Mismatch{reason: :missing_config_options}}} =
               KiroPort.configure_session(omit_pid, %ConfigTarget{
                 model: "haiku_5_5",
                 effort: "default"
               })

      assert KiroPort.state_name(omit_pid) == :probed
      :ok = KiroPort.stop_session(omit_pid)

      # 3. v3 --echo-wrong-effort drops :ready back to :probed and clears active_config
      {:ok, wrong_pid, _} =
        KiroPort.start_session(stdio_spec(["--mode=v3", "--echo-wrong-effort=low"]),
          use_default_supervisor: false
        )

      assert {:ok, %ActiveConfig{effort: "default"}} =
               KiroPort.configure_session(wrong_pid, %ConfigTarget{
                 model: "haiku_5_5",
                 effort: "default"
               })

      assert KiroPort.state_name(wrong_pid) == :ready

      assert {:error, {:config_mismatch, %Mismatch{reason: :effort_not_echoed}}} =
               KiroPort.configure_session(wrong_pid, %ConfigTarget{model: "haiku_max"})

      assert KiroPort.state_name(wrong_pid) == :probed

      assert {:error, :session_not_verified} =
               KiroPort.send_prompt(wrong_pid, %PromptRequest{prompt: "blocked"})

      :ok = KiroPort.stop_session(wrong_pid)

      # 4. v3 starting at non-default active_effort ("max") MUST reset back to "default" when requesting default
      {:ok, reset_pid, %Capabilities{active_effort: "max"}} =
        KiroPort.start_session(stdio_spec(["--mode=v3", "--initial-effort=max"]),
          use_default_supervisor: false
        )

      assert {:ok, %ActiveConfig{model: "haiku_5_5", effort: "default"}} =
               KiroPort.configure_session(reset_pid, %ConfigTarget{
                 model: "haiku_5_5",
                 effort: "default"
               })

      assert {:ok, %PromptResult{structured: %{"effort" => "default"}}} =
               KiroPort.send_prompt(reset_pid, %PromptRequest{prompt: "check reset"})

      :ok = KiroPort.stop_session(reset_pid)

      # 5. v3 starting at "max" with "default" omitted MUST refuse default target (cannot leave "max" active)
      {:ok, stuck_pid, _} =
        KiroPort.start_session(
          stdio_spec(["--mode=v3", "--initial-effort=max", "--omit-effort=default"]),
          use_default_supervisor: false
        )

      assert {:error, {:config_mismatch, %Mismatch{reason: :effort_not_echoed}}} =
               KiroPort.configure_session(stuck_pid, %ConfigTarget{
                 model: "haiku_5_5",
                 effort: "default"
               })

      assert KiroPort.state_name(stuck_pid) == :probed
      :ok = KiroPort.stop_session(stuck_pid)
    end

    test "handles oversized-line, stream OOM cap, throttle-429, idle/hard timeouts, abrupt exit, and client requests over KiroPort" do
      # 1. --oversized-line triggers :frame_too_large and kills PGID
      {:ok, big_pid, _} =
        KiroPort.start_session(stdio_spec(["--oversized-line=2048"], max_line_bytes: 512),
          use_default_supervisor: false
        )

      {:ok, big_pgid} = KiroPort.pgid(big_pid)

      {:ok, _} =
        KiroPort.configure_session(big_pid, %ConfigTarget{model: "haiku_5_5", effort: "default"})

      assert {:error, {:frame_too_large, size, 512}} =
               KiroPort.send_prompt(big_pid, %PromptRequest{prompt: "big"})

      assert size > 512
      refute KiroPort.pgid_alive?(big_pgid)

      # 2. Stream byte accumulation cap prevents BEAM OOM and kills PGID
      {:ok, flood_pid, _} =
        KiroPort.start_session(stdio_spec(["--stream-flood-bytes=4096"]),
          use_default_supervisor: false
        )

      {:ok, flood_pgid} = KiroPort.pgid(flood_pid)

      {:ok, _} =
        KiroPort.configure_session(flood_pid, %ConfigTarget{model: "haiku_5_5", effort: "default"})

      assert {:error, {:stream_limit_exceeded, actual_bytes, 2_048}} =
               KiroPort.send_prompt(flood_pid, %PromptRequest{prompt: "flood"},
                 max_stream_bytes: 2_048
               )

      assert actual_bytes > 2_048
      refute KiroPort.pgid_alive?(flood_pgid)

      # 3. --throttle-429 invokes on_throttle callback and returns structured throttle error
      test_pid = self()

      {:ok, t429_pid, _} =
        KiroPort.start_session(stdio_spec(["--throttle-429"]),
          use_default_supervisor: false,
          on_throttle: fn ev -> send(test_pid, {:kiro_throttle, ev}) end
        )

      {:ok, _} =
        KiroPort.configure_session(t429_pid, %ConfigTarget{model: "haiku_5_5", effort: "default"})

      assert {:error, {:throttled, 250, %{"code" => 429}}} =
               KiroPort.send_prompt(t429_pid, %PromptRequest{prompt: "rate limited"})

      assert_receive {:kiro_throttle, {:throttled, 250}}
      :ok = KiroPort.stop_session(t429_pid)

      # 4. Idle stream timeout and hard timeout over real Port
      {:ok, idle_pid, _} =
        KiroPort.start_session(stdio_spec(["--prompt-delay-ms=5000"]),
          use_default_supervisor: false
        )

      {:ok, idle_pgid} = KiroPort.pgid(idle_pid)

      {:ok, _} =
        KiroPort.configure_session(idle_pid, %ConfigTarget{model: "haiku_5_5", effort: "default"})

      assert {:error, :idle_stream_timeout} =
               KiroPort.send_prompt(idle_pid, %PromptRequest{prompt: "slow", idle_timeout_ms: 80})

      refute KiroPort.pgid_alive?(idle_pgid)

      {:ok, hard_pid, _} =
        KiroPort.start_session(stdio_spec(["--prompt-delay-ms=5000"]),
          use_default_supervisor: false
        )

      {:ok, hard_pgid} = KiroPort.pgid(hard_pid)

      {:ok, _} =
        KiroPort.configure_session(hard_pid, %ConfigTarget{model: "haiku_5_5", effort: "default"})

      assert {:error, :turn_hard_timeout} =
               KiroPort.send_prompt(hard_pid, %PromptRequest{
                 prompt: "slow",
                 idle_timeout_ms: 5_000,
                 hard_timeout_ms: 80
               })

      refute KiroPort.pgid_alive?(hard_pgid)

      # 5. Abrupt OS exit returns {:port_exited, status, stderr}
      {:ok, exit_pid, _} =
        KiroPort.start_session(stdio_spec(["--exit-on-prompt=42"]), use_default_supervisor: false)

      {:ok, _} =
        KiroPort.configure_session(exit_pid, %ConfigTarget{model: "haiku_5_5", effort: "default"})

      assert {:error, {:port_exited, 42, _stderr}} =
               KiroPort.send_prompt(exit_pid, %PromptRequest{prompt: "die"})

      # 6. Agent-to-client request is rejected with JSON-RPC -32601 without hanging turn
      {:ok, req_pid, _} =
        KiroPort.start_session(stdio_spec(["--send-client-request=fs/writeTextFile"]),
          use_default_supervisor: false
        )

      {:ok, _} =
        KiroPort.configure_session(req_pid, %ConfigTarget{model: "haiku_5_5", effort: "default"})

      assert {:ok,
              %PromptResult{
                structured: %{"ok" => true, "client_request_error" => %{"code" => -32601}}
              }} =
               KiroPort.send_prompt(req_pid, %PromptRequest{prompt: "try client method"})

      :ok = KiroPort.stop_session(req_pid)
    end

    test "kills OS process group on caller :DOWN, scrubs expanded sensitive env vars, walks ancestor .git for :public_research, and enforces pgroup_exec stderr cap + O_NOFOLLOW" do
      # 1. Caller :DOWN triggers immediate KiroPort termination and OS PGID cleanup (zero orphans)
      parent = self()

      caller_pid =
        spawn(fn ->
          {:ok, kpid, _caps} =
            KiroPort.start_session(stdio_spec(["--mode=v3"]), use_default_supervisor: true)

          {:ok, pgid} = KiroPort.pgid(kpid)
          send(parent, {:spawned_kiro, kpid, pgid})

          receive do
            :never -> :ok
          end
        end)

      assert_receive {:spawned_kiro, kpid, pgid}, 10_000
      kiro_ref = Process.monitor(kpid)
      assert KiroPort.pgid_alive?(pgid)

      Process.exit(caller_pid, :kill)
      assert_receive {:DOWN, ^kiro_ref, :process, ^kpid, _reason}, 5_000
      refute KiroPort.pgid_alive?(pgid)

      # 2. Expanded sensitive env vars are stripped via sanitized_env and scrubbed_cmd_env
      expanded_secrets = [
        {"AWS_ACCESS_KEY_ID", "AKIA_TEST_STRIP"},
        {"GOOGLE_APPLICATION_CREDENTIALS", "/tmp/gcp.json"},
        {"KUBECONFIG", "/tmp/kubeconfig"},
        {"HTTP_PROXY", "http://proxy.internal:8080"},
        {"HTTPS_PROXY", "https://proxy.internal:8443"},
        {"ALL_PROXY", "socks5://proxy.internal:1080"},
        {"AUTHORIZATION", "Bearer secret_hdr_val"},
        {"GIT_CONFIG_COUNT", "1"},
        {"NETRC", "/tmp/.netrc"}
      ]

      saved_env = Enum.map(expanded_secrets, fn {k, _v} -> {k, System.get_env(k)} end)
      Enum.each(expanded_secrets, fn {k, v} -> System.put_env(k, v) end)

      try do
        {:ok, env_pid, _} =
          KiroPort.start_session(stdio_spec(["--mode=v3", "--dump-env"]),
            use_default_supervisor: false
          )

        {:ok, _} =
          KiroPort.configure_session(env_pid, %ConfigTarget{model: "haiku_5_5", effort: "default"})

        {:ok, env_res} = KiroPort.send_prompt(env_pid, %PromptRequest{prompt: "env"})

        for {k, _v} <- expanded_secrets do
          assert env_res.structured["env_check"][k] == nil, "expected #{k} to be stripped"
        end

        :ok = KiroPort.stop_session(env_pid)
      after
        Enum.each(saved_env, fn
          {k, nil} -> System.delete_env(k)
          {k, old} -> System.put_env(k, old)
        end)
      end

      # 3. :public_research rejects subdirectories inside a Git repo (ancestor .git walk)
      repo_root =
        Path.join(
          System.tmp_dir!(),
          "beam_pub_git_#{System.unique_integer([:positive, :monotonic])}"
        )

      nested_dir = Path.join([repo_root, "packages", "sub"])
      File.mkdir_p!(Path.join(repo_root, ".git"))
      File.mkdir_p!(nested_dir)
      on_exit(fn -> File.rm_rf(repo_root) end)

      assert {:error, :public_research_cwd_must_be_isolated} =
               KiroPort.start_session(
                 stdio_spec(["--mode=v3"], role: :public_research, cwd: nested_dir),
                 use_default_supervisor: false
               )

      # 4. pgroup_exec enforces max_stderr_bytes on disk and rejects symlink stderr_log_file via O_NOFOLLOW
      pgroup_tmp =
        Path.join(
          System.tmp_dir!(),
          "beam_pgroup_test_#{System.unique_integer([:positive, :monotonic])}"
        )

      File.mkdir_p!(pgroup_tmp)
      on_exit(fn -> File.rm_rf(pgroup_tmp) end)

      {:ok, launcher} = KiroPort.resolve_pgroup_launcher(pgroup_tmp)
      pgid_file = Path.join(pgroup_tmp, "t.pgid")
      stderr_file = Path.join(pgroup_tmp, "t.stderr")

      {out, 0} =
        System.cmd(
          launcher,
          [
            pgid_file,
            stderr_file,
            "64",
            "--",
            "/bin/sh",
            "-c",
            "printf '%200s' '' | tr ' ' X >&2; echo done"
          ],
          stderr_to_stdout: true
        )

      assert String.trim(out) == "done"
      assert File.stat!(stderr_file).size <= 64

      symlink_stderr = Path.join(pgroup_tmp, "sym.stderr")
      File.ln_s!(Path.join(pgroup_tmp, "target.stderr"), symlink_stderr)

      {_out2, sym_exit} =
        System.cmd(
          launcher,
          [
            Path.join(pgroup_tmp, "t2.pgid"),
            symlink_stderr,
            "64",
            "--",
            "/bin/echo",
            "should_not_run"
          ],
          stderr_to_stdout: true
        )

      assert sym_exit == 126
    end

    test "ACP.Preflight reports :not_installed when absent and probes fake_acp_stdio.exs cleanly" do
      missing = Preflight.probe(executable: "/nonexistent/path/kiro-cli-missing")
      assert missing.status == :not_installed
      assert missing.models == []

      probed =
        Preflight.probe(
          executable: elixir_bin(),
          version_args: ["--version"],
          args: [@fake_stdio_script, "--mode=v3"],
          timeout_ms: 10_000
        )

      assert probed.status == :ok
      assert probed.protocol_version == :v3
      assert "haiku_5_5" in probed.models
      assert "max" in probed.efforts
      assert probed.effort_config_id == "reasoning_effort"
    end
  end

  # ---------------------------------------------------------------------------
  # 6. Opt-in Live Kiro CLI Probe (@tag :live_kiro, BEAM_LIVE_KIRO=1)
  # ---------------------------------------------------------------------------

  @tag :live_kiro
  test "live kiro-cli capability probe (gated on BEAM_LIVE_KIRO=1)" do
    if System.get_env("BEAM_LIVE_KIRO") != "1" do
      flunk("Set BEAM_LIVE_KIRO=1 to run :live_kiro tests")
    end

    report = Preflight.probe(timeout_ms: 15_000)
    assert report.status == :ok
    assert report.protocol_version in [:v2, :v3]
    assert is_list(report.models)
  end

  defp wait_for_pid_file!(path, timeout_ms) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_pid_file(path, deadline)
  end

  defp do_wait_pid_file(path, deadline) do
    case File.read(path) do
      {:ok, content} ->
        case Integer.parse(String.trim(content)) do
          {pid, ""} when pid > 0 -> pid
          _ -> retry_pid_file(path, deadline)
        end

      _ ->
        retry_pid_file(path, deadline)
    end
  end

  defp retry_pid_file(path, deadline) do
    if System.monotonic_time(:millisecond) >= deadline do
      raise "timed out waiting for nested child PID file #{path}"
    else
      receive do
      after
        15 -> do_wait_pid_file(path, deadline)
      end
    end
  end

  defp wait_until_state!(pid, expected, timeout_ms) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_state!(pid, expected, deadline)
  end

  defp do_wait_state!(pid, expected, deadline) do
    if KiroPort.state_name(pid) == expected do
      :ok
    else
      if System.monotonic_time(:millisecond) >= deadline do
        raise "timed out waiting for KiroPort state #{inspect(expected)}"
      else
        receive do
        after
          10 -> do_wait_state!(pid, expected, deadline)
        end
      end
    end
  end
end
