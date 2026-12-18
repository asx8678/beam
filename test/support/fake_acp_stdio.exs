#!/usr/bin/env elixir

# Real executable Elixir stdio NDJSON ACP test harness for end-to-end KiroPort
# testing over real OS Ports and real -PGID process-group cleanup on macOS/Linux.
#
# Uses Elixir's built-in `JSON` module (Elixir 1.18+) so it runs standalone
# without Mix startup overhead.
#
# Supported flags:
#   --mode=v3|v2               Protocol mode (default: v3)
#   --omit-effort=max|low      Omit specified reasoning effort from advertised configOptions
#   --echo-wrong-effort=VAL    Echo back VAL instead of requested effort
#   --hang-on-cancel           Ignore session/cancel and hang in-flight turn until killed
#   --trap-sigterm             Trap SIGTERM to force KiroPort SIGKILL escalation against -PGID
#   --prompt-delay-ms=MS       Delay prompt response by MS (interruptible unless --hang-on-cancel)
#   --corrupt-stdout           Emit non-JSON garbage to stdout on session/prompt
#   --oversized-line=BYTES     Emit an oversized JSON line (> BYTES) on session/prompt
#   --write-stderr=TEXT        Write TEXT to stderr during initialize/prompt
#   --dump-env                 Include selected env var presence in prompt response JSON
#   --throttle-429             Return a 429 rate-limit JSON-RPC error on session/prompt

defmodule FakeAcpStdio do
  def main(argv) do
    cfg = parse_args(argv)

    if cfg.trap_sigterm do
      {:ok, _} = System.trap_signal(:sigterm, :fake_acp_sigterm, fn -> :ok end)
    end

    if is_binary(cfg.write_stderr) and cfg.write_stderr != "" do
      IO.puts(:stderr, cfg.write_stderr)
    end

    state = %{
      cfg: cfg,
      session_id: "stdio_sess_#{System.unique_integer([:positive])}",
      active_model: "haiku_5_5",
      active_effort: cfg.initial_effort || "default",
      turn_counter: 0,
      in_flight: nil
    }

    parent = self()
    reader = spawn_link(fn -> stdin_loop(parent) end)
    Process.put(:reader_pid, reader)

    main_loop(state)
  end

  defp stdin_loop(parent) do
    case IO.read(:stdio, :line) do
      :eof ->
        send(parent, :stdin_eof)

      {:error, _reason} ->
        send(parent, :stdin_eof)

      line when is_binary(line) ->
        send(parent, {:stdin_line, line})
        stdin_loop(parent)
    end
  end

  defp main_loop(state) do
    receive do
      :stdin_eof ->
        System.halt(0)

      {:stdin_line, raw_line} ->
        trimmed = String.trim(raw_line)

        new_state =
          if trimmed == "" do
            state
          else
            case JSON.decode(trimmed) do
              {:ok, msg} when is_map(msg) -> handle_msg(msg, state)
              _ -> state
            end
          end

        main_loop(new_state)

      {:turn_finished, rpc_id, response_map} ->
        if state.in_flight && state.in_flight.rpc_id == rpc_id do
          emit(response_map)
          main_loop(%{state | in_flight: nil})
        else
          main_loop(state)
        end
    end
  end

  defp handle_msg(%{"id" => id, "method" => "initialize"}, state) do
    caps =
      if state.cfg.mode == :v3 do
        %{
          "_meta" => %{
            "kiro" => %{
              "engineVersion" => "v3",
              "extensionMethods" => ["session/set_config_option"]
            }
          }
        }
      else
        %{
          "_meta" => %{
            "kiro" => %{
              "engineVersion" => "v2",
              "extensionMethods" => ["session/set_model"]
            }
          }
        }
      end

    emit(%{
      "jsonrpc" => "2.0",
      "id" => id,
      "result" => %{
        "protocolVersion" => 1,
        "agentInfo" => %{"name" => "fake-acp-stdio", "version" => "1.0.0"},
        "agentCapabilities" => caps
      }
    })

    state
  end

  defp handle_msg(%{"id" => id, "method" => "session/new"}, state) do
    result =
      if state.cfg.mode == :v3 do
        %{
          "sessionId" => state.session_id,
          "configOptions" => build_config_options(state)
        }
      else
        %{
          "sessionId" => state.session_id,
          "models" => %{
            "currentModelId" => state.active_model,
            "availableModels" => [
              %{"modelId" => "haiku_5_5"},
              %{"modelId" => "opus_5_5"}
            ]
          }
        }
      end

    emit(%{"jsonrpc" => "2.0", "id" => id, "result" => result})
    state
  end

  defp handle_msg(%{"id" => id, "method" => "session/set_model", "params" => params}, state) do
    model = Map.get(params, "modelId", state.active_model)
    new_state = %{state | active_model: model}

    result =
      if state.cfg.v2_empty_model_echo do
        %{}
      else
        %{"modelId" => model, "currentModelId" => model}
      end

    emit(%{
      "jsonrpc" => "2.0",
      "id" => id,
      "result" => result
    })

    new_state
  end

  defp handle_msg(
         %{"id" => id, "method" => "session/set_config_option", "params" => params},
         state
       ) do
    config_id = Map.get(params, "configId")
    value = Map.get(params, "value")

    new_state =
      case config_id do
        "model" ->
          %{state | active_model: value}

        "reasoning_effort" ->
          echoed = state.cfg.echo_wrong_effort || value
          %{state | active_effort: echoed}

        _ ->
          state
      end

    result =
      if state.cfg.v3_omit_config_options do
        %{}
      else
        %{"configOptions" => build_config_options(new_state)}
      end

    emit(%{
      "jsonrpc" => "2.0",
      "id" => id,
      "result" => result
    })

    new_state
  end

  defp handle_msg(%{"id" => id, "method" => "session/prompt", "params" => params}, state) do
    turn_num = state.turn_counter + 1
    state = %{state | turn_counter: turn_num}

    if is_binary(state.cfg.write_stderr) and state.cfg.write_stderr != "" do
      IO.puts(:stderr, "prompt_stderr: #{state.cfg.write_stderr}")
    end

    cond do
      is_integer(state.cfg.exit_on_prompt) ->
        System.halt(state.cfg.exit_on_prompt)

      is_binary(state.cfg.send_client_request) and state.cfg.send_client_request != "" ->
        req_id = "agent_req_#{turn_num}"

        emit(%{
          "jsonrpc" => "2.0",
          "id" => req_id,
          "method" => state.cfg.send_client_request,
          "params" => %{"path" => "lib/example.ex"}
        })

        %{
          state
          | in_flight: %{rpc_id: id, worker: nil, await_client_req_id: req_id, turn_num: turn_num}
        }

      state.cfg.corrupt_stdout ->
        IO.binwrite(:stdio, "RAW_LOG_CORRUPT_STDOUT token=ghp_1234567890abcdefghij123456\n")
        state

      is_integer(state.cfg.oversized_line) ->
        big = String.duplicate("a", state.cfg.oversized_line)
        emit(%{"jsonrpc" => "2.0", "id" => id, "result" => %{"text" => big}})
        state

      is_integer(state.cfg.stream_flood_bytes) ->
        chunk = String.duplicate("z", 1_024)
        count = div(state.cfg.stream_flood_bytes, 1_024) + 2

        Enum.each(1..count, fn _ ->
          emit(%{
            "jsonrpc" => "2.0",
            "method" => "session/update",
            "params" => %{
              "sessionId" => state.session_id,
              "update" => %{"content" => %{"type" => "text", "text" => chunk}}
            }
          })
        end)

        state

      state.cfg.throttle_429 ->
        emit(%{
          "jsonrpc" => "2.0",
          "id" => id,
          "error" => %{
            "code" => 429,
            "message" => "Rate limit exceeded (429)",
            "data" => %{"httpStatus" => 429, "retryAfterMs" => 250}
          }
        })

        state

      state.cfg.hang_on_cancel ->
        emit(%{
          "jsonrpc" => "2.0",
          "method" => "session/update",
          "params" => %{
            "sessionId" => state.session_id,
            "update" => %{"content" => %{"type" => "text", "text" => "working..."}}
          }
        })

        %{state | in_flight: %{rpc_id: id, worker: nil}}

      true ->
        parent = self()
        prompt_text = extract_prompt_text(params)

        worker =
          spawn(fn ->
            if state.cfg.prompt_delay_ms > 0 do
              Process.sleep(state.cfg.prompt_delay_ms)
            end

            response_text =
              if state.cfg.dump_env do
                JSON.encode!(%{
                  "cwd" => File.cwd!(),
                  "env_check" => %{
                    "AZURE_DEVOPS_PAT" => System.get_env("AZURE_DEVOPS_PAT"),
                    "OPERATOR_TOKEN" => System.get_env("OPERATOR_TOKEN"),
                    "GITHUB_TOKEN" => System.get_env("GITHUB_TOKEN"),
                    "GIT_ASKPASS" => System.get_env("GIT_ASKPASS"),
                    "BEAM_SECRET_KEY_BASE" => System.get_env("BEAM_SECRET_KEY_BASE"),
                    "AWS_ACCESS_KEY_ID" => System.get_env("AWS_ACCESS_KEY_ID"),
                    "GOOGLE_APPLICATION_CREDENTIALS" =>
                      System.get_env("GOOGLE_APPLICATION_CREDENTIALS"),
                    "KUBECONFIG" => System.get_env("KUBECONFIG"),
                    "HTTP_PROXY" => System.get_env("HTTP_PROXY"),
                    "HTTPS_PROXY" => System.get_env("HTTPS_PROXY"),
                    "ALL_PROXY" => System.get_env("ALL_PROXY"),
                    "AUTHORIZATION" => System.get_env("AUTHORIZATION"),
                    "GIT_CONFIG_COUNT" => System.get_env("GIT_CONFIG_COUNT"),
                    "NETRC" => System.get_env("NETRC"),
                    "GIT_TERMINAL_PROMPT" => System.get_env("GIT_TERMINAL_PROMPT"),
                    "NO_COLOR" => System.get_env("NO_COLOR"),
                    "SAFE_TEST_VAR" => System.get_env("SAFE_TEST_VAR")
                  },
                  "model" => state.active_model,
                  "effort" => state.active_effort,
                  "prompt" => prompt_text
                })
              else
                JSON.encode!(%{
                  "ok" => true,
                  "model" => state.active_model,
                  "effort" => state.active_effort,
                  "echo" => prompt_text
                })
              end

            emit(%{
              "jsonrpc" => "2.0",
              "method" => "session/update",
              "params" => %{
                "sessionId" => state.session_id,
                "update" => %{"content" => %{"type" => "text", "text" => response_text}}
              }
            })

            if state.cfg.mode == :v2 do
              emit(%{
                "jsonrpc" => "2.0",
                "method" => "_kiro.dev/metadata",
                "params" => %{
                  "inputTokens" => 42,
                  "outputTokens" => 18,
                  "credits" => 0.01,
                  "usageId" => "v2_usage_#{state.session_id}_#{turn_num}"
                }
              })
            end

            prompt_result =
              if state.cfg.mode == :v3 do
                %{
                  "stopReason" => "end_turn",
                  "text" => response_text,
                  "usage" => %{
                    "inputTokens" => 42,
                    "outputTokens" => 18,
                    "credits" => 0.025,
                    "usageId" => "stdio_usage_#{state.session_id}_#{turn_num}",
                    "meteringStatus" => "reported"
                  }
                }
              else
                %{
                  "stopReason" => "end_turn",
                  "text" => response_text
                }
              end

            send(
              parent,
              {:turn_finished, id,
               %{
                 "jsonrpc" => "2.0",
                 "id" => id,
                 "result" => prompt_result
               }}
            )
          end)

        %{state | in_flight: %{rpc_id: id, worker: worker, child_port: nil}}
    end
  end

  defp handle_msg(%{"method" => "session/cancel"}, state) do
    cond do
      state.cfg.hang_on_cancel ->
        # Deliberately ignore session/cancel to test KiroPort SIGTERM -> SIGKILL -PGID escalation
        state

      state.in_flight != nil ->
        if is_pid(state.in_flight.worker), do: Process.exit(state.in_flight.worker, :kill)

        emit(%{
          "jsonrpc" => "2.0",
          "id" => state.in_flight.rpc_id,
          "result" => %{"stopReason" => "cancelled"}
        })

        %{state | in_flight: nil}

      true ->
        state
    end
  end

  defp handle_msg(
         %{"id" => req_id, "error" => err},
         %{in_flight: %{await_client_req_id: req_id, rpc_id: prompt_id, turn_num: turn_num}} =
           state
       ) do
    response_text =
      JSON.encode!(%{
        "ok" => true,
        "client_request_error" => err
      })

    emit(%{
      "jsonrpc" => "2.0",
      "id" => prompt_id,
      "result" => %{
        "stopReason" => "end_turn",
        "text" => response_text,
        "usage" => %{
          "inputTokens" => 10,
          "outputTokens" => 5,
          "credits" => 0.005,
          "usageId" => "stdio_usage_#{state.session_id}_#{turn_num}",
          "meteringStatus" => "reported"
        }
      }
    })

    %{state | in_flight: nil}
  end

  defp handle_msg(_other, state), do: state

  defp build_config_options(state) do
    efforts =
      ["default", "low", "max"]
      |> Enum.reject(&(&1 in state.cfg.omit_efforts))

    model_opt = %{
      "id" => "model",
      "category" => "model",
      "currentValue" => state.active_model,
      "options" => [
        %{"value" => "haiku_5_5", "name" => "Haiku 5.5"},
        %{"value" => "opus_5_5", "name" => "Opus 5.5"}
      ]
    }

    if efforts == [] do
      [model_opt]
    else
      [
        model_opt,
        %{
          "id" => "reasoning_effort",
          "category" => "reasoning_effort",
          "currentValue" => state.active_effort,
          "options" => Enum.map(efforts, &%{"value" => &1, "name" => &1})
        }
      ]
    end
  end

  defp extract_prompt_text(%{"prompt" => blocks}) when is_list(blocks) do
    Enum.map_join(blocks, "\n", fn
      %{"text" => t} when is_binary(t) -> t
      t when is_binary(t) -> t
      _ -> ""
    end)
  end

  defp extract_prompt_text(_), do: ""

  defp emit(map) do
    IO.binwrite(:stdio, JSON.encode!(map) <> "\n")
  end

  defp parse_args(argv) do
    Enum.reduce(
      argv,
      %{
        mode: :v3,
        omit_efforts: [],
        echo_wrong_effort: nil,
        hang_on_cancel: false,
        trap_sigterm: false,
        child_pid_file: nil,
        prompt_delay_ms: 0,
        corrupt_stdout: false,
        oversized_line: nil,
        write_stderr: nil,
        dump_env: false,
        throttle_429: false,
        v2_empty_model_echo: false,
        v3_omit_config_options: false,
        initial_effort: nil,
        stream_flood_bytes: nil,
        exit_on_prompt: nil,
        send_client_request: nil
      },
      fn arg, acc ->
        cond do
          arg == "--mode=v2" ->
            %{acc | mode: :v2}

          arg == "--mode=v3" ->
            %{acc | mode: :v3}

          String.starts_with?(arg, "--omit-effort=") ->
            eff = String.replace_prefix(arg, "--omit-effort=", "")
            %{acc | omit_efforts: [eff | acc.omit_efforts]}

          String.starts_with?(arg, "--echo-wrong-effort=") ->
            %{acc | echo_wrong_effort: String.replace_prefix(arg, "--echo-wrong-effort=", "")}

          arg == "--hang-on-cancel" ->
            %{acc | hang_on_cancel: true}

          arg == "--trap-sigterm" ->
            %{acc | trap_sigterm: true}

          String.starts_with?(arg, "--child-pid-file=") ->
            %{acc | child_pid_file: String.replace_prefix(arg, "--child-pid-file=", "")}

          String.starts_with?(arg, "--prompt-delay-ms=") ->
            ms = arg |> String.replace_prefix("--prompt-delay-ms=", "") |> String.to_integer()
            %{acc | prompt_delay_ms: ms}

          arg == "--corrupt-stdout" ->
            %{acc | corrupt_stdout: true}

          String.starts_with?(arg, "--oversized-line=") ->
            bytes = arg |> String.replace_prefix("--oversized-line=", "") |> String.to_integer()
            %{acc | oversized_line: bytes}

          String.starts_with?(arg, "--write-stderr=") ->
            %{acc | write_stderr: String.replace_prefix(arg, "--write-stderr=", "")}

          arg == "--dump-env" ->
            %{acc | dump_env: true}

          arg == "--throttle-429" ->
            %{acc | throttle_429: true}

          arg == "--v2-empty-model-echo" ->
            %{acc | v2_empty_model_echo: true}

          arg == "--v3-omit-config-options" ->
            %{acc | v3_omit_config_options: true}

          String.starts_with?(arg, "--initial-effort=") ->
            %{acc | initial_effort: String.replace_prefix(arg, "--initial-effort=", "")}

          String.starts_with?(arg, "--stream-flood-bytes=") ->
            bytes =
              arg |> String.replace_prefix("--stream-flood-bytes=", "") |> String.to_integer()

            %{acc | stream_flood_bytes: bytes}

          String.starts_with?(arg, "--exit-on-prompt=") ->
            code = arg |> String.replace_prefix("--exit-on-prompt=", "") |> String.to_integer()
            %{acc | exit_on_prompt: code}

          String.starts_with?(arg, "--send-client-request=") ->
            %{acc | send_client_request: String.replace_prefix(arg, "--send-client-request=", "")}

          true ->
            acc
        end
      end
    )
  end
end

FakeAcpStdio.main(System.argv())
