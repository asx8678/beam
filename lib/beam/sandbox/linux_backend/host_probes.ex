defmodule Beam.Sandbox.LinuxBackend.HostProbes do
  @moduledoc false

  alias Beam.Redactor

  def probe_bwrap_version(nil, _cmd_runner), do: {false, nil}

  def probe_bwrap_version(bwrap_bin, cmd_runner) do
    case cmd_runner.(bwrap_bin, ["--version"], stderr_to_stdout: true) do
      {out, 0} -> {true, out |> String.trim() |> Redactor.redact()}
      _ -> {false, nil}
    end
  end

  def probe_bwrap_userns(bwrap_bin, cmd_runner) do
    args = [
      "--unshare-all",
      "--unshare-net",
      "--new-session",
      "--die-with-parent",
      "--clearenv",
      "--ro-bind",
      "/",
      "/",
      "--",
      "/bin/true"
    ]

    case cmd_runner.(bwrap_bin, args, stderr_to_stdout: true) do
      {_out, 0} -> true
      _ -> false
    end
  end

  def probe_bwrap_offline_netns(bwrap_bin, cmd_runner) do
    # Inside --unshare-net, /proc/net/route has only the header line (<= 1 line),
    # confirming zero outbound routes exist. Mount `/` ro BEFORE `--proc /proc`.
    args = [
      "--unshare-all",
      "--unshare-net",
      "--new-session",
      "--die-with-parent",
      "--clearenv",
      "--ro-bind",
      "/",
      "/",
      "--proc",
      "/proc",
      "--",
      "/bin/sh",
      "-c",
      "test \"$(wc -l < /proc/net/route)\" -le 1"
    ]

    case cmd_runner.(bwrap_bin, args, stderr_to_stdout: true) do
      {_out, 0} -> true
      _ -> false
    end
  end

  def probe_cgroup_v2(nil, _file_exists?, _cmd_runner), do: {false, nil}

  def probe_cgroup_v2(systemd_run_bin, file_exists?, cmd_runner) do
    if not file_exists?.("/sys/fs/cgroup/cgroup.controllers") do
      {false, nil}
    else
      enforced_props = [
        "--quiet",
        "-p",
        "MemoryMax=64M",
        "-p",
        "MemorySwapMax=0",
        "-p",
        "CPUQuota=100%",
        "-p",
        "TasksMax=32",
        "-p",
        "KillMode=control-group",
        "--",
        "/bin/true"
      ]

      cond do
        match?(
          {_, 0},
          cmd_runner.(
            systemd_run_bin,
            ["--user", "--scope" | enforced_props],
            stderr_to_stdout: true
          )
        ) ->
          {true, :user}

        match?(
          {_, 0},
          cmd_runner.(
            systemd_run_bin,
            ["--scope" | enforced_props],
            stderr_to_stdout: true
          )
        ) ->
          {true, :system}

        true ->
          {false, nil}
      end
    end
  end
end
