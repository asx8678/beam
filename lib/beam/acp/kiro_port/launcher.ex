defmodule Beam.ACP.KiroPort.Launcher do
  @moduledoc false

  alias Beam.ACP.Client.SessionSpec
  @kill_bin "/bin/kill"
  @macos_clt_cc "/Library/Developer/CommandLineTools/usr/bin/cc"
  @macos_clt_sdk "/Library/Developer/CommandLineTools/SDKs/MacOSX.sdk"
  @sensitive_env_regex ~r/(TOKEN|SECRET|PASSWORD|PASSWD|(^|_)PAT$|AZURE|ADO_|GITHUB_|GITLAB_|BITBUCKET_|GIT_ASKPASS|SSH_ASKPASS|GIT_CREDENTIAL|GIT_SSH|SSH_AUTH_SOCK|SSH_AGENT_PID|OPERATOR_|BEAM_|DATABASE_URL|API_KEY|PRIVATE_KEY|COOKIE|^AWS_|^GOOGLE_APPLICATION_CREDENTIALS$|^KUBECONFIG$|^(?:HTTP|HTTPS|ALL)_PROXY$|AUTHORIZATION|^GIT_CONFIG_|NETRC)/i

  def prepare_tmp_dir(%SessionSpec{tmp_dir: custom}) when is_binary(custom) and custom != "" do
    case File.mkdir_p(custom) do
      :ok ->
        _ = File.chmod(custom, 0o700)
        {:ok, custom}

      {:error, reason} ->
        {:error, {:tmp_dir_failed, reason}}
    end
  end

  def prepare_tmp_dir(_spec) do
    dir =
      Path.join(
        System.tmp_dir!(),
        "beam_acp_#{System.unique_integer([:positive, :monotonic])}"
      )

    case File.mkdir_p(dir) do
      :ok ->
        _ = File.chmod(dir, 0o700)
        {:ok, dir}

      {:error, reason} ->
        {:error, {:tmp_dir_failed, reason}}
    end
  end

  def prepare_cwd(%SessionSpec{role: role, cwd: cwd}, tmp_dir)
      when role in [:public_research, :planner, :preflight] do
    target =
      if is_binary(cwd) and cwd != "" do
        cwd
      else
        Path.join(tmp_dir, "#{role}_cwd")
      end

    case File.mkdir_p(target) do
      :ok ->
        if role == :public_research and inside_git_repo?(target) do
          {:error, :public_research_cwd_must_be_isolated}
        else
          {:ok, target}
        end

      {:error, reason} ->
        {:error, {:cwd_prepare_failed, reason}}
    end
  end

  def prepare_cwd(%SessionSpec{cwd: cwd}, tmp_dir) do
    target = if is_binary(cwd) and cwd != "", do: cwd, else: Path.join(tmp_dir, "session_cwd")

    case File.mkdir_p(target) do
      :ok -> {:ok, target}
      {:error, reason} -> {:error, {:cwd_prepare_failed, reason}}
    end
  end

  defp inside_git_repo?(path) when is_binary(path) do
    expanded = Path.expand(path)
    walk_ancestors_for_git?(expanded)
  end

  defp walk_ancestors_for_git?(dir) do
    dot_git = Path.join(dir, ".git")

    if match?({:ok, _}, File.lstat(dot_git)) do
      true
    else
      parent = Path.dirname(dir)

      if parent == dir do
        false
      else
        walk_ancestors_for_git?(parent)
      end
    end
  end

  def resolve_target_command(%SessionSpec{executable: exe, args: args})
      when is_binary(exe) and exe != "" do
    resolved =
      if File.exists?(exe) do
        exe
      else
        System.find_executable(exe)
      end

    case resolved do
      path when is_binary(path) -> {:ok, path, args || []}
      nil -> {:error, {:executable_not_found, exe}}
    end
  end

  def resolve_target_command(%SessionSpec{args: args}) do
    exe =
      Application.get_env(:beam, :kiro_executable) ||
        System.find_executable("kiro-cli") ||
        System.find_executable("kiro")

    case exe do
      path when is_binary(path) ->
        default_args = args || ["acp", "--agent-engine=v3"]
        {:ok, path, default_args}

      nil ->
        {:error, :kiro_not_installed}
    end
  end

  def priv_pgroup_path do
    case :code.priv_dir(:beam) do
      dir when is_list(dir) -> Path.join([List.to_string(dir), "bin", "pgroup_exec"])
      _ -> nil
    end
  end

  defp priv_c_src_path do
    candidates =
      [
        case :code.priv_dir(:beam) do
          dir when is_list(dir) -> Path.join([List.to_string(dir), "c_src", "pgroup_exec.c"])
          _ -> nil
        end,
        Path.expand("priv/c_src/pgroup_exec.c")
      ]
      |> Enum.filter(&(is_binary(&1) and File.regular?(&1)))

    List.first(candidates)
  end

  def compile_pgroup_exec_fallback(tmp_dir) do
    case priv_c_src_path() do
      nil ->
        {:error, :c_src_missing}

      c_src ->
        out_bin = Path.join(tmp_dir, "pgroup_exec")

        compilers =
          [
            {System.find_executable("cc"), ["-O2", "-Wall", "-Wextra", "-o", out_bin, c_src]},
            {@macos_clt_cc,
             ["-O2", "-Wall", "-Wextra", "-isysroot", @macos_clt_sdk, "-o", out_bin, c_src]}
          ]
          |> Enum.filter(fn {cc, _args} -> is_binary(cc) and File.exists?(cc) end)

        Enum.find_value(compilers, {:error, :compile_failed}, fn {cc, args} ->
          try do
            case System.cmd(cc, args, stderr_to_stdout: true) do
              {_, 0} ->
                _ = File.chmod(out_bin, 0o700)
                {:ok, out_bin}

              _ ->
                nil
            end
          rescue
            _ -> nil
          end
        end)
    end
  end

  def write_posix_wrapper_fallback(tmp_dir) do
    has_setpgid_tool? =
      is_binary(System.find_executable("perl")) or
        is_binary(System.find_executable("setsid")) or
        is_binary(System.find_executable("python3"))

    if not has_setpgid_tool? do
      {:error, :pgroup_isolation_unavailable}
    else
      wrapper = Path.join(tmp_dir, "pgroup_exec_fallback.sh")

      script = """
      #!/bin/sh
      pgid_file="$1"
      stderr_file="$2"
      shift 4
      exec 2>"$stderr_file"
      if command -v perl >/dev/null 2>&1; then
        exec perl -MPOSIX -e '
          my ($pf, @cmd) = @ARGV;
          (POSIX::setpgid(0, 0) || POSIX::getpgrp() == $$) or exit 126;
          my $tmp = "$pf.tmp.$$";
          open(my $fh, ">", $tmp) or exit 126;
          print $fh POSIX::getpgrp() . "\\n";
          close($fh) or exit 126;
          rename($tmp, $pf) or exit 126;
          exec @cmd or exit 127;
        ' "$pgid_file" "$@"
      elif command -v python3 >/dev/null 2>&1; then
        exec python3 -c '
      import os, sys
      pf, cmd = sys.argv[1], sys.argv[2:]
      try:
          os.setpgid(0, 0)
      except OSError:
          if os.getpgrp() != os.getpid():
              sys.exit(126)
      tmp = f"{pf}.tmp.{os.getpid()}"
      with open(tmp, "w") as fh:
          fh.write(f"{os.getpgrp()}\\n")
      os.replace(tmp, pf)
      os.execvp(cmd[0], cmd)
      ' "$pgid_file" "$@"
      elif command -v setsid >/dev/null 2>&1; then
        exec setsid /bin/sh -c 'pf="$1"; shift; printf "%s\\n" "$$" > "$pf.tmp.$$" && mv "$pf.tmp.$$" "$pf" && exec "$@"' _ "$pgid_file" "$@"
      else
        exit 126
      fi
      """

      with :ok <- File.write(wrapper, script),
           :ok <- File.chmod(wrapper, 0o700) do
        {:ok, wrapper}
      end
    end
  end

  def resolve_positive_int(val, _default) when is_integer(val) and val > 0, do: val

  def resolve_positive_int(_, default), do: default

  def executable_file?(path) do
    case File.stat(path) do
      {:ok, %File.Stat{type: :regular, mode: mode}} -> Bitwise.band(mode, 0o111) != 0
      _ -> false
    end
  end

  def sensitive_env_key?(key) when is_binary(key) do
    Regex.match?(@sensitive_env_regex, key)
  end

  def kill_cmd(args) do
    kill_exe =
      if File.exists?(@kill_bin), do: @kill_bin, else: System.find_executable("kill") || "kill"

    System.cmd(kill_exe, args, stderr_to_stdout: true)
  rescue
    _ -> {"", 1}
  end

  def call_safe(pid, message, timeout) do
    GenServer.call(pid, message, timeout)
  catch
    :exit, {:noproc, _} -> {:error, :session_closed}
    :exit, {:normal, _} -> {:error, :session_closed}
    :exit, {:shutdown, _} -> {:error, :session_closed}
    :exit, {:timeout, _} -> {:error, :call_timeout}
  end

  def notify_throttle(cb, retry_after_ms) when is_function(cb, 1) do
    try do
      cb.({:throttled, retry_after_ms})
    rescue
      _ -> :ok
    end
  end

  def notify_throttle(_, _), do: :ok

  def generate_turn_id do
    "turn_" <> (:crypto.strong_rand_bytes(8) |> Base.encode16(case: :lower))
  end
end
