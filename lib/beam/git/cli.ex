defmodule Beam.Git.CLI do
  @moduledoc """
  Hardened, zero-shell-interpolation Git CLI wrapper backed by
  `Beam.Preflight.git_executable/0`.

  Security guarantees:
  - Explicit argv lists only (never invokes a shell).
  - Disables repository hooks, fsmonitor, and recursive submodules on every call
    (`core.hooksPath=/dev/null`, `core.fsmonitor=false`, `submodule.recurse=false`).
  - Strips credential helpers and credential environment variables by default
    (`read_only: true`) and forces `GIT_TERMINAL_PROMPT=0`.
  - Enforces explicit command timeouts, terminating hung subprocesses via OS kill.
  - Redacts and bounds error output via `Beam.Redactor`.
  """

  alias Beam.Preflight
  alias Beam.Redactor

  @default_timeout_ms 30_000
  @max_error_bytes 16_384
  @kill_bin "/bin/kill"
  @sha_regex ~r/\A[0-9a-f]{40}(?:[0-9a-f]{24})?\z/

  @base_git_args [
    "-c",
    "core.hooksPath=/dev/null",
    "-c",
    "core.fsmonitor=false",
    "-c",
    "submodule.recurse=false",
    "-c",
    "advice.detachedHead=false"
  ]

  @credential_env_regex ~r/(GIT_ASKPASS|SSH_ASKPASS|GIT_CREDENTIAL|GIT_SSH|SSH_AUTH_SOCK|SSH_AGENT_PID|GITHUB_TOKEN|GH_TOKEN|GITLAB_TOKEN|BITBUCKET_TOKEN|AZURE_DEVOPS_PAT|ADO_PAT|OPERATOR_TOKEN|BEAM_SECRET|ACCESS_TOKEN|AUTH_TOKEN|API_TOKEN|PRIVATE_KEY|PASSWORD|PASSWD|^GIT_CONFIG_)/i

  @doc """
  Returns true when `sha` is a valid full immutable 40-char SHA-1 or 64-char
  SHA-256 lowercase hexadecimal commit OID.
  """
  @spec valid_commit_sha?(term()) :: boolean()
  def valid_commit_sha?(sha) when is_binary(sha), do: Regex.match?(@sha_regex, sha)
  def valid_commit_sha?(_), do: false

  @doc """
  Executes `git` with `args` (argv list) under hardened flags and timeout.

  Options:
  - `:git_bin` - override git executable path
  - `:cd` - working directory for the command
  - `:read_only` - when `true` (default), strips credential env and disables
    `credential.helper`
  - `:env` - list of `{key, value}` string tuples
  - `:timeout_ms` - command timeout in ms (default `30_000`)
  - `:stderr_to_stdout` - combine stderr with stdout (default `true`)
  """
  @spec run([String.t()], keyword()) :: {:ok, binary()} | {:error, term()}
  def run(args, opts \\ []) when is_list(args) and is_list(opts) do
    with {:ok, git_bin} <- resolve_git_bin(opts) do
      read_only? = Keyword.get(opts, :read_only, true)
      timeout_ms = Keyword.get(opts, :timeout_ms, @default_timeout_ms)
      stderr_to_stdout? = Keyword.get(opts, :stderr_to_stdout, true)

      extra_git_cfg = if read_only?, do: ["-c", "credential.helper="], else: []
      full_args = @base_git_args ++ extra_git_cfg ++ args
      env = sanitized_env(opts)

      port_opts =
        [
          :binary,
          :exit_status,
          :use_stdio,
          :hide,
          {:args, full_args},
          {:env, env}
        ]
        |> maybe_add_opt(stderr_to_stdout?, :stderr_to_stdout)
        |> maybe_add_cd(Keyword.get(opts, :cd))

      execute_port(git_bin, port_opts, timeout_ms)
    end
  end

  @doc """
  Executes `git` targeting `repo_path` via `--git-dir` (when `bare: true`) or
  `-C` (when `bare: false`, default).
  """
  @spec run_in_repo(String.t(), [String.t()], keyword()) :: {:ok, binary()} | {:error, term()}
  def run_in_repo(repo_path, args, opts \\ [])
      when is_binary(repo_path) and is_list(args) and is_list(opts) do
    prefix =
      if Keyword.get(opts, :bare, false) do
        ["--git-dir", repo_path]
      else
        ["-C", repo_path]
      end

    run(prefix ++ args, Keyword.delete(opts, :bare))
  end

  @doc """
  Builds the sanitized Erlang Port `env` list for Git invocations.
  """
  @spec sanitized_env(keyword()) :: [{charlist(), charlist() | false}]
  def sanitized_env(opts \\ []) do
    read_only? = Keyword.get(opts, :read_only, true)
    extra_env = Keyword.get(opts, :env, [])

    unset_pairs =
      if read_only? do
        System.get_env()
        |> Enum.filter(fn {k, _v} -> Regex.match?(@credential_env_regex, k) end)
        |> Enum.map(fn {k, _v} -> {String.to_charlist(k), false} end)
      else
        # Even for local mutating ops, never leak operator/connector tokens or host GIT_CONFIG_* overrides
        System.get_env()
        |> Enum.filter(fn {k, _v} ->
          Regex.match?(~r/(AZURE_DEVOPS_PAT|ADO_PAT|OPERATOR_TOKEN|BEAM_SECRET|^GIT_CONFIG_)/i, k)
        end)
        |> Enum.map(fn {k, _v} -> {String.to_charlist(k), false} end)
      end

    safe_extra =
      extra_env
      |> Enum.reject(fn {k, _v} ->
        read_only? and Regex.match?(@credential_env_regex, to_string(k))
      end)
      |> Enum.map(fn {k, v} ->
        {String.to_charlist(to_string(k)), String.to_charlist(to_string(v))}
      end)

    forced = [
      {~c"GIT_TERMINAL_PROMPT", ~c"0"},
      {~c"GIT_CONFIG_NOSYSTEM", ~c"1"},
      {~c"GIT_CONFIG_GLOBAL", ~c"/dev/null"},
      {~c"LC_ALL", ~c"C"}
    ]

    unset_pairs ++ safe_extra ++ forced
  end

  # ---------------------------------------------------------------------------
  # Private Helpers
  # ---------------------------------------------------------------------------

  defp resolve_git_bin(opts) do
    case Keyword.get(opts, :git_bin) do
      bin when is_binary(bin) and bin != "" -> {:ok, bin}
      _ -> Preflight.git_executable()
    end
  end

  defp execute_port(git_bin, port_opts, timeout_ms) do
    port = Port.open({:spawn_executable, git_bin}, port_opts)

    os_pid =
      case Port.info(port, :os_pid) do
        {:os_pid, pid} -> pid
        _ -> nil
      end

    deadline = System.monotonic_time(:millisecond) + timeout_ms
    collect_port(port, os_pid, deadline, timeout_ms, [])
  rescue
    error ->
      {:error, {:git_exec_error, error |> Exception.message() |> Redactor.redact()}}
  end

  defp collect_port(port, os_pid, deadline, timeout_ms, acc) do
    remaining = max(deadline - System.monotonic_time(:millisecond), 0)

    receive do
      {^port, {:data, chunk}} ->
        collect_port(port, os_pid, deadline, timeout_ms, [chunk | acc])

      {^port, {:exit_status, 0}} ->
        {:ok, acc |> Enum.reverse() |> IO.iodata_to_binary()}

      {^port, {:exit_status, code}} ->
        raw = acc |> Enum.reverse() |> IO.iodata_to_binary()
        redacted = Redactor.redact_and_truncate(raw, @max_error_bytes).content
        {:error, {:git_error, code, String.trim(redacted)}}
    after
      remaining ->
        kill_os_pid(os_pid)

        try do
          Port.close(port)
        catch
          _, _ -> :ok
        end

        drain_port(port)
        {:error, {:git_timeout, timeout_ms}}
    end
  end

  defp drain_port(port) do
    receive do
      {^port, _} -> drain_port(port)
    after
      0 -> :ok
    end
  end

  defp kill_os_pid(os_pid) when is_integer(os_pid) and os_pid > 0 do
    kill_exe =
      if File.exists?(@kill_bin), do: @kill_bin, else: System.find_executable("kill") || "kill"

    _ = System.cmd(kill_exe, ["-KILL", "#{os_pid}"], stderr_to_stdout: true)
    :ok
  rescue
    _ -> :ok
  end

  defp kill_os_pid(_), do: :ok

  defp maybe_add_opt(list, true, opt), do: [opt | list]
  defp maybe_add_opt(list, false, _opt), do: list

  defp maybe_add_cd(list, cd) when is_binary(cd) and cd != "", do: [{:cd, cd} | list]
  defp maybe_add_cd(list, _), do: list
end
