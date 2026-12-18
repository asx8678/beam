defmodule Beam.Runs.GitPins do
  @moduledoc false
  alias Beam.Runs.Parameters
  alias Beam.Git.Mirror
  alias Beam.Sandbox.Policy, as: SandboxPolicy
  alias Beam.Schemas.Run

  def pin_commits_outside_tx(project, run_id, mode, read_only?, params, opts) do
    explicit_base = Parameters.fetch_str(params, :base_commit_sha, nil)
    explicit_head = Parameters.fetch_str(params, :head_commit_sha, nil)

    pr_ref =
      Parameters.fetch_str(params, :pr_ref, nil) ||
        Parameters.fetch_str(params, :head_ref, nil)

    cond do
      is_binary(explicit_base) and SandboxPolicy.valid_commit_sha?(explicit_base) ->
        base = String.downcase(String.trim(explicit_base))

        cond do
          mode == "pr_review" and
            not (is_binary(explicit_head) and SandboxPolicy.valid_commit_sha?(explicit_head)) and
              (is_nil(pr_ref) or String.trim(pr_ref) == "") ->
            {:error, :missing_pr_ref}

          true ->
            head =
              if is_binary(explicit_head) and SandboxPolicy.valid_commit_sha?(explicit_head) do
                String.downcase(String.trim(explicit_head))
              else
                base
              end

            run_branch =
              if read_only? do
                nil
              else
                Parameters.fetch_str(params, :run_branch, "refs/beam/runs/#{run_id}")
              end

            {:ok,
             %{
               base_commit_sha: base,
               head_commit_sha: head,
               run_branch: run_branch,
               mirror_path: project.local_mirror_path,
               init_run_branch?: false
             }}
        end

      true ->
        mirror_opts = Keyword.get(opts, :mirror_opts, [])

        with {:ok, mirror_path} <- resolve_or_create_mirror(project, read_only?, mirror_opts) do
          if mode == "pr_review" do
            base_ref =
              Parameters.fetch_str(params, :base_ref, project.default_branch || "main")

            if is_nil(pr_ref) or String.trim(pr_ref) == "" do
              {:error, :missing_pr_ref}
            else
              case Mirror.resolve_pr_commits(mirror_path, run_id, base_ref, pr_ref, mirror_opts) do
                {:ok, pr_info} ->
                  {:ok,
                   %{
                     base_commit_sha: pr_info.base_commit_sha,
                     head_commit_sha: pr_info.head_commit_sha,
                     run_branch: nil,
                     mirror_path: mirror_path,
                     init_run_branch?: false
                   }}

                {:error, reason} ->
                  {:error, reason}
              end
            end
          else
            base_ref =
              Parameters.fetch_str(params, :base_ref, project.default_branch || "main")

            with {:ok, base_sha} <- Mirror.pin_commit(mirror_path, base_ref, mirror_opts) do
              run_branch = if read_only?, do: nil, else: "refs/beam/runs/#{run_id}"

              {:ok,
               %{
                 base_commit_sha: base_sha,
                 head_commit_sha: base_sha,
                 run_branch: run_branch,
                 mirror_path: mirror_path,
                 init_run_branch?: not read_only?
               }}
            end
          end
        end
    end
  end

  def maybe_init_run_branch_after_claim(
        %{init_run_branch?: true, mirror_path: mirror_path},
        %Run{} = run,
        opts
      )
      when is_binary(mirror_path) do
    mirror_opts = Keyword.get(opts, :mirror_opts, [])

    case Mirror.init_run_branch(mirror_path, run.id, run.base_commit_sha, mirror_opts) do
      {:ok, _ref} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  def maybe_init_run_branch_after_claim(_git_pins, _run, _opts), do: :ok

  defp resolve_or_create_mirror(project, read_only?, mirror_opts) do
    path_res =
      if is_binary(project.local_mirror_path) and project.local_mirror_path != "" do
        {:ok, project.local_mirror_path}
      else
        Mirror.mirror_path(project.id, mirror_opts)
      end

    with {:ok, path} <- path_res do
      Mirror.ensure_mirror(
        project.repo_url,
        path,
        Keyword.put(mirror_opts, :read_only_mode, read_only?)
      )
    end
  end
end
