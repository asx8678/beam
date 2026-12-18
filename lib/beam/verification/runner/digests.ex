defmodule Beam.Verification.Runner.Digests do
  @moduledoc false
  alias Beam.Verification.Runner.Candidate
  alias Beam.Verification.Runner.CheckPlans
  alias Beam.Verification.Runner.Persistence
  alias Beam.Verification.Runner.Reproducer
  alias Beam.Verification.Runner.ReproducerFiles
  import Ecto.Query
  alias Beam.Sandbox.Policy
  alias Beam.Schemas.Run
  alias Beam.Schemas.Task
  alias Beam.Schemas.Validations

  def compute_reproducer_snapshot(check_def, commit_sha, mirror_path, fixtures, opts) do
    check_digest = Policy.compute_check_digest(check_def)

    repro_path =
      Keyword.get(opts, :reproducer_path) ||
        ReproducerFiles.infer_reproducer_path(check_def)

    fixture_refs =
      Enum.map(fixtures, fn f ->
        %{
          "host_path" => f[:host_path] || f["host_path"],
          "mount_as" => f[:mount_as] || f["mount_as"],
          "sha256" => f[:sha256] || f["sha256"]
        }
      end)

    fixture_digests =
      fixtures
      |> Enum.map(fn f -> f[:sha256] || f["sha256"] end)
      |> Enum.reject(&is_nil/1)
      |> Enum.sort()

    content_sha_result =
      cond do
        is_binary(Keyword.get(opts, :reproducer_content)) ->
          {:ok, Validations.sha256_hex(Keyword.get(opts, :reproducer_content)), nil}

        is_binary(repro_path) ->
          case read_reproducer_bytes(repro_path, commit_sha, mirror_path, opts) do
            {:ok, bytes} -> {:ok, Validations.sha256_hex(bytes), nil}
            {:error, :no_source_available} -> {:ok, nil, nil}
            {:error, reason} -> {:error, {:reproducer_unreadable, repro_path, reason}}
          end

        true ->
          case read_reproducer_tree_digest(commit_sha, mirror_path, opts) do
            {:ok, nil} -> {:ok, nil, nil}
            {:ok, tree_sha} -> {:ok, tree_sha, "test_tree"}
            {:error, :no_source_available} -> {:ok, nil, nil}
            {:error, reason} -> {:error, {:reproducer_unreadable, "test/", reason}}
          end
      end

    with {:ok, content_sha, tree_mode} <- content_sha_result do
      frozen_digest =
        Candidate.compute_frozen_reproducer_digest(%{
          check_digest: check_digest,
          command: check_def["command"] || check_def[:command],
          reproducer_path: repro_path,
          reproducer_content_sha256: content_sha,
          fixture_digests: fixture_digests
        })

      {:ok,
       %{
         reproducer_path: repro_path,
         reproducer_content_sha256: content_sha,
         reproducer_tree_mode: tree_mode,
         fixture_digests: fixture_digests,
         fixture_refs: fixture_refs,
         check_digest: check_digest,
         frozen_reproducer_digest: frozen_digest
       }}
    end
  end

  def maybe_verify_frozen_reproducer(
        _repo,
        %Run{frozen_reproducer_digest: nil},
        _project,
        _check_def,
        _sha,
        _mirror,
        _fixtures,
        _opts
      ),
      do: :ok

  def maybe_verify_frozen_reproducer(
        repo,
        run,
        project,
        _check_def,
        candidate_sha,
        mirror_path,
        live_fixtures,
        opts
      ) do
    verify_opts =
      opts
      |> Keyword.put(:repo, repo)
      |> Keyword.put(:mirror_path, mirror_path)
      |> ReproducerFiles.maybe_put_kw(:live_fixtures, live_fixtures)

    Reproducer.verify_reproducer_integrity(
      run,
      project,
      candidate_sha,
      verify_opts
    )
  end

  def matches_frozen_reproducer_check?(
        %Run{frozen_reproducer_digest: digest},
        baseline_meta,
        check_def
      )
      when is_binary(digest) and is_map(baseline_meta) and is_map(check_def) do
    baseline_name = baseline_meta[:check_name]
    baseline_check_digest = baseline_meta[:check_digest]
    live_name = Persistence.fetch_str(check_def, :name)
    live_check_digest = Policy.compute_check_digest(check_def)

    is_binary(baseline_name) and
      live_name == baseline_name and
      (is_nil(baseline_check_digest) or live_check_digest == baseline_check_digest)
  end

  def matches_frozen_reproducer_check?(_, _, _), do: false

  def compute_live_fixture_digests(repo, run, baseline_meta, opts) do
    cond do
      is_list(Keyword.get(opts, :live_fixtures)) ->
        hash_live_fixtures_list(Keyword.get(opts, :live_fixtures))

      is_list(baseline_meta[:fixture_refs]) and baseline_meta[:fixture_refs] != [] ->
        hash_live_fixtures_list(baseline_meta[:fixture_refs])

      true ->
        repro_task_refs = load_reproducer_task_input_refs(repo, run.id)

        host_refs =
          Enum.filter(
            repro_task_refs,
            &(not is_nil(CheckPlans.resolve_fixture_host_path(&1)))
          )

        cond do
          host_refs != [] ->
            hash_live_fixtures_list(host_refs)

          (baseline_meta[:fixture_digests] || []) != [] ->
            # Baseline froze fixtures, but no live fixture paths can be located to verify on disk -> fail closed!
            {:error, :reproducer_tampered}

          true ->
            {:ok, []}
        end
    end
  end

  defp hash_live_fixtures_list(fixtures) when is_list(fixtures) do
    Enum.reduce_while(fixtures, {:ok, []}, fn ref, {:ok, acc} ->
      case CheckPlans.resolve_fixture_host_path(ref) do
        host_path when is_binary(host_path) ->
          case hash_live_regular_file(host_path) do
            {:ok, live_sha} -> {:cont, {:ok, [live_sha | acc]}}
            {:error, _} -> {:halt, {:error, :reproducer_tampered}}
          end

        _ ->
          {:halt, {:error, :reproducer_tampered}}
      end
    end)
    |> case do
      {:ok, shas} -> {:ok, Enum.sort(shas)}
      {:error, reason} -> {:error, reason}
    end
  end

  defp hash_live_regular_file(host_path) when is_binary(host_path) do
    with {:ok, %File.Stat{type: :regular}} <- File.lstat(host_path),
         {:ok, bytes} <- File.read(host_path) do
      {:ok, Validations.sha256_hex(bytes)}
    else
      _ -> {:error, :fixture_tampered_or_missing}
    end
  end

  defp load_reproducer_task_input_refs(repo, run_id) do
    repro_task =
      Task
      |> where([t], t.run_id == ^run_id and t.kind == "reproduce")
      |> order_by([t], desc: t.inserted_at)
      |> limit(1)
      |> repo.one()

    if repro_task,
      do: Persistence.decode_json_list(repro_task.input_refs_json),
      else: []
  end

  def compute_live_reproducer_content_sha(
        repro_path,
        expected_content_sha,
        baseline_meta,
        commit_sha,
        mirror_path,
        opts
      ) do
    cond do
      is_binary(Keyword.get(opts, :reproducer_content)) ->
        {:ok, Validations.sha256_hex(Keyword.get(opts, :reproducer_content))}

      is_binary(repro_path) ->
        case read_reproducer_bytes(repro_path, commit_sha, mirror_path, opts) do
          {:ok, bytes} -> {:ok, Validations.sha256_hex(bytes)}
          {:error, _} -> {:error, :reproducer_tampered}
        end

      baseline_meta[:reproducer_tree_mode] == "test_tree" or is_binary(expected_content_sha) ->
        case read_reproducer_tree_digest(commit_sha, mirror_path, opts) do
          {:ok, tree_sha} when is_binary(tree_sha) -> {:ok, tree_sha}
          _ -> {:error, :reproducer_tampered}
        end

      true ->
        {:ok, nil}
    end
  end

  defp read_reproducer_bytes(repro_path, commit_sha, mirror_path, opts) do
    worktree_path = Keyword.get(opts, :worktree_path)
    source_path = Keyword.get(opts, :source_path)

    with {:ok, safe_rel_path} <-
           ReproducerFiles.sanitize_reproducer_rel_path(repro_path) do
      cond do
        is_binary(worktree_path) and File.dir?(worktree_path) ->
          ReproducerFiles.read_contained_non_symlink_file(
            worktree_path,
            safe_rel_path
          )

        is_binary(mirror_path) and File.exists?(Path.join(mirror_path, "HEAD")) ->
          ReproducerFiles.read_mirror_non_symlink_blob(
            mirror_path,
            commit_sha,
            safe_rel_path
          )

        is_binary(source_path) and File.dir?(source_path) ->
          ReproducerFiles.read_contained_non_symlink_file(
            source_path,
            safe_rel_path
          )

        true ->
          {:error, :no_source_available}
      end
    end
  end

  defp read_reproducer_tree_digest(commit_sha, mirror_path, opts) do
    worktree_path = Keyword.get(opts, :worktree_path)
    source_path = Keyword.get(opts, :source_path)

    cond do
      is_binary(worktree_path) and File.dir?(worktree_path) ->
        ReproducerFiles.hash_directory_tree_no_symlinks(
          worktree_path,
          "test"
        )

      is_binary(mirror_path) and File.exists?(Path.join(mirror_path, "HEAD")) ->
        ReproducerFiles.hash_mirror_tree_no_symlinks(
          mirror_path,
          commit_sha,
          "test"
        )

      is_binary(source_path) and File.dir?(source_path) ->
        ReproducerFiles.hash_directory_tree_no_symlinks(
          source_path,
          "test"
        )

      true ->
        {:error, :no_source_available}
    end
  end
end
