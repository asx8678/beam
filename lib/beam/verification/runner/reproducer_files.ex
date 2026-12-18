defmodule Beam.Verification.Runner.ReproducerFiles do
  @moduledoc false
  alias Beam.Verification.Runner.Persistence
  import Ecto.Query
  alias Beam.Git.CLI
  alias Beam.Sandbox.Policy
  alias Beam.Sandbox.Runner.RunResult
  alias Beam.Schemas.EvidenceItem
  alias Beam.Schemas.Task
  alias Beam.Schemas.Validations

  def sanitize_reproducer_rel_path(path) when is_binary(path) do
    trimmed = String.trim(path)

    cond do
      trimmed == "" or String.contains?(trimmed, ["\0", "\\"]) ->
        {:error, :invalid_reproducer_path}

      String.starts_with?(trimmed, "/") ->
        {:error, :absolute_reproducer_path}

      true ->
        segments =
          trimmed
          |> String.split("/", trim: true)
          |> Enum.reject(&(&1 == "."))

        cond do
          segments == [] ->
            {:error, :invalid_reproducer_path}

          ".." in segments ->
            {:error, :path_traversal}

          Enum.any?(segments, fn seg ->
            String.downcase(seg) in [".git", ".gitmodules", ".gitattributes"]
          end) ->
            {:error, :git_control_path}

          true ->
            {:ok, Enum.join(segments, "/")}
        end
    end
  end

  def sanitize_reproducer_rel_path(_), do: {:error, :invalid_reproducer_path}

  def read_contained_non_symlink_file(root_dir, safe_rel_path) do
    segments = String.split(safe_rel_path, "/", trim: true)

    with {:ok, real_root} <- resolve_realpath(Path.expand(root_dir), 0),
         {:ok, full_path} <- walk_non_symlink_segments(Path.expand(root_dir), segments),
         {:ok, %File.Stat{type: :regular}} <- File.lstat(full_path),
         {:ok, real_file} <- resolve_realpath(full_path, 0),
         true <- String.starts_with?(real_file, real_root <> "/") do
      File.read(full_path)
    else
      false -> {:error, :symlink_escape}
      {:ok, %File.Stat{type: other}} -> {:error, {:invalid_file_type, other}}
      {:error, reason} -> {:error, reason}
    end
  end

  defp walk_non_symlink_segments(current, []), do: {:ok, current}

  defp walk_non_symlink_segments(current, [seg | rest]) do
    next = Path.join(current, seg)

    case File.lstat(next) do
      {:ok, %File.Stat{type: :symlink}} ->
        {:error, :symlink_escape}

      {:ok, %File.Stat{type: :directory}} when rest != [] ->
        walk_non_symlink_segments(next, rest)

      {:ok, %File.Stat{type: :regular}} when rest == [] ->
        {:ok, next}

      {:ok, %File.Stat{type: other}} ->
        {:error, {:invalid_file_type, other}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  def read_mirror_non_symlink_blob(mirror_path, commit_sha, safe_rel_path) do
    case CLI.run_in_repo(mirror_path, ["ls-tree", "-z", commit_sha, "--", safe_rel_path],
           bare: true,
           read_only: true
         ) do
      {:ok, ""} ->
        {:error, :enoent}

      {:ok, out} ->
        case String.split(out, "\0", trim: true) do
          [entry] ->
            if String.starts_with?(entry, "120000 ") do
              {:error, :symlink_escape}
            else
              CLI.run_in_repo(mirror_path, ["show", "#{commit_sha}:#{safe_rel_path}"],
                bare: true,
                read_only: true
              )
            end

          _ ->
            {:error, :unexpected_tree_entry}
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  def hash_directory_tree_no_symlinks(root_dir, subdir) do
    sub_full = Path.join(Path.expand(root_dir), subdir)

    case File.lstat(sub_full) do
      {:error, :enoent} ->
        {:ok, nil}

      {:ok, %File.Stat{type: :symlink}} ->
        {:error, :symlink_escape}

      {:ok, %File.Stat{type: :directory}} ->
        with {:ok, entries} <- collect_dir_entries_no_symlinks(sub_full, subdir) do
          if entries == [] do
            {:ok, nil}
          else
            digest =
              entries
              |> Enum.sort_by(&elem(&1, 0))
              |> Enum.map(fn {rel, sha} -> %{"path" => rel, "sha256" => sha} end)
              |> Policy.canonical_json()
              |> Validations.sha256_hex()

            {:ok, digest}
          end
        end

      {:ok, %File.Stat{type: other}} ->
        {:error, {:invalid_file_type, other}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp collect_dir_entries_no_symlinks(dir_path, rel_prefix) do
    case File.ls(dir_path) do
      {:ok, names} ->
        Enum.reduce_while(Enum.sort(names), {:ok, []}, fn name, {:ok, acc} ->
          if name == ".DS_Store" do
            {:cont, {:ok, acc}}
          else
            full = Path.join(dir_path, name)
            rel = rel_prefix <> "/" <> name

            case File.lstat(full) do
              {:ok, %File.Stat{type: :symlink}} ->
                {:halt, {:error, :symlink_escape}}

              {:ok, %File.Stat{type: :directory}} ->
                case collect_dir_entries_no_symlinks(full, rel) do
                  {:ok, sub_entries} -> {:cont, {:ok, sub_entries ++ acc}}
                  {:error, reason} -> {:halt, {:error, reason}}
                end

              {:ok, %File.Stat{type: :regular}} ->
                case File.read(full) do
                  {:ok, bytes} -> {:cont, {:ok, [{rel, Validations.sha256_hex(bytes)} | acc]}}
                  {:error, reason} -> {:halt, {:error, reason}}
                end

              {:ok, %File.Stat{type: other}} ->
                {:halt, {:error, {:invalid_file_type, other}}}

              {:error, reason} ->
                {:halt, {:error, reason}}
            end
          end
        end)

      {:error, reason} ->
        {:error, reason}
    end
  end

  def hash_mirror_tree_no_symlinks(mirror_path, commit_sha, subdir) do
    case CLI.run_in_repo(mirror_path, ["ls-tree", "-r", "-z", commit_sha, "--", subdir],
           bare: true,
           read_only: true
         ) do
      {:ok, ""} ->
        {:ok, nil}

      {:ok, out} ->
        entries = String.split(out, "\0", trim: true)

        Enum.reduce_while(entries, {:ok, []}, fn entry, {:ok, acc} ->
          case String.split(entry, "\t", parts: 2) do
            [meta, rel_path] ->
              case String.split(meta, " ", trim: true) do
                ["120000" | _] ->
                  {:halt, {:error, :symlink_escape}}

                [_mode, "blob", oid] ->
                  if Path.basename(rel_path) == ".DS_Store" do
                    {:cont, {:ok, acc}}
                  else
                    case CLI.run_in_repo(mirror_path, ["cat-file", "blob", oid],
                           bare: true,
                           read_only: true
                         ) do
                      {:ok, bytes} ->
                        {:cont, {:ok, [{rel_path, Validations.sha256_hex(bytes)} | acc]}}

                      {:error, reason} ->
                        {:halt, {:error, reason}}
                    end
                  end

                _ ->
                  {:cont, {:ok, acc}}
              end

            _ ->
              {:halt, {:error, :malformed_tree_entry}}
          end
        end)
        |> case do
          {:ok, []} ->
            {:ok, nil}

          {:ok, hashed} ->
            digest =
              hashed
              |> Enum.sort_by(&elem(&1, 0))
              |> Enum.map(fn {rel, sha} -> %{"path" => rel, "sha256" => sha} end)
              |> Policy.canonical_json()
              |> Validations.sha256_hex()

            {:ok, digest}

          {:error, reason} ->
            {:error, reason}
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp resolve_realpath(_path, hops) when hops > 40, do: {:error, :symlink_loop}

  defp resolve_realpath(path, hops) do
    do_resolve_realpath(Path.split(path), "", hops)
  end

  defp do_resolve_realpath([], acc, _hops), do: {:ok, acc}

  defp do_resolve_realpath(["/" | rest], "", hops), do: do_resolve_realpath(rest, "/", hops)

  defp do_resolve_realpath([seg | rest], acc, hops) do
    candidate = if acc == "/", do: "/" <> seg, else: Path.join(acc, seg)

    case File.read_link(candidate) do
      {:ok, target} ->
        resolved_target =
          if Path.type(target) == :absolute do
            Path.expand(target)
          else
            Path.expand(target, acc)
          end

        next_path = if rest == [], do: resolved_target, else: Path.join([resolved_target | rest])
        resolve_realpath(Path.expand(next_path), hops + 1)

      {:error, :einval} ->
        do_resolve_realpath(rest, candidate, hops)

      {:error, reason} ->
        {:error, reason}
    end
  end

  def maybe_put_kw(kw, _key, nil), do: kw

  def maybe_put_kw(kw, key, val), do: Keyword.put(kw, key, val)

  def infer_reproducer_path(check_def) when is_map(check_def) do
    explicit =
      Persistence.fetch_str(check_def, :reproducer_path) ||
        Persistence.fetch_str(check_def, :test_path)

    if is_binary(explicit) do
      String.trim_leading(explicit, "./")
    else
      tokens =
        case Persistence.fetch_any(check_def, :command) do
          list when is_list(list) -> Enum.map(list, &to_string/1)
          str when is_binary(str) -> String.split(str, ~r/\s+/, trim: true)
          _ -> []
        end

      tokens
      |> Enum.find(fn tok ->
        not String.starts_with?(tok, "-") and
          (String.starts_with?(tok, "test/") or
             String.ends_with?(tok, [".exs", ".ex", ".sh", ".py", ".rb", ".js", ".ts"]))
      end)
      |> case do
        nil -> nil
        path -> String.trim_leading(path, "./")
      end
    end
  end

  def load_baseline_reproducer_meta(repo, run_id) do
    ev =
      EvidenceItem
      |> where([e], e.run_id == ^run_id and e.evidence_kind == "reproduction_failure")
      |> order_by([e], desc: e.created_at)
      |> limit(1)
      |> repo.one()

    case ev do
      %EvidenceItem{} = item ->
        payload =
          Persistence.decode_json_map(item.structured_payload_json)

        %{
          check_name: payload["check_name"],
          command: payload["command"],
          reproducer_path: payload["reproducer_path"],
          reproducer_content_sha256: payload["reproducer_content_sha256"],
          reproducer_tree_mode: payload["reproducer_tree_mode"],
          fixture_digests: payload["fixture_digests"] || [],
          fixture_refs: payload["fixture_refs"],
          check_digest: item.check_digest
        }

      nil ->
        repro_task =
          Task
          |> where([t], t.run_id == ^run_id and t.kind == "reproduce")
          |> order_by([t], desc: t.inserted_at)
          |> limit(1)
          |> repo.one()

        %{check_name: repro_task && repro_task.check_name}
    end
  end

  def reproducer_failed_as_expected?(
        %RunResult{status: :failed, exit_code: code} = res,
        check_def,
        opts
      )
      when is_nil(code) or code != 0 do
    pattern =
      Keyword.get(opts, :expected_error_pattern) ||
        Persistence.fetch_str(check_def, :expected_error_pattern)

    case pattern do
      nil ->
        true

      %Regex{} = regex ->
        Regex.match?(regex, (res.stderr || "") <> "\n" <> (res.stdout || ""))

      substr when is_binary(substr) ->
        String.contains?((res.stderr || "") <> "\n" <> (res.stdout || ""), substr)
    end
  end

  def reproducer_failed_as_expected?(_res, _check_def, _opts), do: false
end
