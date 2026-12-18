defmodule Beam.Approvals.FixtureValidation do
  @moduledoc false
  alias Beam.Approvals.Expiry
  alias Beam.Approvals.Resources
  alias Beam.Connectors.Source.FetchResult
  alias Beam.Schemas.ExternalAction
  @default_fixture_max_bytes 1_048_576
  @hard_max_fixture_bytes 10 * 1024 * 1024
  @canonical_fetch_resource_keys ~w(connector organization project repository commit_sha path)
  @sha256_hex_regex ~r/\A[0-9a-f]{64}\z/

  def resolve_effective_max_bytes(target_params, opts) do
    requested =
      Keyword.get(opts, :max_bytes) ||
        Resources.fetch_int(target_params, :max_bytes) ||
        @default_fixture_max_bytes

    if is_integer(requested) and requested > 0 do
      min(requested, @hard_max_fixture_bytes)
    else
      @default_fixture_max_bytes
    end
  end

  def verify_external_action_binding(%ExternalAction{id: action_id}, %FetchResult{
        external_action_id: res_action_id
      }) do
    if is_nil(res_action_id) or res_action_id == action_id do
      :ok
    else
      {:error, :external_action_id_mismatch}
    end
  end

  def verify_resource_canonical_matches(target_params, actual_resource)
      when is_map(target_params) do
    expected =
      target_params
      |> Expiry.stringify_map_keys()
      |> Map.take(@canonical_fetch_resource_keys)

    actual =
      actual_resource
      |> Resources.normalize_resource_map()
      |> Expiry.stringify_map_keys()
      |> Map.take(@canonical_fetch_resource_keys)

    cond do
      expected == %{} or not is_binary(expected["path"]) or not is_binary(expected["commit_sha"]) ->
        {:error, :missing_target_params}

      expected != actual ->
        {:error, :resource_canonical_mismatch}

      true ->
        :ok
    end
  end

  def verify_valid_sha256(sha) when is_binary(sha) do
    if Regex.match?(@sha256_hex_regex, sha), do: :ok, else: {:error, :invalid_content_sha256}
  end

  def verify_valid_sha256(_), do: {:error, :invalid_content_sha256}

  def verify_byte_size_ceiling(size, max_bytes) when is_integer(size) and size >= 0 do
    ceiling = min(max_bytes, @hard_max_fixture_bytes)

    if size <= ceiling do
      :ok
    else
      {:error, {:payload_too_large, %{actual_bytes: size, max_bytes: ceiling}}}
    end
  end

  def verify_byte_size_ceiling(_, _), do: {:error, :invalid_byte_size}

  def verify_fixture_path_containment(fixture_path, fixtures_dir, expected_sha, max_bytes)
      when is_binary(fixture_path) and is_binary(fixtures_dir) and is_binary(expected_sha) do
    if String.contains?(fixture_path, "\0") or String.contains?(fixtures_dir, "\0") do
      {:error, :invalid_fixture_path}
    else
      expanded_dir = Path.expand(fixtures_dir)
      expanded_fixture = Path.expand(fixture_path)

      with true <- Path.basename(expanded_fixture) == expected_sha,
           {:ok, real_dir} <- canonical_existing_dir(expanded_dir),
           {:ok, real_parent} <- canonical_existing_dir(Path.dirname(expanded_fixture)),
           true <- real_parent == real_dir,
           {:ok, %File.Stat{type: :regular, size: stat_size}} <- File.lstat(expanded_fixture),
           :ok <- verify_byte_size_ceiling(stat_size, max_bytes) do
        :ok
      else
        false -> {:error, :fixture_path_outside_fixtures_dir}
        {:ok, %File.Stat{type: other}} -> {:error, {:invalid_fixture_file_type, other}}
        {:error, reason} -> {:error, reason}
      end
    end
  end

  def verify_fixture_path_containment(_, _, _, _), do: {:error, :invalid_fixture_path}

  defp canonical_existing_dir(dir) when is_binary(dir) do
    if File.dir?(dir) do
      resolve_realpath(Path.expand(dir), 0)
    else
      {:error, :fixtures_dir_not_found}
    end
  end

  defp resolve_realpath(_path, hops) when hops > 40, do: {:error, :symlink_loop}

  defp resolve_realpath(path, hops) do
    parts = Path.split(path)
    do_resolve_realpath(parts, "", hops)
  end

  defp do_resolve_realpath([], acc, _hops), do: {:ok, acc}

  defp do_resolve_realpath(["/" | rest], "", hops) do
    do_resolve_realpath(rest, "/", hops)
  end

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

        next_path =
          case rest do
            [] -> resolved_target
            _ -> Path.join([resolved_target | rest])
          end

        resolve_realpath(Path.expand(next_path), hops + 1)

      {:error, :einval} ->
        do_resolve_realpath(rest, candidate, hops)

      {:error, reason} ->
        {:error, reason}
    end
  end
end
