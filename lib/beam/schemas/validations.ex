defmodule Beam.Schemas.Validations do
  @moduledoc """
  Shared timestamp, UUID, canonical JSON, digest, path, and changeset helpers
  used across all `Beam.Schemas.*` modules and SQLite queries.
  """

  import Ecto.Changeset

  @sha256_regex ~r/\A[0-9a-f]{64}\z/
  @commit_sha_regex ~r/\A(?:[0-9a-f]{40}|[0-9a-f]{64})\z/

  @doc """
  Returns current UTC `DateTime` normalized to 6-digit microsecond precision so
  ISO-8601 string comparisons in SQLite are strictly consistent.
  """
  @spec utc_now_usec() :: DateTime.t()
  def utc_now_usec do
    now = DateTime.utc_now()
    {usec, _} = now.microsecond
    %{now | microsecond: {usec, 6}}
  end

  @doc """
  Formats a UTC `DateTime` as canonical ISO-8601 with exact 6-digit microseconds
  matching `ecto_sqlite3`'s `:utc_datetime_usec` serialization.
  """
  @spec iso8601_usec(DateTime.t() | String.t()) :: String.t()
  def iso8601_usec(%DateTime{time_zone: "Etc/UTC"} = dt) do
    {usec, _} = dt.microsecond
    DateTime.to_iso8601(%{dt | microsecond: {usec, 6}})
  end

  def iso8601_usec(iso) when is_binary(iso) do
    case DateTime.from_iso8601(iso) do
      {:ok, dt, 0} -> iso8601_usec(dt)
      _ -> iso
    end
  end

  @doc """
  Parses an ISO-8601 UTC timestamp string (or returns an existing `DateTime`).
  """
  @spec parse_utc_datetime(DateTime.t() | String.t() | nil) :: {:ok, DateTime.t() | nil} | :error
  def parse_utc_datetime(nil), do: {:ok, nil}
  def parse_utc_datetime(%DateTime{time_zone: "Etc/UTC"} = dt), do: {:ok, dt}

  def parse_utc_datetime(val) when is_binary(val) do
    case DateTime.from_iso8601(val) do
      {:ok, dt, 0} ->
        {usec, _} = dt.microsecond
        {:ok, %{dt | microsecond: {usec, 6}}}

      _ ->
        with {:ok, naive} <- NaiveDateTime.from_iso8601(val),
             {:ok, dt} <- DateTime.from_naive(naive, "Etc/UTC") do
          {usec, _} = dt.microsecond
          {:ok, %{dt | microsecond: {usec, 6}}}
        else
          _ -> :error
        end
    end
  end

  def parse_utc_datetime(_), do: :error

  @doc """
  Generates a time-ordered UUIDv7 string matching SQLite `TEXT PRIMARY KEY`.
  """
  @spec uuid7() :: String.t()
  def uuid7 do
    Ecto.UUID.generate(version: 7)
  end

  @doc """
  Computes lowercase 64-char hex SHA-256 of iodata.
  """
  @spec sha256_hex(iodata()) :: String.t()
  def sha256_hex(data) do
    :crypto.hash(:sha256, data)
    |> Base.encode16(case: :lower)
  end

  @doc """
  Encodes an Elixir term to canonical deterministic JSON with recursively
  sorted object keys.
  """
  @spec canonical_json(term()) :: String.t()
  def canonical_json(term) do
    term
    |> canonicalize_term()
    |> Jason.encode!()
  end

  defp canonicalize_term(%DateTime{} = dt), do: iso8601_usec(dt)
  defp canonicalize_term(%NaiveDateTime{} = dt), do: NaiveDateTime.to_iso8601(dt)
  defp canonicalize_term(%Date{} = d), do: Date.to_iso8601(d)
  defp canonicalize_term(%Time{} = t), do: Time.to_iso8601(t)

  defp canonicalize_term(%_{} = struct) do
    struct
    |> Map.from_struct()
    |> Map.delete(:__meta__)
    |> canonicalize_term()
  end

  defp canonicalize_term(map) when is_map(map) do
    map
    |> Enum.map(fn {k, v} -> {to_string(k), canonicalize_term(v)} end)
    |> Enum.sort_by(&elem(&1, 0))
    |> Jason.OrderedObject.new()
  end

  defp canonicalize_term(list) when is_list(list) do
    Enum.map(list, &canonicalize_term/1)
  end

  defp canonicalize_term(atom) when is_atom(atom) and atom not in [true, false, nil] do
    Atom.to_string(atom)
  end

  defp canonicalize_term(other), do: other

  @doc """
  Normalizes attribute maps before `Ecto.Changeset.cast/4`:
  - Converts integer `0`/`1` on `boolean_fields` into `false`/`true`.
  - Encodes Elixir maps/lists on `json_fields` into JSON strings.
  """
  @spec normalize_attrs(map(), [atom()], [atom()]) :: map()
  def normalize_attrs(attrs, boolean_fields \\ [], json_fields \\ [])

  def normalize_attrs(attrs, boolean_fields, json_fields) when is_map(attrs) do
    attrs
    |> normalize_field_set(boolean_fields, &coerce_bool/1)
    |> normalize_field_set(json_fields, &coerce_json/1)
  end

  def normalize_attrs(other, _boolean_fields, _json_fields), do: other

  defp normalize_field_set(attrs, fields, fun) do
    Enum.reduce(fields, attrs, fn field, acc ->
      str_key = Atom.to_string(field)

      cond do
        Map.has_key?(acc, field) ->
          Map.update!(acc, field, fun)

        Map.has_key?(acc, str_key) ->
          Map.update!(acc, str_key, fun)

        true ->
          acc
      end
    end)
  end

  defp coerce_bool(1), do: true
  defp coerce_bool(0), do: false
  defp coerce_bool(val), do: val

  defp coerce_json(val) when is_map(val) or is_list(val), do: Jason.encode!(val)
  defp coerce_json(val), do: val

  @doc """
  Populates a timestamp field with `utc_now_usec/0` if it is currently `nil`.
  """
  @spec put_default_timestamp(Ecto.Changeset.t(), atom()) :: Ecto.Changeset.t()
  def put_default_timestamp(changeset, field) do
    if is_nil(get_field(changeset, field)) do
      put_change(changeset, field, utc_now_usec())
    else
      changeset
    end
  end

  @doc """
  Validates that `field` contains valid JSON (when non-nil) and optionally
  matches `:array`, `:object`, or `:any`.
  """
  @spec validate_json_string(Ecto.Changeset.t(), atom(), :any | :array | :object) ::
          Ecto.Changeset.t()
  def validate_json_string(changeset, field, expected \\ :any) do
    validate_change(changeset, field, fn ^field, value ->
      case Jason.decode(value) do
        {:ok, decoded} ->
          validate_json_shape(field, decoded, expected)

        {:error, _} ->
          [{field, "must be valid JSON"}]
      end
    end)
  end

  defp validate_json_shape(_field, _decoded, :any), do: []
  defp validate_json_shape(_field, decoded, :array) when is_list(decoded), do: []
  defp validate_json_shape(field, _decoded, :array), do: [{field, "must be a JSON array"}]
  defp validate_json_shape(_field, decoded, :object) when is_map(decoded), do: []
  defp validate_json_shape(field, _decoded, :object), do: [{field, "must be a JSON object"}]

  @doc """
  Validates a 64-character lowercase hex SHA-256 digest when non-nil.
  """
  @spec validate_sha256(Ecto.Changeset.t(), atom()) :: Ecto.Changeset.t()
  def validate_sha256(changeset, field) do
    validate_change(changeset, field, fn ^field, value ->
      if is_binary(value) and Regex.match?(@sha256_regex, value) do
        []
      else
        [{field, "must be a 64-character lowercase hex SHA-256 digest"}]
      end
    end)
  end

  @doc """
  Validates a 40-char SHA-1 or 64-char SHA-256 lowercase hex commit SHA when non-nil.
  """
  @spec validate_commit_sha(Ecto.Changeset.t(), atom()) :: Ecto.Changeset.t()
  def validate_commit_sha(changeset, field) do
    validate_change(changeset, field, fn ^field, value ->
      if is_binary(value) and Regex.match?(@commit_sha_regex, value) do
        []
      else
        [{field, "must be a full 40- or 64-character lowercase hex commit SHA"}]
      end
    end)
  end

  @forbidden_git_segments MapSet.new([".git", ".gitmodules", ".gitattributes"])

  @doc """
  Normalizes a relative POSIX path for `task_write_reservations.path_norm`.
  Strips all `"."` segments, rejects `".."` segments, and rejects `.git`,
  `.gitmodules`, and `.gitattributes` case-insensitively at any path segment.
  Returns `{:ok, normalized}` or `{:error, reason}`.
  """
  @spec normalize_posix_path(String.t()) :: {:ok, String.t()} | {:error, atom()}
  def normalize_posix_path(path) when is_binary(path) do
    trimmed = String.trim(path)

    cond do
      trimmed == "" ->
        {:error, :empty_path}

      String.contains?(trimmed, "\0") or String.contains?(trimmed, "\\") ->
        {:error, :invalid_path_characters}

      String.starts_with?(trimmed, "/") ->
        {:error, :absolute_path_not_allowed}

      true ->
        segments = String.split(trimmed, "/", trim: true)

        cond do
          Enum.any?(segments, &(&1 == "..")) or String.contains?(trimmed, "..") ->
            {:error, :parent_traversal_not_allowed}

          Enum.any?(segments, &git_control_segment?/1) ->
            {:error, :git_control_path_not_allowed}

          true ->
            cleaned = Enum.reject(segments, &(&1 == "."))
            normalized = if cleaned == [], do: ".", else: Enum.join(cleaned, "/")

            if String.contains?(normalized, "..") or String.starts_with?(normalized, "/") do
              {:error, :invalid_normalized_path}
            else
              {:ok, normalized}
            end
        end
    end
  end

  def normalize_posix_path(_), do: {:error, :not_a_string}

  @doc """
  Returns `true` if any path segment is `.git`, `.gitmodules`, or
  `.gitattributes` (case-insensitive).
  """
  @spec git_control_path?(String.t()) :: boolean()
  def git_control_path?(path) when is_binary(path) do
    path
    |> String.split(~r{[/\\]}, trim: true)
    |> Enum.any?(&git_control_segment?/1)
  end

  def git_control_path?(_), do: false

  defp git_control_segment?(seg) when is_binary(seg) do
    MapSet.member?(@forbidden_git_segments, String.downcase(seg))
  end

  @doc """
  Validates a normalized relative POSIX path matching SQLite's `path_norm` CHECK
  and rejecting unnormalized `.` segments and Git control paths.
  """
  @spec validate_posix_rel_path(Ecto.Changeset.t(), atom()) :: Ecto.Changeset.t()
  def validate_posix_rel_path(changeset, field) do
    validate_change(changeset, field, fn ^field, value ->
      case normalize_posix_path(value) do
        {:ok, ^value} ->
          []

        {:ok, _other} ->
          [
            {field,
             "must be a normalized relative POSIX path without redundant '.' or '/' segments"}
          ]

        {:error, :empty_path} ->
          [{field, "must be a non-empty relative POSIX path"}]

        {:error, :absolute_path_not_allowed} ->
          [{field, "must not start with '/'"}]

        {:error, :parent_traversal_not_allowed} ->
          [{field, "must not contain '..'"}]

        {:error, :git_control_path_not_allowed} ->
          [{field, "must not target .git, .gitmodules, or .gitattributes"}]

        {:error, _} ->
          [{field, "contains disallowed path characters"}]
      end
    end)
  end
end
