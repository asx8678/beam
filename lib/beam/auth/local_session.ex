defmodule Beam.Auth.LocalSession do
  @moduledoc """
  Manages `$BEAM_STATE_DIR` (`0700`), persists `secret_key_base` (`0600`)
  and `operator.token` (`0600`), verifies tokens with constant-time
  `Plug.Crypto.secure_compare/2`, and computes SHA-256 `token_digest` values.

  Raw operator tokens and `secret_key_base` are registered with
  `Beam.Redactor` immediately on load/generation and are never logged.
  """

  alias Beam.Redactor

  @secret_key_base_file "secret_key_base"
  @operator_token_file "operator.token"
  @dir_mode 0o700
  @file_mode 0o600
  @min_secret_key_base_bytes 64
  @operator_token_bytes 32

  @doc """
  Returns the configured operator state directory.
  """
  @spec state_dir() :: String.t()
  def state_dir do
    case Application.get_env(:beam, :state_dir) do
      path when is_binary(path) and path != "" ->
        Path.expand(path)

      _ ->
        case System.get_env("BEAM_STATE_DIR") do
          path when is_binary(path) and path != "" -> Path.expand(path)
          _ -> Path.expand(".beam_state")
        end
    end
  end

  @doc """
  Path to the `0600` persisted `secret_key_base` file.
  """
  @spec secret_key_base_path(String.t()) :: String.t()
  def secret_key_base_path(dir \\ state_dir()), do: Path.join(dir, @secret_key_base_file)

  @doc """
  Path to the `0600` persisted `operator.token` file.
  """
  @spec operator_token_path(String.t()) :: String.t()
  def operator_token_path(dir \\ state_dir()), do: Path.join(dir, @operator_token_file)

  @doc """
  Ensures `$BEAM_STATE_DIR` (`0700`), `secret_key_base` (`0600`), and
  `operator.token` (`0600`) exist and registers both secrets with `Beam.Redactor`.

  Never logs raw secret material.
  """
  @spec ensure_initialized(String.t()) ::
          {:ok,
           %{
             state_dir: String.t(),
             secret_key_base_path: String.t(),
             operator_token_path: String.t(),
             token_digest: String.t()
           }}
  def ensure_initialized(dir \\ state_dir()) do
    ensure_state_dir!(dir)
    secret_key_base = load_or_create_secret_key_base!(dir)
    operator_token = load_or_create_operator_token!(dir)

    Redactor.register_secret(secret_key_base)
    Redactor.register_secret(operator_token)

    {:ok,
     %{
       state_dir: dir,
       secret_key_base_path: secret_key_base_path(dir),
       operator_token_path: operator_token_path(dir),
       token_digest: compute_token_digest(operator_token)
     }}
  end

  @doc """
  Loads or creates `secret_key_base` (`0600`, >= 64 bytes) inside `dir`.
  """
  @spec load_or_create_secret_key_base!(String.t()) :: String.t()
  def load_or_create_secret_key_base!(dir \\ state_dir()) do
    ensure_state_dir!(dir)
    path = secret_key_base_path(dir)

    secret =
      case File.read(path) do
        {:ok, content} ->
          trimmed = String.trim(content)

          if byte_size(trimmed) >= @min_secret_key_base_bytes do
            File.chmod!(path, @file_mode)
            trimmed
          else
            generated = generate_secret(64)
            write_secret_file!(path, generated)
            generated
          end

        {:error, :enoent} ->
          generated = generate_secret(64)
          write_secret_file!(path, generated)
          generated
      end

    Redactor.register_secret(secret)
    secret
  end

  @doc """
  Reads the active `operator.token` from disk (initializing it if absent) and
  ensures it is registered with `Beam.Redactor`.
  """
  @spec read_operator_token(String.t()) :: String.t()
  def read_operator_token(dir \\ state_dir()) do
    token = load_or_create_operator_token!(dir)
    Redactor.register_secret(token)
    token
  end

  @doc """
  Rotates `operator.token` atomically (`0600`), immediately invalidating all
  existing sessions bound to the previous `token_digest`.

  Both old and new tokens remain registered with `Beam.Redactor`.
  """
  @spec rotate_token(String.t()) :: {:ok, %{token_digest: String.t()}}
  def rotate_token(dir \\ state_dir()) do
    ensure_state_dir!(dir)
    path = operator_token_path(dir)

    case File.read(path) do
      {:ok, old} -> Redactor.register_secret(String.trim(old))
      _ -> :ok
    end

    new_token = generate_secret(@operator_token_bytes)
    write_secret_file!(path, new_token)
    Redactor.register_secret(new_token)

    {:ok, %{token_digest: compute_token_digest(new_token)}}
  end

  @doc """
  Computes the lowercase 64-character hex SHA-256 digest of a raw token.
  """
  @spec compute_token_digest(String.t()) :: String.t()
  def compute_token_digest(token) when is_binary(token) do
    :crypto.hash(:sha256, token)
    |> Base.encode16(case: :lower)
  end

  @doc """
  Returns the active `token_digest` (SHA-256 hex) for the current `operator.token`.
  """
  @spec token_digest(String.t()) :: String.t()
  def token_digest(dir \\ state_dir()) do
    dir
    |> read_operator_token()
    |> compute_token_digest()
  end

  @doc """
  Verifies a submitted raw operator token against the live `operator.token`
  using constant-time `Plug.Crypto.secure_compare/2` from a single atomic disk
  read, returning `{:ok, token_digest}` on match.
  """
  @spec verify_token(term(), String.t()) :: {:ok, String.t()} | {:error, :invalid_token}
  def verify_token(submitted, dir \\ state_dir())

  def verify_token(submitted, dir) when is_binary(submitted) do
    trimmed = String.trim(submitted)
    expected = read_operator_token(dir)

    if byte_size(trimmed) > 0 and Plug.Crypto.secure_compare(trimmed, expected) do
      {:ok, compute_token_digest(expected)}
    else
      {:error, :invalid_token}
    end
  end

  def verify_token(_, _dir), do: {:error, :invalid_token}

  @doc """
  Verifies a session's stored `token_digest` against the live active
  `operator.token` digest using constant-time `Plug.Crypto.secure_compare/2`.
  """
  @spec verify_token_digest(term(), String.t()) :: :ok | {:error, :invalid_session}
  def verify_token_digest(submitted_digest, dir \\ state_dir())

  def verify_token_digest(submitted_digest, dir) when is_binary(submitted_digest) do
    expected_digest = token_digest(dir)

    if byte_size(submitted_digest) == 64 and
         Plug.Crypto.secure_compare(submitted_digest, expected_digest) do
      :ok
    else
      {:error, :invalid_session}
    end
  end

  def verify_token_digest(_, _dir), do: {:error, :invalid_session}

  # ---------------------------------------------------------------------------
  # Private Helpers
  # ---------------------------------------------------------------------------

  defp ensure_state_dir!(dir) do
    File.mkdir_p!(dir)
    File.chmod!(dir, @dir_mode)
  end

  defp load_or_create_operator_token!(dir) do
    ensure_state_dir!(dir)
    path = operator_token_path(dir)

    case File.read(path) do
      {:ok, content} ->
        trimmed = String.trim(content)

        if byte_size(trimmed) >= 16 do
          File.chmod!(path, @file_mode)
          trimmed
        else
          generated = generate_secret(@operator_token_bytes)
          write_secret_file!(path, generated)
          generated
        end

      {:error, :enoent} ->
        generated = generate_secret(@operator_token_bytes)
        write_secret_file!(path, generated)
        generated
    end
  end

  defp generate_secret(num_bytes) do
    :crypto.strong_rand_bytes(num_bytes)
    |> Base.url_encode64(padding: false)
  end

  defp write_secret_file!(path, secret) do
    tmp_path = "#{path}.tmp.#{System.unique_integer([:positive])}"
    File.write!(tmp_path, secret <> "\n")
    File.chmod!(tmp_path, @file_mode)
    File.rename!(tmp_path, path)
    File.chmod!(path, @file_mode)
  end
end
