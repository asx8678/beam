import Config

# Resolve operator state directory (BEAM_STATE_DIR overrides default)
default_state_dir =
  case config_env() do
    :test ->
      Path.expand(
        "../priv/data/test_state#{System.get_env("MIX_TEST_PARTITION")}",
        __DIR__
      )

    :dev ->
      Path.expand("../.beam_state/dev", __DIR__)

    :prod ->
      Path.join(System.user_home!(), ".beam")
  end

state_dir =
  case System.get_env("BEAM_STATE_DIR") do
    nil -> default_state_dir
    "" -> default_state_dir
    path -> Path.expand(path)
  end

config :beam, :state_dir, state_dir

# Ensure state_dir (0700) and persistent secret_key_base (0600) exist before Endpoint boots
# so signed+encrypted operator session cookies survive OTP restarts.
File.mkdir_p!(state_dir)
File.chmod!(state_dir, 0o700)

secret_key_base_path = Path.join(state_dir, "secret_key_base")

secret_key_base =
  case File.read(secret_key_base_path) do
    {:ok, existing} ->
      trimmed = String.trim(existing)

      if byte_size(trimmed) >= 64 do
        File.chmod!(secret_key_base_path, 0o600)
        trimmed
      else
        generated = :crypto.strong_rand_bytes(64) |> Base.url_encode64(padding: false)
        tmp_path = "#{secret_key_base_path}.tmp.#{System.unique_integer([:positive])}"
        File.write!(tmp_path, generated <> "\n")
        File.chmod!(tmp_path, 0o600)
        File.rename!(tmp_path, secret_key_base_path)
        generated
      end

    {:error, :enoent} ->
      generated = :crypto.strong_rand_bytes(64) |> Base.url_encode64(padding: false)
      tmp_path = "#{secret_key_base_path}.tmp.#{System.unique_integer([:positive])}"
      File.write!(tmp_path, generated <> "\n")
      File.chmod!(tmp_path, 0o600)
      File.rename!(tmp_path, secret_key_base_path)
      generated
  end

# Enforce strict loopback binding and check_origin at runtime
default_port =
  case config_env() do
    :test -> 4002
    _ -> 4000
  end

port =
  case System.get_env("PORT") do
    nil -> default_port
    "" -> default_port
    val -> String.to_integer(val)
  end

config :beam, BeamWeb.Endpoint,
  http: [ip: {127, 0, 0, 1}, port: port],
  url: [host: "127.0.0.1", port: port, scheme: "http"],
  check_origin: ["http://127.0.0.1:#{port}", "http://localhost:#{port}"],
  secret_key_base: secret_key_base

if config_env() == :prod do
  database_path =
    System.get_env("DATABASE_PATH") ||
      Path.join(state_dir, "beam_prod.db")

  File.mkdir_p!(Path.dirname(database_path))

  config :beam, Beam.Repo,
    database: database_path,
    journal_mode: :wal,
    foreign_keys: :on,
    busy_timeout: 5_000,
    default_transaction_mode: :immediate,
    synchronous: :normal,
    temp_store: :memory,
    cache_size: -64_000,
    pool_size: 5

  config :beam, BeamWeb.Endpoint, server: true
end
