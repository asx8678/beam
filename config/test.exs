import Config

# SQLite repository for test (Ecto Sandbox for normal tests; DataCase.with_wal_db/1 for real WAL concurrency tests)
config :beam, Beam.Repo,
  database:
    Path.expand(
      "../priv/data/beam_test#{System.get_env("MIX_TEST_PARTITION")}.db",
      __DIR__
    ),
  pool: Ecto.Adapters.SQL.Sandbox,
  journal_mode: :wal,
  foreign_keys: :on,
  busy_timeout: 5_000,
  default_transaction_mode: :immediate,
  synchronous: :normal,
  temp_store: :memory,
  cache_size: -64_000,
  pool_size: 5

# Strict loopback binding (127.0.0.1:4002), server disabled during tests
config :beam, BeamWeb.Endpoint,
  http: [ip: {127, 0, 0, 1}, port: 4002],
  check_origin: ["http://127.0.0.1:4002", "http://localhost:4002"],
  server: false

# Deterministic fake adapters in test
config :beam,
  acp_client: Beam.ACP.FakePeer,
  sandbox_runner: Beam.Sandbox.Runners.FakeRunner,
  connector_source: Beam.Connectors.FakeAzureDevOps,
  git_publisher: Beam.Git.FakeProvider,
  state_dir:
    Path.expand(
      "../priv/data/test_state#{System.get_env("MIX_TEST_PARTITION")}",
      __DIR__
    ),
  data_dir:
    Path.expand(
      "../priv/data/test_data#{System.get_env("MIX_TEST_PARTITION")}",
      __DIR__
    )

config :beam, Beam.ACP.Client, adapter: Beam.ACP.FakePeer
config :beam, Beam.Sandbox.Runner, adapter: Beam.Sandbox.Runners.FakeRunner
config :beam, Beam.Connectors.Source, adapter: Beam.Connectors.FakeAzureDevOps
config :beam, Beam.Git.Publisher, adapter: Beam.Git.FakeProvider

# Print only warnings and errors during test
config :logger, level: :warning

# Initialize plugs at runtime for faster test compilation
config :phoenix, :plug_init_mode, :runtime
