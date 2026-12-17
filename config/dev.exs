import Config

# SQLite repository with WAL, FK enforcement, busy timeout, and IMMEDIATE transactions
config :beam, Beam.Repo,
  database: Path.expand("../priv/data/beam_dev.db", __DIR__),
  journal_mode: :wal,
  foreign_keys: :on,
  busy_timeout: 5_000,
  default_transaction_mode: :immediate,
  synchronous: :normal,
  temp_store: :memory,
  cache_size: -64_000,
  pool_size: 5,
  stacktrace: true,
  show_sensitive_data_on_connection_error: false

# Strict loopback binding (127.0.0.1 only) and origin check for dev
config :beam, BeamWeb.Endpoint,
  http: [ip: {127, 0, 0, 1}, port: 4000],
  check_origin: ["http://127.0.0.1:4000", "http://localhost:4000"],
  code_reloader: true,
  debug_errors: true,
  watchers: [
    esbuild: {Esbuild, :install_and_run, [:beam, ~w(--sourcemap=inline --watch)]},
    tailwind: {Tailwind, :install_and_run, [:beam, ~w(--watch)]}
  ]

config :beam, BeamWeb.Endpoint,
  live_reload: [
    web_console_logger: false,
    patterns: [
      ~r"priv/static/(?!uploads/).*(js|css|png|jpeg|jpg|gif|svg)$",
      ~r"lib/beam_web/(?:controllers|live|components)/.*\.(?:ex|heex)$"
    ]
  ]

# Fail-closed sandbox default in dev (never run project tests directly on macOS host)
config :beam,
  acp_client: Beam.ACP.KiroPort,
  sandbox_runner: Beam.Sandbox.Runners.BlockedLocal,
  connector_source: Beam.Connectors.FakeAzureDevOps,
  git_publisher: Beam.Git.FakeProvider,
  state_dir: Path.expand("../.beam_state/dev", __DIR__),
  data_dir: Path.expand("../priv/data/dev", __DIR__)

config :beam, Beam.ACP.Client, adapter: Beam.ACP.KiroPort
config :beam, Beam.Sandbox.Runner, adapter: Beam.Sandbox.Runners.BlockedLocal
config :beam, Beam.Connectors.Source, adapter: Beam.Connectors.FakeAzureDevOps
config :beam, Beam.Git.Publisher, adapter: Beam.Git.FakeProvider

config :logger, :default_formatter, format: "[$level] $message\n"
config :phoenix, :stacktrace_depth, 20
config :phoenix, :plug_init_mode, :runtime
