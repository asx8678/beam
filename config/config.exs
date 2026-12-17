import Config

config :beam,
  ecto_repos: [Beam.Repo],
  generators: [timestamp_type: :utc_datetime_usec, binary_id: true]

# Adapter seams (overridden per environment in dev.exs / test.exs / runtime.exs)
config :beam,
  acp_client: Beam.ACP.KiroPort,
  sandbox_runner: Beam.Sandbox.Runners.BlockedLocal,
  connector_source: Beam.Connectors.FakeAzureDevOps,
  git_publisher: Beam.Git.FakeProvider

config :beam, Beam.ACP.Client, adapter: Beam.ACP.KiroPort
config :beam, Beam.Sandbox.Runner, adapter: Beam.Sandbox.Runners.BlockedLocal
config :beam, Beam.Connectors.Source, adapter: Beam.Connectors.FakeAzureDevOps
config :beam, Beam.Git.Publisher, adapter: Beam.Git.FakeProvider

# Endpoint base configuration (loopback IP & check_origin enforced per env + runtime.exs)
config :beam, BeamWeb.Endpoint,
  url: [host: "127.0.0.1"],
  adapter: Bandit.PhoenixAdapter,
  render_errors: [
    formats: [html: BeamWeb.ErrorHTML, json: BeamWeb.ErrorJSON],
    layout: false
  ],
  pubsub_server: Beam.PubSub,
  live_view: [signing_salt: "beam_lv_v1"]

# Zero-Node standalone esbuild configuration
config :esbuild,
  version: "0.25.0",
  beam: [
    args:
      ~w(js/app.js --bundle --target=es2022 --outdir=../priv/static/assets --external:/fonts/* --external:/images/*),
    cd: Path.expand("../assets", __DIR__),
    env: %{"NODE_PATH" => Path.expand("../deps", __DIR__)}
  ]

# Zero-Node standalone Tailwind CSS v4 configuration
config :tailwind,
  version: "4.1.18",
  beam: [
    args: ~w(
      --input=assets/css/app.css
      --output=priv/static/assets/app.css
    ),
    cd: Path.expand("..", __DIR__)
  ]

config :logger, :default_formatter,
  format: "$time $metadata[$level] $message\n",
  metadata: [:request_id]

config :phoenix, :json_library, Jason

import_config "#{config_env()}.exs"
