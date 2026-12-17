defmodule Beam.MixProject do
  use Mix.Project

  def project do
    [
      app: :beam,
      version: "0.1.0",
      elixir: "~> 1.18",
      elixirc_paths: elixirc_paths(Mix.env()),
      start_permanent: Mix.env() == :prod,
      aliases: aliases(),
      deps: deps(),
      listeners: [Phoenix.CodeReloader]
    ]
  end

  def application do
    [
      mod: {Beam.Application, []},
      extra_applications: [:logger, :runtime_tools, :crypto]
    ]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  defp deps do
    [
      {:phoenix, "~> 1.8"},
      {:phoenix_ecto, "~> 4.6"},
      {:ecto_sql, "~> 3.12"},
      {:ecto_sqlite3, "~> 0.17"},
      {:phoenix_html, "~> 4.2"},
      {:phoenix_live_reload, "~> 1.5", only: :dev},
      {:phoenix_live_view, "~> 1.0"},
      {:lazy_html, ">= 0.1.0", only: :test},
      {:floki, ">= 0.36.0", only: :test},
      {:esbuild, "~> 0.9", runtime: Mix.env() == :dev},
      {:tailwind, "~> 0.3", runtime: Mix.env() == :dev},
      {:telemetry, "~> 1.2"},
      {:telemetry_metrics, "~> 1.0"},
      {:telemetry_poller, "~> 1.0"},
      {:jason, "~> 1.4"},
      {:bandit, "~> 1.6"},
      {:ex_sandbox, "~> 1.6"}
    ]
  end

  defp aliases do
    [
      setup: ["deps.get", "ecto.setup", "assets.setup", "assets.build"],
      "ecto.setup": ["ecto.create", "ecto.migrate"],
      "ecto.reset": ["ecto.drop", "ecto.setup"],
      test: ["ecto.create --quiet", "ecto.migrate --quiet", "test"],
      "assets.setup": [
        "tailwind.install --if-missing",
        &ensure_tailwind_codesign/1,
        "esbuild.install --if-missing"
      ],
      "assets.build": ["tailwind beam", "esbuild beam"],
      "assets.deploy": [
        "tailwind beam --minify",
        "esbuild beam --minify",
        "phx.digest"
      ]
    ]
  end

  defp ensure_tailwind_codesign(_args) do
    with {:unix, :darwin} <- :os.type(),
         codesign when is_binary(codesign) <- System.find_executable("codesign") do
      build_dir = Path.expand("_build", __DIR__)

      for bin <- Path.wildcard(Path.join(build_dir, "tailwind-macos-*")) do
        case System.cmd(codesign, ["--verify", bin], stderr_to_stdout: true) do
          {_, 0} ->
            :ok

          _ ->
            System.cmd(codesign, ["--remove-signature", bin], stderr_to_stdout: true)
            System.cmd(codesign, ["--force", "--sign", "-", bin], stderr_to_stdout: true)
        end
      end
    end

    :ok
  end
end
