ExUnit.start(exclude: [:linux_sandbox, :live_kiro])
Ecto.Adapters.SQL.Sandbox.mode(Beam.Repo, :manual)
