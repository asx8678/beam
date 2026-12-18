# Local operation

Use Elixir 1.18+ and Git. Install dependencies with `mix deps.get`. For a production build run `MIX_ENV=prod mix compile --warnings-as-errors` and `MIX_ENV=prod mix assets.deploy`. Set `BEAM_STATE_DIR` to a private persistent directory before `MIX_ENV=prod mix ecto.migrate` and `MIX_ENV=prod mix phx.server`. The application listens on loopback. Keep the operator token and state directory private; logout markers persist across restarts.

## Verification

Run Beam on a dedicated Linux host with Bubblewrap, unprivileged user namespaces, isolated network namespaces, cgroups v2 and the ExSandbox prerequisites. The Linux worker probes these capabilities; unsupported hosts remain blocked. Check Setup before launching work. Do not bypass isolation or enable fake adapters to obtain a passing verification.

On a disposable Linux test machine run `mix test --only linux_sandbox` to check network isolation, filesystem boundaries, resource limits and cleanup. Ordinary `mix test` uses fakes and does not establish live readiness.

## Delivery

Development and production default to local delivery. Remote Git publishing and pinned connector fetches require separately implemented and configured adapters for `Beam.Git.Publisher` and `Beam.Connectors.Source` via `:git_publisher` and `:connector_source`. Do not use the test providers for actual delivery. Verify provider identity, reconciliation and remote results against a disposable repository before enabling them.
