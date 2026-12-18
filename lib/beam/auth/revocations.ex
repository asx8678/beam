defmodule Beam.Auth.Revocations do
  @moduledoc "Durable per-session logout markers for a single-machine operator."
  def revoke!(id), do: File.write!(path(id), "")

  def active?(id), do: File.stat(path(id)) == {:error, :enoent}

  defp path(id) do
    digest = :crypto.hash(:sha256, id) |> Base.url_encode64(padding: false)
    Path.join(Beam.Auth.LocalSession.state_dir(), "revoked-" <> digest)
  end
end
