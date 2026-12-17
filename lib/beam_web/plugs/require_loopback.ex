defmodule BeamWeb.Plugs.RequireLoopback do
  @moduledoc """
  Rejects any HTTP request whose TCP peer address (`conn.remote_ip`) is not
  IPv4 or IPv6 loopback (`127.0.0.1` or `::1`).

  Deliberately ignores `X-Forwarded-For`, `Forwarded`, and any client-supplied
  headers so proxy spoofing cannot bypass loopback isolation.
  """

  @behaviour Plug

  import Plug.Conn

  @loopback_ips [{127, 0, 0, 1}, {0, 0, 0, 0, 0, 0, 0, 1}]

  @impl true
  def init(opts), do: opts

  @impl true
  def call(%Plug.Conn{remote_ip: remote_ip} = conn, _opts) when remote_ip in @loopback_ips do
    conn
  end

  def call(%Plug.Conn{} = conn, _opts) do
    conn
    |> put_resp_content_type("text/plain")
    |> send_resp(403, "Forbidden: Beam accepts loopback requests only.")
    |> halt()
  end

  @doc """
  Predicate usable by both HTTP Plugs and LiveView `connect_info[:peer_data]`.
  """
  @spec loopback_ip?(term()) :: boolean()
  def loopback_ip?(ip), do: ip in @loopback_ips
end
