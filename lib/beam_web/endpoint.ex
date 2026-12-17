defmodule BeamWeb.Endpoint do
  @moduledoc """
  Phoenix Endpoint strictly bound to loopback (`127.0.0.1`) with signed and
  encrypted `HttpOnly`, `SameSite=Strict` cookies and strict `check_origin`.
  """

  use Phoenix.Endpoint, otp_app: :beam

  # Signed AND encrypted HttpOnly SameSite=Strict cookie for loopback HTTP.
  # Persisted `secret_key_base` (0600) in $BEAM_STATE_DIR ensures sessions
  # survive OTP restarts unless operator.token is rotated.
  @session_options [
    store: :cookie,
    key: "_beam_session",
    signing_salt: "beam_sig_v1",
    encryption_salt: "beam_enc_v1",
    http_only: true,
    same_site: "Strict",
    secure: false
  ]

  socket "/live", Phoenix.LiveView.Socket,
    websocket: [connect_info: [:peer_data, session: @session_options]],
    longpoll: false

  plug Plug.Static,
    at: "/",
    from: :beam,
    gzip: false,
    only: BeamWeb.static_paths()

  if code_reloading? do
    socket "/phoenix/live_reload/socket", Phoenix.LiveReloader.Socket
    plug Phoenix.LiveReloader
    plug Phoenix.CodeReloader
  end

  plug Plug.RequestId
  plug Plug.Telemetry, event_prefix: [:phoenix, :endpoint]

  plug Plug.Parsers,
    parsers: [:urlencoded, :multipart, :json],
    pass: ["*/*"],
    json_decoder: Phoenix.json_library()

  plug Plug.MethodOverride
  plug Plug.Head
  plug Plug.Session, @session_options
  plug BeamWeb.Router
end
