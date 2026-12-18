defmodule BeamWeb.Router do
  @moduledoc """
  Loopback-only Phoenix Router for `:beam`.

  All browser routes run `BeamWeb.Plugs.RequireLoopback` FIRST, ignoring
  proxy forwarding headers. Authenticated LiveViews run inside
  `live_session :authenticated` with live `token_digest` verification on both
  HTTP mount and WebSocket mount.
  """

  use BeamWeb, :router

  import BeamWeb.Auth

  pipeline :browser do
    plug BeamWeb.Plugs.RequireLoopback
    plug :accepts, ["html"]
    plug :fetch_session
    plug :fetch_live_flash
    plug :put_root_layout, html: {BeamWeb.Layouts, :root}
    plug :protect_from_forgery
    plug :put_secure_browser_headers
    plug :fetch_current_operator
  end

  pipeline :require_auth do
    plug :require_authenticated
  end

  # Public loopback unlock & session lifecycle endpoints
  scope "/", BeamWeb do
    pipe_through :browser

    get "/unlock", SessionController, :new
    post "/auth/session", SessionController, :create
    delete "/auth/session", SessionController, :delete
  end

  # Authenticated operator routes
  scope "/", BeamWeb do
    pipe_through [:browser, :require_auth]

    get "/", HomeRedirect, :index

    live_session :authenticated,
      on_mount: [
        {BeamWeb.Auth, :ensure_authenticated},
        {BeamWeb.NavHooks, :load_nav_state}
      ] do
      live "/overview", DashboardLive, :overview
      live "/agents", DashboardLive, :agents
      live "/activity", DashboardLive, :activity
      live "/usage", DashboardLive, :usage
      live "/settings", SetupLive, :settings
      live "/setup", SetupLive, :index
      live "/runs/new", NewRunLive, :new
      live "/runs/:id", RunLive, :show
      live "/runs/:id/permissions", PermissionsLive, :run
      live "/permissions", PermissionsLive, :all
      live "/runs/:id/review", ReviewLive, :show
      live "/history", HistoryLive, :index
      live "/history/:id", HistoryLive, :show
    end
  end
end
