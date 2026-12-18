defmodule BeamWeb.Auth do
  @moduledoc """
  Two-phase operator authentication for `:beam`:

  1. HTTP Plugs (`fetch_current_operator/2`, `require_authenticated/2`) validate
     the session's `token_digest` against the live `operator.token`.
  2. LiveView `on_mount(:ensure_authenticated, ...)` repeats live `token_digest`
     verification on BOTH the initial disconnected HTTP mount and the connected
     WebSocket mount (plus verifies loopback `peer_data` on WebSocket connect).
  """

  import Plug.Conn
  import Phoenix.Controller

  alias Beam.Auth
  alias Beam.Auth.Operator
  alias BeamWeb.Plugs.RequireLoopback

  @session_keys ["operator_id", "session_id", "token_digest"]

  # ---------------------------------------------------------------------------
  # HTTP Plugs
  # ---------------------------------------------------------------------------

  @doc """
  Reads the operator session cookie and verifies `token_digest` against the
  live `operator.token`, assigning `:current_operator` (or `nil`).
  """
  def fetch_current_operator(conn, _opts) do
    session_payload =
      Map.new(@session_keys, fn key -> {key, get_session(conn, key)} end)

    case Auth.verify_session_digest(session_payload) do
      {:ok, %Operator{} = operator} ->
        assign(conn, :current_operator, operator)

      {:error, _} ->
        assign(conn, :current_operator, nil)
    end
  end

  @doc """
  Requires an authenticated local operator. Redirects unauthenticated or
  token-rotated sessions to `/unlock`.
  """
  def require_authenticated(conn, _opts) do
    conn =
      if Map.has_key?(conn.assigns, :current_operator) do
        conn
      else
        fetch_current_operator(conn, [])
      end

    case conn.assigns.current_operator do
      %Operator{} ->
        conn

      nil ->
        conn
        |> maybe_store_return_to()
        |> clear_operator_session_keys()
        |> redirect(to: "/unlock")
        |> halt()
    end
  end

  @doc """
  Redirects already-authenticated operators away from `/unlock` to `/`.
  """
  def redirect_if_authenticated(conn, _opts) do
    conn =
      if Map.has_key?(conn.assigns, :current_operator) do
        conn
      else
        fetch_current_operator(conn, [])
      end

    if conn.assigns.current_operator do
      conn
      |> redirect(to: "/")
      |> halt()
    else
      conn
    end
  end

  @doc """
  Persists the authenticated `%Operator{}` into a renewed, signed+encrypted
  session cookie without storing the raw `operator.token`.
  """
  def log_in_operator(conn, %Operator{} = operator) do
    return_to = get_session(conn, :operator_return_to)

    conn =
      conn
      |> renew_session()
      |> put_session("operator_id", operator.id)
      |> put_session("session_id", operator.session_id)
      |> put_session("live_socket_id", "operator:#{operator.session_id}")
      |> put_session("token_digest", operator.token_digest)
      |> assign(:current_operator, operator)

    if is_binary(return_to) and safe_return_path?(return_to) do
      assign(conn, :operator_return_to, return_to)
    else
      assign(conn, :operator_return_to, "/")
    end
  end

  @doc """
  Drops the operator session cookie and redirects to `/unlock`.
  """
  def log_out_operator(conn) do
    if id = get_session(conn, :session_id) do
      Beam.Auth.Revocations.revoke!(id)
      BeamWeb.Endpoint.broadcast("operator:#{id}", "disconnect", %{})
    end

    conn
    |> renew_session()
    |> configure_session(drop: true)
    |> assign(:current_operator, nil)
    |> redirect(to: "/unlock")
  end

  # ---------------------------------------------------------------------------
  # LiveView on_mount Hook
  # ---------------------------------------------------------------------------

  @doc """
  LiveView `on_mount` hook enforcing live `token_digest` verification on BOTH
  initial HTTP render and connected WebSocket mount.
  """
  def on_mount(:ensure_authenticated, _params, session, socket) do
    with :ok <- verify_socket_loopback(socket),
         {:ok, %Operator{} = operator} <- Auth.verify_session_digest(session) do
      socket =
        socket
        |> Phoenix.Component.assign(:current_operator, operator)
        |> Phoenix.Component.assign_new(:pending_approvals_count, fn -> 0 end)
        |> Phoenix.Component.assign_new(:active_run_summary, fn -> nil end)

      {:cont, socket}
    else
      {:error, _reason} ->
        {:halt, Phoenix.LiveView.redirect(socket, to: "/unlock")}
    end
  end

  @doc """
  Handles an expired or rotated operator session during a LiveView event by
  flashing an error and redirecting cleanly to `/unlock`.
  """
  @spec handle_unauthorized(Phoenix.LiveView.Socket.t()) ::
          {:noreply, Phoenix.LiveView.Socket.t()}
  def handle_unauthorized(socket) do
    {:noreply,
     socket
     |> Phoenix.LiveView.put_flash(
       :error,
       "Operator session is no longer authorized. Please unlock again."
     )
     |> Phoenix.LiveView.redirect(to: "/unlock")}
  end

  @doc """
  Runs a LiveView event callback and converts any raised
  `Beam.Auth.UnauthorizedError` into a clean redirect to `/unlock`.
  """
  @spec with_authorized_event(Phoenix.LiveView.Socket.t(), (-> term())) :: term()
  def with_authorized_event(socket, fun) when is_function(fun, 0) do
    fun.()
  rescue
    Beam.Auth.UnauthorizedError ->
      handle_unauthorized(socket)
  end

  # ---------------------------------------------------------------------------
  # Private Helpers
  # ---------------------------------------------------------------------------

  defp verify_socket_loopback(socket) do
    if Phoenix.LiveView.connected?(socket) do
      case Phoenix.LiveView.get_connect_info(socket, :peer_data) do
        %{address: ip} ->
          if RequireLoopback.loopback_ip?(ip), do: :ok, else: {:error, :non_loopback}

        _ ->
          {:error, :missing_peer_data}
      end
    else
      :ok
    end
  end

  defp renew_session(conn) do
    conn
    |> configure_session(renew: true)
    |> clear_session()
  end

  defp clear_operator_session_keys(conn) do
    Enum.reduce(@session_keys, conn, fn key, acc -> delete_session(acc, key) end)
  end

  defp maybe_store_return_to(%{method: "GET", request_path: path} = conn) do
    full_path =
      case conn.query_string do
        "" -> path
        qs -> "#{path}?#{qs}"
      end

    if safe_return_path?(full_path) do
      put_session(conn, :operator_return_to, full_path)
    else
      conn
    end
  end

  defp maybe_store_return_to(conn), do: conn

  @doc false
  def safe_return_path?(path) when is_binary(path) do
    String.starts_with?(path, "/") and
      not String.starts_with?(path, "//") and
      not String.contains?(path, "\\") and
      not String.starts_with?(path, "/unlock") and
      not String.starts_with?(path, "/auth/")
  end

  def safe_return_path?(_), do: false
end
