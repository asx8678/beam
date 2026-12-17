defmodule BeamWeb.SessionController do
  @moduledoc """
  Handles loopback operator unlock (`GET /unlock`, `POST /auth/session`) and
  sign-out (`DELETE /auth/session`). Never logs raw token material.
  """

  use BeamWeb, :controller

  alias Beam.Auth
  alias Beam.Auth.LocalSession
  alias BeamWeb.Auth, as: WebAuth

  plug :put_layout, html: {BeamWeb.Layouts, :app}

  def new(conn, _params) do
    if conn.assigns[:current_operator] do
      redirect(conn, to: "/")
    else
      render(conn, :new,
        page_title: "Unlock",
        token_path: LocalSession.operator_token_path(),
        error_message: nil
      )
    end
  end

  def create(conn, params) do
    submitted_token = Map.get(params, "token") || get_in(params, ["session", "token"])

    case Auth.authenticate_token(submitted_token) do
      {:ok, operator} ->
        conn = WebAuth.log_in_operator(conn, operator)
        redirect_target = conn.assigns[:operator_return_to] || "/"

        conn
        |> put_flash(:info, "Local operator session unlocked.")
        |> redirect(to: redirect_target)

      {:error, :invalid_token} ->
        conn
        |> put_status(:unauthorized)
        |> render(:new,
          page_title: "Unlock",
          token_path: LocalSession.operator_token_path(),
          error_message: "Invalid operator token. Check operator.token and try again."
        )
    end
  end

  def delete(conn, _params) do
    conn
    |> put_flash(:info, "Signed out of local session.")
    |> WebAuth.log_out_operator()
  end
end
