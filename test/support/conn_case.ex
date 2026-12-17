defmodule BeamWeb.ConnCase do
  @moduledoc """
  Test case template for Phoenix controller and LiveView tests.
  """

  use ExUnit.CaseTemplate

  alias Beam.Auth
  alias Beam.Auth.LocalSession
  alias BeamWeb.Auth, as: WebAuth

  using do
    quote do
      @endpoint BeamWeb.Endpoint

      use BeamWeb, :verified_routes

      import Plug.Conn
      import Phoenix.ConnTest
      import Phoenix.LiveViewTest
      import BeamWeb.ConnCase
    end
  end

  setup tags do
    Beam.DataCase.setup_sandbox(tags)
    {:ok, conn: Phoenix.ConnTest.build_conn()}
  end

  @doc """
  Authenticates `conn` as the local operator using the active `operator.token`,
  installing the signed session values (`operator_id`, `session_id`, `token_digest`).
  """
  @spec log_in_operator(Plug.Conn.t()) :: Plug.Conn.t()
  def log_in_operator(%Plug.Conn{} = conn) do
    token = LocalSession.read_operator_token()
    {:ok, operator} = Auth.authenticate_token(token)

    conn
    |> Phoenix.ConnTest.init_test_session(%{})
    |> WebAuth.log_in_operator(operator)
  end

  @doc """
  ExUnit setup helper returning `%{conn: authed_conn, operator: operator}`.
  """
  def register_and_log_in_operator(%{conn: conn}) do
    token = LocalSession.read_operator_token()
    {:ok, operator} = Auth.authenticate_token(token)

    authed_conn =
      conn
      |> Phoenix.ConnTest.init_test_session(%{})
      |> WebAuth.log_in_operator(operator)

    %{conn: authed_conn, operator: operator}
  end
end
