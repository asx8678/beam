defmodule Beam.Auth.Operator do
  @moduledoc """
  Authenticated local operator principal assigned to HTTP connections, LiveView
  sockets, and authorized domain context calls.
  """

  @enforce_keys [:id, :session_id, :role]
  defstruct [:id, :session_id, :role, :token_digest]

  @type t :: %__MODULE__{
          id: String.t(),
          session_id: String.t(),
          role: :local_owner,
          token_digest: String.t() | nil
        }
end

defmodule Beam.Auth.UnauthorizedError do
  @moduledoc """
  Raised when an unauthenticated or revoked operator attempts an authorized action.
  """

  defexception message: "unauthorized operator action", plug_status: 403
end

defmodule Beam.Auth do
  @moduledoc """
  Local operator authentication and server-side authorization context.

  Every mutating command in `Beam` re-verifies the operator against the
  live `operator.token` digest via `authorize!/3` rather than trusting stale
  socket assigns or client params.
  """

  alias Beam.Auth.{LocalSession, Operator, UnauthorizedError}

  @owner_id "local_owner"

  @doc """
  Authenticates a raw submitted token against the live `operator.token`.
  Returns `{:ok, %Operator{}}` with a fresh `session_id` on success.
  """
  @spec authenticate_token(term()) :: {:ok, Operator.t()} | {:error, :invalid_token}
  def authenticate_token(submitted_token) do
    with {:ok, digest} <- LocalSession.verify_token(submitted_token) do
      {:ok,
       %Operator{
         id: @owner_id,
         session_id: generate_session_id(),
         role: :local_owner,
         token_digest: digest
       }}
    end
  end

  @doc """
  Verifies either a raw 64-char SHA-256 `token_digest` binary OR a Phoenix
  session map (`%{"operator_id" => ..., "session_id" => ..., "token_digest" => ...}`)
  against the live `operator.token`.
  """
  @spec verify_session_digest(map() | String.t() | term()) ::
          :ok | {:ok, Operator.t()} | {:error, :invalid_session | :unauthorized}
  def verify_session_digest(%{
        "operator_id" => @owner_id,
        "session_id" => session_id,
        "token_digest" => digest
      })
      when is_binary(session_id) and session_id != "" and is_binary(digest) do
    case verify_active(session_id, digest) do
      :ok ->
        {:ok,
         %Operator{
           id: @owner_id,
           session_id: session_id,
           role: :local_owner,
           token_digest: digest
         }}

      {:error, :invalid_session} ->
        {:error, :unauthorized}
    end
  end

  def verify_session_digest(digest) when is_binary(digest) do
    LocalSession.verify_token_digest(digest)
  end

  def verify_session_digest(_), do: {:error, :unauthorized}

  @doc """
  Checks whether `operator` is currently authorized to perform `action` on
  `resource`, re-verifying the live `operator.token` digest on every call.
  """
  @spec authorize(term(), atom(), term()) :: :ok | {:error, :unauthorized}
  def authorize(
        %Operator{id: @owner_id, role: :local_owner, session_id: sid, token_digest: digest},
        action,
        _resource
      )
      when is_binary(sid) and sid != "" and is_atom(action) do
    case verify_active(sid, digest) do
      :ok -> :ok
      {:error, :invalid_session} -> {:error, :unauthorized}
    end
  end

  def authorize(_operator, _action, _resource), do: {:error, :unauthorized}

  defp verify_active(id, digest) do
    if Beam.Auth.Revocations.active?(id),
      do: LocalSession.verify_token_digest(digest),
      else: {:error, :invalid_session}
  end

  @doc """
  Same as `authorize/3`, raising `Beam.Auth.UnauthorizedError` on failure.
  """
  @spec authorize!(term(), atom(), term()) :: :ok
  def authorize!(operator, action, resource) do
    case authorize(operator, action, resource) do
      :ok ->
        :ok

      {:error, :unauthorized} ->
        raise UnauthorizedError,
          message: "operator not authorized for action #{inspect(action)}"
    end
  end

  defp generate_session_id do
    <<a::32, b::16, c::16, d::16, e::48>> = :crypto.strong_rand_bytes(16)
    # RFC 4122 v4 UUID formatting
    c_v4 = Bitwise.bor(Bitwise.band(c, 0x0FFF), 0x4000)
    d_var = Bitwise.bor(Bitwise.band(d, 0x3FFF), 0x8000)

    :io_lib.format("~8.16.0b-~4.16.0b-~4.16.0b-~4.16.0b-~12.16.0b", [a, b, c_v4, d_var, e])
    |> IO.iodata_to_binary()
  end
end
