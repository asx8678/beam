defmodule BeamWeb.HomeRedirect do
  @moduledoc """
  Redirects authenticated `/` requests to `/runs/:id` when
  `Beam.Runs.get_active_run/0` returns an active non-terminal run, or
  `/runs/new` otherwise.
  """

  use BeamWeb, :controller

  alias Beam.Runs
  alias Beam.Schemas.Run

  def index(conn, _params) do
    target =
      case active_run() do
        %Run{id: run_id} when is_binary(run_id) -> ~p"/runs/#{run_id}"
        _ -> ~p"/runs/new"
      end

    redirect(conn, to: target)
  end

  defp active_run do
    case Runs.get_active_run() do
      %Run{status: status} = run ->
        if status in Run.active_statuses(), do: run, else: nil

      _ ->
        nil
    end
  rescue
    _ -> nil
  end
end
