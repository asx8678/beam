defmodule BeamWeb.RunLive.RequestIds do
  @moduledoc false

  alias Beam.Schemas.Validations
  use BeamWeb, :html

  def fresh_control_request_ids do
    %{
      queue_correction: Validations.uuid7(),
      pause_run: Validations.uuid7(),
      resume_run: Validations.uuid7(),
      cancel_run: Validations.uuid7(),
      attach_snapshot: Validations.uuid7(),
      human_critical_review: Validations.uuid7(),
      increase_opus_budget: Validations.uuid7(),
      resolve_effort_mismatch: Validations.uuid7()
    }
  end

  def extract_request_id(params, socket, key) when is_map(params) do
    case Map.get(params, "request_id") do
      id when is_binary(id) and id != "" -> id
      _ -> Map.fetch!(socket.assigns.control_request_ids, key)
    end
  end

  def rotate_request_id(socket, key) do
    updated = Map.put(socket.assigns.control_request_ids, key, Validations.uuid7())
    assign(socket, :control_request_ids, updated)
  end
end
