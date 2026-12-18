defmodule BeamWeb.RunLive.Artifacts do
  @moduledoc false
  alias BeamWeb.RunLive.Presentation
  import Ecto.Query
  alias Beam.Redactor
  alias Beam.Repo
  alias Beam.Schemas.ArtifactRecord
  @artifact_preview_bytes 4_096
  use BeamWeb, :html

  def load_task_artifacts(run_id, task_id) do
    ArtifactRecord
    |> where([a], a.run_id == ^run_id and a.task_id == ^task_id)
    |> order_by([a], desc: a.created_at)
    |> Repo.all()
    |> Enum.map(&decorate_artifact/1)
  rescue
    _ -> []
  end

  defp decorate_artifact(%ArtifactRecord{} = record) do
    preview =
      if is_nil(record.purged_at) and is_binary(record.storage_path) and
           File.regular?(record.storage_path) do
        case File.open(record.storage_path, [:read, :binary], fn io ->
               IO.binread(io, @artifact_preview_bytes)
             end) do
          {:ok, data} when is_binary(data) -> Redactor.redact(data)
          _ -> nil
        end
      else
        nil
      end

    %{record: record, preview: preview}
  end

  def resolve_task_write_paths(task, write_reservations_by_task) do
    from_table =
      write_reservations_by_task
      |> Map.get(task.id, [])
      |> Enum.map(& &1.path_norm)

    if from_table != [] do
      from_table
    else
      Presentation.decode_json_list(task.write_paths_json)
    end
  end
end
