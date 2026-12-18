defmodule BeamWeb.ReviewLive.Compliance do
  @moduledoc false
  alias BeamWeb.ReviewLive.Presentation

  use BeamWeb, :html

  def compute_reserved_paths(reservations, tasks) do
    from_res = Enum.map(reservations, & &1.path_norm)

    from_tasks =
      tasks
      |> Enum.filter(&(&1.kind == "edit"))
      |> Enum.flat_map(fn t ->
        Presentation.decode_json_list(t.write_paths_json)
      end)
      |> Enum.filter(&is_binary/1)

    (from_res ++ from_tasks)
    |> Enum.uniq()
    |> Enum.sort()
  end

  def evaluate_write_path_compliance(run, changed_files, reserved_paths, events) do
    violation_events =
      Enum.filter(events, fn ev ->
        ev.event_type in ["path_reservation_violation", "reproducer_tampered"]
      end)

    file_statuses =
      Map.new(changed_files, fn file ->
        paths_to_check = Map.get(file, :raw_paths, [file.path])

        status =
          cond do
            run.read_only_mode ->
              :read_only

            reserved_paths == [] ->
              :unreserved

            Enum.all?(paths_to_check, &path_within_reservations?(&1, reserved_paths)) ->
              :reserved

            true ->
              :out_of_bounds
          end

        {file.path, status}
      end)

    out_of_bounds_files =
      changed_files
      |> Enum.filter(&(Map.get(file_statuses, &1.path) == :out_of_bounds))
      |> Enum.map(& &1.path)

    cond do
      run.read_only_mode ->
        %{
          status: :read_only,
          label: "Read-only review (0 writable paths)",
          violations: [],
          file_statuses: file_statuses
        }

      violation_events != [] or out_of_bounds_files != [] ->
        event_notes = Enum.map(violation_events, &"event: #{&1.event_type}")

        %{
          status: :violation,
          label: "Write-path violation detected",
          violations: out_of_bounds_files ++ event_notes,
          file_statuses: file_statuses
        }

      changed_files == [] ->
        %{
          status: :none,
          label: "No candidate edits yet",
          violations: [],
          file_statuses: file_statuses
        }

      reserved_paths == [] ->
        %{
          status: :warn,
          label: "No write reservations",
          violations: [],
          file_statuses: file_statuses
        }

      true ->
        %{
          status: :compliant,
          label: "All changed files within reserved write paths",
          violations: [],
          file_statuses: file_statuses
        }
    end
  end

  defp path_within_reservations?(path, reserved_paths) do
    norm = String.trim_leading(path, "./")

    Enum.any?(reserved_paths, fn res ->
      res == "." or norm == res or String.starts_with?(norm, res <> "/")
    end)
  end
end
