defmodule Beam.Publishing.Verification do
  @moduledoc false
  alias Beam.Publishing.PublicationContext
  import Ecto.Query
  alias Beam.Sandbox.Policy
  alias Beam.Schemas.EvidenceItem
  alias Beam.Schemas.Task

  def load_baseline_reproducer_identity(repo, run, project) do
    baseline_ev =
      EvidenceItem
      |> where([e], e.run_id == ^run.id and e.evidence_kind == "reproduction_failure")
      |> order_by([e], desc: e.created_at)
      |> limit(1)
      |> repo.one()

    case baseline_ev do
      %EvidenceItem{} = item ->
        payload = PublicationContext.decode_json_map(item.structured_payload_json)

        %{
          check_name: PublicationContext.fetch_str(payload, :check_name),
          check_digest: item.check_digest
        }

      nil ->
        repro_task =
          Task
          |> where([t], t.run_id == ^run.id and t.kind == "reproduce")
          |> order_by([t], desc: t.inserted_at)
          |> limit(1)
          |> repo.one()

        check_name = repro_task && repro_task.check_name

        check_digest =
          if is_binary(check_name) do
            project.named_checks_json
            |> PublicationContext.decode_json_list()
            |> Enum.find(fn c ->
              is_map(c) and PublicationContext.fetch_str(c, :name) == check_name
            end)
            |> case do
              nil -> nil
              check_def -> Policy.compute_check_digest(check_def)
            end
          else
            nil
          end

        %{check_name: check_name, check_digest: check_digest}
    end
  end

  def matches_reproducer_identity?(%EvidenceItem{} = ev, repro_identity, verify_tasks) do
    payload = PublicationContext.decode_json_map(ev.structured_payload_json)

    ev_check_name =
      PublicationContext.fetch_str(payload, :check_name) ||
        find_task_check_name(verify_tasks, ev.task_id)

    cond do
      payload["reproducer_verified"] == false ->
        false

      is_binary(repro_identity.check_name) ->
        name_ok? = ev_check_name == repro_identity.check_name

        digest_ok? =
          is_nil(repro_identity.check_digest) or is_nil(ev.check_digest) or
            ev.check_digest == repro_identity.check_digest

        name_ok? and digest_ok?

      true ->
        payload["kind"] == "reproducer_pass" or payload["reproducer_verified"] == true
    end
  end

  defp find_task_check_name(tasks, task_id) when is_list(tasks) and is_binary(task_id) do
    case Enum.find(tasks, &(&1.id == task_id)) do
      %Task{check_name: name} -> name
      _ -> nil
    end
  end

  defp find_task_check_name(_, _), do: nil
end
