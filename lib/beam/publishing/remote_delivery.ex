defmodule Beam.Publishing.RemoteDelivery do
  @moduledoc false
  alias Beam.Publishing.Confirmation
  alias Beam.Publishing.PublicationContext
  alias Beam.Git.Publisher
  alias Beam.Git.Publisher.PRIdentity
  alias Beam.Schemas.Validations

  def execute_and_finalize_draft_pr(
        repo,
        actor_id,
        run,
        project,
        ext_action,
        task_id,
        attempt_id,
        receipt_ctx,
        opts,
        broadcast?
      ) do
    publisher_opts = PublicationContext.extract_publisher_opts(opts)
    target = PublicationContext.decode_json_map(ext_action.target_params_json)
    repo_ref = target["repo"] || project.repo_url
    head_branch = target["head_branch"]
    base_branch = target["base_branch"] || project.default_branch
    head_sha = ext_action.candidate_commit_sha || target["head_sha"]
    idem_key = ext_action.idempotency_key
    title = target["title"] || "Beam Draft PR"
    body = Publisher.embed_idempotency_trailer(target["body"] || "", idem_key)

    criteria = %{
      idempotency_key: idem_key,
      head_branch: head_branch,
      head_sha: head_sha,
      base_branch: base_branch
    }

    # Strictly OUTSIDE any SQLite transaction: ALWAYS find_existing_pr FIRST!
    provider_res =
      case Publisher.find_existing_pr(repo_ref, criteria, publisher_opts) do
        {:ok, %PRIdentity{} = existing_pr} ->
          {:ok, {:restored, existing_pr}}

        {:ok, :not_found} ->
          with {:ok, _push_info} <-
                 Publisher.push_branch(
                   repo_ref,
                   %{
                     remote_branch: head_branch,
                     head_branch: head_branch,
                     head_sha: head_sha,
                     run_branch: run.run_branch
                   },
                   publisher_opts
                 ),
               {:ok, %PRIdentity{} = created_pr} <-
                 Publisher.create_draft_pr(
                   repo_ref,
                   %{
                     head_branch: head_branch,
                     head_sha: head_sha,
                     base_branch: base_branch,
                     title: title,
                     body: body,
                     idempotency_key: idem_key,
                     draft: true
                   },
                   publisher_opts
                 ) do
            {:ok, {:created, created_pr}}
          end

        {:error, reason} ->
          {:error, reason}
      end

    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    case provider_res do
      {:ok, {mode, %PRIdentity{} = pr}} ->
        Confirmation.finalize_confirmed_pr(
          repo,
          actor_id,
          run,
          ext_action,
          task_id,
          attempt_id,
          pr,
          mode == :restored,
          false,
          receipt_ctx,
          now_utc,
          broadcast?
        )

      {:error, reason} ->
        Confirmation.mark_publish_error(
          repo,
          actor_id,
          run,
          ext_action,
          task_id,
          attempt_id,
          reason,
          receipt_ctx,
          now_utc,
          broadcast?
        )
    end
  end
end
