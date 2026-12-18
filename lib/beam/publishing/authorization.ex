defmodule Beam.Publishing.Authorization do
  @moduledoc false
  alias Beam.Publishing.PublicationContext
  import Ecto.Query

  alias Beam.Sandbox.Policy
  alias Beam.Schemas.ExternalAction
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Project
  alias Beam.Schemas.Validations

  def ensure_publish_decision!(
        repo,
        run,
        project,
        actor_id,
        request_id,
        candidate_sha,
        target_repo,
        target_branch,
        base_branch,
        task_id,
        attempt_id,
        pending_decision_id,
        now_utc
      ) do
    existing =
      if is_binary(pending_decision_id) do
        validate_existing_publish_decision!(
          repo,
          pending_decision_id,
          run,
          project,
          candidate_sha,
          target_repo,
          target_branch,
          base_branch,
          nil
        )
      else
        nil
      end

    case existing do
      %PendingDecision{} = found ->
        found

      nil ->
        inputs_digest =
          Policy.compute_inputs_digest(PublicationContext.decode_json_list(run.data_sources_json))

        resource = %{
          "repo" => target_repo,
          "target_branch" => target_branch,
          "base_branch" => base_branch,
          "candidate_commit_sha" => candidate_sha,
          "draft" => true
        }

        binding_digest =
          Policy.compute_request_binding_digest(%{
            run_id: run.id,
            task_id: task_id,
            attempt_id: attempt_id,
            check_name: nil,
            base_commit_sha: run.base_commit_sha,
            candidate_commit_sha: candidate_sha,
            target_revision_sha: nil,
            inputs_digest: inputs_digest,
            policy_version: project.policy_version,
            runner_profile: Policy.default_profile(),
            action_type: "git_create_pr",
            resource_canonical: resource
          })

        short_sha = String.slice(candidate_sha, 0, 7)

        cs =
          PendingDecision.changeset(%PendingDecision{}, %{
            id: Validations.uuid7(),
            run_id: run.id,
            task_id: task_id,
            attempt_id: attempt_id,
            decision_kind: "git_publish_pr",
            policy_outcome: "approval_needed",
            policy_version: project.policy_version,
            base_commit_sha: run.base_commit_sha,
            candidate_commit_sha: candidate_sha,
            inputs_digest: inputs_digest,
            request_binding_digest: binding_digest,
            action_type: "git_create_pr",
            resource_canonical: resource,
            exact_operation:
              "Push verified candidate `#{short_sha}` (#{candidate_sha}) to `#{target_branch}` and open one Draft PR against `#{base_branch}`.",
            what_leaves_machine:
              "Verified candidate commits on `#{target_branch}` are pushed to configured Git remote after passing Git.Safety checks.",
            what_test_receives: "One Draft Pull Request bound by deterministic idempotency key.",
            agent_rationale: "Operator-authorized Draft PR publication.",
            status: "approved_consumed",
            expires_at: DateTime.add(now_utc, 300, :second),
            decided_by: actor_id,
            decided_at: now_utc,
            decision_request_id: request_id
          })

        repo.insert!(cs)
    end
  end

  def validate_existing_publish_decision!(
        repo,
        pending_decision_id,
        run,
        project,
        candidate_sha,
        target_repo,
        target_branch,
        base_branch,
        allowed_ext_action_id
      ) do
    case repo.get(PendingDecision, pending_decision_id) do
      %PendingDecision{
        run_id: run_id,
        decision_kind: "git_publish_pr",
        status: "approved_consumed",
        candidate_commit_sha: ^candidate_sha,
        consumed_external_action_id: consumed_id
      } = d
      when run_id == run.id ->
        allowed_consumption? =
          is_nil(consumed_id) or
            (is_binary(allowed_ext_action_id) and consumed_id == allowed_ext_action_id)

        if allowed_consumption? and
             publish_decision_matches_target?(d, project, target_repo, target_branch, base_branch) do
          d
        else
          repo.rollback(:invalid_publish_decision)
        end

      _ ->
        repo.rollback(:invalid_publish_decision)
    end
  end

  defp allowed_target_repos(%Project{} = project) do
    companions =
      project.allowed_companion_repos_json
      |> PublicationContext.decode_json_list()
      |> Enum.flat_map(fn
        repo_url when is_binary(repo_url) ->
          trimmed = String.trim(repo_url)
          if trimmed == "", do: [], else: [trimmed]

        %{} = map ->
          case PublicationContext.fetch_str(map, :repo_url) ||
                 PublicationContext.fetch_str(map, :url) ||
                 PublicationContext.fetch_str(map, :repo) do
            nil -> []
            url -> [url]
          end

        _ ->
          []
      end)

    primary =
      if is_binary(project.repo_url) and String.trim(project.repo_url) != "" do
        [String.trim(project.repo_url)]
      else
        []
      end

    Enum.uniq(primary ++ companions)
  end

  def allowed_target_repo?(target_repo, %Project{} = project) when is_binary(target_repo) do
    trimmed = String.trim(target_repo)
    trimmed != "" and trimmed in allowed_target_repos(project)
  end

  def allowed_target_repo?(_, _), do: false

  def publish_decision_matches_target?(
        %PendingDecision{} = decision,
        project,
        target_repo,
        target_branch,
        base_branch
      ) do
    res = PublicationContext.decode_json_map(decision.resource_canonical)

    bound_repo =
      PublicationContext.fetch_str(res, :repo) ||
        PublicationContext.fetch_str(res, :target_repo) || project.repo_url

    bound_branch =
      PublicationContext.fetch_str(res, :target_branch) ||
        PublicationContext.fetch_str(res, :head_branch)

    bound_base =
      PublicationContext.fetch_str(res, :base_branch) || project.default_branch

    is_binary(bound_branch) and
      bound_repo == target_repo and
      bound_branch == target_branch and
      bound_base == base_branch
  end

  def check_active_candidate_publish_conflict(repo, run_id, candidate_sha, exclude_id) do
    base_query =
      ExternalAction
      |> where(
        [ea],
        ea.run_id == ^run_id and
          ea.action_kind in ["git_create_pr", "git_push_branch"] and
          ea.candidate_commit_sha == ^candidate_sha and
          ea.status in ["in_flight", "uncertain_needs_reconcile"]
      )

    query =
      if is_binary(exclude_id) do
        where(base_query, [ea], ea.id != ^exclude_id)
      else
        base_query
      end

    case query |> limit(1) |> repo.one() do
      %ExternalAction{status: "in_flight"} ->
        {:error, :publish_in_flight}

      %ExternalAction{status: "uncertain_needs_reconcile"} ->
        {:error, :publish_uncertain_needs_reconcile}

      nil ->
        :ok
    end
  end
end
