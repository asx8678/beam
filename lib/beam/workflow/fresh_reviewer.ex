defmodule Beam.Workflow.FreshReviewer do
  @moduledoc """
  Dispatches an independent fresh reviewer ACP session (`haiku_reviewer` by
  default, or `opus_reviewer` when explicitly pre-reserved for Critical runs)
  with **only** the original claim, cited `evidence_items`, diffs, and
  measurements — never the author's session or prior worker transcripts
  (`IMPLEMENTATION_PLAN.md` §4.3, M5).

  Disagreement sets `certainty: "disputed"` and `finding_status: "disputed"`
  and requires new measurements or authoritative sources to resolve
  (`can_resolve_dispute?/2`).
  """

  @doc """
  Spawns a brand-new independent reviewer ACP session (never reusing any author
  session) to challenge a claim using ONLY the claim, cited evidence, diffs,
  and measurements.

  `review_input` keys:
  - `:claim` (required string) — the original claim or finding under review
  - `:evidence_items` — list of `%EvidenceItem{}` or compact citation maps
  - `:measurements` — list of measurements/metrics
  - `:diff` — optional bounded diff snippet
  - `:author_session_id` — optional author session ID (asserted distinct from reviewer session)
  - `:reviewer_profile` — `"haiku_reviewer"` (default) or `"opus_reviewer"`
  - `:run_id`, `:task_id`, `:attempt_id` — optional identifiers for persistence

  Options:
  - `:adapter` — ACP client module override (default configured `Beam.ACP.Client`)
  - `:scenario` — optional `FakePeer` scenario map
  - `:persist` — when `true` and `run_id` / `task_id` / `attempt_id` provided,
    persists `evidence_items` (`evidence_kind: "reviewer_verdict"`) and updates
    `tasks.finding_status` (`accepted_confirmed | accepted_unknown | disputed`)
  - `:repo`, `:dynamic_repo`, `:broadcast`
  """
  @spec review(map(), keyword()) :: {:ok, map()} | {:error, term()}
  defdelegate review(review_input, opts \\ []), to: Beam.Workflow.FreshReviewer.Review

  @doc """
  Determines whether a `"disputed"` finding can be resolved by `resolution_input`.

  Disagreement between author and fresh reviewer can ONLY be resolved with new
  measurements or authoritative cited sources — never opinion alone.
  """
  @spec can_resolve_dispute?(map()) ::
          {:ok, :resolvable} | {:error, :requires_measurements_or_sources}
  defdelegate can_resolve_dispute?(resolution_input), to: Beam.Workflow.FreshReviewer.Review
end
