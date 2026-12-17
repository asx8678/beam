defmodule Beam.Events do
  @moduledoc """
  Append-only per-run event persistence (`run_events`), post-commit PubSub
  fan-out (`Beam.PubSub`), LiveView reconnect catch-up queries, and atomic
  `(scope_key, request_id)` command deduplication (`command_receipts`).

  Callers MUST invoke `append_event/2` or `append_event!/2` inside a
  `BEGIN IMMEDIATE` transaction and call `broadcast_after_commit/1` strictly
  after the transaction commits.
  """

  import Ecto.Query

  alias Beam.{Redactor, Repo}
  alias Beam.Schemas.{CommandReceipt, RunEvent, Validations}

  @runs_index_topic "runs:index"
  @approvals_topic "approvals:pending"

  @runs_index_event_types MapSet.new([
                            "run_created",
                            "run_started",
                            "run_status_changed",
                            "run_paused",
                            "run_resumed",
                            "run_completed",
                            "run_failed",
                            "run_cancelled",
                            "risk_reclassified",
                            "candidate_changed",
                            "pr_head_changed",
                            "opus_turn_reserved",
                            "opus_delivery_reconciled",
                            "paid_dispatch_stopped_credit_threshold"
                          ])

  @approvals_event_types MapSet.new([
                           "decision_requested",
                           "decision_blocked",
                           "decision_approved",
                           "decision_denied",
                           "decision_expired",
                           "decision_invalidated",
                           "opus_review_expired_no_turns_remaining"
                         ])

  # ---------------------------------------------------------------------------
  # Topic Helpers
  # ---------------------------------------------------------------------------

  @doc "PubSub topic for per-run incremental events."
  @spec run_topic(String.t()) :: String.t()
  def run_topic(run_id) when is_binary(run_id), do: "run:#{run_id}"

  @doc "PubSub topic for active/historical run index summaries."
  @spec runs_index_topic() :: String.t()
  def runs_index_topic, do: @runs_index_topic

  @doc "PubSub topic for pending approvals badge & PermissionsLive updates."
  @spec approvals_topic() :: String.t()
  def approvals_topic, do: @approvals_topic

  # ---------------------------------------------------------------------------
  # Append-Only Run Events
  # ---------------------------------------------------------------------------

  @doc """
  Atomically allocates the next monotonic per-run `seq = max(seq, last_event_seq) + 1`,
  updates `runs.last_event_seq`, and inserts into `run_events`.

  Designed to run inside an active `BEGIN IMMEDIATE` transaction (if not already
  in a transaction, opens one automatically). Does NOT broadcast to PubSub;
  callers must pass the returned `%RunEvent{}` to `broadcast_after_commit/1`
  strictly after commit.
  """
  @spec append_event(String.t(), map() | keyword(), keyword()) ::
          {:ok, RunEvent.t()} | {:error, term()}
  def append_event(run_id, attrs, opts \\ [])
      when is_binary(run_id) and (is_map(attrs) or is_list(attrs)) do
    repo = Keyword.get(opts, :repo, Repo)
    attrs_map = normalize_event_attrs(attrs)

    run_in_immediate_tx(repo, fn ->
      do_append_event(repo, run_id, attrs_map)
    end)
  end

  @doc """
  Bang variant of `append_event/3`. Returns `%RunEvent{}` or raises on failure.
  """
  @spec append_event!(String.t(), map() | keyword(), keyword()) :: RunEvent.t()
  def append_event!(run_id, attrs, opts \\ []) do
    case append_event(run_id, attrs, opts) do
      {:ok, %RunEvent{} = event} ->
        event

      {:error, reason} ->
        raise RuntimeError,
              "failed to append run_event for run #{inspect(run_id)}: #{inspect(reason)}"
    end
  end

  defp do_append_event(repo, run_id, attrs_map) do
    case repo.query(
           """
           SELECT r.last_event_seq, COALESCE(MAX(e.seq), 0)
           FROM runs r
           LEFT JOIN run_events e ON e.run_id = r.id
           WHERE r.id = ?1
           GROUP BY r.id
           """,
           [run_id]
         ) do
      {:ok, %{rows: [[last_event_seq, max_seq]]}} ->
        next_seq = max(last_event_seq || 0, max_seq || 0) + 1
        occurred_at = resolve_timestamp(attrs_map[:occurred_at])
        occurred_at_iso = Validations.iso8601_usec(occurred_at)
        payload_json = encode_redacted_payload(attrs_map)

        event_params = %{
          run_id: run_id,
          seq: next_seq,
          event_type: attrs_map[:event_type],
          entity_type: attrs_map[:entity_type],
          entity_id: attrs_map[:entity_id],
          actor: attrs_map[:actor] || "system",
          payload_json: payload_json,
          occurred_at: occurred_at
        }

        changeset = RunEvent.changeset(%RunEvent{}, event_params)

        with {:ok, %RunEvent{} = event} <- repo.insert(changeset),
             {:ok, _} <-
               repo.query(
                 "UPDATE runs SET last_event_seq = ?1, updated_at = ?2 WHERE id = ?3",
                 [next_seq, occurred_at_iso, run_id]
               ) do
          {:ok, event}
        end

      {:ok, %{rows: []}} ->
        {:error, :run_not_found}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # ---------------------------------------------------------------------------
  # Post-Commit PubSub Broadcasts
  # ---------------------------------------------------------------------------

  @doc """
  Broadcasts a committed `%RunEvent{}` (or list of `%RunEvent{}`s sorted in
  ascending `seq` order) to `Beam.PubSub`.

  - Always broadcasts `{:run_event, event}` on `"run:\#{event.run_id}"`.
  - Broadcasts summary updates to `"runs:index"` and `"approvals:pending"` when
    applicable for the event type.
  """
  @spec broadcast_after_commit(RunEvent.t() | [RunEvent.t()]) :: :ok
  def broadcast_after_commit(events) when is_list(events) do
    events
    |> Enum.sort_by(& &1.seq)
    |> Enum.each(&broadcast_after_commit/1)

    :ok
  end

  def broadcast_after_commit(%RunEvent{} = event) do
    if Process.whereis(Beam.PubSub) do
      Phoenix.PubSub.broadcast(Beam.PubSub, run_topic(event.run_id), {:run_event, event})

      if MapSet.member?(@runs_index_event_types, event.event_type) do
        Phoenix.PubSub.broadcast(
          Beam.PubSub,
          @runs_index_topic,
          {:run_summary_updated,
           %{
             run_id: event.run_id,
             seq: event.seq,
             event_type: event.event_type,
             occurred_at: event.occurred_at
           }}
        )
      end

      if MapSet.member?(@approvals_event_types, event.event_type) do
        Phoenix.PubSub.broadcast(
          Beam.PubSub,
          @approvals_topic,
          {:approvals_updated,
           %{
             run_id: event.run_id,
             seq: event.seq,
             event_type: event.event_type,
             entity_id: event.entity_id,
             occurred_at: event.occurred_at
           }}
        )
      end
    end

    :ok
  end

  # ---------------------------------------------------------------------------
  # LiveView Reconnect Catch-Up Queries
  # ---------------------------------------------------------------------------

  @doc """
  Returns committed `%RunEvent{}` rows for `run_id` with `seq > after_seq`,
  ordered ascending by `seq`, capped to `limit` (default `200`).
  """
  @spec list_events_since(String.t(), non_neg_integer(), pos_integer(), keyword()) ::
          [RunEvent.t()]
  def list_events_since(run_id, after_seq \\ 0, limit \\ 200, opts \\ [])
      when is_binary(run_id) and is_integer(after_seq) and after_seq >= 0 and
             is_integer(limit) and limit > 0 do
    repo = Keyword.get(opts, :repo, Repo)

    RunEvent
    |> where([e], e.run_id == ^run_id and e.seq > ^after_seq)
    |> order_by([e], asc: e.seq)
    |> limit(^limit)
    |> repo.all()
  end

  # ---------------------------------------------------------------------------
  # Atomic Command Receipt Deduplication
  # ---------------------------------------------------------------------------

  @doc """
  Computes the canonical 64-char SHA-256 `payload_digest` for command
  deduplication and tamper detection.
  """
  @spec payload_digest(term()) :: String.t()
  def payload_digest(payload) do
    payload
    |> Validations.canonical_json()
    |> Validations.sha256_hex()
  end

  @doc """
  Checks whether a `(scope_key, request_id)` command receipt already exists.

  Returns:
  - `:miss` if no receipt exists yet
  - `{:replayed, %CommandReceipt{}}` if an existing receipt matches `digest`
  - `{:error, :request_id_conflict}` if an existing receipt has a different `payload_digest`
  """
  @spec check_command_receipt(String.t(), String.t(), String.t(), keyword()) ::
          :miss | {:replayed, CommandReceipt.t()} | {:error, :request_id_conflict}
  def check_command_receipt(scope_key, request_id, digest, opts \\ [])
      when is_binary(scope_key) and is_binary(request_id) and is_binary(digest) do
    repo = Keyword.get(opts, :repo, Repo)

    case repo.get_by(CommandReceipt, scope_key: scope_key, request_id: request_id) do
      nil ->
        :miss

      %CommandReceipt{payload_digest: ^digest} = existing ->
        {:replayed, existing}

      %CommandReceipt{} ->
        {:error, :request_id_conflict}
    end
  end

  @doc """
  Atomically records an idempotent command receipt keyed by `(scope_key, request_id)`.

  If a receipt for `(scope_key, request_id)` already exists:
  - matching `payload_digest` returns `{:replayed, existing_receipt}` (zero mutation);
  - mismatched `payload_digest` returns `{:error, :request_id_conflict}`.

  Options:
  - `:run_id` - optional run UUID
  - `:actor` - operator/actor string (default `"local_owner"`)
  - `:payload` - original command payload to hash into `payload_digest`
  - `:payload_digest` - explicit 64-char hex digest (overrides `:payload`)
  - `:outcome` - `"accepted"` (default) or `"rejected"`
  - `:repo` - Ecto repo module (default `Beam.Repo`)
  """
  @spec record_command_receipt(String.t(), String.t(), String.t(), map(), keyword()) ::
          {:ok, CommandReceipt.t()}
          | {:replayed, CommandReceipt.t()}
          | {:error, :request_id_conflict | Ecto.Changeset.t() | term()}
  def record_command_receipt(scope_key, request_id, command_name, result_map, opts \\ [])
      when is_binary(scope_key) and is_binary(request_id) and is_binary(command_name) and
             is_map(result_map) do
    repo = Keyword.get(opts, :repo, Repo)
    digest = resolve_payload_digest(command_name, result_map, opts)
    outcome = opts |> Keyword.get(:outcome, "accepted") |> to_string()
    actor = opts |> Keyword.get(:actor, "local_owner") |> to_string()
    run_id = Keyword.get(opts, :run_id)
    response_json = result_map |> Redactor.redact() |> Jason.encode!()

    run_in_immediate_tx(repo, fn ->
      case check_command_receipt(scope_key, request_id, digest, repo: repo) do
        {:replayed, existing} ->
          {:replayed, existing}

        {:error, :request_id_conflict} ->
          {:error, :request_id_conflict}

        :miss ->
          attrs = %{
            scope_key: scope_key,
            run_id: run_id,
            request_id: request_id,
            command_type: command_name,
            actor: actor,
            payload_digest: digest,
            outcome: outcome,
            response_json: response_json,
            created_at: Validations.utc_now_usec()
          }

          %CommandReceipt{}
          |> CommandReceipt.changeset(attrs)
          |> repo.insert()
      end
    end)
  end

  @doc """
  Decodes the stored JSON response from a `%CommandReceipt{}`.
  """
  @spec decode_receipt_response(CommandReceipt.t()) :: {:ok, term()} | {:error, term()}
  def decode_receipt_response(%CommandReceipt{response_json: json}) do
    Jason.decode(json)
  end

  # ---------------------------------------------------------------------------
  # Internal Helpers
  # ---------------------------------------------------------------------------

  defp run_in_immediate_tx(repo, fun) do
    if repo.in_transaction?() do
      fun.()
    else
      case repo.transaction(
             fn ->
               case fun.() do
                 {:ok, val} -> {:ok, val}
                 {:replayed, val} -> {:replayed, val}
                 {:error, reason} -> repo.rollback(reason)
               end
             end,
             mode: :immediate
           ) do
        {:ok, {:ok, val}} -> {:ok, val}
        {:ok, {:replayed, val}} -> {:replayed, val}
        {:error, reason} -> {:error, reason}
      end
    end
  end

  defp normalize_event_attrs(attrs) when is_list(attrs), do: Map.new(attrs)

  defp normalize_event_attrs(attrs) when is_map(attrs) do
    %{
      event_type: fetch_key(attrs, :event_type),
      entity_type: fetch_key(attrs, :entity_type),
      entity_id: fetch_key(attrs, :entity_id),
      actor: fetch_key(attrs, :actor),
      payload: fetch_key(attrs, :payload),
      payload_json: fetch_key(attrs, :payload_json),
      occurred_at: fetch_key(attrs, :occurred_at)
    }
  end

  defp fetch_key(map, atom_key) do
    case Map.fetch(map, atom_key) do
      {:ok, val} -> val
      :error -> Map.get(map, Atom.to_string(atom_key))
    end
  end

  defp encode_redacted_payload(%{payload: payload}) when not is_nil(payload) do
    payload
    |> Redactor.redact()
    |> Jason.encode!()
  end

  defp encode_redacted_payload(%{payload_json: json}) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, decoded} -> decoded |> Redactor.redact() |> Jason.encode!()
      {:error, _} -> json
    end
  end

  defp encode_redacted_payload(_), do: "{}"

  defp resolve_timestamp(%DateTime{} = dt), do: dt
  defp resolve_timestamp(_), do: Validations.utc_now_usec()

  defp resolve_payload_digest(command_name, result_map, opts) do
    cond do
      is_binary(opts[:payload_digest]) ->
        opts[:payload_digest]

      Keyword.has_key?(opts, :payload) ->
        payload_digest(%{command: command_name, payload: opts[:payload]})

      true ->
        payload_digest(%{command: command_name, result: result_map})
    end
  end
end
