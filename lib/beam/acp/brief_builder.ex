defmodule Beam.ACP.BriefBuilder do
  @moduledoc """
  Pure Elixir prompt & brief builder producing:

  1. Compact 7-section Opus 5.5 decision/review briefs capped at `48_000` bytes
     with `brief_sha256` digest:
     - `decision`
     - `constraints`
     - `alternatives`
     - `relevant_diff`
     - `measurements`
     - `conflicting_findings`
     - `evidence_links`
  2. Compact Haiku assignment prompts (enforcing read-only declarations for
     non-edit tasks and strict isolation for public research tasks).

  Hard exclusions enforced unconditionally:
  - Rejects or strips full raw worker transcripts, raw stdout dumps, and
    conversation histories.
  - Scrubs all secrets via `Beam.Redactor.redact/1` before applying
    UTF-8-safe byte caps.
  """

  alias Beam.Redactor

  @max_opus_brief_bytes 48_000
  @max_haiku_prompt_bytes 24_000

  @prohibited_keys MapSet.new([
                     "transcript",
                     "raw_transcript",
                     "worker_transcript",
                     "full_transcript",
                     "transcripts",
                     "raw_stdout",
                     "raw_stderr",
                     "full_log",
                     "raw_log",
                     "conversation_history",
                     "chat_history"
                   ])

  @section_order [
    {:decision, "1. Decision", 4_000},
    {:constraints, "2. Constraints", 6_000},
    {:alternatives, "3. Alternatives", 6_000},
    {:relevant_diff, "4. Relevant Diff", 14_000},
    {:measurements, "5. Measurements", 6_000},
    {:conflicting_findings, "6. Conflicting Findings", 6_000},
    {:evidence_links, "7. Underlying Evidence Links", 6_000}
  ]

  @jsonrpc_line_regex ~r/^\s*\{.*"jsonrpc"\s*:\s*"2\.0".*\}\s*$/m
  @transcript_block_regex ~r/---+\s*BEGIN\s+(?:RAW\s+)?TRANSCRIPT\s*---+[\s\S]*?---+\s*END\s+(?:RAW\s+)?TRANSCRIPT\s*---+/i

  @spec max_opus_brief_bytes() :: pos_integer()
  def max_opus_brief_bytes, do: @max_opus_brief_bytes

  @spec max_haiku_prompt_bytes() :: pos_integer()
  def max_haiku_prompt_bytes, do: @max_haiku_prompt_bytes

  @doc """
  Builds a compact 7-section Opus brief capped at `max_bytes` (default and hard
  ceiling `48_000` bytes).

  Options:
  - `:max_bytes` - byte ceiling (clamped to `<= 48_000`)
  - `:reject_transcripts` - when `true` (default), returns
    `{:error, {:prohibited_transcript_input, keys}}` if any raw transcript keys
    are supplied; when `false`, strips them cleanly.
  """
  @spec build_opus_brief(map(), keyword()) ::
          {:ok,
           %{
             text: String.t(),
             brief_sha256: String.t(),
             byte_size: non_neg_integer(),
             was_truncated: boolean(),
             stripped_fields: [String.t()],
             sections: map()
           }}
          | {:error, term()}
  def build_opus_brief(input, opts \\ []) when is_map(input) and is_list(opts) do
    reject_transcripts? = Keyword.get(opts, :reject_transcripts, true)
    requested_max = Keyword.get(opts, :max_bytes, @max_opus_brief_bytes)
    max_bytes = min(requested_max, @max_opus_brief_bytes)

    with :ok <- validate_max_bytes(max_bytes),
         {:ok, clean_input, stripped_fields} <-
           check_and_strip_transcripts(input, reject_transcripts?),
         {:ok, decision} <- require_decision(clean_input) do
      clean_input = Map.put(clean_input, :decision, decision)
      render_opus_brief(clean_input, max_bytes, stripped_fields)
    end
  end

  @doc """
  Builds a compact Haiku worker assignment prompt capped at `max_bytes`
  (default and hard ceiling `24_000` bytes).

  For `:public_research` (`kind: "public_research"` or `public_research: true`),
  emits ONLY the sanitized question with zero private repo/workspace context.
  """
  @spec build_haiku_assignment(map(), keyword()) ::
          {:ok,
           %{
             text: String.t(),
             prompt_sha256: String.t(),
             byte_size: non_neg_integer(),
             was_truncated: boolean(),
             stripped_fields: [String.t()]
           }}
          | {:error, term()}
  def build_haiku_assignment(input, opts \\ []) when is_map(input) and is_list(opts) do
    reject_transcripts? = Keyword.get(opts, :reject_transcripts, true)
    requested_max = Keyword.get(opts, :max_bytes, @max_haiku_prompt_bytes)
    max_bytes = min(requested_max, @max_haiku_prompt_bytes)

    with :ok <- validate_max_bytes(max_bytes),
         {:ok, clean_input, stripped_fields} <-
           check_and_strip_transcripts(input, reject_transcripts?),
         {:ok, objective} <- require_objective(clean_input) do
      raw_text =
        if public_research?(clean_input) do
          sanitized_q =
            clean_input
            |> fetch_field(:question, objective)
            |> format_value()
            |> scrub_inline_transcripts()
            |> Redactor.redact()

          """
          ## Public Research Question
          #{sanitized_q}

          ## Rules
          - Answer using public information only.
          - Do not assume private repository context.
          - Cite sources with URLs and observation dates, and state uncertainties explicitly.
          """
          |> String.trim()
        else
          kind = to_string(fetch_field(clean_input, :kind, "investigate"))

          deliverable =
            format_value(fetch_field(clean_input, :deliverable, "Structured cited finding"))

          criteria = format_list(fetch_field(clean_input, :acceptance_criteria, []))
          commit_sha = format_value(fetch_field(clean_input, :commit_sha, "pinned"))
          input_refs = format_list(fetch_field(clean_input, :input_refs, []))
          write_paths = fetch_field(clean_input, :write_paths, [])

          write_policy =
            if kind == "edit" and is_list(write_paths) and write_paths != [] do
              "Reserved writable paths only: " <> Enum.map_join(write_paths, ", ", &to_string/1)
            else
              "READ-ONLY (0 writable paths; do not modify repository files)"
            end

          sections = [
            "## Task Assignment (#{kind})",
            "### Objective\n#{format_value(objective)}",
            "### Expected Deliverable\n#{deliverable}",
            "### Pinned Commit\n#{commit_sha}",
            "### Write Policy\n#{write_policy}",
            "### Acceptance Criteria\n#{criteria}",
            "### Approved Input References\n#{input_refs}"
          ]

          sections
          |> Enum.join("\n\n")
          |> scrub_inline_transcripts()
          |> Redactor.redact()
        end

      capped = Redactor.redact_and_truncate(raw_text, max_bytes)

      {:ok,
       %{
         text: capped.content,
         prompt_sha256: sha256_hex(capped.content),
         byte_size: capped.byte_size,
         was_truncated: capped.was_truncated,
         stripped_fields: stripped_fields
       }}
    end
  end

  # ---------------------------------------------------------------------------
  # Private Helpers
  # ---------------------------------------------------------------------------

  defp render_opus_brief(input, max_bytes, stripped_fields) do
    # Compute proportional section budgets when max_bytes is smaller than default 48 KiB
    scale = max_bytes / @max_opus_brief_bytes

    {rendered_blocks, sections_map, any_section_truncated} =
      Enum.reduce(@section_order, {[], %{}, false}, fn {key, heading, default_cap},
                                                       {blocks, acc_map, trunc_flag} ->
        raw_val = fetch_field(input, key, nil)
        formatted = format_section(key, raw_val)
        cleaned = formatted |> scrub_inline_transcripts() |> Redactor.redact()
        section_cap = max(trunc(default_cap * scale), 64)
        capped = Redactor.redact_and_truncate(cleaned, section_cap)

        block = "### #{heading}\n#{capped.content}"

        {[block | blocks], Map.put(acc_map, key, capped.content),
         trunc_flag or capped.was_truncated}
      end)

    combined =
      rendered_blocks
      |> Enum.reverse()
      |> Enum.join("\n\n")

    final = Redactor.redact_and_truncate(combined, max_bytes)

    {:ok,
     %{
       text: final.content,
       brief_sha256: sha256_hex(final.content),
       byte_size: final.byte_size,
       was_truncated: any_section_truncated or final.was_truncated,
       stripped_fields: stripped_fields,
       sections: sections_map
     }}
  end

  defp check_and_strip_transcripts(input, reject?) do
    prohibited =
      input
      |> Map.keys()
      |> Enum.filter(&prohibited_key?/1)
      |> Enum.map(&to_string/1)
      |> Enum.sort()

    cond do
      prohibited != [] and reject? ->
        {:error, {:prohibited_transcript_input, prohibited}}

      prohibited != [] ->
        cleaned = Map.reject(input, fn {k, _v} -> prohibited_key?(k) end)
        {:ok, cleaned, prohibited}

      true ->
        {:ok, input, []}
    end
  end

  defp prohibited_key?(key) when is_atom(key), do: key |> Atom.to_string() |> prohibited_key?()

  defp prohibited_key?(key) when is_binary(key) do
    MapSet.member?(@prohibited_keys, String.downcase(key))
  end

  defp prohibited_key?(_), do: false

  defp validate_max_bytes(n) when is_integer(n) and n >= 128, do: :ok
  defp validate_max_bytes(_), do: {:error, :invalid_max_bytes}

  defp require_decision(input) do
    case fetch_field(input, :decision, nil) do
      val when is_binary(val) ->
        if String.trim(val) != "", do: {:ok, val}, else: {:error, :missing_decision}

      _ ->
        {:error, :missing_decision}
    end
  end

  defp require_objective(input) do
    val = fetch_field(input, :objective, nil) || fetch_field(input, :question, nil)

    if is_binary(val) and String.trim(val) != "" do
      {:ok, val}
    else
      {:error, :missing_objective}
    end
  end

  defp public_research?(input) do
    fetch_field(input, :public_research, false) == true or
      to_string(fetch_field(input, :role, "")) == "public_research" or
      to_string(fetch_field(input, :kind, "")) == "public_research"
  end

  defp format_section(:relevant_diff, nil), do: "None."
  defp format_section(:relevant_diff, ""), do: "None."

  defp format_section(:relevant_diff, %{diff: diff} = map) do
    sha = Map.get(map, :commit_sha) || Map.get(map, "commit_sha")

    diff_sha =
      Map.get(map, :diff_sha256) || Map.get(map, "diff_sha256") || sha256_hex(to_string(diff))

    header = ["commit_sha=#{sha || "unspecified"}", "diff_sha256=#{diff_sha}"] |> Enum.join(" ")
    "#{header}\n```diff\n#{to_string(diff)}\n```"
  end

  defp format_section(:relevant_diff, %{"diff" => diff} = map) do
    format_section(:relevant_diff, %{
      diff: diff,
      commit_sha: Map.get(map, "commit_sha"),
      diff_sha256: Map.get(map, "diff_sha256")
    })
  end

  defp format_section(:relevant_diff, value), do: format_value(value)

  defp format_section(:evidence_links, list) when is_list(list) and list != [] do
    Enum.map_join(list, "\n", fn
      item when is_map(item) ->
        id = fetch_field(item, :id, nil)
        ref = fetch_field(item, :source_ref, nil) || fetch_field(item, :ref, nil)
        sha = fetch_field(item, :commit_sha, nil)
        observed = fetch_field(item, :observed_at, nil)
        certainty = fetch_field(item, :certainty, nil)
        uncertainty = fetch_field(item, :uncertainty_notes, nil)

        parts =
          [
            id && "id=#{id}",
            ref && "source=#{ref}",
            sha && "sha=#{sha}",
            observed && "observed=#{observed}",
            certainty && "certainty=#{certainty}",
            uncertainty && "uncertainty=#{uncertainty}"
          ]
          |> Enum.reject(&is_nil/1)

        "- " <> Enum.join(parts, " | ")

      other ->
        "- " <> format_value(other)
    end)
  end

  defp format_section(_key, list) when is_list(list), do: format_list(list)
  defp format_section(_key, nil), do: "None."
  defp format_section(_key, ""), do: "None."
  defp format_section(_key, value), do: format_value(value)

  defp format_list([]), do: "None."

  defp format_list(list) when is_list(list) do
    Enum.map_join(list, "\n", fn item -> "- " <> format_value(item) end)
  end

  defp format_list(other), do: format_value(other)

  defp format_value(val) when is_binary(val), do: String.trim(val)

  defp format_value(val) when is_number(val) or is_boolean(val) or is_atom(val),
    do: to_string(val)

  defp format_value(val) when is_map(val) do
    clean = Map.reject(val, fn {k, _} -> prohibited_key?(k) end)

    case Jason.encode(clean) do
      {:ok, json} -> json
      _ -> inspect(clean)
    end
  end

  defp format_value(val) when is_list(val) do
    Enum.map_join(val, ", ", &format_value/1)
  end

  defp scrub_inline_transcripts(text) when is_binary(text) do
    text
    |> then(&Regex.replace(@transcript_block_regex, &1, "[TRANSCRIPT_STRIPPED]"))
    |> then(&Regex.replace(@jsonrpc_line_regex, &1, "[RPC_FRAME_STRIPPED]"))
  end

  defp fetch_field(map, key, default) when is_atom(key) do
    str_key = Atom.to_string(key)

    cond do
      Map.has_key?(map, key) -> Map.get(map, key)
      Map.has_key?(map, str_key) -> Map.get(map, str_key)
      true -> default
    end
  end

  defp sha256_hex(binary) do
    :crypto.hash(:sha256, binary) |> Base.encode16(case: :lower)
  end
end
