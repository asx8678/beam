defmodule Beam.Projects.Matching do
  @moduledoc false

  alias Beam.Schemas.Project

  def score_project(%Project{} = project, down_input, input_urls) do
    primary_canonical = canonical_repo_path(project.repo_url)
    primary_slug = repo_slug(project.repo_url)
    companion_entries = decode_companion_repos(project.allowed_companion_repos_json)

    candidates =
      [
        if(
          primary_canonical != "" and
            repo_path_matches?(primary_canonical, down_input, input_urls),
          do: {100, :repo_url_match}
        ),
        if(
          Enum.any?(companion_entries, fn c ->
            c.canonical != "" and repo_path_matches?(c.canonical, down_input, input_urls)
          end),
          do: {80, :companion_repo_match}
        ),
        if(word_boundary_match?(down_input, String.downcase(project.name)),
          do: {60, :name_match}
        ),
        if(byte_size(primary_slug) >= 3 and word_boundary_match?(down_input, primary_slug),
          do: {40, :repo_slug_match}
        ),
        if(
          Enum.any?(companion_entries, fn c ->
            (byte_size(c.slug) >= 3 and word_boundary_match?(down_input, c.slug)) or
              (byte_size(c.name) >= 3 and word_boundary_match?(down_input, c.name))
          end),
          do: {30, :companion_slug_match}
        )
      ]
      |> Enum.reject(&is_nil/1)

    case candidates do
      [] ->
        nil

      list ->
        {score, reason} = Enum.max_by(list, &elem(&1, 0))
        %{project: project, reason: reason, score: score}
    end
  end

  def extract_normalized_repo_paths(input) do
    ~r{(?:https?://|ssh://|git@)[^\s"'<>]+}i
    |> Regex.scan(input)
    |> List.flatten()
    |> Enum.map(&canonical_repo_path/1)
    |> Enum.reject(&(&1 == ""))
  end

  defp repo_path_matches?(repo_canonical, down_input, input_urls) do
    Enum.any?(input_urls, fn url_path ->
      url_path == repo_canonical or
        String.starts_with?(url_path, repo_canonical <> "/")
    end) or
      String.contains?(down_input, repo_canonical)
  end

  defp canonical_repo_path(nil), do: ""

  defp canonical_repo_path(url) when is_binary(url) do
    url
    |> String.trim()
    |> String.downcase()
    |> String.replace(~r{\A(?:https?://|ssh://|file://)}, "")
    |> String.replace(~r{\Agit@([^:]+):}, "\\1/")
    |> String.replace(~r{[?#].*\z}, "")
    |> String.replace(~r{\.git\z}, "")
    |> String.trim_trailing("/")
  end

  defp repo_slug(nil), do: ""

  defp repo_slug(url) when is_binary(url) do
    url
    |> canonical_repo_path()
    |> String.split("/", trim: true)
    |> List.last("")
  end

  defp decode_companion_repos(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, list} when is_list(list) ->
        Enum.flat_map(list, fn
          url when is_binary(url) ->
            [%{canonical: canonical_repo_path(url), slug: repo_slug(url), name: ""}]

          %{} = map ->
            url = map["repo_url"] || map["url"] || ""
            name = map["name"] |> to_string() |> String.trim() |> String.downcase()
            [%{canonical: canonical_repo_path(url), slug: repo_slug(url), name: name}]

          _ ->
            []
        end)

      _ ->
        []
    end
  end

  defp decode_companion_repos(_), do: []

  defp word_boundary_match?(_haystack, ""), do: false

  defp word_boundary_match?(haystack, needle) do
    escaped = Regex.escape(needle)
    Regex.match?(~r/(?:^|[^a-z0-9_])#{escaped}(?:$|[^a-z0-9_])/, haystack)
  end
end
