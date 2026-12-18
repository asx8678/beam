defmodule Beam.UnconfiguredProvider do
  @moduledoc "Fail closed when remote delivery or pinned sources have not been configured."
  def find_existing_pr(_, _, _), do: {:error, :publisher_not_configured}
  def push_branch(_, _, _), do: {:error, :publisher_not_configured}
  def create_draft_pr(_, _, _), do: {:error, :publisher_not_configured}
  def describe_request(_), do: {:error, :connector_not_configured}
  def fetch_pinned(_, _), do: {:error, :connector_not_configured}
  def validate_payload(_, _), do: {:error, :connector_not_configured}
end
