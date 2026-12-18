defmodule Beam do
  @moduledoc """
  Beam (`:beam`) — single-machine OTP web orchestrator.

  Elixir owns the run lifecycle, task allocation, security boundaries, and
  spend controls while disposable Kiro ACP workers and offline Linux sandboxes
  execute bounded assignments.
  """

  @doc """
  Resolves a configured adapter seam (`:acp_client`, `:sandbox_runner`,
  `:connector_source`, or `:git_publisher`).
  """
  @spec adapter(atom()) :: module()
  def adapter(key)
      when key in [:acp_client, :sandbox_runner, :connector_source, :git_publisher] do
    Application.fetch_env!(:beam, key)
  end
end
