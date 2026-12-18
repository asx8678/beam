defmodule BeamWeb.SessionHTML do
  @moduledoc """
  Templates for loopback operator unlock (`/unlock`).
  """

  use BeamWeb, :html

  def new(assigns) do
    assigns = Map.put(assigns, :cat_command, build_cat_command(assigns.token_path))

    ~H"""
    <div class="unlock-screen">
      <button
        type="button"
        class="icon-button theme-switch"
        data-theme-toggle
        aria-label="Switch color theme"
        title="Switch color theme"
      ><.icon name={:sun} class="sun" /><.icon name={:moon} class="moon" /></button>
      <section class="unlock-panel" aria-labelledby="unlock-title">
        <.beam_mark />
        <h1 id="unlock-title">Unlock Beam</h1>
        <p>Use your local operator token to open this workspace.</p>
        <div class="token-command">
          <div>
            <span><.icon name={:terminal} /> Run in your terminal</span>
            <button
              type="button"
              id="copy-token-cat-btn"
              data-static-copy-text={@cat_command}
              data-copied-label="Copied"
              data-copied-announcement="Copied terminal command to clipboard"
              aria-label="Copy command to print local operator token"
            >
              <.icon name={:copy} /><span data-copy-label>Copy</span>
            </button>
          </div>
          <code>{@cat_command}</code>
        </div>
        <form action={~p"/auth/session"} method="post">
          <input type="hidden" name="_csrf_token" value={get_csrf_token()} />
          <label for="operator_token">Operator token</label>
          <div class="password-field">
            <input
              id="operator_token"
              name="token"
              type="password"
              required
              autofocus
              autocomplete="off"
              spellcheck="false"
              placeholder="Paste token"
              aria-invalid={@error_message && "true"}
              aria-describedby={@error_message && "unlock-error-message"}
              class="beam-field"
            />
            <button
              id="toggle-operator-token-btn"
              type="button"
              data-toggle-password="operator_token"
              aria-controls="operator_token"
              aria-pressed="false"
              aria-label="Show operator token"
            >
              <span data-toggle-label>Show</span>
            </button>
          </div>
          <p :if={@error_message} id="unlock-error-message" role="alert">{@error_message}</p>
          <.button type="submit" class="w-full">Unlock workspace <.icon name={:arrow} /></.button>
        </form>
        <details>
          <summary><.icon name={:lock} /> Local only · 127.0.0.1 <.icon name={:down} /></summary>
          <p>
            Keep the token file private (mode <code>0600</code>). Your session cookie is signed and encrypted. Signing out disconnects all tabs sharing this session.
          </p>
        </details>
      </section>
    </div>
    """
  end

  defp build_cat_command(path) when is_binary(path) do
    if String.contains?(path, [" ", "'", "\"", "(", ")", "$"]) do
      escaped = String.replace(path, "'", "'\\''")
      "cat '#{escaped}'"
    else
      "cat #{path}"
    end
  end

  defp build_cat_command(_), do: "cat operator.token"
end
