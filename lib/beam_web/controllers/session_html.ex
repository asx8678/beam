defmodule BeamWeb.SessionHTML do
  @moduledoc """
  Templates for loopback operator unlock (`/unlock`).
  """

  use BeamWeb, :html

  def new(assigns) do
    assigns = Map.put(assigns, :cat_command, build_cat_command(assigns.token_path))

    ~H"""
    <div class="mx-auto mt-10 max-w-md sm:mt-14">
      <div class="rounded-xl border border-slate-200 bg-white p-6 shadow-sm">
        <div class="flex items-center justify-between gap-2">
          <div class="flex items-center gap-2">
            <span class="inline-flex h-7 w-7 items-center justify-center rounded-md bg-slate-900 font-mono text-xs font-semibold text-white">
              B
            </span>
            <h1 class="text-base font-semibold tracking-tight text-slate-950">
              Unlock Beam
            </h1>
          </div>
          <span class="inline-flex items-center gap-1.5 rounded-full border border-emerald-300 bg-emerald-50 px-2.5 py-0.5 font-mono text-[11px] font-medium text-emerald-900">
            127.0.0.1 only
          </span>
        </div>

        <p class="mt-3 text-sm leading-relaxed text-slate-600">
          Enter the local operator token stored at
          <code class="break-all select-all rounded bg-slate-100 px-1.5 py-0.5 font-mono text-xs text-slate-900">
            {@token_path}
          </code>
          (mode <code class="font-mono text-xs text-slate-800">0600</code>).
        </p>

        <div class="mt-3 flex items-center justify-between gap-2 rounded-lg border border-slate-200 bg-slate-50 px-3 py-2">
          <code class="min-w-0 flex-1 break-all select-all font-mono text-xs text-slate-800">
            {@cat_command}
          </code>
          <button
            id="copy-token-cat-btn"
            type="button"
            data-static-copy-text={@cat_command}
            data-copied-label="Copied"
            data-copied-announcement="Copied terminal command to clipboard"
            aria-label="Copy command to print local operator token"
            class="shrink-0 rounded border border-slate-300 bg-white px-2 py-1 text-xs font-medium text-slate-800 transition-[background-color,border-color,color,transform] duration-150 ease-out hover:bg-slate-100 hover:text-slate-950 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900 data-[copied=true]:border-emerald-300 data-[copied=true]:bg-emerald-50 data-[copied=true]:text-emerald-900"
          >
            <span data-copy-label>Copy</span>
          </button>
        </div>

        <div
          :if={@error_message}
          id="unlock-error-message"
          role="alert"
          aria-live="assertive"
          class="mt-4 rounded-lg border border-rose-300 bg-rose-50 px-3.5 py-2.5 text-sm text-rose-950"
        >
          {@error_message}
        </div>

        <form action={~p"/auth/session"} method="post" class="mt-5 space-y-4">
          <input type="hidden" name="_csrf_token" value={get_csrf_token()} />

          <div>
            <label
              for="operator_token"
              class="block text-xs font-semibold uppercase tracking-wide text-slate-700"
            >
              Operator Token
            </label>
            <div class="relative mt-1.5">
              <input
                id="operator_token"
                name="token"
                type="password"
                required
                autofocus
                autocomplete="off"
                spellcheck="false"
                placeholder="Paste operator.token contents"
                aria-invalid={@error_message && "true"}
                aria-describedby={@error_message && "unlock-error-message"}
                class="beam-field pr-16 font-mono text-sm text-slate-950 placeholder:text-slate-500"
              />
              <button
                id="toggle-operator-token-btn"
                type="button"
                data-toggle-password="operator_token"
                aria-controls="operator_token"
                aria-pressed="false"
                aria-label="Show operator token"
                class="absolute inset-y-1 right-1 inline-flex items-center rounded px-2 text-xs font-medium text-slate-700 transition-[background-color,color] duration-150 hover:bg-slate-100 hover:text-slate-950 focus-visible:outline-2 focus-visible:outline-offset-1 focus-visible:outline-slate-900"
              >
                <span data-toggle-label>Show</span>
              </button>
            </div>
          </div>

          <.button type="submit" variant={:primary} class="w-full">
            Unlock Local Session
          </.button>
        </form>

        <p class="mt-4 text-xs leading-relaxed text-slate-600">
          Sessions use signed, encrypted <code class="font-mono text-slate-800">HttpOnly</code>
          <code class="font-mono text-slate-800">SameSite=Strict</code> cookies and invalidate immediately if
          <code class="font-mono text-slate-800">operator.token</code> is rotated.
        </p>
      </div>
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
