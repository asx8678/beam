defmodule BeamWeb.ErrorHTML do
  @moduledoc """
  Styled standalone HTML error responses (`404`, `500`, and fallback) for
  `:beam`, using the same theme as the workspace.
  """

  use BeamWeb, :html

  def render("404.html", assigns) do
    render_error_page(
      assigns,
      404,
      "Page not found",
      "The requested Beam route or run resource does not exist on this local instance."
    )
  end

  def render("500.html", assigns) do
    render_error_page(
      assigns,
      500,
      "Internal server error",
      "Beam couldn’t load this page. Reopen the run to check its latest state before retrying an action."
    )
  end

  def render(template, assigns) do
    status = parse_status_code(template)
    title = Phoenix.Controller.status_message_from_template(template)

    render_error_page(
      assigns,
      status,
      title,
      "This request could not be completed. Return to your workspace to continue."
    )
  end

  defp render_error_page(assigns, status, title, description) do
    assigns =
      Map.merge(assigns, %{
        status: status,
        title: title,
        description: description
      })

    ~H"""
    <!DOCTYPE html>
    <html lang="en" class="h-full antialiased">
      <head>
        <meta charset="utf-8" />
        <meta name="viewport" content="width=device-width, initial-scale=1" />
        <title>{@status} · {@title} · Beam</title>
        <link rel="stylesheet" href="/assets/app.css" />
        <script>
          try { document.documentElement.dataset.theme = localStorage.getItem('beam.theme') || 'dark'; } catch {}
        </script>
      </head>
      <body>
        <main class="beam-app unlock-screen">
          <section class="unlock-panel px-5 text-center">
            <.beam_mark />
            <h1>{@title}</h1>
            <p>{@description}</p>
            <div class="mt-3 flex flex-wrap justify-center gap-2">
              <a href="/" class="btn btn-primary">Return to Beam</a>
              <a href="/history" class="btn btn-secondary">Open history</a>
            </div>
            <p class="font-mono">HTTP {@status}</p>
          </section>
        </main>
      </body>
    </html>
    """
  end

  defp parse_status_code(template) when is_binary(template) do
    case Integer.parse(template) do
      {code, _} -> code
      :error -> 500
    end
  end

  defp parse_status_code(_), do: 500
end
