defmodule BeamWeb.ErrorHTML do
  @moduledoc """
  Styled standalone HTML error responses (`404`, `500`, and fallback) for
  `:beam`, matching the calm slate loopback operator aesthetic.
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
      "Beam hit an unexpected error while rendering this request. Active runs and durable SQLite state remain intact."
    )
  end

  def render(template, assigns) do
    status = parse_status_code(template)
    title = Phoenix.Controller.status_message_from_template(template)

    render_error_page(
      assigns,
      status,
      title,
      "This request could not be completed. Return to the main dashboard to continue."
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
        <style>
          body {
            margin: 0;
            min-height: 100vh;
            background: #f8fafc;
            color: #0f172a;
            font-family: ui-sans-serif, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
          }
        </style>
      </head>
      <body class="min-h-full bg-slate-50 text-slate-900">
        <main class="mx-auto flex min-h-screen max-w-lg items-center px-4 py-12">
          <section class="w-full rounded-xl border border-slate-200 bg-white p-6 shadow-sm">
            <div class="flex items-center justify-between gap-2">
              <div class="flex items-center gap-2">
                <span class="inline-flex h-7 w-7 items-center justify-center rounded-md bg-slate-950 font-mono text-xs font-bold text-white">
                  B
                </span>
                <span class="text-sm font-semibold tracking-tight text-slate-950">Beam</span>
              </div>
              <span class="inline-flex items-center rounded-full border border-slate-300 bg-slate-100 px-2.5 py-0.5 font-mono text-xs font-semibold text-slate-800">
                HTTP {@status}
              </span>
            </div>

            <h1 class="mt-5 text-lg font-semibold tracking-tight text-slate-950">
              {@title}
            </h1>
            <p class="mt-2 text-sm leading-relaxed text-slate-600">
              {@description}
            </p>

            <div class="mt-6 flex flex-wrap items-center gap-2.5">
              <a
                href="/"
                class="inline-flex items-center justify-center rounded-md bg-slate-900 px-4 py-2 text-sm font-medium text-white transition-[background-color,transform] duration-150 ease-out hover:bg-slate-800 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
              >
                Return to Beam
              </a>
              <a
                href="/history"
                class="inline-flex items-center justify-center rounded-md border border-slate-300 bg-white px-4 py-2 text-sm font-medium text-slate-800 transition-[background-color,transform] duration-150 ease-out hover:bg-slate-50 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
              >
                Open Run History
              </a>
            </div>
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
