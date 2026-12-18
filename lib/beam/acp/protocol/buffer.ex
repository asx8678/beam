defmodule Beam.ACP.Protocol.Buffer do
  @moduledoc """
  Pure NDJSON line accumulator enforcing `max_line_bytes` before buffering
  unbounded incomplete lines.
  """

  @default_max_line_bytes 2 * 1024 * 1024

  defstruct data: "", max_line_bytes: @default_max_line_bytes

  @type t :: %__MODULE__{
          data: binary(),
          max_line_bytes: pos_integer()
        }
end
