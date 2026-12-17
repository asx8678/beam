defmodule Beam.Schemas.CommandReceipt do
  @moduledoc """
  Idempotent mutating command receipt deduplicated by `(scope_key, request_id)`
  with `payload_digest` conflict detection (`command_receipts` table).
  """

  use Ecto.Schema
  import Ecto.Changeset
  import Beam.Schemas.Validations

  @primary_key {:id, :binary_id, autogenerate: true}
  @foreign_key_type :binary_id

  @type t :: %__MODULE__{}

  @outcomes ~w(accepted rejected)

  @cast_fields [
    :id,
    :scope_key,
    :run_id,
    :request_id,
    :command_type,
    :actor,
    :payload_digest,
    :outcome,
    :response_json,
    :created_at
  ]

  schema "command_receipts" do
    belongs_to :run, Beam.Schemas.Run

    field :scope_key, :string
    field :request_id, :string
    field :command_type, :string
    field :actor, :string
    field :payload_digest, :string
    field :outcome, :string
    field :response_json, :string
    field :created_at, :utc_datetime_usec
  end

  def outcomes, do: @outcomes

  def changeset(receipt, attrs) do
    normalized = normalize_attrs(attrs, [], [:response_json])

    receipt
    |> cast(normalized, @cast_fields)
    |> put_default_timestamp(:created_at)
    |> validate_required([
      :scope_key,
      :request_id,
      :command_type,
      :actor,
      :payload_digest,
      :outcome,
      :response_json,
      :created_at
    ])
    |> validate_inclusion(:outcome, @outcomes)
    |> validate_sha256(:payload_digest)
    |> validate_json_string(:response_json, :any)
    |> unique_constraint([:scope_key, :request_id])
  end
end
