defmodule Beam.Schemas.ArtifactRecord do
  @moduledoc """
  Size-capped, redacted, retention-tracked raw artifact metadata
  (`artifact_records` table).
  """

  use Ecto.Schema
  import Ecto.Changeset
  import Beam.Schemas.Validations

  @primary_key {:id, :binary_id, autogenerate: true}
  @foreign_key_type :binary_id

  @type t :: %__MODULE__{}

  @artifact_kinds ~w(
    sandbox_stdout
    sandbox_stderr
    acp_stderr
    diff_patch
    fetched_fixture
    reproducer_output
    worker_summary
    check_report
  )

  @redaction_statuses ~w(redacted verified_clean)

  @cast_fields [
    :id,
    :run_id,
    :task_id,
    :attempt_id,
    :artifact_kind,
    :storage_path,
    :content_type,
    :sha256_digest,
    :byte_size,
    :max_bytes_limit,
    :was_truncated,
    :redaction_status,
    :redaction_rules_version,
    :retention_expires_at,
    :purged_at,
    :created_at
  ]

  schema "artifact_records" do
    belongs_to :run, Beam.Schemas.Run
    belongs_to :task, Beam.Schemas.Task
    belongs_to :attempt, Beam.Schemas.TaskAttempt

    field :artifact_kind, :string
    field :storage_path, :string
    field :content_type, :string
    field :sha256_digest, :string
    field :byte_size, :integer
    field :max_bytes_limit, :integer
    field :was_truncated, :boolean, default: false
    field :redaction_status, :string, default: "redacted"
    field :redaction_rules_version, :integer, default: 1
    field :retention_expires_at, :utc_datetime_usec
    field :purged_at, :utc_datetime_usec
    field :created_at, :utc_datetime_usec
  end

  def artifact_kinds, do: @artifact_kinds
  def redaction_statuses, do: @redaction_statuses

  def changeset(artifact, attrs) do
    normalized = normalize_attrs(attrs, [:was_truncated], [])

    artifact
    |> cast(normalized, @cast_fields)
    |> put_default_timestamp(:created_at)
    |> validate_required([
      :run_id,
      :artifact_kind,
      :storage_path,
      :content_type,
      :sha256_digest,
      :byte_size,
      :max_bytes_limit,
      :was_truncated,
      :redaction_status,
      :redaction_rules_version,
      :retention_expires_at,
      :created_at
    ])
    |> validate_inclusion(:artifact_kind, @artifact_kinds)
    |> validate_inclusion(:redaction_status, @redaction_statuses)
    |> validate_sha256(:sha256_digest)
    |> validate_number(:byte_size, greater_than_or_equal_to: 0)
    |> validate_number(:max_bytes_limit, greater_than_or_equal_to: 0)
    |> validate_number(:redaction_rules_version, greater_than_or_equal_to: 1)
    |> validate_byte_size_within_limit()
  end

  defp validate_byte_size_within_limit(changeset) do
    byte_size = get_field(changeset, :byte_size)
    max_bytes = get_field(changeset, :max_bytes_limit)

    if is_integer(byte_size) and is_integer(max_bytes) and byte_size > max_bytes do
      add_error(changeset, :byte_size, "must be less than or equal to max_bytes_limit")
    else
      changeset
    end
  end
end
