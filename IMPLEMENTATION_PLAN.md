# Beam Orchestrator (`:beam_orch`) — Implementation Plan

> **Document Purpose:** Implementation-ready engineering blueprint translating [`beam_web_plan.md`](file:///Users/adam2/projects/beam/beam_web_plan.md) into a cohesive single-machine Elixir/OTP + Phoenix LiveView + SQLite (`ecto_sqlite3`) orchestrator (`:beam_orch`, `BeamOrch`, `BeamOrchWeb`, `BeamOrch.Repo`) across Milestones 0–8.

---

## 1. Executive Summary, Scope Boundaries & Greenfield Provenance

### 1.1 Architectural Thesis
`:beam_orch` is a single-machine OTP web orchestrator where **Elixir owns the run lifecycle, task allocation, security boundaries, and spend controls**, while Kiro ACP sessions run as disposable temporary workers:
- **Haiku 5.5 (`haiku_5_5`)** handles initial assessment, routine execution, individual investigations/edits, and routine fresh reviews.
- **Haiku Max (`haiku_max` = Haiku 5.5 with reasoning effort `max`)** is attempted first for moderately complex planning, discovery expansion, parallel check coordination, and reconciling conflicting evidence — spending **zero Opus turns** when the plan validates cleanly.
- **Opus 5.5 (`opus_5_5` with reasoning effort `low`)** is reserved strictly for difficult strategic choices, unresolved critical dependencies after investigation, failed Haiku Max plans (after validation + 1 focused correction), optional unresolved Complex final judgments, and mandatory Critical final reviews. **Never silently spend an Opus turn.**
- **Ordinary Elixir code** performs repository setup, PR diff fetching, registered check invocation, digest calculation, output comparison, policy evaluation, and Git integration — idle time requires zero model calls.
- **Single-machine baseline limits:** one active run, a dynamically scaled pool of independent Haiku workers (`> 2` when capacity allows), **one offline sandbox check at a time**, and **one Git integration/publish at a time**. Users can submit a goal or PR link in LiveView, close the browser, and return to exact persisted state and either a verified result or a concrete, actionable blocker.

### 1.2 Greenfield Provenance & Validation Boundary
- **Unavailable Referenced Design Files:** `beam_web_plan.md` (lines 7, 85, 236) mentions `kiro_orchestrator.md` and `kiro_scheduler.sql`. Neither file exists in `/Users/adam2/projects/beam` nor was inspected. Accordingly, **the entire SQLite schema, completion semantics, dependency predicates, atomic claim SQL, Git worktree isolation, serial integration, guarded CAS ref updates, and crash-recovery architecture in this plan are greenfield designs** derived solely from `beam_web_plan.md`. No contents from those unavailable files are cited or fabricated.
- **Validation Boundary (per `beam_web_plan.md` line 236):** The original in-memory SQLite claim experiment mentioned in `beam_web_plan.md` is superseded by this greenfield schema; the routing policy, sandbox selection, permission checks, LiveView UI, and integrations are proposed designs whose verification suites (Milestones 0–8) remain to be executed against the implementation.

### 1.3 Verified Local Environment vs. Unverified Spikes
| Category | Status | Concrete Details |
| --- | --- | --- |
| **Local Dev Host** | **Verified** | macOS ARM64 (`Darwin 27.4.0`), Elixir `1.20.5` / Erlang/OTP `29`, SQLite `3.54.0`. |
| **Missing Local Tools** | **Verified Absent** | No `phx_new` Mix archive; no `kiro` / `kiro-cli`, `bwrap`, `node`, or `npm` on `PATH`. |
| **Upstream Docs Checked** | **Verified from Docs** | Phoenix LiveView two-phase auth (`Plug` + `on_mount` + server-side `handle_event/3` authz); `ecto_sqlite3` repo options (`journal_mode`, `foreign_keys`, `busy_timeout`, `default_transaction_mode: :immediate`, `Repo.transaction(..., mode: :immediate)`); Kiro ACP NDJSON over stdio (`stdout` protocol-only, logs on `stderr`), CLI v2 (`session/set_model`, `_kiro.dev/metadata`) vs. CLI v3 (`kiro-cli acp --agent-engine=v3`, `session/set_config_option`, `configOptions`); `ex_sandbox` fail-closed OS containment over `bwrap`/namespaces/cgroups; Bubblewrap unprivileged namespaces (`--unshare-all`, `--unshare-net`, `--new-session`, `--die-with-parent`, `--clearenv`) without built-in CPU/mem cgroups; Azure DevOps Git Items REST 7.1 pinned-commit endpoint. |
| **Open Verification Spikes** | **Unverified (Gated in M0/M1/M6/M8)** | (1) `phoenix`, `phoenix_live_view`, `ecto_sqlite3`/`exqlite` NIF, and `ex_sandbox` compilation on Elixir `1.20.5`/OTP `29`; (2) exact `ex_sandbox` public Elixir module/function API (no third-party function signatures are assumed or invented here); (3) exact live `kiro-cli` v3 effort `configId` wire string, model slugs, and credit/usage JSON keys; (4) multi-connection SQLite WAL contention under 8–16 parallel writers; (5) non-Docker macOS-to-Linux worker transport (Lima ARM64 VM / remote Linux host via SSH `ForceCommand`) and cgroup v2 delegation; (6) zero-Node standalone Hex `esbuild`/`tailwind` ARM64 asset builds; (7) `priv/c_src/pgroup_exec.c` compilation on Darwin 27.4.0. |

### 1.4 Scope Boundaries: In-Scope Core (M0–M8) vs. Deferred Extension Seams
- **In-Scope Core Deliverables (Milestones 0–8):**
  - Single OTP application `:beam_orch` bound strictly to `127.0.0.1` with loopback authentication (`operator.token`, persistent `secret_key_base`).
  - Greenfield SQLite schema via `ecto_sqlite3` (`WAL`, `foreign_keys: :on`, `BEGIN IMMEDIATE`).
  - All 6 Phoenix LiveView screens (`Setup`, `New run`, `Current run`, `Test permissions`, `Review`, `History`) with zero-Node assets and reconnect catch-up.
  - Kiro ACP Port/NDJSON adapter (`BeamOrch.ACP.KiroPort`), deterministic `FakePeer`, and short Opus brief builder.
  - Planner routing (`haiku_5_5`, `haiku_max`, `opus_5_5`), atomic Opus turn ledger + delayed-metering credit threshold stop, adaptive Haiku scaling + anti-runaway loop guards, and runtime workflow engine supporting all 11 Section 5 operations.
  - Fail-closed test policy engine (`BeamOrch.Sandbox.Policy`), non-Docker Linux `ExSandbox`+Bubblewrap runner (`BeamOrch.Sandbox.Runners.LinuxWorker`), fail-closed macOS local guard (`BlockedLocal`), test-only `FakeRunner`, and `FakeAzureDevOps` trusted connector behind `BeamOrch.Connectors.Source`.
  - Greenfield Git mirror, conditional worktree isolation, write-path enforcement, serial integration, guarded CAS ref promotion, frozen reproducer verification, digest invalidation, mid-edit crash reconciliation, pre-push production-reachability safety check, and idempotent draft PR publishing (`FakeProvider` behind `BeamOrch.Git.Publisher`).
- **Explicitly Deferred (NOT built in M0–M8; preserved as clean architectural seams in Section 8.2):**
  - `orch` CLI (`orch open`, `orch doctor`, `orch run/status/logs/pause/resume/cancel`).
  - Playwright browser runner, Dune restricted Elixir evaluator, and experimental Kettlecorn WebAssembly runner.
  - `gdp-wired` formal invariant proofs.
  - Real Azure DevOps and real Git hosting (GitHub/ADO/GitLab) network connectors.
  - Historical PR blind calibration replay harness.
  - Multi-host PostgreSQL storage and distributed clustering.

### 1.5 Canonical Naming Registry
Every section, schema, SQL algorithm, adapter, LiveView handler, and milestone task in this plan uses these exact identifiers:
- **OTP Application & Namespaces:** `:beam_orch`, `BeamOrch`, `BeamOrchWeb`, `BeamOrch.Repo`.
- **PubSub Topics (`BeamOrch.PubSub`):** `"system:preflight"`, `"runs:index"`, `"run:#{run_id}"`, `"approvals:pending"`.
- **Default Sandbox Profile ID:** `"ex_sandbox_bwrap_offline"` (`:ex_sandbox_bwrap_offline`).
- **Core Contexts & Services:** `BeamOrch.Auth`, `BeamOrch.Auth.LocalSession`, `BeamOrch.Preflight`, `BeamOrch.Redactor`, `BeamOrch.Projects`, `BeamOrch.Runs`, `BeamOrch.Runs.RunServer`, `BeamOrch.Workers.WorkerServer`, `BeamOrch.Scheduler`, `BeamOrch.Scheduler.AdmissionController`, `BeamOrch.Scheduler.HostPressure`, `BeamOrch.Approvals`, `BeamOrch.Budget`, `BeamOrch.Routing.Policy`, `BeamOrch.Routing.RiskEngine`, `BeamOrch.Workflow.{ProposalSchema, Validator, RevisionEngine, LoopGuard, FreshReviewer}`, `BeamOrch.Verification.Runner`, `BeamOrch.Publishing`, `BeamOrch.RecoveryBoot`, `BeamOrch.Recovery.Reconciler`.
- **Adapters:** `BeamOrch.ACP.{Client, Supervisor, Protocol, KiroPort, BriefBuilder, FakePeer, Preflight}`, `BeamOrch.Sandbox.{Policy, Manager, Runner, LinuxBackend}`, `BeamOrch.Sandbox.Runners.{BlockedLocal, LinuxWorker, FakeRunner}`, `BeamOrch.Connectors.{Source, FakeAzureDevOps}`, `BeamOrch.Git.{CLI, Mirror, Worktree, Integrator, Safety, Publisher, FakeProvider}`.

---

## 2. System & OTP Architecture

### 2.1 OTP Supervision Tree (`BeamOrch.Application`)
```text
BeamOrch.Application (Supervisor, strategy: :rest_for_one, max_restarts: 5, max_seconds: 10)
├── BeamOrch.Repo                          (Ecto.Repo, Ecto.Adapters.SQLite3, WAL)
├── Phoenix.PubSub                         (name: BeamOrch.PubSub)
├── Registry                               (name: BeamOrch.RunRegistry, keys: :unique)
├── Task.Supervisor                        (name: BeamOrch.AsyncTasks — preflight, cleanup, connector fetches)
├── BeamOrch.EngineSupervisor              (Supervisor, strategy: :one_for_one)
│   ├── BeamOrch.Git.Integrator            (GenServer, restart: :permanent — single global Git integration & publish serializer)
│   ├── BeamOrch.Sandbox.Manager           (GenServer, restart: :permanent — single global offline sandbox slot & cleanup verifier)
│   ├── BeamOrch.ACP.Supervisor            (DynamicSupervisor, restart: :temporary — KiroPort / FakePeer sessions)
│   ├── BeamOrch.Workers.Supervisor        (DynamicSupervisor, restart: :temporary — per-attempt WorkerServer)
│   ├── BeamOrch.Scheduler                 (GenServer, restart: :permanent — adaptive concurrency controller & atomic claim driver)
│   └── BeamOrch.RunSupervisor             (DynamicSupervisor, restart: :transient — per-run RunServer)
├── BeamOrch.RecoveryBoot                  (Task, restart: :transient — reconciles orphans/uncertain actions & boots active RunServers BEFORE Endpoint)
└── BeamOrchWeb.Endpoint                   (Phoenix.Endpoint bound strictly to 127.0.0.1)
```

### 2.2 Layer & Process Ownership Matrix
| Layer / Process | Restart Policy | Ownership & Fault-Isolation Rules |
| --- | --- | --- |
| **`BeamOrchWeb.*` (LiveView & future CLI seam)** | Isolated under `Endpoint` | Calls authorized domain contexts (`BeamOrch.Runs`, `BeamOrch.Approvals`, `BeamOrch.Projects`, `BeamOrch.Publishing`). Browser refresh/close or LiveView crash NEVER terminates or duplicates active work. |
| **`BeamOrch.Runs` (Stateless Context)** | N/A | Re-verifies operator authorization (`BeamOrch.Auth.authorize!/3`), validates payloads, enforces `(scope_key, request_id)` dedup, enforces the one-active-run baseline by atomically acquiring `resource_locks` row `'active_run_slot'` inside `create_and_start_run/3` (rejecting concurrent active runs with `{:error, :active_run_already_in_progress}` while replaying matching `creation_request_id` idempotently; releasing `'active_run_slot'` atomically upon transitioning a run to terminal status `'completed' | 'failed' | 'cancelled'`), and dispatches to `RunServer` / SQLite `BEGIN IMMEDIATE` transactions. |
| **`BeamOrch.Runs.RunServer`** | `:transient` (`RunRegistry` key `{:run, run_id}`) | Per-run coordinator. SQLite — never GenServer memory — is the source of truth. Serializes per-run commands, coalesces findings at planner turn boundaries, monitors live `WorkerServer` PIDs (`Process.monitor/1`), broadcasts post-commit `run_events` in `seq` order, and triggers `Scheduler`. On restart, reloads state from SQLite and re-monitors live `{:worker, attempt_id}` processes. |
| **`BeamOrch.Workers.WorkerServer`** | **`:temporary`** (`RunRegistry` key `{:worker, attempt_id}`) | One ephemeral worker per claimed `task_attempt`; owns at most one ACP session under `BeamOrch.ACP.Supervisor` and one isolated workdir or Git worktree handle. **`:temporary` is mandatory**: OTP must NEVER blindly restart a crashed worker (risking silent Opus spend or dirty-worktree reuse). `RunServer`'s `:DOWN` handler marks the attempt crashed/needs-reconciliation in SQLite, delegates dirty worktree cleanup to `BeamOrch.Recovery.Reconciler`, releases locks/reservations, and lets `Scheduler` claim a clean retry. |
| **`BeamOrch.ACP.Supervisor`** | **`:temporary`** | Supervises `BeamOrch.ACP.KiroPort` (or `FakePeer`) processes. Never auto-restarts a crashed ACP session; retries flow solely through `RunServer` + DB reconciliation. |
| **`BeamOrch.Scheduler`** | `:permanent` | Holds non-durable adaptive scaling state (`admission_limit`, AIMD rate-limit cooldown, CPU/memory pressure samples, reserved verification slot flag). Runs atomic claims (`Section 3.4(a)`) on `RunServer`/worker/approval kicks plus a 2-second reconciliation tick. Restart resets ramp safely to `initial_concurrency = 2` without risking SQLite oversubscription. |
| **`BeamOrch.Sandbox.Manager`** | `:permanent` | Enforces **at most 1 active sandbox check globally** (backed by SQLite `resource_locks` row `'sandbox_slot'`). Resolves policy (`BeamOrch.Sandbox.Policy`), verifies runner preflight, enforces timeout/cancellation, collects bounded redacted output, and confirms temp-state destruction BEFORE releasing `'sandbox_slot'`. |
| **`BeamOrch.Git.Integrator`** | `:permanent` | Enforces **at most 1 active Git integration/publish globally** (backed by SQLite `resource_locks` row `'git_integration_slot'`). Validates `edit` diffs against `task_write_reservations`, performs guarded CAS `update-ref` promotion onto `refs/beam_orch/runs/<run_id>`, triggers candidate-change invalidation, and executes idempotent draft PR publishing via `BeamOrch.Git.Publisher`. |
| **`BeamOrch.RecoveryBoot` & `BeamOrch.Recovery.Reconciler`** | `:transient` (runs before `Endpoint`) | Generates a unique `boot_id`. Atomically: (1) marks `task_attempts` where `outcome_status = 'in_progress'` and `worker_node != current_boot_id` as `process_status = 'reconciled_orphan'`, `outcome_status = 'needs_reconciliation'` (and `reconciliation_status = 'pending'` if `worktree_path IS NOT NULL`); (2) marks `external_actions` in `'in_flight'` as `'uncertain_needs_reconcile'` and `budget_reservations` in `'dispatched'` as `'uncertain_reconciling'`; (3) clears stale `'sandbox_slot'` and `'git_integration_slot'` leases from prior boots (after flagging reconciliation), while **preserving and refreshing** `'active_run_slot'` (`owner_run_id = active_run.id`, `owner_token = current_boot_id`) for any active non-terminal run (clearing `'active_run_slot'` ONLY if its `owner_run_id` points to a terminal run); (4) starts a `RunServer` for every non-terminal run and delegates reconciliation of uncertain Opus turns (`Budget.reconcile_uncertain_turn/2`), uncertain connector fetches / PR publishes, and dirty worktrees to `BeamOrch.Recovery.Reconciler` before admitting new conflicting work. |

### 2.3 Command Deduplication, Transactional Persistence, Post-Commit PubSub & Reconnect Catch-Up
1. **Command Deduplication by `(scope_key, request_id)`:**
   - Every mutating command carries a UUID `request_id` (mount-scoped on LiveView forms/modals; rotated only after a distinct confirmed user action) and computes `payload_digest = sha256(canonical_json(command_payload))`.
   - `scope_key` is `"project:#{project_id}"` for `create_and_start_run` (`request_id = creation_request_id`) and `"run:#{run_id}"` for all run-scoped commands (`pause`, `resume`, `cancel`, `queue_correction`, approval decisions, budget increase, human review, local branch delivery, draft PR publish).
   - Inside `BEGIN IMMEDIATE`, check `command_receipts(scope_key, request_id)`:
     - Matching `payload_digest` → return cached `response_json` (`:replayed`, zero mutations, zero side effects).
     - Mismatched `payload_digest` → return `{:error, :request_id_conflict}` (prevents parameter tampering under reused IDs).
     - Absent → apply domain mutation, persist `command_receipts` + `run_events`, commit.
   - *(Distinct double-tab clicks carry distinct `request_id`s and are serialized atomically by single-use status transitions in Section 3.4(c).)*
2. **Atomic State + Event Persistence & Post-Commit PubSub:**
   - Inside ONE `BeamOrch.Repo.transaction(fn -> ... end, mode: :immediate)`, apply domain mutations, increment `runs.last_event_seq = last_event_seq + 1` (guaranteeing gap-free monotonic per-run `seq`), and insert `run_events`.
   - **Strictly after** commit returns `{:ok, %{events: events, effects: effects}}`: broadcast each `%RunEvent{}` in ascending `seq` order on `BeamOrch.PubSub` topic `"run:#{run_id}"` (and summary updates on `"runs:index"` / `"approvals:pending"`), then trigger side effects (worker spawn, scheduler kick, connector fetch, sandbox run, cancellation). A rolled-back transaction emits zero broadcasts and zero side effects.
3. **Reconnect / Refresh State-Reload & Missed-Event Catch-Up:**
   - Disconnected HTTP `mount/3`: loads committed `{snapshot, snapshot_seq} = BeamOrch.Runs.get_run_snapshot(run_id)`; does NOT subscribe to PubSub.
   - Connected WebSocket `mount/3` (initial connect, browser refresh, or LiveView reconnect after restart):
     1. **Subscribe FIRST** to `"run:#{run_id}"` (and `"approvals:pending"` where needed), buffering incoming events during the DB read window.
     2. **Load authoritative snapshot** `{snapshot, snapshot_seq} = BeamOrch.Runs.get_run_snapshot(run_id)` and set `last_applied_seq = snapshot_seq`.
     3. **Drain & process `{:run_event, %{seq: seq}}`**:
        - `seq <= last_applied_seq` → drop (already reflected in snapshot).
        - `seq == last_applied_seq + 1` → apply incrementally and set `last_applied_seq = seq`.
        - `seq > last_applied_seq + 1` (missed-event gap) → if gap `<= 100`, replay `BeamOrch.Runs.list_events_since(run_id, last_applied_seq)`; if gap `> 100`, reload full snapshot and reset `last_applied_seq`.

---

## 3. Greenfield SQLite Data Model & Transactional Invariants

### 3.1 `ecto_sqlite3` Repository & Pragma Configuration
```elixir
config :beam_orch, BeamOrch.Repo,
  database: Path.expand("../priv/data/beam_orch_#{config_env()}.db", __DIR__),
  journal_mode: :wal,                   # concurrent LiveView readers + single serialized writer
  foreign_keys: :on,                    # enforce FK integrity on every pooled connection
  busy_timeout: 5_000,                  # wait up to 5s for RESERVED lock under contention
  default_transaction_mode: :immediate, # upfront RESERVED lock; avoids SQLITE_BUSY_SNAPSHOT
  synchronous: :normal,                 # WAL-safe durability
  temp_store: :memory,
  cache_size: -64_000,                  # ~64 MB page cache
  pool_size: 5                          # concurrent readers; writers serialize cleanly via IMMEDIATE
```
**Universal Type & Encoding Conventions:**
- **Primary keys:** UUIDv7 `TEXT` (`:string`), except `run_events.id` (`INTEGER PRIMARY KEY AUTOINCREMENT`) and `resource_locks.lock_name` (`TEXT PRIMARY KEY`).
- **Timestamps:** `:utc_datetime_usec` stored as UTC ISO-8601 `TEXT`. Always pass parameterized Elixir `DateTime.utc_now()` values — never mix raw SQLite `datetime('now')` strings with Ecto-formatted timestamps.
- **Credits:** `INTEGER` micro-credits (`1_000_000 = 1.0` credit; zero floating-point drift).
- **Cryptographic Digests:** 64-character lowercase hex SHA-256 (`CHECK(length(col) = 64)`).
- **Commit SHAs:** Full immutable 40-char SHA-1 or 64-char SHA-256 hex (`CHECK(length(col) IN (40, 64))`). Short 7-char SHAs are display-only in UI.
- **JSON Columns:** `TEXT` constrained with `CHECK(json_valid(col))`.
- **Testing Caveat (M0 Spike):** Multi-connection `BEGIN IMMEDIATE` race tests (Opus slot races, double-tab approval races, concurrent task claims) MUST run with `async: false` against a temp-file WAL SQLite DB, because Ecto's single-connection SQL Sandbox masks real concurrent lock contention.

### 3.2 Complete Greenfield Schema (16 Tables)

#### 1. `projects`
| Column | SQLite Type & Constraints | Purpose |
| --- | --- | --- |
| `id` | `TEXT PRIMARY KEY` | UUIDv7 |
| `name` | `TEXT NOT NULL UNIQUE` | Display & matching name |
| `repo_url` | `TEXT NOT NULL` | Approved primary Git remote URL or local bare fixture path |
| `local_mirror_path` | `TEXT` | Managed bare mirror path under `<data_dir>/repos/<id>.git` |
| `default_branch` | `TEXT NOT NULL DEFAULT 'main'` | Default base branch |
| `allowed_companion_repos_json` | `TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(...))` | Explicit allowlist of companion repos |
| `named_checks_json` | `TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(...))` | Registered checks (`name`, `command`, `runner_profile` default `'ex_sandbox_bwrap_offline'`, `preapproved_offline`, preloaded deps/fixtures refs, CPU/mem/proc/time bounds) |
| `sandbox_profile_json` | `TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(...))` | Linux worker profile (`ex_sandbox_bwrap_offline`), default hard resource limits |
| `permitted_connectors_json` | `TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(...))` | Scoped read-only connector allowlists (org/project/repo/path policies only — zero secrets) |
| `risk_rules_json` | `TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(...))` | Deterministic Elixir risk rules (shared resources, prod routing, permissions, data integrity) |
| `effort_fallback_policy` | `TEXT NOT NULL DEFAULT 'block_and_ask' CHECK(effort_fallback_policy IN ('block_and_ask','downgrade_to_haiku_standard'))` | Fallback on ACP effort mismatch (silent Opus escalation is structurally impossible) |
| `pr_automation_reaches_prod` | `TEXT NOT NULL DEFAULT 'unknown' CHECK(pr_automation_reaches_prod IN ('no','yes','unknown'))` | Pre-push production-reachability declaration (`'unknown'` defaults to local branch delivery) |
| `safe_publish_branch_prefix` | `TEXT NOT NULL DEFAULT 'beam-orch/'` | Required safe non-deploy remote branch prefix |
| `production_branch_patterns_json` | `TEXT NOT NULL DEFAULT '["main","master","prod/*","release/*"]' CHECK(json_valid(...))` | Protected/deploy branch patterns blocked from push |
| `policy_version` | `INTEGER NOT NULL DEFAULT 1 CHECK(policy_version >= 1)` | Monotonic version bumped on policy edits; invalidates pending approvals |
| `inserted_at`, `updated_at` | `TEXT NOT NULL` | UTC ISO-8601 |

#### 2. `runs`
| Column | SQLite Type & Constraints | Purpose |
| --- | --- | --- |
| `id` | `TEXT PRIMARY KEY` | UUIDv7 |
| `project_id` | `TEXT NOT NULL REFERENCES projects(id) ON DELETE RESTRICT` | Owning project |
| `mode` | `TEXT NOT NULL CHECK(mode IN ('goal','pr_review','bug_fix'))` | Execution mode |
| `goal` | `TEXT NOT NULL` | User goal or PR review description |
| `pr_url`, `pr_ref` | `TEXT` | Optional PR link/ref |
| `read_only_mode` | `INTEGER NOT NULL DEFAULT 0 CHECK(read_only_mode IN (0,1) AND (mode != 'pr_review' OR read_only_mode = 1))` | Enforces PR review is strictly read-only |
| `base_commit_sha`, `head_commit_sha` | `TEXT NOT NULL CHECK(length(...) IN (40,64))` | Immutable pinned baseline and initial head commits |
| `candidate_commit_sha` | `TEXT CHECK(candidate_commit_sha IS NULL OR length(candidate_commit_sha) IN (40,64))` | Latest promoted candidate commit on `run_branch` |
| `run_branch` | `TEXT` | Isolated mirror ref `refs/beam_orch/runs/<run_id>` (NULL in read-only review) |
| `frozen_reproducer_digest` | `TEXT CHECK(frozen_reproducer_digest IS NULL OR length(frozen_reproducer_digest) = 64)` | Pinned bug reproducer digest locked before any `edit` |
| `environment_digest` | `TEXT NOT NULL CHECK(length(environment_digest) = 64)` | Digest of active sandbox/environment preflight |
| `data_sources_json` | `TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(...))` | Selected companion repos, snapshots, scoped connectors |
| `status` | `TEXT NOT NULL CHECK(status IN ('initializing','planning','running','paused','blocked','awaiting_review','completed','failed','cancelled'))` | Root run lifecycle state |
| `risk_category` | `TEXT NOT NULL DEFAULT 'routine' CHECK(risk_category IN ('routine','complex','critical'))` | Monotonic risk tier |
| `risk_reason` | `TEXT` | Human-readable trigger for current risk tier |
| `active_planner` | `TEXT NOT NULL DEFAULT 'haiku_5_5' CHECK(active_planner IN ('haiku_5_5','haiku_max','opus_5_5'))` | Current planner tier |
| `requested_effort`, `active_effort` | `TEXT NOT NULL DEFAULT 'default'` | Requested vs. verified active ACP effort level |
| `effort_fallback_policy` | `TEXT NOT NULL DEFAULT 'block_and_ask' CHECK(effort_fallback_policy IN ('block_and_ask','downgrade_to_haiku_standard'))` | Run-scoped effort mismatch policy |
| `effort_mismatch_json` | `TEXT CHECK(effort_mismatch_json IS NULL OR json_valid(...))` | Structured mismatch telemetry for `RunLive` alert banner |
| `current_plan_revision` | `INTEGER NOT NULL DEFAULT 0 CHECK(current_plan_revision >= 0)` | Optimistic concurrency revision counter |
| `opus_turn_allowance` | `INTEGER NOT NULL DEFAULT 0 CHECK(opus_turn_allowance >= 0)` | Root allowance (`routine=0`, `complex=1`, `critical=2`, plus explicit human increases; never reset) |
| `opus_turns_reserved`, `opus_turns_spent` | `INTEGER NOT NULL DEFAULT 0 CHECK(... >= 0)` | Table `CHECK(opus_turns_reserved + opus_turns_spent <= opus_turn_allowance)` |
| `opus_final_review_required` | `INTEGER NOT NULL DEFAULT 0 CHECK(opus_final_review_required IN (0,1))` | `1` for Critical runs |
| `opus_final_review_candidate_sha` | `TEXT CHECK(... IS NULL OR length(...) IN (40,64))` | Exact candidate SHA approved by Opus final review (cleared on candidate change) |
| `human_critical_review_candidate_sha` | `TEXT CHECK(... IS NULL OR length(...) IN (40,64))` | Exact candidate SHA explicitly approved by human when 0 Opus turns remain (cleared on candidate change) |
| `credit_limit_micros` | `INTEGER NOT NULL CHECK(credit_limit_micros >= 0)` | Shared credit spending target |
| `credit_stop_threshold_bps` | `INTEGER NOT NULL DEFAULT 9000 CHECK(credit_stop_threshold_bps BETWEEN 1000 AND 10000)` | Stop-new-paid-dispatches threshold under delayed metering (basis points of limit) |
| `credits_estimated_outstanding_micros`, `credits_reported_total_micros` | `INTEGER NOT NULL DEFAULT 0 CHECK(... >= 0)` | Outstanding estimates vs. reported credits |
| `metering_delayed` | `INTEGER NOT NULL DEFAULT 0 CHECK(metering_delayed IN (0,1))` | Flags metering lag for threshold stop & UI warning |
| `time_limit_sec` | `INTEGER NOT NULL DEFAULT 3600 CHECK(time_limit_sec > 0)` | Wall-clock limit |
| `deadline_at` | `TEXT NOT NULL` | Absolute UTC deadline |
| `policy_version_snapshot` | `INTEGER NOT NULL` | Project `policy_version` at launch |
| `pause_new_work` | `INTEGER NOT NULL DEFAULT 0 CHECK(pause_new_work IN (0,1))` | Halts new task claims while in-flight attempts finish |
| `blocker_summary` | `TEXT` | Actionable top-level blocker text |
| `last_event_seq` | `INTEGER NOT NULL DEFAULT 0 CHECK(last_event_seq >= 0)` | Monotonic per-run event sequence counter |
| `started_at`, `completed_at`, `inserted_at`, `updated_at` | `TEXT` (`inserted_at`/`updated_at` `NOT NULL`) | UTC ISO-8601 |
- **Indexes:** `idx_runs_project_status(project_id, status)`, partial `idx_runs_active(status) WHERE status IN ('initializing','planning','running','paused','blocked','awaiting_review')`.

#### 3. `command_receipts`
- `id TEXT PRIMARY KEY`, `scope_key TEXT NOT NULL`, `run_id TEXT REFERENCES runs(id) ON DELETE CASCADE`, `request_id TEXT NOT NULL`, `command_type TEXT NOT NULL`, `actor TEXT NOT NULL`, `payload_digest TEXT NOT NULL CHECK(length(payload_digest) = 64)`, `outcome TEXT NOT NULL CHECK(outcome IN ('accepted','rejected'))`, `response_json TEXT NOT NULL CHECK(json_valid(...))`, `created_at TEXT NOT NULL`.
- **Constraint:** `UNIQUE(scope_key, request_id)`.

#### 4. `resource_locks`
- `lock_name TEXT PRIMARY KEY` (pre-seeded rows: `'active_run_slot'`, `'sandbox_slot'`, `'git_integration_slot'`), `owner_run_id TEXT REFERENCES runs(id) ON DELETE SET NULL`, `owner_task_id TEXT REFERENCES tasks(id) ON DELETE SET NULL`, `owner_attempt_id TEXT REFERENCES task_attempts(id) ON DELETE SET NULL`, `owner_token TEXT`, `acquired_at TEXT`, `lease_expires_at TEXT`.
- **Ownership Semantics:** `'active_run_slot'` enforces one active non-terminal run at a time (acquired inside `Runs.create_and_start_run/3` where `owner_run_id IS NULL`, refreshed with `current_boot_id` by `RecoveryBoot` on restart, and cleared atomically on terminal transition `'completed' | 'failed' | 'cancelled'`); `'sandbox_slot'` enforces 1 offline sandbox check at a time; `'git_integration_slot'` enforces 1 Git integration/publish at a time. Strict lock ordering: `'git_integration_slot'` → `'sandbox_slot'` (`Sandbox.Manager` never acquires `'git_integration_slot'`).

#### 5. `plan_revisions`
- `id TEXT PRIMARY KEY`, `run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE`, `revision_number INTEGER CHECK(revision_number IS NULL OR revision_number >= 1)` *(NULL for rejected proposals so accepted revisions stay gap-free)*, `based_on_revision INTEGER NOT NULL CHECK(based_on_revision >= 0)`, `kind TEXT NOT NULL CHECK(kind IN ('initial','amendment','user_correction','system_replan'))`, `planner_model TEXT NOT NULL CHECK(planner_model IN ('haiku_5_5','haiku_max','opus_5_5','operator','system'))`, `planner_effort TEXT NOT NULL`, `reason TEXT NOT NULL`, `requested_workers INTEGER NOT NULL DEFAULT 1 CHECK(requested_workers >= 0)`, `worker_profile TEXT`, `proposal_json TEXT NOT NULL CHECK(json_valid(...))`, `operations_summary_json TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(...))`, `budget_reservation_id TEXT REFERENCES budget_reservations(id) ON DELETE SET NULL` *(column added in M4 migration `008`)*, `status TEXT NOT NULL CHECK(status IN ('accepted','rejected','pending_approval'))`, `rejection_reason TEXT`, `created_at TEXT NOT NULL`.
- **Index:** Partial unique `idx_plan_revisions_accepted ON plan_revisions(run_id, revision_number) WHERE status = 'accepted'`.

#### 6. `tasks`
- `id TEXT PRIMARY KEY`, `run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE`, `plan_revision_id TEXT NOT NULL REFERENCES plan_revisions(id) ON DELETE RESTRICT`, `logical_key TEXT NOT NULL`, `parent_task_id TEXT REFERENCES tasks(id) ON DELETE RESTRICT`, `subplan_depth INTEGER NOT NULL DEFAULT 0 CHECK(subplan_depth >= 0)`.
- `kind TEXT NOT NULL CHECK(kind IN ('investigate','reproduce','edit','verify','publish'))`, `objective TEXT NOT NULL`, `expected_deliverable TEXT NOT NULL`, `acceptance_criteria_json TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(...))`.
- `worker_profile TEXT NOT NULL CHECK(worker_profile IN ('haiku_read_only','haiku_edit','haiku_reviewer','haiku_max_planner','opus_planner','opus_reviewer','deterministic_sandbox','deterministic_git'))`.
- `requires_worktree INTEGER NOT NULL DEFAULT 0 CHECK((kind = 'edit' AND requires_worktree = 1) OR (kind != 'edit' AND requires_worktree = 0))` *(conditional worktree invariant)*.
- `write_paths_json TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(write_paths_json) AND ((kind = 'edit' AND write_paths_json != '[]') OR (kind != 'edit' AND write_paths_json = '[]')))` *(zero writable paths enforced for read-only/non-edit tasks!)*.
- `input_refs_json TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(...))`, `query_fingerprint TEXT NOT NULL CHECK(length(query_fingerprint) = 64)`, `check_name TEXT`, `frozen_reproducer_digest TEXT CHECK(frozen_reproducer_digest IS NULL OR length(frozen_reproducer_digest) = 64)`, `permissions_json TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(...))`, `priority INTEGER NOT NULL DEFAULT 100`.
- `status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','ready','claimed','running','awaiting_approval','awaiting_integration','blocked','completed','failed','superseded','cancelled'))`.
- `finding_status TEXT NOT NULL DEFAULT 'none' CHECK(finding_status IN ('none','unverified','accepted_confirmed','accepted_unknown','disputed','invalidated'))`.
- `no_new_evidence_streak INTEGER NOT NULL DEFAULT 0 CHECK(no_new_evidence_streak >= 0)`, `max_attempts INTEGER NOT NULL DEFAULT 3 CHECK(max_attempts >= 1)`, `attempt_count INTEGER NOT NULL DEFAULT 0 CHECK(attempt_count >= 0)`, `active_attempt_id TEXT`, `budget_cap_micros INTEGER`, `deadline_at TEXT`, `superseded_by_revision INTEGER`, `inserted_at TEXT NOT NULL`, `updated_at TEXT NOT NULL`.
- **Constraints & Indexes:** `UNIQUE(run_id, logical_key)`, partial unique `idx_tasks_dedup_active ON tasks(run_id, query_fingerprint) WHERE status NOT IN ('superseded','cancelled','failed')`, `idx_tasks_claim_scan(run_id, status, priority, inserted_at)`, `idx_tasks_parent(parent_task_id)`.

#### 7. `task_write_reservations`
- `id TEXT PRIMARY KEY`, `run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE`, `task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE`, `path_norm TEXT NOT NULL CHECK(path_norm != '' AND instr(path_norm, '..') = 0 AND substr(path_norm, 1, 1) != '/')` *(normalized relative POSIX path; `'.'` = repo root)*, `is_active INTEGER NOT NULL DEFAULT 0 CHECK(is_active IN (0,1))` *(active across `claimed`, `running`, `awaiting_integration`)*, `inserted_at TEXT NOT NULL`, `updated_at TEXT NOT NULL`.
- **Constraints & Indexes:** `UNIQUE(task_id, path_norm)`, partial `idx_write_res_active ON task_write_reservations(run_id, path_norm) WHERE is_active = 1`. Zero rows exist for non-`edit` tasks.

#### 8. `task_dependencies`
- `id TEXT PRIMARY KEY`, `run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE`, `task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE`, `depends_on_task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE RESTRICT`, `satisfaction_mode TEXT NOT NULL DEFAULT 'completed_confirmed' CHECK(satisfaction_mode IN ('completed_confirmed','completed_any_finding','integrated_edit','reproduced_failure','verified_candidate','published'))`, `added_in_revision INTEGER NOT NULL`, `created_at TEXT NOT NULL`.
- **Constraints & Indexes:** `UNIQUE(task_id, depends_on_task_id)`, `CHECK(task_id != depends_on_task_id)`, `idx_deps_task(task_id)`, `idx_deps_upstream(depends_on_task_id)`.

#### 9. `task_attempts`
- `id TEXT PRIMARY KEY`, `run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE`, `task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE`, `attempt_number INTEGER NOT NULL CHECK(attempt_number >= 1)`, `plan_revision INTEGER NOT NULL`, `worker_node TEXT NOT NULL`, `worker_pid TEXT`, `model_id TEXT`, `requested_effort TEXT`, `verified_effort TEXT`, `worktree_path TEXT`, `worktree_branch TEXT`, `isolated_workdir TEXT`, `base_commit_sha TEXT NOT NULL CHECK(length(base_commit_sha) IN (40,64))`, `result_commit_sha TEXT CHECK(result_commit_sha IS NULL OR length(result_commit_sha) IN (40,64))`.
- `process_status TEXT NOT NULL DEFAULT 'starting' CHECK(process_status IN ('starting','running','exited_ok','exited_error','timed_out','cancelled','crashed','reconciled_orphan'))`.
- `outcome_status TEXT NOT NULL DEFAULT 'in_progress' CHECK(outcome_status IN ('in_progress','completed_valid','completed_unknown','awaiting_approval','needs_reconciliation','failed','superseded','late_ignored'))`.
- `reconciliation_status TEXT NOT NULL DEFAULT 'none' CHECK(reconciliation_status IN ('none','pending','reconciled_clean','reconciled_discarded'))`.
- `error_code TEXT`, `error_summary TEXT`, `new_evidence_count INTEGER NOT NULL DEFAULT 0`, `estimated_credits_micros INTEGER NOT NULL DEFAULT 0`, `reported_credits_micros INTEGER`, `started_at TEXT NOT NULL`, `heartbeat_at TEXT NOT NULL`, `finished_at TEXT`, `superseded_at TEXT`.
- **Constraints & Indexes:** `UNIQUE(task_id, attempt_number)`, partial unique `idx_attempts_one_live ON task_attempts(task_id) WHERE outcome_status = 'in_progress'`, `idx_attempts_run_live(run_id, outcome_status)`.

#### 10. `evidence_items`
- `id TEXT PRIMARY KEY`, `run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE`, `task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE`, `attempt_id TEXT NOT NULL REFERENCES task_attempts(id) ON DELETE CASCADE`, `evidence_kind TEXT NOT NULL CHECK(evidence_kind IN ('investigation_finding','reproduction_failure','verification_check','reviewer_verdict','diff_measurement','external_fixture'))`, `certainty TEXT NOT NULL CHECK(certainty IN ('confirmed','unknown','disputed'))`, `summary_redacted TEXT NOT NULL`, `structured_payload_json TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(...))`, `source_ref TEXT NOT NULL`, `observed_at TEXT NOT NULL`, `freshness_ttl_sec INTEGER`, `scope_description TEXT NOT NULL`, `uncertainty_notes TEXT`.
- **Binding Digest Columns:** `commit_sha TEXT NOT NULL CHECK(length(commit_sha) IN (40,64))`, `inputs_digest TEXT NOT NULL CHECK(length(inputs_digest) = 64)`, `check_digest TEXT CHECK(check_digest IS NULL OR length(check_digest) = 64)`, `frozen_reproducer_digest TEXT CHECK(frozen_reproducer_digest IS NULL OR length(frozen_reproducer_digest) = 64)`, `environment_digest TEXT NOT NULL CHECK(length(environment_digest) = 64)`, `policy_version INTEGER NOT NULL DEFAULT 1`, `composite_binding_digest TEXT NOT NULL CHECK(length(composite_binding_digest) = 64)`.
- `assertions_passed INTEGER CHECK(assertions_passed IS NULL OR assertions_passed IN (0,1))`, `applicability_status TEXT NOT NULL DEFAULT 'valid' CHECK(applicability_status IN ('valid','stale_age','invalidated_commit_changed','invalidated_inputs_changed','invalidated_check_changed','invalidated_env_changed','invalidated_superseded'))`, `invalidated_at TEXT`, `invalidation_reason TEXT`, `reviewed_by_attempt_id TEXT REFERENCES task_attempts(id) ON DELETE SET NULL`, `created_at TEXT NOT NULL`.
- **Indexes:** `idx_evidence_run_valid(run_id, evidence_kind, applicability_status)`, `idx_evidence_binding(run_id, composite_binding_digest)`, `idx_evidence_task(task_id)`.

#### 11. `artifact_records`
- `id TEXT PRIMARY KEY`, `run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE`, `task_id TEXT REFERENCES tasks(id) ON DELETE SET NULL`, `attempt_id TEXT REFERENCES task_attempts(id) ON DELETE SET NULL`, `artifact_kind TEXT NOT NULL CHECK(artifact_kind IN ('sandbox_stdout','sandbox_stderr','acp_stderr','diff_patch','fetched_fixture','reproducer_output','worker_summary','check_report'))`, `storage_path TEXT NOT NULL`, `content_type TEXT NOT NULL`, `sha256_digest TEXT NOT NULL CHECK(length(sha256_digest) = 64)`, `byte_size INTEGER NOT NULL CHECK(byte_size >= 0 AND byte_size <= max_bytes_limit)`, `max_bytes_limit INTEGER NOT NULL`, `was_truncated INTEGER NOT NULL DEFAULT 0 CHECK(was_truncated IN (0,1))`, `redaction_status TEXT NOT NULL DEFAULT 'redacted' CHECK(redaction_status IN ('redacted','verified_clean'))`, `redaction_rules_version INTEGER NOT NULL DEFAULT 1`, `retention_expires_at TEXT NOT NULL`, `purged_at TEXT`, `created_at TEXT NOT NULL`.
- **Index:** Partial `idx_artifacts_retention ON artifact_records(retention_expires_at) WHERE purged_at IS NULL`.

#### 12. `pending_decisions` (Approvals & Non-Overridable Blocked Actions)
- `id TEXT PRIMARY KEY`, `run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE`, `task_id TEXT REFERENCES tasks(id) ON DELETE CASCADE`, `attempt_id TEXT REFERENCES task_attempts(id) ON DELETE SET NULL`, `decision_kind TEXT NOT NULL CHECK(decision_kind IN ('test_access_fetch','scope_expansion','effort_mismatch_fallback','budget_increase','human_critical_review','git_publish_pr'))`, `policy_outcome TEXT NOT NULL CHECK(policy_outcome IN ('approval_needed','blocked'))`, `check_name TEXT`, `runner_profile TEXT`, `policy_version INTEGER NOT NULL`.
- `base_commit_sha TEXT NOT NULL CHECK(length(base_commit_sha) IN (40,64))`, `candidate_commit_sha TEXT NOT NULL CHECK(length(candidate_commit_sha) IN (40,64))`, `target_revision_sha TEXT CHECK(target_revision_sha IS NULL OR length(target_revision_sha) IN (40,64))` *(immutable external revision SHA, e.g. Azure DevOps commit)*, `inputs_digest TEXT NOT NULL CHECK(length(inputs_digest) = 64)`, `request_binding_digest TEXT NOT NULL CHECK(length(request_binding_digest) = 64)` *(SHA-256 of run, task, attempt, check, full commit SHAs, inputs digest, policy version, runner profile, action, canonical resource)*.
- **Server-Generated vs. Untrusted Agent Fields:** `action_type TEXT NOT NULL`, `resource_canonical TEXT NOT NULL CHECK(json_valid(...))`, `exact_operation TEXT NOT NULL`, `what_leaves_machine TEXT NOT NULL`, `what_test_receives TEXT NOT NULL` *(all server-authored)*; `agent_rationale TEXT NOT NULL` *(untrusted agent text rendered separately)*; `blocker_remediation TEXT`.
- `status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','approved_consumed','denied','expired','invalidated','blocked_no_override') AND (policy_outcome != 'blocked' OR status = 'blocked_no_override'))`.
- `expires_at TEXT NOT NULL`, `decided_by TEXT`, `decided_at TEXT`, `decision_request_id TEXT`, `decision_note TEXT`, `consumed_external_action_id TEXT` *(populated atomically in the same transaction that inserts `external_actions`)*, `inserted_at TEXT NOT NULL`, `updated_at TEXT NOT NULL`.
- **Indexes:** `idx_decisions_run_status(run_id, status, expires_at)`, partial unique `idx_decisions_dedup_pending ON pending_decisions(run_id, request_binding_digest) WHERE status = 'pending'`.

#### 13. `external_actions`
- `id TEXT PRIMARY KEY`, `run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE`, `task_id TEXT REFERENCES tasks(id) ON DELETE SET NULL`, `attempt_id TEXT REFERENCES task_attempts(id) ON DELETE SET NULL`, `pending_decision_id TEXT NOT NULL REFERENCES pending_decisions(id) ON DELETE RESTRICT`, `action_kind TEXT NOT NULL CHECK(action_kind IN ('connector_fetch','git_push_branch','git_create_pr'))`, `idempotency_key TEXT NOT NULL UNIQUE`, `candidate_commit_sha TEXT CHECK(candidate_commit_sha IS NULL OR length(candidate_commit_sha) IN (40,64))`, `target_params_json TEXT NOT NULL CHECK(json_valid(...))`, `status TEXT NOT NULL DEFAULT 'planned' CHECK(status IN ('planned','in_flight','uncertain_needs_reconcile','succeeded','failed','aborted'))`, `external_ref TEXT`, `payload_digest TEXT CHECK(payload_digest IS NULL OR length(payload_digest) = 64)`, `payload_bytes INTEGER`, `stored_artifact_id TEXT REFERENCES artifact_records(id) ON DELETE SET NULL`, `error_summary TEXT`, `dispatched_at TEXT`, `completed_at TEXT`, `reconciled_at TEXT`, `inserted_at TEXT NOT NULL`, `updated_at TEXT NOT NULL`.
- **Indexes:** `idx_ext_actions_run_status(run_id, status)`, `idx_ext_actions_decision(pending_decision_id)`, `idx_ext_actions_task_active(task_id, status)`.

#### 14. `budget_reservations` (Opus Turn Ledger)
- `id TEXT PRIMARY KEY`, `run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE`, `decision_id TEXT NOT NULL`, `task_id TEXT REFERENCES tasks(id) ON DELETE SET NULL`, `attempt_id TEXT REFERENCES task_attempts(id) ON DELETE SET NULL`, `plan_revision INTEGER NOT NULL`, `purpose TEXT NOT NULL CHECK(purpose IN ('strategy','escalation','final_review'))`, `status TEXT NOT NULL DEFAULT 'reserved' CHECK(status IN ('reserved','dispatched','uncertain_reconciling','spent','released_before_dispatch','expired_candidate_changed'))`, `model_id TEXT NOT NULL DEFAULT 'opus_5_5'`, `requested_effort TEXT NOT NULL DEFAULT 'low'`, `verified_effort TEXT`, `candidate_commit_sha TEXT CHECK(candidate_commit_sha IS NULL OR length(candidate_commit_sha) IN (40,64))`, `review_binding_digest TEXT CHECK(review_binding_digest IS NULL OR length(review_binding_digest) = 64)`, `brief_sha256 TEXT CHECK(brief_sha256 IS NULL OR length(brief_sha256) = 64)`, `estimated_credits_micros INTEGER NOT NULL DEFAULT 0 CHECK(estimated_credits_micros >= 0)`, `reported_credits_micros INTEGER CHECK(reported_credits_micros IS NULL OR reported_credits_micros >= 0)`, `is_retry_of_id TEXT REFERENCES budget_reservations(id) ON DELETE SET NULL`, `dispatched_at TEXT`, `completed_at TEXT`, `reconciled_at TEXT`, `expired_at TEXT`, `inserted_at TEXT NOT NULL`, `updated_at TEXT NOT NULL`.
- **Constraints & Indexes:** `UNIQUE(run_id, decision_id)`, `idx_budget_res_run_status(run_id, status)`.

#### 15. `credit_ledger_entries` (All-Model Credit Accounting)
- `id TEXT PRIMARY KEY`, `run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE`, `task_id TEXT REFERENCES tasks(id) ON DELETE SET NULL`, `attempt_id TEXT REFERENCES task_attempts(id) ON DELETE SET NULL`, `budget_reservation_id TEXT REFERENCES budget_reservations(id) ON DELETE SET NULL`, `model_id TEXT NOT NULL CHECK(model_id IN ('haiku_5_5','haiku_max','opus_5_5'))`, `effort_level TEXT NOT NULL`, `entry_kind TEXT NOT NULL CHECK(entry_kind IN ('estimate_hold','estimate_release','reported_usage'))`, `credits_micros INTEGER NOT NULL`, `metering_state TEXT NOT NULL CHECK(metering_state IN ('estimated','delayed_pending','reported_final'))`, `provider_usage_id TEXT`, `recorded_at TEXT NOT NULL`.
- **Indexes:** `idx_credit_ledger_run_model(run_id, model_id, metering_state)`, partial unique `idx_credit_usage_dedup ON credit_ledger_entries(run_id, provider_usage_id) WHERE provider_usage_id IS NOT NULL`.

#### 16. `run_events` (Append-Only Event Log)
- `id INTEGER PRIMARY KEY AUTOINCREMENT`, `run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE`, `seq INTEGER NOT NULL CHECK(seq >= 1)`, `event_type TEXT NOT NULL`, `entity_type TEXT`, `entity_id TEXT`, `actor TEXT NOT NULL`, `payload_json TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(...))`, `occurred_at TEXT NOT NULL`.
- **Constraints & Indexes:** `UNIQUE(run_id, seq)`, `idx_run_events_type(run_id, event_type, seq)`. Enforced append-only via SQLite `BEFORE UPDATE` trigger `RAISE(ABORT, 'run_events is append-only')`.

### 3.3 Redaction & Retention Rules
- **Compact Redacted Findings:** `evidence_items.summary_redacted` and `structured_payload_json` pass through `BeamOrch.Redactor.redact/1` (stripping connector tokens, `operator.token`, bearer headers, PEM keys, env secret values, and auth cookies) and enforce a hard 16 KiB summary cap before DB insertion.
- **Raw Artifact Caps & Retention (`artifact_records`):** Raw logs/diffs/outputs are byte-capped per artifact kind (default `256 KiB` for stdout/stderr, `1 MiB` for fetched fixtures/diffs; `was_truncated = 1` when clipped), redacted before disk write (`redaction_status = 'redacted'`), and assigned a `retention_expires_at` (default 7 days for logs, 30 days for diff/check reports). A periodic cleanup task under `BeamOrch.AsyncTasks` deletes expired files from disk and stamps `purged_at` while keeping compact `evidence_items` intact for `HistoryLive`.

### 3.4 Concrete `BEGIN IMMEDIATE` Transactional Algorithms

All transactions below run via `BeamOrch.Repo.transaction(fn -> ... end, mode: :immediate)` and perform **zero** ACP, Git, sandbox, or HTTP I/O inside the transaction.

#### (a) Atomic Task Claim (`BeamOrch.Scheduler.claim_next_task/2`)
Replaces any static 2-worker limit and integrated-Git-only dependency predicate. Inputs: `run_id`, dynamic `admission_limit`, `reserved_verify_slots` (`1` when `admission_limit >= 2` and a `reproduce`/`verify` task is ready, else `0`), `worker_node` (`"#{node()}:#{boot_id}"`), `now_utc`, `est_credits_fn`.

```sql
-- Step 1: Load & gate root run
SELECT status, pause_new_work, deadline_at, read_only_mode,
       COALESCE(candidate_commit_sha, head_commit_sha) AS active_sha,
       opus_final_review_required, opus_final_review_candidate_sha,
       human_critical_review_candidate_sha,
       credit_limit_micros, credit_stop_threshold_bps,
       credits_reported_total_micros, credits_estimated_outstanding_micros,
       metering_delayed, current_plan_revision
FROM runs WHERE id = :run_id;
-- Return {:noop, :not_runnable} if status NOT IN ('running','planning')
-- OR pause_new_work = 1 OR :now_utc >= deadline_at.

-- Step 2: Count active worker slots atomically
SELECT
  COUNT(*) AS active_total,
  COUNT(*) FILTER (WHERE t.kind IN ('reproduce','verify')) AS active_verify
FROM task_attempts a
JOIN tasks t ON t.id = a.task_id
WHERE a.run_id = :run_id AND a.outcome_status = 'in_progress';
-- Return {:noop, :at_admission_limit} if active_total >= :admission_limit.

-- Compute in Elixir:
--   stop_cap = if metering_delayed == 1,
--     do: div(credit_limit_micros * credit_stop_threshold_bps, 10_000),
--     else: credit_limit_micros
--   paid_allowed = if (credits_reported_total_micros + credits_estimated_outstanding_micros + min_haiku_est) <= stop_cap, do: 1, else: 0
--   effective_non_verify_cap = if has_ready_verify and active_verify == 0 and admission_limit >= 2,
--     do: admission_limit - reserved_verify_slots, else: admission_limit

-- Step 3: Select highest-priority eligible task atomically
SELECT t.*
FROM tasks t
WHERE t.run_id = :run_id
  AND t.status IN ('pending', 'ready')
  AND t.active_attempt_id IS NULL
  AND t.attempt_count < t.max_attempts
  AND (t.deadline_at IS NULL OR t.deadline_at > :now_utc)
  -- Read-only review guard
  AND NOT (:read_only_mode = 1 AND t.kind IN ('edit', 'publish'))
  -- Delayed-metering credit threshold guard (deterministic sandbox/git checks incur 0 LLM credits)
  AND (:paid_allowed = 1 OR t.worker_profile IN ('deterministic_sandbox', 'deterministic_git'))
  -- Verification capacity reservation
  AND (t.kind IN ('reproduce', 'verify') OR :active_total < :effective_non_verify_cap)
  -- No unresolved pending approval or non-overridable blocked policy decision on this task
  AND NOT EXISTS (
    SELECT 1 FROM pending_decisions d
    WHERE d.task_id = t.id AND d.status IN ('pending', 'blocked_no_override')
  )
  -- No unresolved/in-flight/uncertain external action on this task (M6/M8 barrier)
  AND NOT EXISTS (
    SELECT 1 FROM external_actions ea
    WHERE ea.task_id = t.id AND ea.status IN ('planned', 'in_flight', 'uncertain_needs_reconcile')
  )
  -- No unreconciled crashed worktree attempt on this task (M8 invariant)
  AND NOT EXISTS (
    SELECT 1 FROM task_attempts a0
    WHERE a0.task_id = t.id AND a0.reconciliation_status = 'pending'
  )
  -- Dependency satisfaction by satisfaction_mode (supports non-Git read-only investigations & unknown findings)
  AND NOT EXISTS (
    SELECT 1
    FROM task_dependencies td
    JOIN tasks up ON up.id = td.depends_on_task_id
    WHERE td.task_id = t.id
      AND NOT (
        (td.satisfaction_mode = 'completed_confirmed'
          AND up.status = 'completed' AND up.finding_status = 'accepted_confirmed')
        OR (td.satisfaction_mode = 'completed_any_finding'
          AND up.status = 'completed' AND up.finding_status IN ('accepted_confirmed', 'accepted_unknown'))
        OR (td.satisfaction_mode = 'integrated_edit'
          AND up.kind = 'edit' AND up.status = 'completed'
          AND EXISTS (
            SELECT 1 FROM task_attempts ua
            WHERE ua.task_id = up.id AND ua.outcome_status = 'completed_valid'
              AND ua.result_commit_sha IS NOT NULL
          ))
        OR (td.satisfaction_mode = 'reproduced_failure'
          AND up.kind = 'reproduce' AND up.status = 'completed' AND up.finding_status = 'accepted_confirmed')
        OR (td.satisfaction_mode = 'verified_candidate'
          AND up.kind = 'verify' AND up.status = 'completed'
          AND EXISTS (
            SELECT 1 FROM evidence_items ev
            WHERE ev.task_id = up.id AND ev.evidence_kind = 'verification_check'
              AND ev.applicability_status = 'valid' AND ev.assertions_passed = 1
              AND ev.commit_sha = :active_sha
          ))
        OR (td.satisfaction_mode = 'published'
          AND up.kind = 'publish' AND up.status = 'completed')
      )
  )
  -- Non-overlapping write-path reservations:
  -- Zero-writable-path tasks (investigate/reproduce/verify/publish) pass trivially!
  -- Exact substr() prefix comparison (immune to SQLite LIKE '_'/'%' wildcards)
  AND (
    t.kind != 'edit'
    OR (
      EXISTS (SELECT 1 FROM task_write_reservations r0 WHERE r0.task_id = t.id)
      AND NOT EXISTS (
        SELECT 1
        FROM task_write_reservations cand
        JOIN task_write_reservations act
          ON act.run_id = t.run_id AND act.is_active = 1
        WHERE cand.task_id = t.id
          AND (
            cand.path_norm = act.path_norm
            OR cand.path_norm = '.' OR act.path_norm = '.'
            OR substr(cand.path_norm, 1, length(act.path_norm) + 1) = act.path_norm || '/'
            OR substr(act.path_norm, 1, length(cand.path_norm) + 1) = cand.path_norm || '/'
          )
      )
    )
  )
  -- Single-sandbox lock check
  AND (
    t.kind NOT IN ('reproduce', 'verify')
    OR EXISTS (SELECT 1 FROM resource_locks WHERE lock_name = 'sandbox_slot' AND owner_attempt_id IS NULL)
  )
  -- Single-Git-integration & publish authorization gate
  AND (
    t.kind != 'publish'
    OR (
      EXISTS (SELECT 1 FROM resource_locks WHERE lock_name = 'git_integration_slot' AND owner_attempt_id IS NULL)
      AND (
        :opus_final_review_required = 0
        OR :opus_final_review_candidate_sha = :active_sha
        OR :human_critical_review_candidate_sha = :active_sha
      )
      AND EXISTS (
        SELECT 1 FROM pending_decisions pd
        WHERE pd.run_id = t.run_id AND pd.task_id = t.id
          AND pd.decision_kind = 'git_publish_pr'
          AND pd.status = 'approved_consumed'
          AND pd.candidate_commit_sha = :active_sha
      )
    )
  )
ORDER BY
  CASE WHEN t.kind IN ('reproduce', 'verify') THEN 0 ELSE 1 END ASC,
  t.priority ASC,
  t.inserted_at ASC
LIMIT 1;
```
**Step 4 (Atomic Claim Mutation in same transaction):**
1. Insert `task_attempts` (`id = attempt_id`, `attempt_number = t.attempt_count + 1`, `process_status = 'starting'`, `outcome_status = 'in_progress'`, `base_commit_sha = active_sha`).
2. `UPDATE tasks SET status = 'claimed', attempt_count = attempt_count + 1, active_attempt_id = :attempt_id, updated_at = :now_utc WHERE id = :task_id AND active_attempt_id IS NULL` — assert `1` row changed.
3. If `t.kind == "edit"`: `UPDATE task_write_reservations SET is_active = 1, updated_at = :now_utc WHERE task_id = :task_id` (kept active through `running` and `awaiting_integration` until promotion or crash discard).
4. If `t.kind in ["reproduce", "verify"]`: `UPDATE resource_locks SET owner_run_id = :run_id, owner_task_id = :task_id, owner_attempt_id = :attempt_id, owner_token = :token, acquired_at = :now_utc, lease_expires_at = :lease_exp WHERE lock_name = 'sandbox_slot' AND owner_attempt_id IS NULL` — assert `1` row changed.
5. If `t.kind == "publish"`: same atomic lock update on `'git_integration_slot'` — assert `1` row changed.
6. If `est_credits > 0`: insert `credit_ledger_entries` (`entry_kind = 'estimate_hold'`, `metering_state = 'estimated'`) and increment `runs.credits_estimated_outstanding_micros`.
7. Increment `runs.last_event_seq` and insert `run_events` (`event_type = 'task_claimed'`).
8. **Post-commit ONLY:** broadcast `task_claimed` and spawn `WorkerServer` (or hand off to `Sandbox.Manager` / `Git.Integrator`).

#### (b) Atomic Opus Turn Reservation, Reclassification, Review Expiration & Credit Threshold Stop (`BeamOrch.Budget`)
1. **Pre-Dispatch Reservation (`BeamOrch.Budget.reserve_opus_turn/4`):** Inputs: `run_id`, `decision_id`, `purpose` (`'strategy' | 'escalation' | 'final_review'`), `opts` (`task_id`, `candidate_commit_sha`, `brief_sha256`, `est_opus_micros`, `is_retry_of_id`). Inside `BEGIN IMMEDIATE`:
   - **Deduplicate by `decision_id`:** `SELECT * FROM budget_reservations WHERE run_id = :run_id AND decision_id = :decision_id`. If found → return `{:ok, :idempotent_existing, row}`.
   - **Uncertain-delivery barrier:** If `EXISTS (SELECT 1 FROM budget_reservations WHERE run_id = :run_id AND status = 'uncertain_reconciling')` → return `{:error, :reconciliation_required}`.
   - **Delayed-metering credit threshold stop:** Compute `stop_cap = if run.metering_delayed == 1, do: div(run.credit_limit_micros * run.credit_stop_threshold_bps, 10_000), else: run.credit_limit_micros`. If `run.credits_reported_total_micros + run.credits_estimated_outstanding_micros + est_opus_micros > stop_cap` → emit `paid_dispatch_stopped_credit_threshold`, commit event, return `{:error, :credit_threshold_reached}`.
   - **Authoritative root-run count & Critical final-review preservation:**
     ```sql
     SELECT COUNT(*) AS consumed
     FROM budget_reservations
     WHERE run_id = :run_id
       AND status IN ('reserved','dispatched','uncertain_reconciling','spent','expired_candidate_changed');
     ```
     *(ONLY `'released_before_dispatch'` is refunded. Every dispatched retry uses a new `decision_id` with `is_retry_of_id` and counts against the root run. Restarts, new plan revisions, and child tasks NEVER reset `consumed` or `opus_turn_allowance`.)*
     - `remaining = run.opus_turn_allowance - consumed`. If `remaining <= 0` → emit `opus_budget_exhausted`, return `{:error, :opus_allowance_exhausted}`.
     - **Critical final-review invariant:** If `run.risk_category == "critical"` AND `purpose != "final_review"` AND `is_nil(run.opus_final_review_candidate_sha)` AND `remaining <= 1` → return `{:error, :reserved_for_final_review}`. *(A Complex run that spent `1/1` and reclassifies to Critical (`allowance = 2`, `consumed = 1`, `remaining = 1`) cannot spend its final turn on strategy/escalation — it is locked strictly for `final_review`.)*
   - **Atomic insert & counter update:** Insert `budget_reservations` (`status = 'reserved'`, `model_id = 'opus_5_5'`, `requested_effort = 'low'`, `candidate_commit_sha`, `brief_sha256`, `estimated_credits_micros`), update `runs.opus_turns_reserved = opus_turns_reserved + 1`, increment `credits_estimated_outstanding_micros`, insert `credit_ledger_entries` (`estimate_hold`), increment `last_event_seq`, and insert `run_events` (`opus_turn_reserved`). *(Two racing Complex subplans calling with distinct `decision_id`s serialize via `BEGIN IMMEDIATE`: winner reserves `1/1`; loser sees `remaining == 0` and receives `{:error, :opus_allowance_exhausted}`.)*
2. **Pre-Dispatch Effort Verification, Dispatch, Uncertain-Turn Reconciliation & Delayed Metering:**
   - Before writing `session/prompt`, `KiroPort` verifies `active_model == opus_5_5` and `active_effort == "low"`. If unavailable or setup fails before dispatch → `BEGIN IMMEDIATE` sets `status = 'released_before_dispatch'`, decrements `opus_turns_reserved`, releases `estimate_hold`, persists `runs.effort_mismatch_json`, emits `effort_mismatch_detected`.
   - At prompt dispatch → `BEGIN IMMEDIATE` transitions `'reserved' -> 'dispatched'`, `opus_turns_reserved - 1`, `opus_turns_spent + 1` (permanently counted across restarts).
   - Transport drop / crash before reply → `'dispatched' -> 'uncertain_reconciling'`, emits `opus_delivery_uncertain`, blocking new Opus reservations (`:reconciliation_required`) until reconciled.
   - **Uncertain-Turn Exit (`BeamOrch.Budget.reconcile_uncertain_turn/2`, called by `BeamOrch.Recovery.Reconciler` on boot or by `RunServer` after transport drop):**
     1. Inspect ACP session state/artifacts and any arrived usage metadata (`UsageReport` / `provider_usage_id`) outside the DB transaction.
     2. Inside `BEGIN IMMEDIATE`: assert `status == 'uncertain_reconciling'`; **fail-safe accounting (never refund a turn written to the wire)** transitions `'uncertain_reconciling' -> 'spent'`, stamps `reconciled_at = now_utc` and `completed_at = now_utc` (keeping `runs.opus_turns_spent` permanently counted).
     3. If a valid structured reply + usage arrived before drop: apply reported usage (releasing `estimate_hold`), persist result (and set `opus_final_review_candidate_sha` if an approved `final_review`), and emit `opus_delivery_reconciled`.
     4. Otherwise (reply/usage absent): set `runs.metering_delayed = 1`, keep the `credit_ledger_entries` hold in `'delayed_pending'` until settled asynchronously, emit `opus_delivery_reconciled`, and clear the reconciliation barrier — permitting either an explicit retry under a **new** `decision_id` with `is_retry_of_id = prev.id` (consuming another turn if allowance remains) OR inserting a `human_critical_review` / `budget_increase` `pending_decisions` blocker if 0 turns remain.
   - Reply received normally → `'dispatched' -> 'spent'`; if `purpose == 'final_review'` and verdict approved for exact `candidate_commit_sha`, sets `runs.opus_final_review_candidate_sha = candidate_commit_sha`. Records reported credits (releasing `estimate_hold`) OR, if metering is delayed, sets `runs.metering_delayed = 1` and keeps hold as `'delayed_pending'` until settled (deduplicated by `provider_usage_id`).
3. **Complex → Critical Reclassification (`BeamOrch.Budget.reclassify_risk/3`):** Inside `BEGIN IMMEDIATE`, `new_allowance = max(run.opus_turn_allowance, base_allowance(new_category))` (`routine: 0`, `complex: 1`, `critical: 2`). Never resets `opus_turns_spent` or `opus_turns_reserved`. Sets `opus_final_review_required = (new_category == "critical")` and emits `risk_reclassified`.
4. **Candidate / PR-Head Commit Change & Automatic Digest/Review Invalidation (`BeamOrch.Budget.on_candidate_commit_changed/2` & `on_pr_head_changed/2`):** Called inside `Git.Integrator`'s promotion `BEGIN IMMEDIATE` transaction whenever `runs.candidate_commit_sha` changes on goal/bug-fix runs, OR via `on_pr_head_changed/2` whenever `runs.head_commit_sha` changes on read-only PR review runs (`mode = 'pr_review'`, `read_only_mode = 1`, where `candidate_commit_sha IS NULL`):
   - Update `runs.candidate_commit_sha = :new_sha` (or `runs.head_commit_sha = :new_sha` for `pr_review`).
   - Invalidate stale candidate/PR evidence (`commit_sha != :new_sha` preserves newly verified evidence already matching `:new_sha`):
     ```sql
     UPDATE evidence_items
     SET applicability_status = 'invalidated_commit_changed',
         invalidated_at = :now_utc,
         invalidation_reason = 'candidate_commit_changed'
     WHERE run_id = :run_id
       AND evidence_kind IN ('verification_check','reviewer_verdict','diff_measurement')
       AND applicability_status = 'valid'
       AND commit_sha != :new_sha;
     ```
   - Expire prior Opus or human critical review (spent Opus turn is **never** refunded):
     - If `run.opus_final_review_candidate_sha != nil and run.opus_final_review_candidate_sha != new_sha`:
       - `UPDATE budget_reservations SET status = 'expired_candidate_changed', expired_at = :now_utc WHERE run_id = :run_id AND purpose = 'final_review' AND status = 'spent' AND candidate_commit_sha != :new_sha`.
     - `UPDATE runs SET opus_final_review_candidate_sha = NULL, human_critical_review_candidate_sha = NULL WHERE id = :run_id`.
     - If `opus_final_review_required == 1` and `remaining == 0`: insert `pending_decisions` (`decision_kind = 'human_critical_review'`, `policy_outcome = 'approval_needed'`, offering human sign-off or explicit `budget_increase`) and emit `opus_review_expired_no_turns_remaining`.
   - Invalidate stale pending approvals: `UPDATE pending_decisions SET status = 'invalidated', updated_at = :now_utc WHERE run_id = :run_id AND status = 'pending' AND candidate_commit_sha != :new_sha`.
   - Emit `candidate_changed` (or `pr_head_changed` for `pr_review`) + `evidence_invalidated`.

#### (c) Atomic Single-Use Approval Consumption (`BeamOrch.Approvals.decide/5`)
Signature: `BeamOrch.Approvals.decide(run_id, decision_id, action, params, actor)` where `action in [:fetch_once, :deny, :approve_once]` and `params` contains `request_id`, `expected_binding_digest`, `expected_policy_version`.

Inside `BEGIN IMMEDIATE`:
1. **Command dedup:** Check `command_receipts(scope_key: "run:#{run_id}", request_id: params.request_id)`. Matching replay returns cached response with zero side effects.
2. **Server-side authorization:** Re-verify `BeamOrch.Auth.authorize!(actor, action, {:decision, run_id, decision_id})` against live `operator.token` state.
3. **Load `pending_decisions`, `runs`, `projects`, and optional `tasks` (when `decision.task_id != nil`):** Reject `{:error, :not_found}` if missing or mismatched `run_id`. Unconditionally reject `{:error, :policy_blocked_no_override}` if `decision.policy_outcome == "blocked"` or `decision.status == "blocked_no_override"`.
4. **Single-use, expiry, drift & reconciliation barriers:**
   - **Double-tab / replay barrier:** If `decision.status != "pending"` → persist rejected `command_receipts`, commit, return `{:error, {:already_decided, decision.status}}`. *(Two tabs clicking **Fetch once** concurrently with distinct `request_id`s serialize via `BEGIN IMMEDIATE`: Tab A updates `'pending' -> 'approved_consumed'`; Tab B reads `'approved_consumed'` and triggers ZERO connector reads.)*
   - **Expiry check:** If `DateTime.compare(now_utc, decision.expires_at) != :lt` → `UPDATE pending_decisions SET status = 'expired', updated_at = :now_utc WHERE id = :decision_id AND status = 'pending'`; if `decision.task_id != nil`, also `UPDATE tasks SET status = 'blocked', finding_status = 'unverified', updated_at = :now_utc WHERE id = :task_id`; emit `decision_expired`, commit, return `{:error, :decision_expired}`.
   - **Cryptographic binding & drift check:** Assert ALL match: `params.expected_binding_digest == decision.request_binding_digest`, `project.policy_version == decision.policy_version`, `run.base_commit_sha == decision.base_commit_sha`, `COALESCE(run.candidate_commit_sha, run.head_commit_sha) == decision.candidate_commit_sha`, and current `inputs_digest` (computed from `tasks.input_refs_json` when `decision.task_id != nil`, or from `runs.data_sources_json` when run-scoped with `decision.task_id == nil`) == `decision.inputs_digest`, plus `task.status == "awaiting_approval"` when `decision.task_id != nil`. On ANY mismatch → `UPDATE pending_decisions SET status = 'invalidated', updated_at = :now_utc WHERE id = :decision_id AND status = 'pending'`, emit `decision_invalidated`, commit, return `{:error, :decision_invalidated_drift}`.
   - **Restart reconciliation barrier:** If `EXISTS (SELECT 1 FROM external_actions WHERE run_id = :run_id AND status = 'uncertain_needs_reconcile' AND ((:task_id IS NOT NULL AND task_id = :task_id) OR pending_decision_id = :decision_id))` → reject `{:error, :reconcile_uncertain_fetch_first}`.
5. **Atomic state transition:**
   - **`:fetch_once` (for `decision_kind == "test_access_fetch"`):**
     - `idem_key = sha256("connector_fetch:#{run_id}:#{decision.id}:#{decision.request_binding_digest}")`.
     - Insert `external_actions` (`pending_decision_id: decision.id`, `action_kind: 'connector_fetch'`, `idempotency_key: idem_key`, `target_params_json: decision.resource_canonical`, `status: 'planned'`). `UNIQUE(idempotency_key)` provides a second database-level single-fetch barrier.
     - `UPDATE pending_decisions SET status = 'approved_consumed', decided_by = :actor_id, decided_at = :now_utc, decision_request_id = :request_id, consumed_external_action_id = :ext_id, updated_at = :now_utc WHERE id = :decision_id AND status = 'pending'` — assert `1` row changed.
     - Persist accepted `command_receipts` + `run_events` (`decision_approved`).
     - **Post-commit ONLY:** Run trusted connector (`BeamOrch.Connectors.Source`) under `BeamOrch.AsyncTasks` outside the sandbox; validate size & format, write read-only fixture + durable receipt, record `artifact_records` + SHA-256, mark `external_actions.status = 'succeeded'`, attach read-only fixture ref to `tasks.input_refs_json`, transition `tasks.status` `'awaiting_approval' -> 'ready'`, and kick `Scheduler`. Never grants write, deployment, or PR publication rights.
   - **`:approve_once` (for `git_publish_pr`, `human_critical_review`, `budget_increase`, `scope_expansion`, `effort_mismatch_fallback`):**
     - Consume `pending_decisions` (`'pending' -> 'approved_consumed'`) atomically, apply the strictly scoped effect (e.g., unblock `publish` task to `'ready'` for `git_publish_pr`, set `runs.human_critical_review_candidate_sha = active_sha` for `human_critical_review`, increment `runs.opus_turn_allowance` by explicit delta for `budget_increase`), persist `command_receipts` + `run_events`, commit, broadcast.
   - **`:deny`:**
     - `UPDATE pending_decisions SET status = 'denied', decided_by = :actor_id, decided_at = :now_utc, decision_request_id = :request_id, updated_at = :now_utc WHERE id = :decision_id AND status = 'pending'` — assert `1` row changed.
     - If task-scoped: `UPDATE tasks SET status = 'blocked', finding_status = 'unverified', updated_at = :now_utc WHERE id = :task_id`. Independent tasks continue undisturbed; NEVER broaden access or auto-repeat the request; populate `blocker_remediation` suggesting an approved local sanitized snapshot.
     - Persist accepted `command_receipts` + `run_events` (`decision_denied`). **Post-commit:** broadcast + `Scheduler.kick(run_id)`.

*(Proactive invalidation sweep: mutating `candidate_commit_sha`, `projects.policy_version`, task `input_refs_json`, `check_name`, or `runs.environment_digest` marks affected `'pending'` decisions `'invalidated'` and affected `evidence_items` with the matching `invalidated_*_changed` status inside that same `BEGIN IMMEDIATE` transaction.)*

---

## 4. Domain State Machines, Planner Routing, Adaptive Scaling & Runtime Workflow Engine

### 4.1 Explicit State Machines (Decoupling Process Exit, Task Completion & Finding Acceptance)
```text
Attempt process_status : starting -> running -> { exited_ok | exited_error | timed_out | cancelled | crashed | reconciled_orphan }
Attempt outcome_status : in_progress -> { completed_valid | completed_unknown | awaiting_approval | needs_reconciliation | failed | superseded | late_ignored }
Task status            : pending -> ready -> claimed -> running
                           ├─> awaiting_approval -> ready | blocked
                           ├─> awaiting_integration (edit only) -> completed | failed
                           ├─> completed | blocked | failed | superseded | cancelled
Task finding_status    : none -> unverified -> { accepted_confirmed | accepted_unknown | disputed } -> invalidated
```

**Strict Decoupling Rule:** `process_status = 'exited_ok'` NEVER implies `tasks.status = 'completed'` or `finding_status = 'accepted_confirmed'`. Deterministic Elixir gates enforce completion by task kind (`beam_web_plan.md` lines 87–95):

| Task `kind` | Allowed Resources | Mandatory Completion Requirement |
| --- | --- | --- |
| **`investigate`** | `requires_worktree = 0`, `write_paths_json = '[]'`. Read-only pinned snapshot (`git archive`, `a-w`), sanitized export, or empty isolated public-research dir (no private workspace). | Validated redacted `evidence_items` row with `source_ref`, `observed_at`, `scope_description`, `uncertainty_notes`. May finish `status = 'completed'` with `finding_status = 'accepted_unknown'` when an authorized source is unavailable — blocking downstream `completed_confirmed` dependencies while unblocking `completed_any_finding` dependencies. |
| **`reproduce`** | `requires_worktree = 0`, `write_paths_json = '[]'`. Baseline commit + frozen regression test + offline Linux sandbox (`sandbox_slot`). | Expected failure occurs for the reported reason (not harness/setup error). Freezes `frozen_reproducer_digest` on the run/subplan BEFORE any `edit` task can start. |
| **`edit`** | `requires_worktree = 1`, non-empty `task_write_reservations`, dedicated detached Git worktree. | Worker exit moves task to `awaiting_integration` (keeping write reservations active). `Git.Integrator` validates diff stays inside reserved paths, produces candidate commit, requires candidate checks (`verify`) to pass, and promotes to `run_branch` via guarded CAS before marking `completed` and clearing reservations. |
| **`verify`** | `requires_worktree = 0`, `write_paths_json = '[]'`. Exact `candidate_commit_sha`, registered check definition, approved fixtures, offline Linux sandbox (`sandbox_slot`). | Required assertions pass (`assertions_passed = 1`) AND `composite_binding_digest` matches exact candidate commit, inputs, check definition, frozen reproducer (if applicable), environment, and policy version. |
| **`publish`** | `requires_worktree = 0`, `write_paths_json = '[]'`. Dedicated `Git.Publisher` (`git_integration_slot`), separate human `git_publish_pr` approval, `Git.Safety` production-reachability pass, valid candidate verifications & Critical review. | Provider confirms exact remote branch and PR identity (`external_actions.status = 'succeeded'`) before recording completion. Forbidden in `read_only_mode = 1`. |

- **Late Results from Superseded Attempts:** Checked inside `BEGIN IMMEDIATE` (`attempt.id == task.active_attempt_id AND attempt.outcome_status == 'in_progress' AND attempt.superseded_at IS NULL`). Late arrivals set `outcome_status = 'late_ignored'` and emit `late_result_ignored` with **zero** state or evidence mutation.

### 4.2 Planner Routing, Risk Classification & Effort Verification
1. **First Assessment & Independent Elixir Risk Rules (`BeamOrch.Routing.RiskEngine`):**
   - `haiku_5_5` executes the initial assessment, emitting `{scope, affected_systems, missing_facts, proposed_risk, next_test}`.
   - `BeamOrch.Routing.RiskEngine` independently evaluates `project.risk_rules_json` (shared libraries/resources, production routing/ALB/DNS, permissions/auth, data integrity/migrations) regardless of diff size, and re-evaluates monotonically (`routine -> complex -> critical`) whenever new evidence arrives.
2. **Planner Tiers & Root-Run Opus Allowances (`BeamOrch.Routing.Policy`):**
   - **Haiku 5.5 (`haiku_5_5`, effort `default`):** Initial assessment, routine tasks, individual worker assignments, fresh routine reviewer.
   - **Haiku Max (`haiku_max` = Haiku 5.5 with effort `max`):** Tried **first** for moderately complex work — decomposition, discovery fan-out (e.g., 7 affected services → 7 checks), parallel check coordination, and reconciling conflicting evidence. If the plan validates cleanly, proceed with **0 Opus turns**.
   - **Opus 5.5 (`opus_5_5`, effort `low`):** Invoked ONLY when the run has an available turn AND at least one trigger holds: (a) hard strategic choice, (b) critical dependencies remain unresolved after targeted Haiku investigation, (c) a Haiku Max plan fails validation + 1 focused correction, or (d) mandatory `critical` final review / optional unresolved `complex` final judgment. Ask for worker count, assignments, prerequisites, evidence, and stop/escalation conditions in the same turn, then return routine coordination to Haiku.

| `risk_category` | `opus_turn_allowance` | Enforcement Rules |
| --- | --- | --- |
| **`routine`** | **0** | Haiku plans, executes, and verifies; use fresh `haiku_reviewer` when helpful. |
| **`complex`** | **Up to 1** | Early strategic decision **or** final judgment after verification. Leave unused if evidence resolves the trade-off. |
| **`critical`** | **Up to 2** | Max 1 strategy turn + **1 strictly preserved for final review of exact `candidate_commit_sha`**. Required review must complete before publication. |

3. **Pre-Dispatch Effort Verification & Zero Silent Opus Spend:**
   - Before every prompt dispatch, `KiroPort` verifies active ACP `model` and `effort` (`max` for `haiku_max`, `low` for `opus_5_5`).
   - On mismatch: abort BEFORE `session/prompt`, release any unspent reservation (`released_before_dispatch`), persist `runs.effort_mismatch_json`, emit `effort_mismatch_detected` (displayed in `RunLive`), and apply `runs.effort_fallback_policy`:
     - `'block_and_ask'` (default for both `haiku_max` and `opus_5_5`): pause step and present explicit choices in LiveView.
     - `'downgrade_to_haiku_standard'` (permitted ONLY for `haiku_max`, rejected for `opus_5_5`): run `haiku_5_5` at default effort with an explicit UI badge.
   - **Hard Invariant:** No fallback rule may ever silently spend an Opus turn.

### 4.3 Adaptive Haiku Concurrency Scaling & Anti-Runaway Controls
- **Dynamic Admission Limit (`BeamOrch.Scheduler.AdmissionController`):**
  - `admission_limit = min(ready_independent_work, local_capacity_limit, provider_rate_limit_cap, budget_slot_cap)`.
  - Starts conservatively at `initial_concurrency = 2`, ramps `+1` every `K = 2` clean completions up to `min(System.schedulers_online(), configured_max_workers)` (scales `> 2` when independent investigations & capacity exist — M5).
  - **CPU/Memory Pressure (`BeamOrch.Scheduler.HostPressure` behaviour):** Periodic sampler halves `local_capacity_limit` (floor `1`, or `0` on critical OOM pressure) when host memory or BEAM scheduler utilization crosses threshold; mocked deterministically in M5 tests.
  - **Provider Rate-Limit Backoff (AIMD):** Any ACP throttle/429 halves `provider_rate_limit_cap` (floor `1`), activates jittered exponential cooldown, emits `scheduler_throttled`, and recovers only after clean post-cooldown completions.
  - **Reserved Verification Capacity & Serialized Conflicting Edits:** Reserves `1` slot whenever a `reproduce`/`verify` task is ready and `admission_limit >= 2`; conflicting `edit` paths remain serialized by `task_write_reservations` prefix checking.
- **Anti-Runaway Guardrails (`BeamOrch.Workflow.LoopGuard`):**
  1. **Duplicate Query Rejection:** Canonical `query_fingerprint = sha256(canonical_json(%{kind, normalized_objective_key, sorted_input_refs, check_name, write_paths}))` checked in `Workflow.Validator` and enforced by partial unique index `idx_tasks_dedup_active` (emits `duplicate_task_rejected`).
  2. **Subplan Depth & Fan-Out Caps:** `max_subplan_depth = 3`, `max_tasks_per_revision = 20`, `max_tasks_per_run = 50`.
  3. **Stall Detection:** Stops spawning investigations when `no_new_evidence_streak >= 2` (two consecutive attempts yielding zero new verified citations/facts) or hard attempt/time limit is reached; marks task `'blocked'` with concrete `blocker_summary` and actionable next steps.
- **Fresh Independent Reviewer (`BeamOrch.Workflow.FreshReviewer`):**
  - Dispatches a fresh `haiku_reviewer` (or `opus_reviewer` for Critical) with ONLY the original claim, cited `evidence_items`, diffs, and measurements — zero prior worker transcripts.
  - Disagreement sets `finding_status = 'disputed'` and requires new measurements or authoritative sources to resolve.
  - **Infrastructure/ALB Pattern:** Compare rendered config, resource references, and remaining routes; if suitable live telemetry is absent, report live usage as `accepted_unknown` and surface a concrete blocker (e.g., attach newer snapshot or authorize scoped read-only repo check).

### 4.4 Runtime Workflow Engine: JSON Schema & All 11 Operations (`BeamOrch.Workflow.*`)

#### Unified Proposal & Amendment Envelope (`BeamOrch.Workflow.ProposalSchema`)
Compatible with both the shorthand `tasks[]` / `requested_workers` PR-review format in `beam_web_plan.md` lines 107–134 AND explicit typed `operations[]`:
```json
{
  "type": "object",
  "required": ["based_on_revision"],
  "additionalProperties": false,
  "properties": {
    "schema_version": { "const": "1.0" },
    "proposal_type": { "enum": ["initial", "amendment"] },
    "based_on_revision": { "type": "integer", "minimum": 0 },
    "goal": { "type": "string", "minLength": 1 },
    "reason": { "type": "string", "minLength": 1 },
    "requested_workers": { "type": "integer", "minimum": 1, "maximum": 32 },
    "worker_profile": { "enum": ["haiku_read_only","haiku_edit","haiku_reviewer","deterministic_sandbox","deterministic_git"] },
    "tasks": { "type": "array", "items": { "$ref": "#/$defs/task_spec" } },
    "operations": { "type": "array", "items": { "oneOf": ["11 typed ops below"] } }
  }
}
```
*(Normalization step: top-level `requested_workers` and `tasks[]` normalize into `request_workers` and `create_task` operations before validation.)*

**`task_spec` fields:** `id` (`^[a-z0-9][a-z0-9_-]{0,63}$`, mapped to `tasks.logical_key`, required), `kind` (`investigate | reproduce | edit | verify | publish`, default `investigate`), `objective` (required), `deliverable` (required), `depends_on` (array of `string` or `{task_id, satisfaction_mode}`), `worker_profile`, `input_refs` (array of pinned ref objects), `write_paths` (non-empty array iff `kind == "edit"`, empty `[]` otherwise), `check_name` (required for `reproduce | verify`), `acceptance_criteria[]`, `parent_task_id`, `priority` (`0..1000`), `deadline_sec`, `budget_cap_micros`.

#### All 11 Operations & Mandatory Elixir Validation Rules (`BeamOrch.Workflow.Validator`)
| `op` | Required / Key Payload Fields | Mandatory Server-Side Validation & Behavior |
| --- | --- | --- |
| **`create_task`** | `task` (`task_spec`) | Purpose/deliverable non-empty; `worker_profile` allowed for `kind`; `edit`/`publish` forbidden in `read_only_mode = 1`; `write_paths` normalized & non-empty iff `edit`; `subplan_depth <= 3`; deduplicated by `query_fingerprint` (e.g., 7 consumers with 2 covered admits only the 5 missing checks — M3); fan-out and remaining budget checked. |
| **`create_subplan`** | `subplan_id`, `objective`, `acceptance_criteria[]`, `tasks[]`, opt `parent_task_id`, `permissions`, `budget_cap_micros`, `deadline_sec`, `depends_on[]` | Parent non-terminal; `depth + 1 <= max_subplan_depth`; subplan `permissions` strictly subset of run permissions; `budget_cap_micros <= remaining_budget`; deadline within `run.deadline_at`; validates & deduplicates every child task. |
| **`request_workers`** | `requested_workers` (`1..32`), opt `worker_profile`, `reason` | Advisory hint only; validated against count of useful independent tasks; `Scheduler` owns all worker launches and clamps to dynamic `admission_limit`. |
| **`parallelize`** | `task_ids[]` (`>= 2`), opt `max_parallel` | All target tasks exist, are mutually independent (no directed path between any pair), and have non-overlapping `write_paths`; clamped to `admission_limit` & rate limits. |
| **`add_dependency`** | `task_id`, `depends_on_task_id`, opt `satisfaction_mode` (default `'completed_confirmed'`) | `based_on_revision == run.current_plan_revision`; target `task_id` not `completed`/`cancelled`/`superseded`; full-DAG Kahn topological sort rejects cycles; re-evaluates target readiness and invalidates affected `pending_decisions`. |
| **`revise_plan`** | `reason`, `supersede_task_ids[]`, opt `replacement_tasks[]`, `preserve_evidence_ids[]` | `based_on_revision == run.current_plan_revision`; **forbids** superseding `completed` tasks (zero history rewrite); marks active attempts of superseded tasks with `superseded_at` and cancels them (late results become `late_ignored`); preserves original `opus_turn_allowance` and unaffected `evidence_items`; runs cycle & approval invalidation checks. |
| **`require_evidence`** | `task_id`, `evidence_kind`, `required_source`, opt `max_age_sec`, `require_confirmation`, `independent_review` | Source allowlisted (or flagged for authorized snapshot/connector); freshness TTL positive; marks stale existing evidence `'stale_age'`; enforces `completed_confirmed` & fresh independent reviewer when required. |
| **`request_verification`** | `check_name`, opt `task_id`, `candidate_commit_sha`, `baseline_commit_sha`, `input_refs[]`, `independent_reviewer` | `check_name` exists in `project.named_checks_json`; SHAs match pinned run commits; evaluates `BeamOrch.Sandbox.Policy`; schedules fresh independent reviewer if requested or required by risk category. |
| **`request_test_access`** | `task_id`, `check_name`, `operation` (`"read_file"`), `resource` (`{connector, organization, project, repository, commit_sha (40/64 hex), path}`), `purpose`, opt `runner_profile`, `ttl_sec` (`30..900`), `pinned_inputs[]` | Registered check & full immutable commit SHA; evaluates `BeamOrch.Sandbox.Policy`: `:automatic` admits offline; `:approval_needed` inserts `pending_decisions` (server-generated `exact_operation`, `what_leaves_machine`, `what_test_receives`), moves task to `'awaiting_approval'` & releases worker slot; `:blocked` inserts `blocked_no_override` and blocks only dependent tasks. |
| **`escalate`** | `decision_id`, `target` (`opus_strategy \| opus_final_review \| human_blocker`), `reason`, `decision_question`, opt `alternatives[]`, `evidence_item_ids[]` | For `opus_*`: enforces root allowance (preserving Critical final review), credit stop threshold, and reconciliation barrier via `BeamOrch.Budget.reserve_opus_turn/4`; assembles compact evidence-only brief via `BeamOrch.ACP.BriefBuilder`. If 0 turns remain or `human_blocker`: emits actionable blocker / `pending_decisions`. |
| **`complete_task`** | `task_id`, `attempt_id`, `result_status` (`confirmed \| unknown`), `deliverable_summary`, opt `citations[]` (`{source_ref, observed_at, scope, uncertainty}`), `artifact_refs[]`, `proposed_followups[]` | Verifies `attempt_id == task.active_attempt_id` AND `superseded_at IS NULL` (else records `'late_ignored'`); enforces kind-specific completion gate; redacts & persists `evidence_items`; updates `tasks.status`, `finding_status` (`accepted_confirmed` vs `accepted_unknown`), and `no_new_evidence_streak`; queues `proposed_followups` for next planner turn boundary. |

- **PR Review & Discovery Lifecycle (`beam_web_plan.md` lines 161–167):** For `mode = 'pr_review'` (`read_only_mode = 1`), Elixir pins immutable `base_commit_sha` and `head_commit_sha` (never pushing, merging, or commenting). Independent investigations run as slots allow; if discovery finds e.g. 7 consumers, Haiku Max proposes one check per affected consumer, Elixir deduplicates via `query_fingerprint` and schedules only missing checks in batches with **0 extra Opus turns**. Elixir runs the same representative workload on base and head in equivalent clean offline sandboxes to compare peak memory, throughput, and errors (reporting `accepted_unknown` if the workload is unavailable), dispatches a fresh `haiku_reviewer` to challenge measurements/assumptions, reserves Opus final judgment/review per risk tier, and automatically invalidates verdicts if the PR head SHA changes.

#### Global Amendment Admission Invariants (`BeamOrch.Workflow.RevisionEngine`)
1. **Optimistic Revision Lock:** `based_on_revision == run.current_plan_revision`; stale amendments are persisted with `status = 'rejected'`, `revision_number = NULL`, and `plan_revision_rejected` event.
2. **DAG & History Integrity:** Full Kahn topological sort rejects cycles; completed tasks cannot be mutated/superseded; `opus_turn_allowance` is never reset.
3. **Read-Only Auto-Admission vs. Scoped Approval Gating:** Read-only `investigate` tasks and preapproved offline `verify` checks within policy & remaining budget auto-admit; expanding write scope or non-preapproved external access creates a scoped `pending_decisions` row (`scope_expansion` / `test_access_fetch`).
4. **Never Authorize Publication via Amendment:** Any `publish` task is rejected outright when `read_only_mode = 1`, and otherwise ALWAYS starts in `status = 'awaiting_approval'` until a separate server-authorized human `git_publish_pr` decision bound to exact verified `candidate_commit_sha` (passing `BeamOrch.Git.Safety`) is consumed.
5. **Atomic Commit & Non-Disruptive Execution:** Accepted revision, tasks, dependencies, invalidations, and `run_events` commit in ONE `BEGIN IMMEDIATE` transaction; unrelated in-flight tasks continue undisturbed; verified findings deliver at the next planner turn boundary.

---

## 5. External Boundaries & Adapter Contracts

### 5.1 Kiro ACP Adapter, Short Opus Brief & Fake Peer (`BeamOrch.ACP.*`)
- **Behaviour (`BeamOrch.ACP.Client`):** Overridable per call or app config (`:beam_orch, BeamOrch.ACP.Client, adapter: ...`):
  - `start_session(SessionSpec.t(), keyword()) :: {:ok, pid(), Capabilities.t()} | {:error, term()}`
  - `probe_capabilities(pid(), pos_integer()) :: {:ok, Capabilities.t()} | {:error, term()}`
  - `configure_session(pid(), ConfigTarget.t(), pos_integer()) :: {:ok, ActiveConfig.t()} | {:error, {:config_mismatch, Mismatch.t()} | term()}`
  - `send_prompt(pid(), PromptRequest.t(), keyword()) :: {:ok, PromptResult.t()} | {:error, term()}`
  - `cancel_turn(pid(), String.t(), keyword()) :: :ok | {:error, term()}`
  - `stop_session(pid(), term()) :: :ok`
- **Supervised Port, NDJSON Framing & Orphan-Free Process-Group Cleanup (`BeamOrch.ACP.KiroPort` & `BeamOrch.ACP.Protocol`):**
  - **Stdio Hygiene:** Kiro ACP uses NDJSON JSON-RPC 2.0 over `stdin`/`stdout`. `stdout` carries protocol frames ONLY; never pass `-v`/`-vv` flags and never use `:stderr_to_stdout`. Redirect `stderr` inside the launcher shim to `<attempt_tmp>/acp_stderr.log` (size-capped, redacted before display/retention).
  - **Protocol Guards:** `BeamOrch.ACP.Protocol` accumulates chunks, splits on `\n`, trims `\r`, enforces `max_line_bytes = 2 MiB`, and aborts immediately on any non-JSON `stdout` line (`{:protocol_error, {:corrupt_stdout, redacted_preview}}`).
  - **Process-Group Shim (`priv/c_src/pgroup_exec.c`, ~40 lines POSIX C, compiled via Mix on macOS/Linux; M1 spike verifies compilation on Darwin 27.4.0):** Calls `setpgid(0, 0)`, writes PGID to `<attempt_tmp>/acp.pgid` (never `stdout`), redirects fd 2 to `acp_stderr.log`, monitors `stdin` EOF (or `PR_SET_PDEATHSIG` on Linux) so even BEAM `SIGKILL` triggers `SIGTERM` → 2s grace → `SIGKILL` to `-PGID`.
  - **Two-Phase Cancellation & Teardown:** (1) Send JSON-RPC `session/cancel`, wait `cancel_grace_ms = 3_000`; (2) on grace expiry, timeout, protocol error, or `terminate/2`, send `SIGTERM` to `-pgid`, wait `2_000 ms`, send `SIGKILL` to `-pgid`, close `Port`, assert `kill -0 -pgid` returns `ESRCH` (zero orphans), and clean `<attempt_tmp>`.
  - **4 Independent Timers:** `initialize_timeout_ms = 15_000`, `configure_timeout_ms = 10_000`, `idle_stream_timeout_ms = 60_000` (stall detection), `turn_hard_timeout_ms = 300_000` (clamped to remaining task/run deadline).
- **CLI v2 / v3 Capability Probing & Pre-Dispatch Verification Gate:**
  - Send `initialize` granting **zero** client-side file-write or shell-execution capabilities for planner and read-only sessions.
  - Detect `:v3` (`kiro-cli acp --agent-engine=v3`, `agentCapabilities._meta.kiro.extensionMethods`, `configOptions`, `session/set_config_option`) vs. `:v2` (`session/set_model`, `_kiro.dev/metadata`).
  - Discover `effort_config_id` dynamically from advertised `configOptions` (exact wire `configId` confirmed in M1 live spike).
  - `KiroPort` enforces `:booting -> :probed -> :configuring -> :ready -> :in_turn -> :closing`. Calling `send_prompt/3` outside `:ready` returns `{:error, :session_not_verified}`.
  - Inside `configure_session/3`: set target model, re-read returned `configOptions`, verify requested effort (`"max"` for `haiku_max`, `"low"` for `opus_5_5`) is advertised, set effort, and confirm echoed active values match requested values before entering `:ready`. Any mismatch aborts BEFORE `session/prompt` and returns `{:error, {:config_mismatch, mismatch}}`.
- **Short Opus Brief (`BeamOrch.ACP.BriefBuilder`):**
  - Pure Elixir builder capped at `max_brief_bytes = 48_000` (computing `brief_sha256` stored on `budget_reservations`) containing strictly 7 structured sections: `decision`, `constraints`, `alternatives`, `relevant_diff` (bounded hunks + SHA-256), `measurements`, `conflicting_findings`, `evidence_links` (IDs, SHAs, `file:line`, timestamps, uncertainty).
  - **Hard Exclusions:** zero full worker transcripts, zero raw stdout dumps, zero secrets/tokens.
- **Isolated Working Directories & Network Separation:**
  - `investigate` (codebase): read-only `git archive <pinned_sha>` unpacked `chmod -R a-w`, no `.git` directory, zero writable paths.
  - `investigate` (public research): empty isolated dir `<run_root>/sessions/<attempt_id>/public_cwd` with **no private workspace**, **no repo files**, and only the sanitized question (`beam_web_plan.md` line 234).
  - Planner / Opus turns: empty read-only dir `<run_root>/sessions/<attempt_id>/planner_cwd`.
  - `edit`: dedicated detached worktree `<run_root>/worktrees/<task_id>_<attempt_id>`.
  - **Network Separation:** Kiro ACP runs on host inference network with sanitized env (stripped of project, Azure DevOps, and Git push credentials); project tests run strictly inside offline Linux sandboxes (`bwrap --unshare-net`) with zero access to Kiro auth or host networking.
- **Metering & Throttle Hooks:** Parse `_kiro.dev/metadata` (v2) or `session/prompt` usage blocks (v3 — exact keys verified in M1 live spike) into `%BeamOrch.ACP.UsageReport{model, effort, input_tokens, output_tokens, reported_credits, metering_status: :reported | :pending | :unavailable}` and emit `{:throttled, retry_after_ms}` to `BeamOrch.Scheduler` on provider rate limits.
- **Deterministic Fake Peer (`BeamOrch.ACP.FakePeer`) & Stdio Harness (`test/support/fake_acp_stdio.exs`):**
  - `FakePeer` supports per-test scenarios (`async: true` isolated): v2/v3 capabilities, missing effort options (asserting `prompt_dispatch_count == 0`), valid proposals/amendments, cited & `unknown` findings, conflicting findings, duplicate proposals, throttles, stalls, delayed metering, and mid-edit dirty-file crashes.
  - `test/support/fake_acp_stdio.exs` exercises `KiroPort`'s real OS `Port`, chunked NDJSON framing, corrupt-stdout rejection, stderr isolation, `session/cancel`, and nested-child `ESRCH` process-group teardown on macOS without needing `kiro-cli`.
  - Live tests are excluded by default and tagged `@tag :live_kiro` (run only when `BEAM_ORCH_LIVE_KIRO=1` and `kiro-cli` is on `PATH`).

### 5.2 Test Policy Engine, Fail-Closed ExSandbox/Bubblewrap Linux Worker & Trusted Connectors
- **Test Policy Engine (`BeamOrch.Sandbox.Policy`):** Pure, server-owned evaluator invoked before EVERY test launch. Agent claims (e.g., `"offline": true`) are untrusted proposals. Evaluates fail-closed in strict order:
  1. **`:blocked` (unconditional — NO override button or API):** unregistered ad-hoc command; production access (prod URLs/DBs/env/deploy targets); destructive actions; unrestricted internet or live service lacking an approved narrow connector; direct credentials, host secrets, `$HOME`/user dirs, or host sockets; **missing or unhealthy Linux isolation (NEVER fall back to host execution)**; unpinned revision (must be full 40/64-char SHA) or limits exceeding project caps. Always returns `blocker_code`, `blocker_reason`, and concrete `blocker_remediation` (e.g., sanitized snapshot).
  2. **`:approval_needed`:** registered offline check + verified healthy Linux isolation + sole missing input is a project-permitted narrow exception (in core M0–M8: reading one pinned file via an enabled `BeamOrch.Connectors.Source`). Generates server-authored `exact_operation`, `what_leaves_machine`, `what_test_receives`, and `request_binding_digest`, storing untrusted `agent_rationale` separately; releases worker slot immediately and pauses only dependent tasks; **zero** external reads occur before approval.
  3. **`:automatic`:** registered check fits `"ex_sandbox_bwrap_offline"`, Linux isolation preflight is healthy, and source, preloaded dependencies, and approved fixtures are all locally pinned with verified SHA-256 digests. Produces Elixir-enforced `SandboxSpec`: read-only mounts (`source`, `deps`, `fixtures`), disposable size-capped writable workspace, `--clearenv` + minimal non-secret allowlist (`PATH`, `HOME=/work/home`, `TMPDIR=/tmp`, `MIX_ENV=test`, `MIX_OFFLINE=true`), hard limits (wall timeout `120s`, CPU `200%`, memory `2 GiB`, PIDs `256`, output `256 KiB`/stream), and offline network (`--unshare-net`).
- **`BeamOrch.Sandbox.Runner` Behaviour & Fail-Closed Implementations:**
  - Callbacks: `preflight(config)`, `execute(spec, opts)`, `cancel(execution_id)`, `verify_cleanup(execution_id)`.
  - **`BeamOrch.Sandbox.Runners.BlockedLocal`:** Default on macOS when no Linux worker is configured. `preflight/1` returns `{:error, {:isolation_unavailable, :macos_host_lacks_linux_bwrap}}`; `execute/2` unconditionally refuses (`{:error, :blocked_missing_isolation}`). Guarantees zero fallback to host execution.
  - **`BeamOrch.Sandbox.Runners.FakeRunner`:** Strictly `Mix.env() == :test` contract runner verifying policy, single-slot locking, approval flow, timeout/cancel cleanup, frozen reproducer fail→pass, and digest invalidation on macOS without ever running project code on the host.
  - **`BeamOrch.Sandbox.Runners.LinuxWorker` & Non-Docker macOS→Linux Topology (Docker explicitly excluded):**

| Non-Docker Option | Transport & Isolation | Recommendation |
| --- | --- | --- |
| **A. Dedicated Lima ARM64 Linux VM (Apple VZ, zero Docker, `mounts: []`) or Remote Linux Host over Authenticated SSH (`ForceCommand beam_orch_worker`)** | Dedicated Ed25519 key + NDJSON JSON-RPC over SSH; SHA-256 content-addressed artifact sync (`source.tar`, preloaded deps, read-only fixtures); zero shared macOS host home mounts | **RECOMMENDED.** Identical protocol for local macOS dev (Lima/OrbStack non-Docker Linux VM) and remote Linux workers; least-privilege `ForceCommand` boundary; zero Docker; no Erlang cookie exposure. |
| **B. Native Linux Local (`BeamOrch.Sandbox.Runners.LinuxWorker` local transport mode)** | Direct invocation of `BeamOrch.Sandbox.LinuxBackend` when `:beam_orch` itself runs on Linux | **SUPPORTED AUTOMATICALLY** behind the same `LinuxBackend` seam. |
| **C. Remote Linux BEAM Node (`inet_tls`)** | mTLS distributed Erlang RPC | Deferred — heavier PKI and broader node trust surface than `ForceCommand` SSH. |

- **Inside the Linux Worker (`BeamOrch.Sandbox.LinuxBackend` wrapping `ex_sandbox` + `bwrap` + cgroups v2):**
  - *Honesty Note:* Exact `ex_sandbox` public function signatures are NOT invented here; they are verified in the M0/M6 spike and isolated solely inside `BeamOrch.Sandbox.LinuxBackend`.
  - **Fail-Closed Preflight:** Verify Linux kernel + `bwrap --version`; probe unprivileged user/mount/PID/net namespaces (`bwrap --unshare-all --unshare-net --new-session --die-with-parent --clearenv ... -- /bin/true`); probe offline netns (outbound connect returns `ENETUNREACH`); probe cgroup v2 CPU/memory/`pids.max` enforcement (note: `bwrap` alone does NOT enforce CPU/memory/PID cgroups, so `ex_sandbox`/cgroup v2 enforcement is mandatory); run `ex_sandbox` self-check; stamp `%PreflightEvidence{kernel_release, bwrap_version, ex_sandbox_version, cgroup_v2_ok, netns_ok, checked_at, environment_digest}`. Any failure marks runner unhealthy (`:blocked`).
  - **Execution, Redaction & Confirmed Cleanup:** Verify SHA-256 of staged `ro` inputs; create ephemeral `/var/tmp/beam_orch_runs/<execution_id>` (`0700`) mounted `rw` inside sandbox only; run under `ex_sandbox` + `bwrap` + cgroup limits + wall timeout; capture bounded `stdout`/`stderr` and redact via `BeamOrch.Redactor.redact/1` before persisting; on completion, cancel, or timeout, terminate cgroup/PID namespace, recursively delete ephemeral dir, and run `verify_cleanup/1` asserting **zero** surviving cgroup processes AND `File.exists?(work_dir) == false`. If cleanup fails, mark runner degraded and block new sandbox runs until cleared.
- **Trusted Connectors (`BeamOrch.Connectors.Source`) & `FakeAzureDevOps`:**
  - Execute strictly inside the trusted Elixir coordinator (`BeamOrch.AsyncTasks`) outside both ACP sessions and test sandboxes. Credentials live solely in connector config/env, are registered with `BeamOrch.Redactor`, and NEVER enter prompts, sandboxes, worktrees, LiveView assigns, or logs.
  - Behaviour callbacks: `connector_id/0`, `validate_resource/2` (allowlisted org/project/repo, full 40/64-char `commit_sha`, normalized POSIX path rejecting `..`/NUL/globs), `describe_request/1` (server-authored `exact_operation`, `what_leaves_machine`, `what_test_receives`), `fetch_item/3`, `reconcile_action/2`.
  - Canonical Azure DevOps REST 7.1 shape (for future real connector seam): `GET https://dev.azure.com/{organization}/{project}/_apis/git/repositories/{repositoryId}/items?path={path}&versionDescriptor.versionType=commit&versionDescriptor.version={commitSha}&includeContent=true&api-version=7.1`.
  - **`BeamOrch.Connectors.FakeAzureDevOps`:** In-memory/ETS fixture store keyed by `{org, project, repo, full_commit_sha, path}` with call counter (`fetch_count/1`, `calls/0`) and fault injection (`{:crash_after_fetch_before_db_commit, true}`, `{:oversized, bytes}`, `{:invalid_format, raw}`, `{:not_found}`, `{:timeout}`).
  - **Durable Fetch & Restart Reconciliation:** Validate size (`max_bytes`, default `1 MiB`) and format (e.g., UTF-8 + `Jason.decode/1` for JSON), compute `content_sha256`, atomically write (`tmp` + `fsync` + `chmod 0444` + rename) `<data_dir>/fixtures/<content_sha256>` plus durable receipt `<data_dir>/fixtures/receipts/<external_action_id>.json` BEFORE updating SQLite `external_actions.status = 'succeeded'`. On restart, `BeamOrch.Recovery.Reconciler` checks any `'uncertain_needs_reconcile'` `'connector_fetch'` BEFORE permitting new requests:
    - If receipt + fixture file pass SHA-256 + size/format validation → finalize `external_actions.status = 'succeeded'` and proceed to offline sandbox with **zero** second fetch.
    - Otherwise → NEVER silently re-fetch a consumed single-use grant; mark `external_actions.status = 'failed'`, block dependent task with `:fetch_reconciliation_required` so operator can authorize a fresh request or attach a local snapshot.

### 5.3 Greenfield Git Worktrees, Serial Integration, Recovery & Publishing (`BeamOrch.Git.*`, `BeamOrch.Verification.Runner`, `BeamOrch.Publishing`)
- **Hardened Git CLI (`BeamOrch.Git.CLI`) & Bare Mirror (`BeamOrch.Git.Mirror`):**
  - All `git` invocations use explicit argv lists (zero shell interpolation), `--` path separators, `GIT_TERMINAL_PROMPT=0`, and `-c core.hooksPath=/dev/null -c core.fsmonitor=false -c submodule.recurse=false` so untrusted repository hooks/config never execute on host.
  - Bare mirror per project at `<data_dir>/repos/<project_id>.git`.
  - Goal/bug-fix run: fetches approved remote, pins full `base_commit_sha`, initializes `refs/beam_orch/runs/<run_id>` at `base_commit_sha`.
  - PR review run (`mode = 'pr_review'`, `read_only_mode = 1`): fetches read-only into `refs/beam_orch/pr/<run_id>/{base,head}`, pins immutable `base_commit_sha` and `head_commit_sha`, disables mirror push URL (`DISABLED_READ_ONLY`), and refuses all `Worktree` / `Publisher` mutations (`{:error, :read_only_review_run}`). Review runs NEVER push, merge, or post PR comments.
- **Conditional Worktrees & Path-Reservation Enforcement (`BeamOrch.Git.Worktree`):**
  - Only `kind == "edit"` creates a detached worktree (`git --git-dir <mirror> worktree add --detach <worktree_path> <attempt_base_run_head_sha>`).
  - After worker exit, inspect `git -C <worktree_path> status --porcelain=v1 -z -uall` and `git -C <worktree_path> diff --name-status -z <base_sha>`, verifying ALL modified/added/deleted/renamed (both old & new)/mode-changed/untracked paths fit `task_write_reservations`, zero symlinks escape the worktree root, and zero `.git*` control files were modified. Violations abort integration, store redacted diff summary, leave `refs/beam_orch/runs/<run_id>` untouched, and emit `path_reservation_violation`.
- **Serial Integration & Guarded CAS Promotion (`BeamOrch.Git.Integrator`):**
  - Enforces **1 Git integration at a time** (singleton `GenServer` + `resource_locks` `'git_integration_slot'`).
  - Exact check-before-promote sequence: (1) acquire `'git_integration_slot'` and verify `expected_run_head_sha == git rev-parse refs/beam_orch/runs/<run_id>`; (2) commit verified reserved paths (`task_commit_sha`) with Elixir-controlled trailers (`BeamOrch-Task-Id`, `BeamOrch-Attempt-Id`); (3) if run branch advanced concurrently, cherry-pick cleanly onto `expected_run_head_sha` in an integration worktree and re-verify `task_write_reservations` (on conflict: abort cleanly, set `tasks.status = 'failed'`, `task_attempts.outcome_status = 'failed'`, `task_attempts.error_code = 'needs_rebase'`, clear `task_write_reservations.is_active = 0`, release `'git_integration_slot'`, and never force-overwrite); (4) pin candidate ref `refs/beam_orch/candidates/<run_id>/<candidate_seq>` → `candidate_commit_sha`; (5) invoke `BeamOrch.Verification.Runner` → `BeamOrch.Sandbox.Manager` (strict lock ordering `'git_integration_slot'` → `'sandbox_slot'`, preventing deadlock) to run required verification checks (including the unchanged frozen reproducer) against `candidate_commit_sha` in clean offline sandbox(es) — if checks fail, abort promotion, clear reservations/slot, and leave `refs/beam_orch/runs/<run_id>` untouched; (6) ONLY after required checks pass on `candidate_commit_sha`, promote via atomic guarded CAS: `git --git-dir <mirror> update-ref refs/beam_orch/runs/<run_id> <candidate_commit_sha> <expected_run_head_sha>`; (7) inside ONE `BEGIN IMMEDIATE` transaction: update `tasks.status = 'completed'`, `tasks.active_attempt_id = NULL`, `task_attempts.outcome_status = 'completed_valid'`, `task_attempts.result_commit_sha = candidate_commit_sha`, `task_write_reservations.is_active = 0`, release `'git_integration_slot'`, invoke `BeamOrch.Budget.on_candidate_commit_changed/2` (updating `runs.candidate_commit_sha` and invalidating prior non-matching evidence/reviews/approvals while preserving the new valid `evidence_items` matching `candidate_commit_sha`), and emit `run_events`; (8) remove & prune worktree (`git worktree remove --force` + `git worktree prune`) confirming `File.exists?(worktree_path) == false`.
- **Frozen Reproducer & Verification Digest (`BeamOrch.Verification.Runner`):**
  - Before any `edit` task starts on a bug, `reproduce` executes the frozen regression test + approved fixtures on `base_commit_sha` in a clean offline sandbox, confirming the expected failure and freezing `frozen_reproducer_digest = sha256(canonical_check_def || frozen_test_bytes || sorted_fixture_digests)`.
  - After `edit` produces `candidate_commit_sha`, executes the **exact unchanged frozen reproducer** with identical SHA-256-verified fixtures in a **separate clean offline sandbox** (even if the `edit` worker attempted to modify test files).
  - Computes canonical `composite_binding_digest = sha256(canonical_json(%{commit_sha, inputs_digest, check_digest, frozen_reproducer_digest, environment_digest, policy_version}))` on every `evidence_items` verification record. Any drift in commit, inputs, check, environment, or policy immediately invalidates prior evidence and reviews.
- **Mid-Edit Crash Reconciliation (`BeamOrch.Recovery.Reconciler` + `BeamOrch.Git.Worktree.reconcile_crashed_attempt/2`):**
  - Runs on `RecoveryBoot` and on live `WorkerServer` `:DOWN` before any retry of an `edit` task can be claimed (`reconciliation_status = 'pending'` blocks Step 3 of `claim_next_task/2`):
    1. Inspect worktree registration (`git worktree list --porcelain`), capture bounded redacted forensic summary of dirty/untracked files (`artifact_records` + `worktree_reconciled_after_crash` event), detect stale `.git/index.lock`.
    2. **Interrupted-promotion CAS check:** If `attempt.result_commit_sha` is already at `refs/beam_orch/runs/<run_id>` (crash occurred between `update-ref` and SQLite commit), reconcile DB to `outcome_status = 'completed_valid'`, `reconciliation_status = 'reconciled_clean'` without re-running.
    3. **Standard mid-edit crash:** Never reuse a partially mutated worktree. Remove locks, `git worktree remove --force` + `git worktree prune`, assert directory absent, mark attempt `outcome_status = 'failed'`, `reconciliation_status = 'reconciled_discarded'`, clear `task_write_reservations.is_active = 0`, and release task for a clean retry in a fresh worktree.
- **Pre-Push Production-Reachability Safety Check (`BeamOrch.Git.Safety`):**
  - Checks `project.pr_automation_reaches_prod`, `project.production_branch_patterns_json`, and `project.safe_publish_branch_prefix`.
  - Remote push / draft PR is allowed ONLY when `pr_automation_reaches_prod == "no"`, target branch matches `safe_publish_branch_prefix` and no protected/deploy pattern, delivery is draft-only, and a separate human `git_publish_pr` decision binds exact `candidate_commit_sha` + `composite_binding_digest`.
  - **Fail-Safe Default (`beam_web_plan.md` line 234):** When `'unknown'`, `'yes'`, or unconfigured, block remote push (`{:error, :production_reachability_uncertain}`) and default to **local branch delivery** (`refs/heads/beam-orch/<run_slug>`).
- **Idempotent Crash-Safe Publishing (`BeamOrch.Git.Publisher`, `BeamOrch.Git.FakeProvider`, `BeamOrch.Publishing`):**
  - Callbacks: `push_branch/6`, `find_existing_pr/3`, `create_draft_pr/4`.
  - Deterministic idempotency key: `sha256("publish:#{run_id}:#{candidate_commit_sha}:#{target_repo}:#{base_branch}:#{delivery_mode}")`, sent in provider request AND embedded as a non-sensitive PR body trailer (`BeamOrch-Idempotency-Key: <key>`).
  - **Crash-Safe Publish Sequence:**
    1. Inside `BEGIN IMMEDIATE` (when `Git.Integrator` claims the authorized `publish` task): re-verify publication gate (valid checks + valid Critical Opus/human review matching `candidate_commit_sha` + `Safety` pass + consumed `git_publish_pr` decision), insert `external_actions` (`action_kind = 'git_create_pr'`, `idempotency_key`, `candidate_commit_sha`, `status = 'in_flight'`), and stamp `pending_decisions.consumed_external_action_id = :ext_id`.
    2. **Pre-create provider lookup (ALWAYS executes on both initial run and crash recovery):** call `find_existing_pr/3` with `idempotency_key`, `head_branch`, `head_sha: candidate_commit_sha`, `base_branch`.
       - If `{:ok, existing_pr}` with matching `head_sha`: **do NOT call `create_draft_pr/4`!** Persist confirmed `remote_branch` + PR identity (`external_ref = pr_url`, `target_params_json` updated with `pr_id`/`pr_number`), mark `external_actions.status = 'succeeded'` and `publish` task `'completed'`.
       - If `{:ok, :not_found}`: push branch (`push_branch/6`), call `create_draft_pr/4`, and ONLY after confirmed remote branch + PR identity return, persist `external_actions.status = 'succeeded'` and `publish` task `'completed'`.
    3. **Crash right after provider accepts PR (before SQLite commit):** On restart, `RecoveryBoot` marks `external_actions.status = 'uncertain_needs_reconcile'`; `Recovery.Reconciler` runs step 2 (`find_existing_pr/3`), discovers the exact accepted PR, and restores it into SQLite and `ReviewLive` with **zero duplicate PRs** (`create_pr_count == 1`).
  - **`BeamOrch.Git.FakeProvider`:** ETS/GenServer mock tracking `push_count`, `create_pr_count`, and stored PRs, with fault hooks `{:crash_after_pr_accept, true}`, `{:push_conflict}`, `{:provider_timeout}`, and `{:prod_automation_detected}`.

---

## 6. Phoenix LiveView UI & Loopback Security Specification (`BeamOrchWeb.*`)

### 6.1 Strict Loopback Binding & Two-Phase Operator Security
1. **Zero-Node Asset Pipeline:** Because `node`/`npm` are absent locally, configure Hex standalone ARM64 `esbuild` + `tailwind` binaries (verified in M0 spike), with zero-Node fallback to Phoenix's bundled `phoenix.min.js` / `phoenix_live_view.min.js` + static CSS.
2. **Loopback Network Binding & CSWSH Protection:**
   - `BeamOrchWeb.Endpoint` binds exclusively to `{127, 0, 0, 1}` (never `{0, 0, 0, 0}` or `::`), with strict WebSocket `check_origin: ["http://127.0.0.1:<port>", "http://localhost:<port>"]`.
   - First Plug in `:browser` pipeline: `BeamOrchWeb.Plugs.RequireLoopback` verifies `conn.remote_ip in [{127, 0, 0, 1}, {0, 0, 0, 0, 0, 0, 0, 1}]` and ignores `X-Forwarded-For` / `Forwarded`.
3. **Persistent Local Session & Operator Token (`BeamOrch.Auth.LocalSession`):**
   - On first boot, creates `$BEAM_ORCH_STATE_DIR` (`0700`) containing:
     - `secret_key_base` (`0600`, 64 random bytes) so signed cookies survive restarts across M2/M4/M6/M8 recovery tests.
     - `operator.token` (`0600`, 256-bit URL-safe random token; registered with `BeamOrch.Redactor` and never logged verbatim).
   - `POST /auth/session` verifies submitted token via `Plug.Crypto.secure_compare/2` (with `Plug.CSRFProtection` enabled), setting a signed+encrypted cookie (`http_only: true`, `same_site: "Strict"`, `secure: false` on loopback HTTP) carrying `%{"operator_id" => "local_owner", "session_id" => uuid, "token_digest" => sha256(operator_token)}`.
4. **Two-Phase Auth Gate (Plug + LiveView `on_mount`) & Mandatory `handle_event/3` Re-Authorization:**
   - HTTP Plug `BeamOrchWeb.Auth.require_authenticated/2` validates `token_digest` against active `operator.token` and assigns `current_operator = %BeamOrch.Auth.Operator{id: "local_owner", session_id: sid, role: :local_owner}` (redirecting to `/unlock` on failure).
   - All LiveViews sit inside `live_session :authenticated, on_mount: [{BeamOrchWeb.Auth, :ensure_authenticated}]`, repeating exact `token_digest` verification on BOTH initial HTTP mount and connected WebSocket mount.
   - **Mandatory `handle_event/3` Rule:** Never trust `phx-value-*` params, DOM state, or stale socket assigns. Every mutating event passes `socket.assigns.current_operator` to `BeamOrch.{Runs, Approvals, Projects, Publishing}`, which: (a) re-verifies `BeamOrch.Auth.authorize!/3`, (b) deduplicates via `command_receipts`, (c) re-fetches DB records inside `BEGIN IMMEDIATE` and enforces exact immutable bindings (`run_id`, `expected_plan_revision`, `decision_id`, full 40/64-char SHAs, `request_binding_digest`, `composite_binding_digest`, `policy_version`, `expires_at`), and (d) returns `{:error, :policy_blocked_no_override}` for any forged event targeting a `:blocked` decision (there is NO override handler or API).

### 6.2 Routes & Navigation (`BeamOrchWeb.Router`)
| Method / Macro | Path | Target | Purpose |
| --- | --- | --- | --- |
| `get` / `post` / `delete` | `/unlock`, `/auth/session` | `BeamOrchWeb.SessionController` | Loopback token unlock / sign-out |
| `live` (auth) | `/` | `BeamOrchWeb.HomeRedirect` | Redirects to `/setup` (0 projects), active `/runs/:id`, or `/runs/new` |
| `live` (auth) | `/setup` | `BeamOrchWeb.SetupLive :index` | Project registry & preflight diagnostics |
| `live` (auth) | `/runs/new` | `BeamOrchWeb.NewRunLive :new` | Goal/PR entry, preview & idempotent launch |
| `live` (auth) | `/runs/:id` | `BeamOrchWeb.RunLive :show` | Current run (`?view=list\|graph`, `?task=:task_id`) |
| `live` (auth) | `/runs/:id/permissions` & `/permissions` | `BeamOrchWeb.PermissionsLive :run \| :all` | Approvals, blocked actions & decision audit |
| `live` (auth) | `/runs/:id/review` | `BeamOrchWeb.ReviewLive :show` | Baseline vs. candidate, gates & delivery/PR |
| `live` (auth) | `/history` & `/history/:id` | `BeamOrchWeb.HistoryLive :index \| :show` | Past runs, applicability & scoped check reruns |

Persistent nav (`BeamOrchWeb.Layouts`): `Setup` · `New Run` · `Current Run` (status pill) · `Test Permissions` (live pending badge via `"approvals:pending"`) · `Review` · `History` · loopback lock indicator.

### 6.3 Complete Specification for All 6 Screens
1. **Setup (`BeamOrchWeb.SetupLive`, `/setup`):**
   - **Project Registry CRUD:** `name`, `repo_url`, `default_branch`, `allowed_companion_repos_json`, `named_checks_json` (default profile `ex_sandbox_bwrap_offline`), `sandbox_profile_json`, `risk_rules_json`, `effort_fallback_policy` (`block_and_ask` / `downgrade_to_haiku_standard`), `pr_automation_reaches_prod` (`unknown` / `no` / `yes`), `safe_publish_branch_prefix`, `production_branch_patterns_json`, `permitted_connectors_json`. Policy edits bump `projects.policy_version`.
   - **Preflight Panel (`BeamOrch.Preflight`, subscribed to `"system:preflight"`):** Git binary/worktree check; Kiro CLI version (v2 vs v3), sign-in health, and advertised models/efforts (or explicit dev/test `FakePeer` badge; zero secrets leaked); Linux worker + `ex_sandbox`/`bwrap`/cgroup v2 status (displays **`Blocked — Fail-Closed (No Linux Worker)`** on macOS without a Linux worker, with **zero host-fallback toggle**); preapproved offline checks list; permitted read-only connectors list (zero credentials shown).
2. **New Run (`BeamOrchWeb.NewRunLive`, `/runs/new`):**
   - Goal or PR link textarea with deterministic project suggestion (`BeamOrch.Projects.suggest_for_input/1`) requiring explicit user confirmation/override.
   - Data sources: pinned primary repo (required), checkboxes for project's `allowed_companion_repos_json`, imported sanitized snapshots/fixtures, and scoped read-only connectors (**unchecked by default** per Safety defaults).
   - Limits: `time_limit_sec`, `credit_limit_micros`, `credit_stop_threshold_bps`, and `effort_fallback_policy` (`block_and_ask` [default] or `downgrade_to_haiku_standard`).
   - Deterministic pre-launch preview: exact pinned commit(s) (short 7-char + copyable full 40/64-char base & head SHAs), mode (`Read-only PR Review` vs. `Goal / Bug Fix`), sandbox runner profile (`ExSandbox · Bubblewrap on Linux · Offline` or fail-closed warning), and initial risk/Opus allowance.
   - Mount-scoped `creation_request_id` → `BeamOrch.Runs.create_and_start_run/3` (enforces one-active-run baseline via `'active_run_slot'`, surfacing a direct link to the active run if `{:error, :active_run_already_in_progress}`) → redirect to `/runs/:id`.
3. **Current Run (`BeamOrchWeb.RunLive`, `/runs/:id`):**
   - **Pinned Blocker & Next-Action Banner** (always fixed above BOTH List and Graph views): displays concrete blockers (e.g., *"The infrastructure repo removes the ALB. The DNS export still references it. The export is three days old. Attach a newer snapshot or authorize a read-only check of the DNS repository."*) with direct actions (*Attach newer snapshot*, *Inspect permission request →*, *Resolve effort mismatch*, *Record human review / increase Opus budget*) AND an **Independent Checks Continuing While Waiting** list.
   - **Live Telemetry & Budget Strip:** Active planner (`Haiku 5.5` / `Haiku Max` / `Opus 5.5`), requested vs. active effort + **Effort Mismatch Alert** banner (confirming zero silent Opus spend); `Active / Requested (Admission Cap)` workers + `Queued tasks` + scaling/backpressure state (`healthy`, `throttled`, `memory_capped`, `verification_slot_reserved`); risk badge (`Routine`/`Complex`/`Critical`, showing reclassifications) + `Opus turns: spent / reserved / remaining (allowance)` + expandable escalation reasons; `Reported credits by model` + `Outstanding estimates` vs. `Spending target` + **Delayed-Metering Uncertainty** warning (and paid-dispatch halt alert at threshold).
   - **Task List (`?view=list`, default) + Additive Graph Toggle (`?view=graph`):**
     - List columns: `Task & Kind`, **`Dependencies` (dedicated column showing upstream logical keys + satisfaction mode & state: `met`, `waiting`, `blocked: unknown`, `blocked: approval`)**, `Status` (separating process state, task completion, and finding acceptance), `Worker / Attempt`, `Summary / Blocker`.
     - Graph toggle (`?view=graph`): additive topological DAG showing parallel task lanes and edges while keeping the pinned blocker banner above and opening the same task inspector drawer.
   - **Task Inspector Drawer (`?task=:task_id`):** Objective, kind, deliverable, `input_refs`, write reservations (or `read-only · 0 writable paths`), attempt list (attempt #, model/effort, process vs. outcome status, `superseded` tag), structured evidence citations (`source_ref`, `observed_at`, `scope_description`, `uncertainty_notes`, applicability badge), and bounded redacted artifact snippets.
   - **Run Controls (all deduplicated by `(run_id, request_id)`):** Queue correction (bound to `current_plan_revision`, delivered at next planner boundary), Pause new work, Resume, Cancel.
4. **Test Permissions (`BeamOrchWeb.PermissionsLive`, `/runs/:id/permissions` & `/permissions`):**
   - Three sections: **Pending Approvals**, **Blocked Actions (Policy Prohibited)**, **Decision History**.
   - **Pending Approval Card (matching `beam_web_plan.md` Section 6 example):**
     - Header: action title (e.g., `Read one Azure DevOps file?`) · `Approval needed` badge · live expiry countdown (server enforces `expires_at` in SQLite).
     - **Server-Generated Verified Fields** (derived strictly from `BeamOrch.Sandbox.Policy` + `BeamOrch.Connectors.Source.describe_request/1` + DB):
       - `Test`: short display SHA (e.g., `PR 248 · Checkout regression · Haiku · revision a81c2e7`) + copyable **full 40/64-char immutable SHAs** (`base_commit_sha`, `candidate_commit_sha`, `target_revision_sha`), `inputs_digest`, `policy_version`.
       - `Runner`: `ExSandbox · Bubblewrap on Linux · Offline` (`ex_sandbox_bwrap_offline`).
       - `Exact operation`: `pending_decisions.exact_operation` (e.g., *"The Elixir connector reads `/checkout/order.json` from organization `Demo`, project `Shop`, repository `fixtures`, commit `7b4f0c2` [full SHA ...]."*).
       - `What leaves the machine`: `pending_decisions.what_leaves_machine`.
       - `What the test receives`: `pending_decisions.what_test_receives`.
       - `Validity`: *"One fetch for this run and check. Expires at <UTC>."*
     - **Visually Separated Untrusted Box:** labeled *"Why (Agent-provided rationale — unverified)"* rendering escaped plain text from `pending_decisions.agent_rationale` only.
     - **Decisions (`Fetch once` / `Deny`):** Submits `decision_id`, `request_id`, `expected_binding_digest`, `expected_policy_version` to `BeamOrch.Approvals.decide/5`. Double-tab races result in exactly 1 winner (`approved_consumed`) and `{:error, {:already_decided, "approved_consumed"}}` on the losing tab with zero duplicate fetches. `Deny` or expiry leaves the check unverified, continues independent work, and offers *Attach approved local snapshot*.
   - **Blocked Actions Panel:** Lists every `status = 'blocked_no_override'` decision with policy rule, explanation, and `blocker_remediation` (sanitized snapshot suggestion). **ZERO override button in markup and ZERO override API on server.**
   - **Decision History:** Immutable audit log of `decided_by`, `decided_at`, approved scope, full SHAs, `external_actions.payload_digest` (fixture SHA-256), and outcome.
5. **Review (`BeamOrchWeb.ReviewLive`, `/runs/:id/review`):**
   - Baseline vs. candidate full/short SHAs, run branch name, and explicit **`Read-only PR Review — Publish disabled`** banner when `read_only_mode = 1`.
   - Changed files table, write-path compliance indicator, bounded diff viewer.
   - Checks & evidence applicability matrix: baseline vs. candidate (highlighting frozen reproducer FAIL on baseline → PASS on candidate) with explicit `Valid` vs. `Invalidated` status (`invalidated_commit_changed`, `invalidated_inputs_changed`, `invalidated_check_changed`, `invalidated_env_changed`).
   - Unresolved risks (severity-ordered citations, open `accepted_unknown` items, denied/unverified checks) and mandatory publication gates: (1) all required checks `valid` for exact `candidate_commit_sha`; (2) for `critical` runs, `opus_final_review_candidate_sha == candidate_commit_sha` OR explicit `human_critical_review_candidate_sha == candidate_commit_sha` (offering *Record human review* or *Increase Opus budget (+1 turn)* when expired with 0 turns left).
   - **Delivery Actions:** *Deliver Local Branch* (exact ref + full SHA) and separately authorized *Publish Draft PR* gated by `BeamOrch.Git.Safety` (blocking remote push and defaulting to local branch whenever production reachability is `'yes'` or `'unknown'`), bound to `(run_id, candidate_commit_sha, composite_binding_digest, target_branch, request_id)`, showing idempotent restored PR link.
6. **History (`BeamOrchWeb.HistoryLive`, `/history` & `/history/:id`):**
   - Filterable archive of past runs (project, goal/PR, risk category, status, commits, Opus turns, reported credits, timestamps).
   - Read-only inspection of historical files, attempts, findings, approvals, and delivery records.
   - **Evidence Applicability Indicator:** Re-checks stored `(commit_sha, inputs_digest, check_digest, environment_digest, policy_version)` against current project check definitions and selected inputs, labeling each **`Applicable`** or **`Invalidated`** with exact drift reason.
   - **Rerun Selected Checks Against Named Inputs:** Select checks, choose original pinned inputs or newer named snapshots, preview policy & digest, and launch a new tracked verification run (deduplicated by `request_id`) without mutating historical records.

---

## 7. Sequenced Implementation Plan (Milestones 0–8) & Verification Matrix

Environment tags on every verification check:
- **`[macOS local]`** — executes natively on local macOS ARM64 Elixir `1.20.5` / OTP `29` / SQLite `3.54.0` (using fakes/local Git bare fixtures where external tools are absent).
- **`[Linux worker / ExSandbox+bwrap]`** — executes against a non-Docker Linux worker (Lima ARM64 VM or remote Linux host) with `ex_sandbox` + `bwrap` + namespaces + cgroups v2 (`@tag :linux_sandbox`).
- **`[Live Kiro CLI]`** — executes against an installed, authenticated `kiro-cli` binary (`@tag :live_kiro`, requires `BEAM_ORCH_LIVE_KIRO=1`).

*(Migration progression note: Migrations `001`–`011` introduce all 16 tables in strict FK-dependency order so `PRAGMA foreign_keys = ON` and `PRAGMA foreign_key_check` pass at every milestone — M1 `001`–`004` core tables, M2 `005`–`006` evidence/artifacts/receipts, M3 `007` `pending_decisions`, M4 `008` `budget_reservations`/`credit_ledger_entries` + `plan_revisions.budget_reservation_id`, M6 `009` `external_actions`, M7 `010` worktree/reproducer indexes, M8 `011` publish reconciliation indexes. `BeamOrch.Scheduler.claim_next_task/2` activates predicates progressively as tables land — core task/dep/write-reservation/lock checks in M1, `evidence_items` verification checks in M2, `pending_decisions` gating in M3, credit/budget gates in M4, and `external_actions` barriers in M6 — reaching the full Section 3.4(a) query by M6.)*

| Milestone | `beam_web_plan.md` §7 Target | Key Modules & Migrations | Edge Cases & Verification / Failure-Injection Suite |
| --- | --- | --- | --- |
| **M0: Preflight & Bootstrap** | Preflight spike (prerequisite to §7.1–§7.8) | `mix.exs`, `config/{config,dev,test,runtime}.exs`, `BeamOrch.Application`, `BeamOrch.Repo`, `BeamOrch.Auth`, `BeamOrch.Auth.LocalSession`, `BeamOrch.Redactor`, `BeamOrch.Preflight`, `BeamOrchWeb.{Endpoint, Plugs.RequireLoopback, Auth, Router, SessionController, HomeRedirect, Layouts}`, `test/support/{DataCase, ConnCase, GitFixture}`. | **Edge cases:** OTP 29 NIF compile (`exqlite`, `ex_sandbox`); `SQLITE_BUSY` under parallel writes; non-loopback / forged `Origin` WebSocket rejection; `0600` token permissions; zero-Node asset pipeline.<br>• `[macOS local]` `mix deps.get && mix compile` proves `phoenix`, `phoenix_live_view`, `ecto_sqlite3`, and `ex_sandbox` compile under Elixir `1.20.5`/OTP `29`.<br>• `[macOS local]` Pragma test (`journal_mode == "wal"`, `foreign_keys == 1`, `busy_timeout >= 5000`) + 8-writer temp-file WAL `BEGIN IMMEDIATE` stress test (`async: false`, 0 unhandled `SQLITE_BUSY`).<br>• `[macOS local]` Loopback auth tests: unauthenticated HTTP & LiveView redirect to `/unlock`; forged `Origin` rejected; valid token sets `HttpOnly`/`SameSite=Strict` cookie and passes `on_mount`; `operator.token` redacted from logs.<br>• `[macOS local]` `git worktree add/remove` smoke test against `GitFixture`; zero-Node `mix assets.build` succeeds without `node`/`npm`.<br>• `[Linux worker / ExSandbox+bwrap]` Baseline Linux worker capability check (`bwrap --version`, user/net/pid/mount namespaces, cgroup v2 delegation). |
| **M1: ACP and Scheduler** | §7.1: Probe installed Kiro with read-only prompt, cancel, cleanup; test fake peer & read-only claim with 0 writable paths. | **Migrations:** `001_create_projects`, `002_create_runs_and_plan_revisions`, `003_create_tasks_deps_write_reservations`, `004_create_task_attempts_locks_events`.<br>**Modules:** `BeamOrch.ACP.{Client, Supervisor, Protocol, KiroPort, FakePeer, Preflight}`, `priv/c_src/pgroup_exec.c`, `test/support/fake_acp_stdio.exs`, `BeamOrch.{RunRegistry, EngineSupervisor, RunSupervisor}`, `BeamOrch.Runs.RunServer`, `BeamOrch.Workers.{Supervisor, WorkerServer}`, `BeamOrch.Scheduler`. | **Edge cases:** Split NDJSON frames; corrupt `stdout` line; hung child ignoring `session/cancel`; `investigate` claimed with `write_paths_json = '[]'`, `requires_worktree = 0`; `edit` rejected without reserved paths; 10 concurrent claimers racing 1 task.<br>• `[macOS local]` `FakePeer` + `fake_acp_stdio.exs` via `KiroPort`: read-only prompt roundtrip, `session/cancel`, hung-cancel escalation to `-PGID` `SIGKILL` asserting `ESRCH` (0 orphan processes) and clean `stderr` isolation.<br>• `[macOS local]` 10-claimer WAL race test on 1 ready `investigate` task (`write_paths = []`) → exactly 1 winner; completes without Git integration and unblocks downstream `completed_confirmed` task.<br>• `[Live Kiro CLI]` Probe installed `kiro-cli` version/capabilities, run 1 read-only prompt, cancel an in-flight prompt, assert 0 orphan OS processes. |
| **M2: One Web Run** | §7.2: Submit goal against small fixture repo; Haiku investigates, exits, leaves cited finding; refresh/close browser and reopen to find exact state & 1 attempt. | **Migrations:** `005_create_evidence_and_artifacts`, `006_create_command_receipts`.<br>**Modules:** `BeamOrch.Projects`, `BeamOrch.Runs` (including `'active_run_slot'` one-active-run enforcement), `BeamOrch.Git.{CLI, Mirror}`, `BeamOrchWeb.{SetupLive, NewRunLive, RunLive}`. | **Edge cases:** Browser closed mid-run (`RunServer` continues independently); duplicate form submission (`creation_request_id` dedup); concurrent second active run rejected (`:active_run_already_in_progress`); missed PubSub events across disconnect (`last_applied_seq` catch-up); `accepted_unknown` finding leaving `completed_confirmed` dependency blocked.<br>• `[macOS local]` End-to-end `LiveViewTest`: register `GitFixture` in `SetupLive` → submit goal in `NewRunLive` → `FakePeer` Haiku investigates read-only snapshot & cites `file:line` → `RunLive` displays cited finding.<br>• `[macOS local]` Close/reopen & refresh test: kill LiveView mid-attempt, let worker finish, remount `RunLive`, assert `COUNT(task_attempts) == 1`; double-submit same `creation_request_id` → 1 run, 1 attempt; concurrent distinct second run rejected while first is active, then permitted once first reaches terminal status.<br>• `[macOS local]` Emit 5 `run_events` while LiveView disconnected → reconnect catches up exact state with 0 dropped/duplicated events.<br>• `[macOS local]` `accepted_unknown` test: `investigate` exits cleanly (`exited_ok`) with `unknown` → downstream `completed_confirmed` task stays blocked.<br>• `[Live Kiro CLI]` Optional live Haiku investigation smoke test against local fixture repo. |
| **M3: Dynamic Discovery** | §7.3: Request 3 workers with 2 slots; discover 7 consumers and verify Haiku adds only missing checks without Opus; reject stale or unauthorized changes. | **Migrations:** `007_create_pending_decisions`.<br>**Modules:** `BeamOrch.Workflow.{ProposalSchema, Validator, RevisionEngine}`, `BeamOrchWeb.RunLive` (worker/queue counters, additive `?view=graph` toggle, `queue_correction` control). | **Edge cases:** Stale `based_on_revision`; DAG cycles; duplicate consumer checks (`query_fingerprint`); completed-history rewrite; unauthorized write/publish expansion via amendment (gated via `pending_decisions`); late result from superseded attempt.<br>• `[macOS local]` 3-workers / 2-slots queuing test: `code`, `memory`, `deployment` requested with cap 2 → 2 run, 1 queues and claims immediately on slot release.<br>• `[macOS local]` 7-consumer fan-out test: `code` discovers 7 services (2 already covered) → Haiku Max amendment admits ONLY the 5 missing checks in batches with `opus_turns_spent == 0`.<br>• `[macOS local]` Failure injections: stale revision, cycle, completed-task supersede, unauthorized `publish`/write expansion, and late superseded attempt result → all rejected/ignored (`late_ignored`) with `run_events` audit entries. |
| **M4: Routing and Budgets** | §7.4: Routine & successful Haiku Max spend 0 Opus; missing effort never silently triggers Opus; 2 complex subplans race for 1 slot; Complex→Critical preserves 1 final review; counters survive restart. | **Migrations:** `008_create_budget_reservations_and_credits` (also adds nullable `plan_revisions.budget_reservation_id`).<br>**Modules:** `BeamOrch.Routing.{Policy, RiskEngine}`, `BeamOrch.Budget` (including `reconcile_uncertain_turn/2`, `on_candidate_commit_changed/2`, `on_pr_head_changed/2`), `BeamOrch.ACP.BriefBuilder`, `BeamOrch.{RecoveryBoot, Recovery.Reconciler}` (core: active run reboot, `'active_run_slot'` refresh, orphan attempt & `'uncertain_reconciling'` Opus turn recovery), `BeamOrchWeb.RunLive` (full telemetry, effort-mismatch alert, escalation drawer, delayed-metering uncertainty). | **Edge cases:** Missing `max`/`low` effort in ACP capabilities; 2 complex subplans racing 1 turn; Complex→Critical reclassification after 1 spent turn; candidate-change / PR-head-change review expiration with 0 turns left; transport drop mid-Opus turn (`'uncertain_reconciling'` → reconciled `'spent'`); delayed credit metering hitting stop threshold; full OTP restart.<br>• `[macOS local]` Routine & successful Haiku Max runs assert `opus_turns_spent == 0`, `opus_turns_reserved == 0`.<br>• `[macOS local]` Missing-effort injection: `FakePeer` omits `"max"` → `RunLive` renders mismatch alert, fallback policy runs, `opus_turns_spent == 0`.<br>• `[macOS local]` 2-subplan Opus race (temp-file WAL, `async: false`): concurrent `reserve_opus_turn/4` for 1 Complex slot → exactly 1 granted, 1 gets `{:error, :opus_allowance_exhausted}`; retry with same `decision_id` returns existing reservation idempotently.<br>• `[macOS local]` Reclassification + expiration + uncertain-turn reconcile + restart: spend 1 Complex turn → reclassify Critical → strategy escalation rejected (`:reserved_for_final_review`), only `:final_review` allowed → mutate candidate → review expires (`expired_candidate_changed`), `human_critical_review` `pending_decisions` row created → simulate mid-turn crash & restart `BeamOrch.Application` → `RecoveryBoot`/`Recovery.Reconciler` reconciles `'uncertain_reconciling' -> 'spent'` cleanly without deadlock, preserves `'active_run_slot'`, and spent/reserved/credit counters survive identically.<br>• `[macOS local]` Delayed-metering threshold test: inject high estimate hold + `metering_delayed = 1` → paid dispatches halt at `credit_stop_threshold_bps` and `RunLive` shows uncertainty warning.<br>• `[Live Kiro CLI]` Live capability probe verifying advertised Haiku 5.5 / Opus 5.5 models & effort options. |
| **M5: Scaling** | §7.5: Run `> 2` independent Haiku investigations when capacity exists; simulate throttling, duplicate queries, and stalled investigation; verify admissions slow & redundant work stops. | **Modules:** `BeamOrch.Scheduler.{AdmissionController, HostPressure}`, `BeamOrch.Workflow.{LoopGuard, FreshReviewer}`, `BeamOrchWeb.RunLive` (scaling/backpressure indicators, stall blocker banner). | **Edge cases:** Scaling `> 2` independent investigations while overlapping-path edits stay serialized; provider 429 burst; host memory pressure; duplicate child queries; zero-new-evidence stall loop.<br>• `[macOS local]` Scale-up test: 5 independent read-only investigations with cap 4 → peak active concurrent Haiku workers reaches 3–4 (`> 2`).<br>• `[macOS local]` Throttle & memory-pressure injection: `FakePeer` emits 429 throttles + mock `HostPressure` signals pressure → admission cap steps down, verification slot stays reserved, recovers cleanly after cooldown.<br>• `[macOS local]` Anti-runaway test: identical-input duplicate rejected; depth `> 3` rejected; `no_new_evidence_streak >= 2` halts spawning and shows concrete blocker in `RunLive`.<br>• `[macOS local]` Mixed workload: 3 read-only investigations run concurrently while 2 overlapping-path `edit` tasks remain strictly serialized. |
| **M6: Sandbox and Approvals** | §7.6: Approved offline test starts automatically; fake ADO connector does 0 reads before approval & 1 after 2 tabs approve; test denial, expiry, revision change, restart, missing isolation, blocked prod, continuing independent work. | **Migrations:** `009_create_external_actions`.<br>**Modules:** `BeamOrch.Sandbox.{Policy, Manager, Runner, LinuxBackend}`, `BeamOrch.Sandbox.Runners.{BlockedLocal, LinuxWorker, FakeRunner}`, `BeamOrch.Connectors.{Source, FakeAzureDevOps}`, `BeamOrch.Approvals`, `BeamOrch.Recovery.Reconciler` (extended for `'connector_fetch'` durable-receipt restart reconciliation), `BeamOrchWeb.PermissionsLive`. | **Edge cases:** Simultaneous double-tab **Fetch once** (and **Fetch once** vs. **Deny**); expired approval (both task-scoped and run-scoped); commit/policy/input drift; crash mid-fetch between connector read and SQLite commit; missing Linux isolation on macOS; production/unrestricted-internet/direct-credential block; secret redaction.<br>• `[macOS local]` Policy & `FakeRunner` tests: `:automatic` offline test runs immediately (max 1 concurrent via `sandbox_slot`); `BlockedLocal` fails closed (`:blocked`, 0 host executions); production request returns `blocked_no_override`, DOM renders zero override button, forged LiveView override event returns `{:error, :policy_blocked_no_override}`.<br>• `[macOS local]` Double-tab `PermissionsLive` + `FakeAzureDevOps` race (temp-file WAL, `async: false`): assert `fetch_count == 0` before approval → 2 tabs click `fetch_once` concurrently → `fetch_count == 1`, fixture SHA-256 saved, fixture mounted read-only, 0 credentials in logs/assigns/prompts, losing tab sees `:already_decided`.<br>• `[macOS local]` Denial, expiry, drift, restart-reconciliation & independent-continuation tests: denied/expired check stays unverified while independent tasks finish; changing commit/policy/check invalidates old approval; crash after fetch reconciles via `RecoveryBoot`/`Recovery.Reconciler` durable receipt on restart with 0 second fetch.<br>• `[Linux worker / ExSandbox+bwrap]` Live isolation suite: offline test passes with `ro` source/fixtures + disposable `rw` dir; egress connect fails (`ENETUNREACH`); host secrets/`$HOME` invisible; timeout/memory cap kills runaway process; `verify_cleanup/1` confirms 0 processes & deleted temp dir after pass/cancel/timeout. |
| **M7: Verified Fix** | §7.7: Reproduce intentional bug, fix in worktree, show unchanged test failing before & passing after; change candidate and confirm old evidence no longer authorizes publication. | **Migrations:** `010_add_worktree_and_reproducer_indexes`.<br>**Modules:** `BeamOrch.Git.{Worktree, Integrator}`, `BeamOrch.Verification.Runner`, `BeamOrchWeb.{ReviewLive, HistoryLive}`. | **Edge cases:** `edit` writes outside `task_write_reservations` or symlink-escapes; `edit` tampers with reproducer test; candidate fails check (promotion aborted, run branch untouched); candidate commit mutates after verification + Opus review; historical check rerun with updated inputs.<br>• `[macOS local]` Intentional-bug `GitFixture` full loop: `reproduce` fails on baseline & freezes `frozen_reproducer_digest` → `edit` fixes bug in detached worktree → `Git.Integrator` verifies reserved paths, pins `candidate_commit_sha`, executes unchanged frozen reproducer on candidate via `Verification.Runner` (passes), and promotes to `refs/beam_orch/runs/<run_id>` via guarded CAS → `ReviewLive` shows baseline FAIL / candidate PASS with `Valid` evidence.<br>• `[macOS local]` Candidate-drift invalidation: advance candidate commit → old `evidence_items` flip to `invalidated_commit_changed`, Critical Opus review flips to `expired_candidate_changed`, `ReviewLive` & server publish gate reject publication.<br>• `[macOS local]` Out-of-bounds edit injection: modify unreserved file → `Git.Integrator` aborts integration and leaves `refs/beam_orch/runs/<run_id>` untouched.<br>• `[macOS local]` `HistoryLive`: reopen run, verify `Applicable` vs `Invalidated` badges on input/check change, trigger scoped check rerun creating a fresh run without mutating history.<br>• `[Linux worker / ExSandbox+bwrap]` End-to-end frozen reproducer baseline-FAIL → candidate-PASS across two separate clean offline `ExSandbox`+`bwrap` sandboxes. |
| **M8: Recovery and Publishing** | §7.8: Kill worker mid-edit and reconcile files before retry; crash after mock Git provider accepts PR and restore same PR without duplicate; enforce prod-reachability safety. | **Migrations:** `011_add_publish_reconciliation_indexes`.<br>**Modules:** `BeamOrch.Recovery.Reconciler` (extended for dirty worktree & `'git_create_pr'` crash reconciliation), `BeamOrch.Publishing`, `BeamOrch.Git.{Safety, Publisher, FakeProvider}`, `BeamOrchWeb.ReviewLive` (publish confirmation modal, safety blocker banner, restored PR identity). | **Edge cases:** `Process.exit(worker_pid, :kill)` mid-edit leaving dirty/locked worktree; crash between `update-ref` and SQLite commit; crash after `FakeProvider` accepts PR #42 before DB commit; publish attempted on `read_only_mode = 1` PR review; uncertain prod automation.<br>• `[macOS local]` Mid-edit kill & reconcile: kill worker mid-write → `Recovery.Reconciler` captures redacted dirty diff, removes stale lock & dirty worktree, marks attempt `outcome_status = 'failed'`, `reconciliation_status = 'reconciled_discarded'`, and retries cleanly in a fresh worktree.<br>• `[macOS local]` Crash-after-PR-accept: `FakeProvider` creates PR #42 then kills caller before SQLite commit → restart `BeamOrch.Application` → `RecoveryBoot`/`Recovery.Reconciler` calls `find_existing_pr/3` → restores exact PR #42 URL/ID in SQLite & `ReviewLive` with `create_pr_count == 1`.<br>• `[macOS local]` Safety & authz checks: `pr_automation_reaches_prod = 'unknown'` or `'yes'` blocks push (`push_count == 0`) and offers local branch delivery; `read_only_mode = 1` refuses publish; expired evidence refuses publish.<br>• `[Linux worker / ExSandbox+bwrap]` Full M1→M8 acceptance smoke test including crash recovery and verified sandbox cleanup. |

### 7.1 Safety Defaults Enforced Across All Milestones (`beam_web_plan.md` line 234)
- Test execution is offline by default (`--unshare-net`) with preloaded dependencies and zero production credentials; Kiro inference runs on a separate network plane with stripped project/connector/Git push credentials.
- Public research tasks receive only a sanitized question, public network access only, and an empty isolated directory with zero private workspace files.
- Telemetry is restricted to imported sanitized snapshots unless the user explicitly enables a scoped read-only connector on `NewRunLive` (unchecked by default).
- Before any remote push or draft PR, `BeamOrch.Git.Safety` verifies whether branch or PR automation can reach production; whenever uncertain, remote push is blocked and delivery defaults to the local branch.

---

## 8. Risks, Open Verification Spikes & Deferred Extension Seams

### 8.1 Risks & Open Verification Spikes
| Risk / Unknown | Current Status | Concrete Spike & Exit Criteria | Mitigation / Fallback |
| --- | --- | --- | --- |
| **Elixir `1.20.5` / OTP `29` dependency compatibility** | **Unverified** (`phoenix`, `phoenix_live_view`, `ecto_sqlite3`/`exqlite`, `ex_sandbox`) | **M0 Spike:** `mix deps.get && mix compile && mix test` locally on Elixir `1.20.5`/OTP `29`; verify `exqlite` NIF and `ex_sandbox` compile cleanly and inspect `ex_sandbox`'s exact public API. | Pin compatible revisions/flags if needed; `BeamOrch.Sandbox.LinuxBackend` isolates `ex_sandbox` so a direct `bwrap`+cgroup v2 backend can substitute without altering policy, scheduler, or UI. |
| **Kiro ACP v2/v3 effort `configId`, model slugs & usage keys** | **Unverified** (`kiro-cli` absent on local `PATH`; docs confirm v3 `session/set_config_option` & `configOptions`) | **M1 Live Spike:** Probe live `kiro-cli acp --agent-engine=v3` `initialize`/`session/new`; capture exact effort `configId`, `max`/`low` read-back, Haiku 5.5 / Opus 5.5 slugs, `--workspace-trust`, and credit metadata keys. | Dynamic capability-driven discovery (no hardcoded blind writes); surface mismatch in `RunLive`; obey `effort_fallback_policy`; zero silent Opus spend; full deterministic CI via `FakePeer`. |
| **SQLite WAL contention & `STRICT`/timestamp nuances** | **Unverified under load** (SQLite `3.54.0` verified installed) | **M0 & M5 Spikes:** Verify `ecto_sqlite3` DDL (`execute/1` if needed), `:utc_datetime_usec` comparisons, and 8–16 concurrent writer temp-file WAL stress tests (`0` unhandled `SQLITE_BUSY`, `< 50 ms` p99 claim). | Keep all ACP/Git/sandbox/connector I/O strictly outside transactions; serialize per-run mutations via `RunServer`; preserve Ecto seam for deferred PostgreSQL. |
| **macOS → non-Docker Linux worker transport & cgroups v2** | **Unverified** (no Linux worker or `bwrap` attached locally) | **M0/M6 Spike:** Provision Lima ARM64 Linux VM (`mounts: []`, zero Docker) or remote Linux host with `bwrap` + cgroup v2 (`Delegate=cpu memory pids`, unprivileged userns); verify SSH `ForceCommand`, `ro` mounts, `ENETUNREACH` egress block, and cleanup after forced disconnect. | Strict fail-closed `BlockedLocal` on macOS (**never** run project tests on host); contract-test policy/approvals locally via `:test`-only `FakeRunner`; gate live isolation under `@tag :linux_sandbox`. |
| **Zero-Node asset pipeline on macOS ARM64** | **Verified:** `node`/`npm` absent on `PATH` | **M0 Spike:** Run `mix assets.build` with Hex standalone ARM64 `esbuild` + `tailwind` binaries and verify LiveView WebSocket interactions. | If standalone download is unavailable/blocked, serve Phoenix's bundled `phoenix.min.js`/`phoenix_live_view.min.js` + static CSS with zero Node dependency. |
| **POSIX process-group shim on Darwin 27.4.0 ARM64** | **Unverified** | **M1 Spike:** Compile `priv/c_src/pgroup_exec.c` with local `cc` and run `fake_acp_stdio.exs` nested-child kill test asserting `ESRCH`. | Fall back to POSIX `setsid`/watchdog wrapper script verified by the same nested-child `ESRCH` test. |
| **Delayed credit metering & bill uncertainty** | **Unverified** until live ACP metering inspected | **M4 + Live Kiro Spike:** Inspect metering lag; verify conservative estimate holds halt paid dispatches at `credit_stop_threshold_bps`. | Hard integer `opus_turn_allowance` enforces turn caps independently of credit lag; `RunLive` displays prominent uncertainty warning and pause banner. |
| **Production-reachability heuristic accuracy** | **Unverified** (real Git hosts deferred) | **M8 Spike:** Test `BeamOrch.Git.Safety` against protected/deploy branch patterns and unconfigured projects. | Fail-safe default (`pr_automation_reaches_prod = 'unknown'`): refuse remote push and deliver local branch only until explicitly cleared + per-candidate human confirmed. |

### 8.2 Deferred Extension Seams (Strictly Out of M0–M8 Scope)
1. **`orch` CLI (`orch open`, `orch doctor`, `orch run/status/logs/pause/resume/cancel`):** Mount a protected loopback JSON/SSE API (`/api/v1/*` on `127.0.0.1`) authenticated via the existing `0600` `operator.token`, delegating directly to `BeamOrch.Preflight` and `BeamOrch.Runs` with identical `(scope_key, request_id)` dedup; keep sensitive test-permission and publish approvals in LiveView initially.
2. **Playwright, Dune & Kettlecorn Runners:** Implement `BeamOrch.Sandbox.Runner` and register new profiles in `BeamOrch.Sandbox.Policy` (`:playwright_bwrap` with isolated loopback only, `:dune_restricted` outside the Phoenix process, `:kettlecorn_wasm` after Wasm compatibility verification) with zero changes to `Scheduler`, `RunServer`, or `PermissionsLive`.
3. **`gdp-wired` Formal Invariant Proofs:** Pure decision modules (`BeamOrch.Routing.Policy`, `BeamOrch.Routing.RiskEngine`, `BeamOrch.Budget`, `BeamOrch.Sandbox.Policy`, `BeamOrch.Git.Safety`, publication candidate-digest gate) are decoupled from I/O so formal rules (e.g., *"publication requires valid checks and Critical review for this exact `candidate_commit_sha`"*) can be proven directly with visible model assumptions.
4. **Real Azure DevOps & Git Hosting Connectors:** Swap `FakeAzureDevOps` and `FakeProvider` via config with real implementations of `BeamOrch.Connectors.Source` (Azure DevOps Git Items REST 7.1, credentials isolated inside connector) and `BeamOrch.Git.Publisher` (GitHub/ADO/GitLab draft PRs backed by existing `external_actions.idempotency_key`).
5. **Historical PR Blind Calibration Harness:** Separate replay harness driving `BeamOrch.Runs` on historical PRs (hiding outcomes from reviewers) and computing plan omissions, unnecessary workers, credits per correctly reviewed PR, missed severe regressions, false alarms, time to verified result, and Opus escalation rate directly from `runs`, `evidence_items`, `budget_reservations`, `credit_ledger_entries`, and `run_events`.
6. **Multi-Host PostgreSQL & Distributed PubSub:** Switch `BeamOrch.Repo` to `Ecto.Adapters.Postgres`, replace SQLite `BEGIN IMMEDIATE` claiming in `BeamOrch.Scheduler` with `FOR UPDATE SKIP LOCKED` behind a repository locking seam, and enable distributed `Phoenix.PubSub` without rewriting domain or LiveView modules.
