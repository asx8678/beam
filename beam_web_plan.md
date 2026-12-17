# Kiro orchestrator · Web application plan

**Haiku handles routine work. Haiku Max plans moderately complex work. Opus designs difficult workflows and reviews critical results.** Elixir owns the run, allocates work and enforces the budget. A user can submit a goal or PR link in LiveView, close the browser and return to a verified result or a specific blocker.

Start with one active run, a variable number of Haiku workers, one sandbox check at a time and one Git integration at a time. Independent investigations can scale while edits, checks and Git operations retain their own limits.

This is a proposed extension to `kiro_orchestrator.md` and `kiro_scheduler.sql`. Keep the worktree isolation for edits, serial integration, guarded Git updates and recovery logic in that design. The routing and concurrency rules below supersede the earlier two-session limit and the requirement to start every run with Opus.

## 1. Decide when to spend Opus credits

Elixir stays available while the application is running. Start Haiku through Kiro ACP when a task arrives, an investigation returns useful evidence or a decision is due. Idle time requires no model calls. Use ordinary code for repository setup, fetching the PR diff, running registered checks and comparing outputs.

**First assessment.** Haiku records scope, affected systems, missing facts, risk and the next test. Elixir applies project rules independently. A small diff can still affect a shared resource, production routing, permissions or data integrity. Reassess risk as evidence arrives.

### Select a planner for the decision at hand

- **Haiku 5.5** performs the initial assessment, solves routine tasks and handles individual assignments. A simple request can finish with one worker.
- **Haiku Max** means Haiku 5.5 with reasoning effort set to `max`. Try it first for moderately complex work, including decomposition, coordinating independent checks and reconciling conflicting evidence. If the plan is sound, continue without spending an Opus turn.
- **Opus 5.5** can design a complicated workflow directly. Use it when the scope demands a strategic choice, important dependencies remain unresolved after investigation, or the Haiku Max plan fails validation and a focused correction. Ask for the worker count, each assignment, prerequisites, evidence and conditions for further investigation in the same turn. Return routine coordination to Haiku.

Choose the planner by difficulty and set the Opus allowance by risk and scope. A moderate task can finish entirely with Haiku Max. A critical change still needs its final review even when the plan is simple.

| Run category | Opus allowance for the whole run | How to use it |
| --- | --- | --- |
| Routine | **0** | Haiku plans, performs the work and checks the result. Use a fresh Haiku reviewer when useful. |
| Complex | **Up to 1** | Choose a strategic decision early **or** a final judgment after verification. Keep the turn unused if the evidence resolves the question. |
| Critical | **Up to 2** | Use one turn for strategy and reserve one for final review of the exact candidate. A required review must complete before publication. |

When a fact is missing, send a focused Haiku investigation to an authorized source. Mark the fact unknown if the source is unavailable. Escalate a difficult decision only when the run has an available Opus turn.

At session setup, inspect the model and effort options advertised by Kiro ACP. Request `max` for Haiku Max and `low` for Opus 5.5 when available. Verify the active settings before sending the assignment. If a requested setting is unavailable, show the mismatch in LiveView and follow the configured fallback policy. Never silently spend an Opus turn.

Give Opus a short brief with the decision, constraints, alternatives, relevant diff, measurements, conflicting findings and links to underlying evidence. Keep full transcripts out. Return a decision, specific changes or a request for missing evidence to the coordinator. Elixir retains control of permissions and publication.

### Enforce one budget across all subplans

- Count each dispatched Opus prompt turn, including retries, against the root run. One turn may involve several billable model operations. Track reported credits separately from the turn allowance.
- Reserve the turn in a database transaction before dispatch. Deduplicate by decision ID. If delivery is uncertain, reconcile before retrying. A restart, new plan revision or child task never resets the allowance.
- If a complex run becomes critical after spending one turn, only one remains. Preserve it for final review. If the candidate changes afterward, expire that review. With no turns remaining, require human review or an explicit budget increase.
- Maintain a shared spending target and track outstanding estimates alongside reported usage. When metering is delayed, show the uncertainty and stop new paid dispatches at the configured threshold. A turn limit alone cannot guarantee an exact credit bill.

### Scale Haiku with useful work

Claim independent tasks up to the lowest of available work, local CPU and memory capacity, provider rate limits and remaining budget. Begin conservatively, increase concurrency when jobs finish cleanly and reduce it on throttling or memory pressure. Reserve capacity for required verification. Keep conflicting edits serialized.

Represent each subplan in Elixir with an objective, dependencies, acceptance criteria, permissions, remaining budget and deadline. Haiku can propose child tasks. Elixir rejects duplicate queries over identical inputs, limits depth and stops investigations that repeatedly produce no new evidence. Give a fresh reviewer the original claim and evidence so it can challenge the result independently. Require measurements or sources to resolve disagreement.

## 2. Make the web interface useful from the first run

| Screen | What the user can do |
| --- | --- |
| Setup | Register a project with its remote, default branch, allowed companion repositories and named checks. Verify Git, Kiro sign-in and reported models. Confirm a sandbox profile, preapproved offline checks and permitted connectors. |
| New run | Enter a goal or PR link, confirm the suggested project, choose data sources and set time and credit limits. Show which commit and environment will be examined. |
| Current run | See the next decision, why a task is blocked and what can continue. Show the planner and effort, requested and active workers, queued tasks, risk category, Opus turns spent and reserved, escalation reasons and reported credits by model. Select a task to inspect attempts and evidence. Queue a correction, pause new work, resume or cancel. |
| Test permissions | Inspect the sandbox, test revision, reason, requested operation, data leaving the machine and expiry. Choose **Fetch once** or **Deny**. Show blocked actions without an override button. |
| Review | Compare baseline and candidate, inspect changed files, failed and passing tests, unresolved risks and required approvals. Offer a local branch or a separately authorized draft PR. |
| History | Reopen a run, inspect what changed and rerun selected checks against named inputs. Show whether previous evidence is still applicable. |

Start with a task list and a dependency column. Add a graph as an alternate view when parallel runs of tasks become difficult to follow. Keep the current blocker and next action visible above both views.

**Example of a useful blocker** — “The infrastructure repo removes the ALB. The DNS export still references it. The export is three days old. Attach a newer snapshot or authorize a read-only check of the DNS repository.” Offer independent checks while waiting.

## 3. Keep one execution engine

Use one OTP application on loopback with Ecto and SQLite for the single-machine version. Consider PostgreSQL when multiple hosts or sustained concurrent writes become necessary. Start with a local launcher that starts or opens the app and a diagnostic command. Kiro CLI stays behind the ACP adapter.

| Layer | Responsibility |
| --- | --- |
| LiveView and optional CLI | Call the same authorized operations. A CLI talks to the running app through a protected local endpoint. |
| Runs context and RunServer | Validate commands, store decisions and dispatch work after commit. Deduplicate repeated commands by run and request ID. |
| Scheduler | Claim ready work transactionally. Enforce dependency results, access, write reservations, budget and concurrency. |
| Test policy and sandbox manager | Resolve the requested check against project policy. Verify isolation before launch and enforce resource limits, cancellation and cleanup. |
| Trusted connectors | Perform narrowly authorized operations outside the sandbox. Keep service credentials with the connector. |
| Adapters | Run Kiro sessions and perform authorized Git actions. A deterministic operation can run without an LLM. |
| Database and PubSub | Persist the state change and event together. Notify subscribers after commit. On reconnect, subscribe and reload state plus missed events. |

### Proposed CLI commands

- Start with `orch open` and `orch doctor`. Diagnostics should explain a failed preflight without printing secrets.
- Add `orch run --project NAME --goal TEXT`, `orch status ID --json`, `orch logs ID --follow`, `orch pause ID`, `orch resume ID` and `orch cancel ID` for automation.
- Keep sensitive decisions in the web review screen initially. Validate permissions on every operation and bind decisions to a specific action and revision.

## 4. Change what counts as completion

An in-memory check against the original SQL accepted an edit and rejected a research task without a write path. The existing dependency query also requires an integrated Git change. Update these rules together. Replace the static worker limit in the claim check with the current admission limit calculated by the scheduler. Keep each claim atomic so parallel subplans cannot oversubscribe available slots.

| Kind | Allowed resources | Completion requirement |
| --- | --- | --- |
| Investigate | Read-only pinned snapshot, sanitized data export or isolated public research session | Validated finding with source, observation time, scope and uncertainty |
| Reproduce | Baseline, frozen regression test and offline sandbox | The expected failure occurs for the reported reason |
| Edit | Dedicated worktree and reserved paths | The combined candidate passes checks and is promoted to the run branch |
| Verify | Exact candidate, check definition and environment | Required assertions pass and the evidence matches the candidate |
| Publish | Dedicated Git publisher with separate authorization | Confirm the remote branch and PR identity before recording completion |

Add task kind, expected result and required input references. Make the Git worktree conditional on the task. Give research sessions an isolated working directory. Keep process termination, task completion and acceptance of an answer separate. An investigation can finish with an unknown result. A dependency requiring confirmation remains blocked.

Add revision history, evidence, pending decisions and external action records. Store a digest of the commit, inputs, check and environment for each verification. Expire affected checks and approvals when those inputs change. Store compact redacted findings and apply retention limits to raw artifacts.

## 5. Generate the workflow at runtime

Every planner uses the same structured proposal. The planner specifies the work and desired parallelism. Elixir validates the proposal, persists it and controls dispatch. A task is a unit of work. A worker is a temporary session that executes one assignment. The graph can grow beyond the original number of workers.

### Example proposal for a PR review

The coordinator already holds both commit IDs. The planner requests three independent investigations. The following JSON illustrates the application's proposed format.

```json
{
  "based_on_revision": 0,
  "goal": "Assess a connection pool change across deployments",
  "requested_workers": 3,
  "worker_profile": "haiku_read_only",
  "tasks": [
    {
      "id": "code",
      "objective": "Trace callers and identify shared consumers",
      "depends_on": [],
      "deliverable": "Affected services with file and line references"
    },
    {
      "id": "memory",
      "objective": "Find the per-service memory budget and workload",
      "depends_on": [],
      "deliverable": "Sourced limits, benchmark inputs and unknowns"
    },
    {
      "id": "deployment",
      "objective": "Compare pool settings and replica counts",
      "depends_on": [],
      "deliverable": "Before and after values by environment"
    }
  ]
}
```

If only two slots are available, launch two workers and queue the third. Save each finding before retiring the worker. A queued task starts when its prerequisites are satisfied and a slot opens. The model cannot grant access, reserve capacity or bypass mandatory checks by editing the proposal.

### Operations available to planners

| Proposed operation | What Elixir checks |
| --- | --- |
| `create_task`, `create_subplan` | Purpose, allowed role, inputs, expected output, scope and remaining budget |
| `request_workers`, `parallelize` | Useful independent work, available resources, rate limits and conflicting writes |
| `add_dependency`, `revise_plan` | Current revision, valid dependencies, cycles and affected approvals |
| `require_evidence`, `request_verification` | Required source, freshness, candidate identity and independent checks |
| `request_test_access` | Registered check, pinned inputs, requested resource, operation, purpose, time limit and applicable access policy |
| `escalate`, `complete_task` | Remaining authority and credits for escalation, or verified deliverables for completion |

These are application operations. The first version can submit them together in a JSON proposal through ACP. Workers return findings and proposed follow-ups. The scheduler owns all launches.

### Revise the workflow as findings arrive

1. The selected planner supplies the initial proposal. Haiku or Haiku Max can submit a focused amendment containing the current revision, reason, new tasks, dependencies and expected evidence. Reuse unaffected findings and preserve the original Opus allowance.
2. Validate the amendment against the current revision. Reject cycles, duplicate work, excessive expansion, out-of-scope access and attempts to rewrite completed history. Recheck any pending work affected by new dependencies.
3. Automatically admit read-only work already covered by the user's policy and remaining budget. Require a scoped decision to expand access or write scope. Never authorize publication by amending a plan.
4. Persist the accepted revision and event together. Allow unrelated work to continue. Deliver verified findings at the next planner turn boundary. Ignore late results from superseded attempts.
5. Stop spawning workers when repeated investigations add no evidence, a hard time or attempt limit is reached, or a required source is missing. Show the reason and a concrete way to proceed.

For a bug, freeze the reproducer before the implementation worker starts. Rerun it unchanged on the combined candidate. For an ALB, compare rendered configuration, references and remaining routes. Report live usage as unknown without suitable telemetry. Use gdp-wired for a precisely modeled rule such as “publication requires checks for this exact candidate.” Keep the model assumptions visible.

### How the example changes after discovery

1. Elixir accepts the PR link, fetches the approved repository and pins the base and head commits. Review is read-only. Never push, merge or post a comment as part of the review.
2. The three investigations above begin as capacity allows. The memory worker uses the shared knowledge-base search tool. Assign a dedicated researcher only if sources conflict or need deeper investigation.
3. Suppose the code worker finds a library used by seven services. Haiku Max proposes one check per affected service using the original findings as inputs. Elixir removes duplicate work, validates access and schedules eligible checks in batches. This expansion needs no additional Opus turn.
4. Elixir runs the same representative workload on both commits in equivalent offline sandboxes. Compare peak memory, throughput and errors. Report the impact as unknown if the workload is unavailable. A fresh Haiku reviewer checks the measurements and assumptions.
5. For a complex run, use Opus for final judgment only if that turn remains available and the trade-off is unresolved. For a critical run, use the reserved final review. Report findings by severity with file locations, evidence and limitations. Invalidate the verdict if the PR head changes.

## 6. Decide what each test can access

**Haiku proposes the minimum access. Elixir checks the request against project policy. The user approves exceptions in LiveView.** A planner can describe a missing input and explain why it matters. Only the application can select an approved runner, grant access or start a test.

### Choose the runner

| Workload | Proposed runner | Boundary |
| --- | --- | --- |
| Application builds, regression checks and benchmarks | ExSandbox with Bubblewrap on a compatible Linux worker | Default. Check the required Linux isolation features before running. Docker is excluded. |
| Browser tests | Playwright and a fresh browser profile inside an approved sandbox | Allow the local test server over isolated loopback. Keep external networking off and preserve browser security controls. |
| Small Elixir expressions | Optional Dune evaluation in a restricted worker | Allow only approved functions. Keep untrusted evaluation outside the Phoenix application process. |
| Compatible Elixir or Mix workloads | Optional experimental Kettlecorn worker | Enable only after verifying WebAssembly compatibility. Exclude tests requiring native libraries or child OS processes. |

If the Linux runner is unavailable, keep the check blocked or use a separately configured, approved Linux worker. Never run the project directly on the host as a fallback. Keep the agent’s inference connection separate from test networking.

### Evaluate before launch

| Policy outcome | What happens |
| --- | --- |
| **Automatic** | The registered test fits the approved offline profile. Use the pinned source, preloaded dependencies and approved fixtures read-only, with a disposable writable workspace. Enforce time, memory, CPU and process limits. Exclude host secrets, user directories and service sockets. |
| **Approval needed** | A permitted exception is needed, such as one missing file in Azure DevOps. Persist the request, release the worker slot and pause only dependent tasks. No external read occurs before approval. |
| **Blocked** | Production access, destructive actions, unrestricted internet, direct credentials or missing isolation are prohibited. Explain the blocker and suggest a sanitized snapshot where possible. |

The agent’s statement that a test is offline is only a proposal. Elixir enforces the actual mounts, environment, resource limits and network isolation. For the first release, handle external inputs through trusted connectors. A test that genuinely requires a live service stays blocked until a separate policy and connector can enforce the exact operation.

### Example LiveView request

**Read one Azure DevOps file?** · Approval needed

| Field | Example shown to the reviewer |
| --- | --- |
| Test | PR 248 · Checkout regression · Haiku · revision `a81c2e7` |
| Runner | ExSandbox · Bubblewrap on Linux · Offline |
| Why | The sample order needed to reproduce the failure is missing from the checkout repository. |
| Exact operation | The Elixir connector reads `/checkout/order.json` from organization `Demo`, project `Shop`, repository `fixtures`, commit `7b4f0c2`. |
| What leaves the machine | The connector sends the organization, project, repository, revision and file path to Azure DevOps and authenticates separately. No test logs or source code are uploaded. |
| What the test receives | One read-only fixture. No token, repository access or external connection. |
| Validity | One fetch for this run and check. Example expiry of five minutes. |
| Decisions | **Fetch once** or **Deny** |

Display short revisions for readability and bind the request to full immutable commit IDs. Generate the resource and operation fields from the validated request. Display the agent’s reason separately.

### Apply the decision once

1. Store the run, task, attempt, check, revisions, input digests, policy version, runner profile, action, resource and expiry. Bind the decision to this exact request. Authorize the reviewer on the server.
2. **Fetch once** consumes the grant atomically. The connector reads only the approved file at its pinned revision. Validate size and format, record the digest and supply the file read-only to a fresh offline sandbox. Keep credentials out of worker prompts and logs. Granting this read never authorizes a write, deployment or PR publication.
3. **Deny** or expiry leaves the check unverified. Continue independent work. A required check still blocks completion. Offer an approved local snapshot as a new input. Never broaden access or repeat the request automatically.
4. Reject stale, duplicate or replayed decisions. Re-evaluate access if the code, test, scope or policy changes. On restart, reconcile an uncertain fetch before considering any new request. Record who decided, when, the approved scope and outcome.
5. Run the frozen reproducer on the baseline and candidate in separate clean sandboxes with identical approved fixtures. Collect bounded, redacted results. Destroy temporary state on completion, cancellation or timeout and confirm cleanup.

## 7. Build in this order

| Milestone | Demonstration |
| --- | --- |
| 1. ACP and scheduler | Probe the installed Kiro version with a read-only prompt, cancellation and cleanup. Test a fake peer and a read-only claim with zero writable paths. |
| 2. One web run | Submit a goal against a small fixture repository. Haiku investigates, exits and leaves a cited finding. Refresh or close the browser. Reopen it and find exactly one attempt. |
| 3. Dynamic discovery | Request three workers with two slots available. Discover seven consumers and verify that Haiku adds only the missing checks without another Opus turn. Reject stale or unauthorized changes. |
| 4. Routing and budgets | Verify routine and successful Haiku Max plans spend zero Opus turns. Verify a missing effort option cannot silently trigger Opus. Race two complex subplans for one slot. Reclassify as critical and verify one review remains. Restart and confirm the counters survive. |
| 5. Scaling | With capacity available, run more than two independent Haiku investigations. Simulate throttling, duplicate requests and a stalled investigation. Verify that admissions slow and redundant work stops. |
| 6. Sandbox and approvals | Prove an approved offline test starts automatically. Use a fake Azure DevOps connector to confirm zero reads before approval and exactly one after two tabs approve. Test denial, expiry, revision changes, restart and missing isolation. Verify production stays blocked and independent tasks continue. |
| 7. Verified fix | Reproduce an intentional bug, fix it in a worktree and show the unchanged test failing before and passing after. Change the candidate and confirm the old evidence no longer authorizes publication. |
| 8. Recovery and publishing | Kill a worker mid-edit. Reconcile its files before retrying. Simulate a crash after a mock Git provider accepts a PR. Restore the same PR without a duplicate. |

**Calibration** — Replay historical PRs with known defects and clean controls. Hide the outcomes from reviewers. Compare Haiku Max planning with Opus planning on matched inputs. Track plan omissions, unnecessary workers, credits per correctly reviewed PR, missed severe regressions, false alarms, time to a verified result and Opus escalation rate. Adjust routing when a cheaper policy misses an important defect.

**Safety defaults** — Keep test execution offline with dependencies preloaded and no production credentials. Permit Kiro inference separately. Give public research a sanitized question, public network access only and no private workspace. Restrict telemetry to imported snapshots unless the user enables a scoped read-only connector. Before pushing, check whether branch or PR automation can reach production. If in doubt, deliver the local branch.

**Validation boundary** — The original SQLite claim behavior was tested in memory. The routing policy, sandbox selection, permission checks and integrations are proposed. The permission screen demonstrated in conversation was a simulation. The milestone tests remain to be run against the implementation.

## Implementation references

- [Phoenix LiveView lifecycle](https://hexdocs.pm/phoenix_live_view/Phoenix.LiveView.html) and [authorization](https://hexdocs.pm/phoenix_live_view/security-model.html)
- [Kiro ACP](https://kiro.dev/docs/cli/acp/) and [Kiro V3 client migration](https://kiro.dev/docs/cli/v3/acp-migration/)
- [Kiro models](https://kiro.dev/docs/cli/models/), [Haiku 5.5 effort levels](https://kiro.dev/blog/haiku-5-5/) and [reasoning effort](https://kiro.dev/docs/models/effort/)
- [Elixir DynamicSupervisor](https://hexdocs.pm/elixir/DynamicSupervisor.html) and [SQLite transactions](https://www.sqlite.org/lang_transaction.html)
- [ExSandbox](https://hex.pm/packages/ex_sandbox), [Bubblewrap isolation and limitations](https://github.com/containers/bubblewrap/blob/main/README.md) and [Playwright](https://playwright.dev/docs/intro)
- [Dune security guarantees](https://dune.hexdocs.pm/readme.html#security-guarantees) and [Kettlecorn](https://hex.pm/packages/kettlecorn)
- [Azure DevOps Git item retrieval by path and revision](https://learn.microsoft.com/en-us/rest/api/azure/devops/git/items/get?view=azure-devops-rest-7.1)
