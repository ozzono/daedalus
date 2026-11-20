# Daedalus Bootstrap

Status: current-state baseline
Date: 2026-11-15
Next spec: `spec/002-server-automation.md`

## Purpose

This document records what Daedalus is today, before server automation is
designed. It is a bootstrap specification, not a proposal to change the
existing system.

The next step is server automation: users will be able to submit bugs and
feature requests, have them analyzed, have approved work dispatched to
Daedalus, and eventually receive reviewed GitHub pull requests. That work is
deliberately out of scope here and belongs in `spec/002-server-automation.md`.

## Product identity

Daedalus is a local, sandboxed AI developer control plane written in Go and
orchestrated by Temporal.

Its current contract is:

1. An operator supplies a repository, issue identifier, task prompt, and
   workflow choice through the CLI or dashboard.
2. Daedalus validates the request and submits a Temporal workflow.
3. The workflow creates an isolated git worktree.
4. A jailed coding agent changes only that worktree.
5. A jailed reviewer evaluates the diff and can request another round.
6. Native repository tests provide an independent execution gate where the
   selected flow requires them.
7. Approved work is committed to a preserved branch.
8. The worktree is cleaned up on every exit path; parked or failed work is
   preserved for continuation.

Daedalus does not currently merge code, open pull requests, receive external
user tickets, or autonomously decide whether an externally filed issue is
real.

## Current architecture

```text
operator
  ├─ daedalus CLI
  └─ htmx dashboard
          │
          ▼
    run-start seam
          │
          ▼
      Temporal
   ┌──────┴──────┐
   │             │
 worker       visibility/UI
   │
   ├─ worktree activities
   ├─ jailed agent/reviewer activities
   ├─ native test activities
   ├─ provider failover and relay
   └─ metrics/task-log capture
```

The CLI and dashboard share workflow registration and submission validation
through `internal/runstart`. They do not have separate flow lists or separate
workflow-start implementations.

## Implemented workflows

The registry in `internal/runstart/runstart.go` currently exposes:

| Workflow | Current behavior |
| --- | --- |
| `feature-dev` | Full implementation ↔ code-review loop, then tests ↔ test-review loop. A test-review `REBUILD` can return an implementation finding to the dev loop. Finalization requires approved code and green tests. |
| `dev-only` | Implementation ↔ code-review only. No test phase or preflight suite gate. |
| `slim` | Planner prose → structured sub-task parse → per-sub-task implementation ↔ review, with native tests as ground truth. Intended for context-limited self-hosted models. |
| `investigate` | Documentation-only investigation and review. Production code is outside the allowed write scope. |
| `test-only` | Test changes only, with suite and test-review gates. A bounded implementation rebuild is allowed when the reviewer identifies a production-code fix. |
| `refactor` | Production refactoring with a structurally frozen test/testdata set and native suite gating. |
| `bug-fix` | Test-first bug fix: the new or changed reproduction test must fail against the base tree before the fix is accepted. |

All workflows share the pipeline runtime in `internal/workflows/run.go` for
worktree lifecycle, activity contexts, review handling, continuation state,
signals, cleanup, finalization, dependencies, and common safety gates.

## Execution and safety contract

### Isolation

- Agent work occurs in a throwaway worktree under the Daedalus state area,
  scoped by task queue and issue.
- The operator's checkout is not the agent's writable workspace.
- `ai-jail` confines jailed rounds to the worktree plus explicitly granted
  folders.
- Optional host-folder mounts and bug/test-output mirrors are explicit
  configuration surfaces.
- Worktree cleanup is disconnected from workflow cancellation so cleanup still
  runs on failure, cancellation, or parking.

### Review and test gates

- Reviewers communicate through an explicit verdict protocol, including
  `APPROVED`, `CHANGES_REQUESTED`, `NEEDS_MAINTAINER`, and flow-specific
  `REBUILD`.
- Repeated non-converging review behavior is bounded and parks for maintainer
  intervention.
- Reviewer timeouts resume the reviewer conversation rather than silently
  restarting it.
- Native test results remain the suite ground truth; model claims do not replace
  test execution.
- Slim sub-task `target_files` are a hard acceptance gate. An undeclared diff
  parks the run, and empty target lists are rejected during plan parsing.
- Parked runs preserve their branch and can be resumed with `daedalus continue`.

### Persistence and observability

- Temporal supplies durable workflow execution, retries, signals, visibility,
  and restart survival.
- Workflow search attributes record run state, activity/liveness timestamps,
  dependency information, and related visibility data.
- Task logs, round output, review output, test output, usage, and metrics are
  captured for CLI/dashboard inspection.
- The dashboard exposes workers, runs, run details, round activity, logs,
  chain-of-thought views where enabled, metrics, and task submission.
- A run can be guided, attached to, woken after provider recovery, continued,
  logged, or wiped through the CLI/dashboard surfaces that support it.

## Agents and provider wiring

The configured jailed agent can be Claude Code, opencode, pi, hands, codex,
or the deprecated amp/aider paths. Agent selection is config-driven with a
per-run CLI override. The worker validates that the selected agent can speak
the configured provider wire before launch.

Supported runtime concerns already implemented include:

- Anthropic- and OpenAI-compatible serving sections.
- Reviewer-specific provider/model/context overrides.
- Dev-role provider overrides.
- Independent fallback provider configuration for quota failures.
- Per-round context, output, timeout, thinking, streaming, and sampler
  staging where the selected CLI supports it.
- Worker-side concurrency limits for agent rounds and native test suites.
- Slim's loopback tool relay, which converts only one exact whole-body JSON
  tool object into a native tool call; prose and ambiguous content remain
  non-executable.
- Slim parser repair/salvage paths, input shrinking, token ceilings, sampler
  defaults, and the single-round concurrency clamp.

The wa-termo deployment is the project reference for configuration sizing and
timeout decisions: hands, a local relay/OpenAI-compatible serving endpoint,
long explicit round timeouts, slim enabled, and a serving model usable as the
slim parser. This is a design reference, not a second runtime architecture.

Current self-hosted model evidence also records that Qwen2.5-Coder-7B
variants on the tested oMLX setup are not accepted for coding, review, or
parsing because they emit pseudo-tool-call text instead of native tool calls.
Qwen3.8-9B-Distill-MLX-4bit-mtp is the currently recorded viable Dino
candidate after native-tool-call, thinking-toggle, and non-garbage probes.

## CLI surface

The executable is `cmd/daedalus`.

Current command families are:

- `init`, `config`, `version`, and shell completion.
- `run` with workflow, repository, issue, prompt/task-file, branch-prefix,
  agent, folder, dependency, detach, and preflight options.
- `list`, `log`, `continue`, `guide`, `attach`, and `wipe` for run control and
  inspection.
- `worker start|stop|status|restart|foreground|wakeup|report`.
- `dash start|stop|status|restart|list|foreground`.
- Metrics and task-log/reporting commands.

The CLI resolves config from the working directory, `.daedalus/config.yaml`,
or the user config directory, with an explicit config flag taking precedence.
Repository paths are made absolute and verified before a workflow starts.
Issue identifiers are restricted to characters safe for Temporal dependency
visibility filters. A dirty repository is interactively confirmable from the
CLI; dashboard submission refuses it without a terminal confirmation path.

## Dashboard surface

The dashboard is an embedded Go HTTP/htmx UI. It currently provides:

- Worker inventory and status.
- Run list and run detail pages.
- New-task submission using the same workflow registry as the CLI.
- Live/fragment views for workers, runs, metrics, and chain-of-thought/task
  logs where available.
- Provider/agent selection and worker-aware form behavior.
- Temporal links and run branch/status information.

The dashboard is an operator console, not yet a public issue intake or
maintainer approval system. It has no feature-request review queue, ticket
record, external identity model, or GitHub integration.

## Worker and hosting model

The current deployment is self-hosted and can run on the home-lab machine.

Runtime dependencies are:

- Go 1.26+ for building.
- Temporal server, defaulting to `127.0.0.1:7233`, with the Temporal UI on
  port `8233`.
- The Temporal CLI and registered run-visibility search attributes.
- `ai-jail`.
- At least one supported jailed-agent CLI and its provider authentication.
- Git and a repository accessible to the worker.

The worker supports detached and foreground operation, worker IDs, daemon
records, graceful drain/restart, liveness/status/report commands, and systemd
units. The checked-in units are:

- `deploy/daedalus-worker.service`: supervised worker daemon with restart on
  failure and graceful stop/restart semantics.
- `deploy/daedalus-dash.service`: supervised user dashboard daemon.

The architecture does not require a home-lab-only assumption. A future VPS or
VM deployment can host the same binary, Temporal endpoint, provider access,
repository checkout, and state directories. Cloud-specific networking,
secrets, durable external storage, and public ingress are not currently
implemented or standardized.

## Current repository map

### Entrypoint and operator surfaces

- `cmd/daedalus/main.go` — command dispatch and config loading boundary.
- `cmd/daedalus/flags.go` — shared flag parsing and validation.
- `cmd/daedalus/pipeline.go` — run submission, continuation, listing, and
  control operations.
- `cmd/daedalus/worker*.go` — worker lifecycle, status, restart, reporting,
  and run execution.
- `cmd/daedalus/ui.go`, `ui_templates.html`, and `ui_metrics.go` — dashboard,
  templates, metrics, and run detail views.
- `cmd/daedalus/tasklog.go`, `report.go`, `metrics.go`, and `recapture.go` —
  task logs, usage reports, metrics, and recovery/recapture tooling.

### Shared submission and orchestration

- `internal/runstart/runstart.go` — shared CLI/dashboard submission seam,
  registry, validation, repository checks, and Temporal start.
- `internal/workflows/` — flow implementations and shared pipeline runtime.
- `internal/activities/` — worktree, jail, agent, reviewer, suite, repro,
  dependency, log, mirror, and metrics activities.
- `internal/template/` — embedded prompts and override validation/rendering.
- `internal/config/` — YAML schema, defaults, validation, and staging values.
- `internal/provider/` — provider and CLI capability probes.
- `internal/toolrelay/` — slim tool-call relay.
- `internal/shrink/` — slim prompt shrinking and token counting.
- `internal/metricsrelay/` — request metrics, ledger, relay, and OTEL paths.

### Documentation and deployment

- `README.md` — product overview, architecture, prerequisites, configuration,
  and operational guidance.
- `USAGE.md` — command and flag reference.
- `SLIM.md` — slim flow and self-hosted model guidance.
- `MID.md` — mid-tier mode and verdict repair.
- `config-example.yaml` — generated/documented configuration surface.
- `deploy/` — systemd service units.

### Tests

Tests are colocated with the implementation across `cmd/daedalus`,
`internal/activities`, `internal/config`, `internal/metricsrelay`,
`internal/provider`, `internal/runstart`, `internal/shrink`,
`internal/template`, `internal/toolrelay`, and `internal/workflows`.
Workflow tests cover happy paths, review loops, parking, continuation,
dependencies, write-scope/frozen-scope enforcement, repro-first behavior,
slim parsing/salvage, tool relay behavior, and visibility/liveness behavior.

## Current repository state

As inspected for this specification:

- Branch: `master`.
- HEAD: `a21f9e4` (`slim prompts disambiguation`).
- Recent tagged baseline: `v0.25.58`.
- The working tree contains an untracked `slim-report.md`; this document does
  not classify or remove it.
- The implementation is mature enough to run local Temporal workflows and
  self-hosted slim experiments, but server automation is not present.

## Explicitly not implemented yet

These are requirements for the next design, not bootstrap capabilities:

- Public or authenticated app intake for bugs and feature requests.
- Server-side issue analysis with repository and log context.
- Central ticket storage or an abstraction over ticket backends.
- GitHub Issues as the MVP ticket backend.
- Automatic task/spec-file creation from an analyzed issue.
- A worker that consumes ticket tasks and starts Daedalus runs.
- Maintainer-facing feature analysis and approval screens.
- A maintainer polish/Q&A round before feature execution.
- GitHub branch publication and pull-request creation targeting `develop`.
- Automated pre-review/pre-approval status publication on a pull request.
- Cloud/VPS packaging, ingress, secret management, or external durable storage.
- Automatic merge. Final merge authority remains a maintainer concern.

## Boundary for spec 002

`spec/002-server-automation.md` must treat this document as the existing
execution engine and add only the minimum server-facing layer around it. It
should define, at minimum:

1. The MVP ticket lifecycle using GitHub as the centralized task manager.
2. Bug intake, code/log analysis, issue validation, and task-file creation.
3. Feature intake, maintainer review, polish, approval, and dispatch.
4. The exact handoff from a ticket/task file into an existing Daedalus flow.
5. Repository/worktree and worker isolation for concurrent server-triggered
   runs.
6. GitHub branch/PR behavior, with `develop` as the target branch and manual
   merge remaining required.
7. Authentication, authorization, secret handling, log scrubbing, and audit
   records.
8. Home-lab hosting first, with a bounded migration seam for a VPS or VM.
9. The future MCP ticket-provider seam without prematurely implementing a
   multi-provider abstraction.

The MVP should reuse `internal/runstart` and existing workflows rather than
creating a second execution engine or a second task orchestration model.

## Documentation handoff

This bootstrap spec is complete when it accurately describes the checked-out
system at the date above. It requires no code changes.

The next implementation-oriented design sequence is:

1. Create `spec/002-server-automation.md` from this baseline.
2. Decide the smallest GitHub-backed ticket and approval lifecycle.
3. Map each server action to existing `runstart`, workflow, worker, and
   dashboard seams.
4. Define the file/API/UI changes needed for the approved design.
5. Implement only after the server-automation spec has no unresolved design
   gaps.

Verification for the current implementation remains the repository's native
   checks, especially:

```sh
go test ./...
go build -o /tmp/daedalus ./cmd/daedalus
```

Operational verification additionally requires a running Temporal server,
registered visibility search attributes, a configured worker, and an available
jailed-agent/provider path.
