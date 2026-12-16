# Slim mode (`slim`)

Slim mode serves a deployment from small self-hosted models — small context windows, low output ceilings, the openai wire — through a flow shaped for them: the micro-stepped atomic loop. The target agent is `pi`; one jailed-agent round runs at a time (no two provider requests in flight). It is config-gated under the `slim:` section, and with `slim.enabled: true` a `daedalus run` without an explicit `-w` starts the slim flow (an explicit `-w` always wins). Slim and `mid` are mutually exclusive — one model tier per deployment; setting both fails the config load naming both keys. Both also require `verdict_repair.url` and `verdict_repair.model` at load, since a small model is the marker-less-verdict generator; the shared repair path is documented in [MID.md](MID.md).

## Configuration

```yaml
slim:
  enabled: true
  parser:
    url: ""
    key: ""
    model: qwen2.5-coder:3b   # optional; enables the tool-call relay
  planner:
    url: ""
    key: ""
    model: ""
  final_review: true           # optional; unset/true = provider.reviewer → serving chain; false = serving only
  max_input_tokens: 4098       # optional; 0/unset = the 4098 default (DefaultSlimMaxInputTokens), negative fails the load
```

- **Flow gating:** `slim.enabled: true` reroutes a defaulted `-w` to the slim flow; `max_concurrent_agent_runs` is clamped to 1 under slim (a cold repo cannot be explored concurrently by a small window).
- **Aider under slim:** aider's weak/editor models are pinned via `AIDER_MODEL` under `DAEDALUS_SLIM`.
- **Sampler knob:** the deployment's `temperature` (and the other sampler fields) stage into pi rounds; the planner prompt is written for `temperature: 0.2`.
- **Breaking reshape (2026-10-02):** the former top-level `slim: true` boolean moved into this section — migrate by renaming it `slim.enabled`; the historical boolean still loads (it decodes into `enabled`), so an un-migrated config keeps working.

## The slim flow (`internal/workflows/slim.go`)

Slim requires a discoverable native test suite before anything runs: every sub-task round is gated on the suite's output, so a repository whose preflight finds no suite command parks at the gate — before any agent budget is spent — instead of failing opaquely on the first empty suite command mid-run.

### Planner: prose plan, parse, repairs, salvage

A planner round writes the plan **in prose** (no JSON, no code fences — pure generation; the plan is the first block of the worker's progressive context), and a separate parse round in a fresh session of its own transcribes it into the ordered queue of `SlimSubtask` entries (`id`, `type`, `target_files`, `description`, `acceptance_criteria`) — 1–2-file sub-tasks, each verifiable against its own acceptance criteria. The parse round's validation rejects a subtask without target files.

A malformed parse gets two deterministic repairs first — a trailing-comma strip (`stripTrailingCommas` — string-aware, escape-correct, only commas directly before `}`/`]` outside string literals) and a bracket closure of a reply carrying at least one complete element whose final closers were dropped; the run memo is stamped `ParseQueueRepaired` when either fires — and then exactly one strict re-ask (`slim_parse_reask`, quoted wording pinned by tests, resumed in the parse round's own conversation so the model sees and corrects its previous reply); a still-unparseable second reply parks the run naming the failing stage.

Before that park, a parse round killed on the deliver contract gets one automatic transcription pass by the parsing AI — the tool-parse salvage (`slim.parser.model`, one `SlimParseSalvageActivity` call, never retried): the kill's captured stranded prose rides the same transcription prompt, the reply is validated by exactly the parse machinery, a recovered queue continues the pipeline with the run memo stamped `ParseSalvaged`, and a not-recovered kill parks exactly as the unarmed path would have. The salvage is fail-open by contract — an unconfigured, unreachable, or timed-out parsing seat parks the run — and the salvage is the parse stage's tool-parse seat alone. The reviewer stage arms its own separate no-delivery handling (a deliver-contract-killed review's captured prose rides the verdict parse → repair into a synthetic verdict, fail-open the same way), but no generalized auto-parse exists.

### Atomic loops: implement ↔ suite ↔ review, write-fenced

Each sub-task then runs its own implement ↔ review loop: the worker conversation chains across the run (progressive context) while every review round is a completely fresh reviewer session (no WORKER context leaks into REVIEW), the native suite runs every round as terminal ground truth (a red suite blocks approval — never self-confirmation), and a sub-task parks after `maxSlimStepRounds` (8) non-converging rounds, the counter resetting per sub-task. A red round's suite logs travel to the fix prompt; green logs stay out of the review prompt — the reviewer can run the suite itself, and a context-limited model should not carry a full green log it does not need.

The structural half of the fencing sits at the acceptance point: a sub-task is accepted only when the suite is green **and** the fresh reviewer approves, and at exactly that point a write-scope gate diffs the worktree against the sub-task's declared target files plus every earlier accepted sub-task's (plus the run's own allowed paths) — a diff that leaves the scope parks the run for the maintainer rather than stripping files silently. A red suite blocks first, whatever the diff touches; the gate is version-marker-gated like the other pipeline gates, so replays of older runs keep their recorded behavior.

A run's flow is fixed at start; `continue` resumes it under the same flow, keeping slim's per-round command and no-suite park on resume.

## Per-role provider overrides

Every slim round resolves to one of four roles, and each role can carry its own provider values — model, endpoint url, key, context window, and wire-level thinking toggle — independently of the serving `provider` section. The resolution is by round, not by flow position: the plan and re-plan rounds (session role `planner`) resolve as **planner**; the parse, step, and fix rounds (the coding model's rounds, session role `dev`) resolve as **dev**; every sub-task's review loop resolves as **reviewer**; and the last sub-task's review loop resolves as **final-reviewer** — that loop is the run's terminal review, and it is the only review whose worktree diff carries every earlier sub-task's accepted work, i.e. the cumulative diff of the whole plan (the motivating case: a larger window or a different brain for exactly that review, where shared-window runs get context-tight).

### Planner: slim.planner

The slim-plan step (session role `planner`, the `--skip-tool-check` round, its own conversation separate from the coding model's) consults `slim.planner` first: `url`/`key`/`model` under `slim.planner`, with `url`/`key` falling back to the serving `provider` values, and `key` may be omitted. An unset `slim.planner` means the planner inherits the serving `provider` values byte-identically — one model covering planner and coder, the collapse a configured `slim.planner` exists to break. The planner's output reaches the coding rounds only as prompt text (the approved plan rides the first slim-step prompt), never as shared session state.

### Dev: dev section

The coding model's rounds — parse, step, and fix (session role `dev`) — resolve the `dev` section (`url`/`key`/`model`/`context_tokens`/`disable_thinking`), each unset field falling back to the serving `provider` value. The planner stage never inherits this group: the coding model stages only coding rounds.

### Reviewer: provider.reviewer

Reviewer rounds (every sub-task's review loop) consult `provider.reviewer` first: `url`/`key`/`model` under `provider.reviewer`, with each unset field falling back to the serving `provider` value. An unset `provider.reviewer` group is byte-identical to serving-only behavior.

### Terminal review: slim.final_review

The terminal review (the last sub-task's review loop, session role `final-reviewer`) is gated by `slim.final_review` (`*bool`, default true): unset or `true` routes it through `provider.reviewer` → `provider` (serving); explicit `false` uses the serving `provider` values directly, with no reviewer override.

Each group is a minimal struct of three optional fields: `url`, `key`, `model`. Any subset is legal (model without url is the same-endpoint-different-brain split; a window alone resizes just that role's budget arithmetic). There is no per-role `context_tokens` or `disable_thinking` anymore — those live on the serving `provider` section only. "Serving value" means what the round stages today — for url/key/model the serving endpoint's. An all-unset set of groups stages every slim round byte-identically to the single-provider behavior — unset means unchanged, with no field introducing a default. Negative `context_tokens` fails the config load; nothing else is constrained.et means unchanged, with no field introducing a default. Negative `context_tokens` fails the config load; nothing else is constrained.

The values travel the env-only channel — `DAEDALUS_DEV_BASE_URL` / `DAEDALUS_DEV_API_KEY` / `DAEDALUS_DEV_MODEL` / `DAEDALUS_DEV_CONTEXT_TOKENS` / `DAEDALUS_DEV_THINKING`, `DAEDALUS_REVIEWER_CONTEXT_TOKENS`, and the `DAEDALUS_FINAL_REVIEWER_*` five — exported only when set (the absence is load-bearing), unset symmetrically, and scrubbed from the daemon spawn like every other provider-derived value. The jailed-round builder applies the resolved override onto the round env before any staging reads it (both wire families' endpoint/key/model vars plus `CLAUDE_CODE_MAX_CONTEXT_TOKENS`, the var pi's staged `ContextWindow`, aider's staged metadata, opencode's `limit.context`, and claude itself read), so a role's window changes only that role's clamp arithmetic. An endpoint or key override removes the relay vars (the slim tool relay and the metrics relay stage only the primary's upstream — a model-only or window-only override keeps them). The dev group keys on the implementing agent's rounds of any flow the worker serves (they share the one builder); slim is the deployment shape it is documented for.

```yaml
dev:
  model: qwen2.5-coder:7b
final_reviewer:
  model: qwen3:32b
  context_tokens: 131072
  disable_thinking: true
```

With this snippet the plan/parse/step/fix rounds request `qwen2.5-coder:7b` from the serving endpoint and keep the serving window; every sub-task review stages the reviewer chain unchanged (here: the serving values); the last sub-task's review loop requests `qwen3:32b` non-thinking with a 131072-token window, from the serving endpoint (no `final_reviewer.url`, so the reviewer/serving endpoint stands). Size role windows by the same pi clamp rule as the serving `context_tokens` — `contextWindow − prompt − 4096`, floored at 1 — with the terminal review's cumulative diff in mind.

## The input diet (`internal/shrink`)

Slim prompts pass through a pure three-pass composition — collapse structural noise, minify prose (backtick-split code spans, path/flag protection), trim extracts (keep-whitelist veto) — accepted only if the o200k_base token count strictly decreases **and** every reply-contract line survives (the `contractRe` markers: "reply with", "raw json", "no prose", and kin); anything else ships byte-identical. `shrink.Task` is deterministic (same input always re-shrinks to itself), which keeps prompts byte-stable across a chain's rounds. The gate (`slimInputGate`, `cmd/daedalus/pipeline.go`) is estimate-first: a raw `shrink.Estimate` over the `slim.max_input_tokens` ceiling refuses before any work — o200k `bytePairMerge` is O(n²) on one unbroken word (measured 4m01s on 512KB; the estimate-first guard bounds the worst admitted case to hundreds of milliseconds). It fires on both the run path and the continue path. The tiktoken BPE (`o200k_base.tiktoken`) is go:embedded and hash-checked against OpenAI's `expected_hash`, so no runtime download ever happens.

## The tool-call relay (`internal/toolrelay`)

Small coder models often emit tool calls as text — fenced JSON in the message content — which pi only executes in its native `tool_calls` form, so slim rounds would otherwise complete with zero file changes. When `slim.enabled`, `slim.parser.model` and the provider's serving `url` are all set, the worker boots a loopback reverse proxy (stdlib only) that buffers each `POST …/chat/completions`, reassembles the answer across SSE delta fragments, and — when it is exactly one JSON object naming a tool from the request's own `tools` list — asks the parser model (ollama structured output, `format` = the tool's own parameters schema, 60s bound) to normalize the arguments into a synthetic single-delta `tool_calls` stream. Everything else — prose, multi-block, unknown tool, parser failure, any non-200 — replays the upstream bytes verbatim (fail-open, no new workflow failure path), and every inspected response gets one structured worker-log line (lifted/passthrough + reason, tool name only). The relay's URL is staged into pi rounds via the env-only `DAEDALUS_TOOL_RELAY_URL` (symmetric unset + daemon-spawn scrub). The schema conformance holds on ollama and other format-honoring parser upstreams; an upstream that silently ignores `format` leaves arguments checked only as a JSON object.

### Relay rate cap (`max_requests_per_minute`)

A positive value paces the deployment's provider traffic through the same relay: pi rounds' chat-completions requests — agent and reviewer alike — forward only up to this many per sliding one-minute window, a request beyond the cap waiting inside the relay until the window frees. The point is a provider whose API tier rate-limits by request count: staying under the cap avoids the 429 quota-heartbeat crawl instead of absorbing it. Enforcement rides the relay's staging, so it covers exactly the rounds the relay serves (a `provider.reviewer` override bypasses it); Load rejects the key with any other agent or without a provider url, where it would be silently inert. Zero (unset) means unthrottled.

## Operating a slim deployment

The self-hosted readiness checklist:

- **Size `context_tokens` / `max_output_tokens` honestly** on the serving `provider` section — pi clamps its request to `contextWindow − prompt − 4096` (floored at 1), so a window that does not cover the bootstrap prompt plus reserve silently degrades rounds to 1-token replies that park much later as a parse error that looks like a model failure. The staged numbers are checkable before submitting — size for prompt + bootstrap + reserve + output budget.
- **Pi's request timeouts are staged, not ambient**: pi reads no timeout env var, so daedalus upserts both keys into the host's `~/.pi/agent/settings.json` (`retry.provider.timeoutMs` — the openai SDK's time-to-headers abort — and top-level `httpIdleTimeoutMs`, which feeds undici's dispatcher `headersTimeout`/`bodyTimeout`). At slow-model pace a legitimate long turn must survive both ceilings; a short ambient setting otherwise folds real rounds first.
- **Keys in the environment, never as disk literals** in config.yaml — a literal key lands in the file and every copy of it.
- **One decision model beside the chat model**: tev1-class decision models reject the OpenAI-compat chat paths and score `output_tokens: 0`, so they can never be the slim parser/serving model — `verdict_repair` points at them separately (Ollama serving tev1: `http://localhost:11434/v1`, model `tev1:latest`), on a separate server from the chat model so ollama never weight-swaps mid-round. See [MID.md](MID.md) for the repair contract.

## Prompt surface

Slim owns five embedded templates — `slim_plan` (prose plan), `slim_step` (implement a sub-task), `slim_fix` (fix round), `slim_parse` (transcribe the plan to the raw JSON array), `slim_parse_reask` (the single re-ask) — all written telegraphic per the slim diet, with wording pins in `internal/template` and `internal/workflows` tests. Project overrides follow the general `prompt` rules (see the README row): a `slim_parse` replacement must keep instructing the parse round to emit the raw `SlimSubtask` JSON array, while a `slim_plan` replacement carries no such contract — it is pure generation.

## History

| Date | Round | Outcome |
| --- | --- | --- |
| 2026-10-01 | Slim flow | The micro-stepped atomic loop: prose plan → parse → per-subtask implement↔review, config-gated reroute, `temperature` knob |
| 2026-10-02 | Tool-call relay (#16) | `internal/toolrelay` + `slim:` section reshape + `DAEDALUS_TOOL_RELAY_URL` staging |
| 2026-10-09 | Parse repair | Deterministic trailing-comma repair before the single AI re-ask; bug-policy prompt rework |
| 2026-10-10 | Slim diet (#27) | Telegraphic templates, `internal/shrink` o200k gate, embedded tiktoken, `max_input_tokens` estimate-first gate on run + continue |
| 2026-10-13 | Verdict repair (#30) | Marker-less review verdicts route through the `/v1/systemone` decision wire; `verdict_repair` required under slim (shared with mid — see [MID.md](MID.md)) |
| 2026-10-15 | Relay rate cap + pi timeouts (#32) | `max_requests_per_minute` sliding-window pacing in the relay; pi retry/idle timeout staging |
| 2026-10-15 | Slim prompt trim | Shrink diet applied to each round's final stdin prompt, not only the submit-time input (branch pending merge) |
| 2026-10-16 | Per-role provider overrides | `dev` / `provider.reviewer` / `slim.planner` / `slim.final_review` — per-round model/url/key staging with the provider.reviewer → serving chain; slim.final_review gates the terminal review (branch pending merge) |
| 2026-11-04 | Slim scope narrowing (#51) | Sub-task target-files contract — the parse rejects target-less subtasks, and the cumulative write-scope gate at acceptance parks a diff that leaves the declared scope instead of stripping |
| 2026-11-11 | Parse salvage (#58) | One parser-AI transcription pass on a deliver-contract-killed parse round (`ParseSalvaged` memo stamp) plus the bracket-closure repair (`ParseQueueRepaired`); parse ownership stays parse-only — no generalized auto-parse |
