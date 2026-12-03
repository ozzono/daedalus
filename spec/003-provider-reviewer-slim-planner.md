# Simplified provider config: provider.reviewer only; remove top-level reviewer/anthropic/openai/final_reviewer

## Context

Daedalus config currently has multiple provider surfaces: `provider:` (wire-agnostic preferred), legacy top-level `anthropic:`/`openai:` sections, top-level `reviewer:`/`dev:`/`final_reviewer:` role overrides, and a flat `slim.parser_model` string. This is redundant: four ways to set endpoint/key/model.

There is no way to scope a reviewer endpoint to the `provider:` section itself, and the slim planner has no dedicated endpoint — it inherits `dev:` (or serving) values.

## Decision

`provider:` becomes the single canonical model setting. All role overrides move nested under it or under `slim:`:

1. `provider.reviewer.{url, key, model}` — under `provider:`. Reviewer rounds consult this first. If only `model` is set, `url`/`key` fall back to `provider.url`/`provider.key`. Unset → serving `provider` values.

2. `slim.planner.{url, key, model}` — under `slim:`. The slim plan round (`slim-plan` step) consults this first. `url`/`key` fall back to `provider.url`/`provider.key`; `key` may be omitted. Unset → planner inherits `dev:` → serving.

3. `slim.parser.{url, key, model}` — under `slim:`, replaces flat `slim.parser_model`. Tool-relay lift normalization and parse-salvage activity consult this first. `url`/`key` fall back to `provider.url`/`provider.key`; `key` may be omitted. Unset → parser inherits `provider` serving url/key.

4. `slim.final_review: *bool` (default true). Replaces top-level `final_reviewer:`. Terminal review gate: true → terminal review uses `provider.reviewer` → serving chain; false → terminal review uses serving `provider` values directly.

Removed (config-shape breaking change; strict decode rejects unknown keys):
- Top-level `reviewer:`, `dev:`, `final_reviewer:` sections (`dev:` retained for now; reviewer/final_reviewer removed)
- Top-level `anthropic:` and `openai:` sections
- Flat `slim.parser_model` string

Fallback chains (per field):
- Reviewer: `provider.reviewer` → `provider` (serving)
- Planner: `slim.planner` → `provider` → serving
- Parser: `slim.parser` → `provider` → serving
- Terminal review: `slim.final_review=true` → `provider.reviewer` → serving; `false` → serving only

All fields additive: unset = ignored. No behavior change when absent.

## Before / after

### internal/config/config.go — Config

Before (relevant fields):
```go
type Config struct {
	Agent          string
	Anthropic      AnthropicConfig   `yaml:"anthropic"`
	OpenAI         OpenAIConfig      `yaml:"openai"`
	Provider       *ProviderConfig   `yaml:"provider"`
	Reviewer       RoleOverrideConfig `yaml:"reviewer"`
	FinalReviewer  RoleOverrideConfig `yaml:"final_reviewer"`
	Dev            RoleOverrideConfig `yaml:"dev"`
	Slim           SlimConfig         `yaml:"slim"`
	...
}
type SlimConfig struct {
	Enabled    bool   `yaml:"enabled"`
	ParserModel string `yaml:"parser_model"`
	...
}
```

After:
```go
type Config struct {
	Agent    string
	Provider *ProviderConfig `yaml:"provider"`
	Dev      RoleOverrideConfig `yaml:"dev"`
	Slim     SlimConfig         `yaml:"slim"`
	...
}
type ProviderConfig struct {
	Type   string `yaml:"type"`
	URL    string `yaml:"url"`
	Key    string `yaml:"key"`
	Model  string `yaml:"model"`
	...
	Reviewer ProviderReviewerConfig `yaml:"reviewer"`
}
type SlimConfig struct {
	Enabled    bool             `yaml:"enabled"`
	Parser     SlimParserConfig `yaml:"parser"`
	Planner    SlimPlannerConfig `yaml:"planner"`
	FinalReview *bool            `yaml:"final_review,omitempty"`
	...
}
type SlimParserConfig struct {
	URL   string `yaml:"url"`
	Key   string `yaml:"key"`
	Model string `yaml:"model"`
}
type SlimPlannerConfig struct {
	URL   string `yaml:"url"`
	Key   string `yaml:"key"`
	Model string `yaml:"model"`
}
type ProviderReviewerConfig struct {
	URL   string `yaml:"url"`
	Key   string `yaml:"key"`
	Model string `yaml:"model"`
}
```

### internal/config/config.go — Env vars

New exported names:
- `ProviderReviewerURLEnv = "DAEDALUS_PROVIDER_REVIEWER_BASE_URL"`
- `ProviderReviewerKeyEnv = "DAEDALUS_PROVIDER_REVIEWER_API_KEY"`
- `ProviderReviewerModelEnv = "DAEDALUS_PROVIDER_REVIEWER_MODEL"`
- `SlimPlannerURLEnv = "DAEDALUS_SLIM_PLANNER_BASE_URL"`
- `SlimPlannerKeyEnv = "DAEDALUS_SLIM_PLANNER_API_KEY"`
- `SlimPlannerModelEnv = "DAEDALUS_SLIM_PLANNER_MODEL"`
- `SlimParserURLEnv = "DAEDALUS_SLIM_PARSER_URL"`
- `SlimParserKeyEnv = "DAEDALUS_SLIM_PARSER_API_KEY"`
- `SlimParserModelEnv = "DAEDALUS_SLIM_PARSER_MODEL"`
- `SlimFinalReviewEnv = "DAEDALUS_SLIM_FINAL_REVIEW"`

Removed: `ReviewerURLEnv/KeyEnv/ModelEnv/ContextTokensEnv/ThinkingEnv`, `FinalReviewerURLEnv/KeyEnv/ModelEnv/ContextTokensEnv/ThinkingEnv`.

### internal/config/config.go — AgentEnv / RoleOverrideEnv

`AgentEnv()` exports from `provider:` section only, plus `ProviderReviewer*` and `SlimFinalReviewEnv` (only when set).
`RoleOverrideEnv()` exports only `Dev*` now; `Reviewer*`/`FinalReviewer*` removed.

New `plannerEnv(env, role)` in provider_failover.go applies `SlimPlanner*` to `RoleDev` rounds when `slim.enabled` (plan round only).

`reviewerEnv()` chain: `provider.reviewer` → serving (`provider`). For `RoleFinalReview`, `SlimFinalReviewEnv` gates: true/unset → reviewer chain applies; false → serving only.

## Open gaps

### Q1: Planner scope — plan round only, or all slim dev rounds?

Decided: A — plan round only (`slim-plan` step). Parse/step/fix keep inheriting `dev:` → serving.

### Q2: `provider.reviewer` struct shape — minimal {url,key,model}

Decided: A — minimal struct, no speculative fields.

### Q3: Fallback target for url/key — provider.url/provider.key

Decided: A — consistent across all three groups.

### Q4: `slim.final_review` type — `*bool`

Decided: A — nil=unset→true, explicit false=off.

## Execution-ready handoff

### Ordered implementation steps

1. `internal/config/config.go` — structs, fields, env consts, exports, UnmarshalYAML, render, validate; remove legacy sections.
2. `internal/activities/provider_failover.go` — reviewerEnv chain, plannerEnv, slim.final_review gate.
3. `cmd/daedalus/worker_run.go` — parser URL/Key/Model exports, SlimFinalReview export, toolrelay.Start call.
4. `internal/toolrelay/toolrelay.go` — parserURL/parserKey fields, Start signature, parserCall.
5. `internal/activities/slimparse.go` — read DAEDALUS_SLIM_PARSER_* with provider fallback.
6. `config-example.yaml` — document new sections; remove legacy sections.
7. `internal/config/example.go`, `cmd/daedalus/help.go`, `internal/workflows/slim.go`, `internal/toolrelay/toolrelay.go`, `SLIM.md` — update comments/references.
8. `internal/activities/provider_failover_test.go` — tests for new behavior; remove legacy tests.
9. `USAGE.md` — document new sections; remove legacy documentation.
10. daedalus-ctx skill — update provider/slim sections + env vars + spec reference.

### Verification commands

- `go build ./...`
- `go test ./internal/config/...`
- `go test ./internal/activities/...`
- `go test ./internal/toolrelay/...`
- `go test ./cmd/daedalus/...`
- `go test ./...`
