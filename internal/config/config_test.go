package config

import (
	_ "embed"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ozzono/daedalus/internal/provider"
)

// configSource is this package's own production source, embedded at
// build: the AgentEnv scan anchors on it, immune to both the process
// cwd and -trimpath (a runtime.Caller path is module-relative under
// trimpath and a cwd-relative read breaks outside the package dir).
//
//go:embed config.go
var configSource string

func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load(writeConfig(t, ""))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.Temporal.Host != DefaultTemporalHost {
		t.Errorf("Temporal.Host = %q, want %q", cfg.Temporal.Host, DefaultTemporalHost)
	}
	if cfg.Temporal.UIPort != DefaultTemporalUIPort {
		t.Errorf("Temporal.UIPort = %d, want %d", cfg.Temporal.UIPort, DefaultTemporalUIPort)
	}
	if got, want := cfg.UIURL(), "http://127.0.0.1:8233"; got != want {
		t.Errorf("UIURL() = %q, want %q", got, want)
	}
	if cfg.Anthropic.URL != "" {
		t.Errorf("Anthropic.URL = %q, want empty (unset means inherit the environment)", cfg.Anthropic.URL)
	}
	if cfg.OpenAI.URL != "" {
		t.Errorf("OpenAI.URL = %q, want empty (unset means inherit the environment)", cfg.OpenAI.URL)
	}
	if cfg.Temporal.TaskQueue != DefaultTaskQueue {
		t.Errorf("Temporal.TaskQueue = %q, want %q", cfg.Temporal.TaskQueue, DefaultTaskQueue)
	}
	if cfg.Agent != DefaultAgent {
		t.Errorf("Agent = %q, want %q", cfg.Agent, DefaultAgent)
	}
	if cfg.BranchPrefix != DefaultBranchPrefix {
		t.Errorf("BranchPrefix = %q, want %q", cfg.BranchPrefix, DefaultBranchPrefix)
	}
	if cfg.Anthropic.TimeoutMS != DefaultAnthropicTimeoutMS {
		t.Errorf("Anthropic.TimeoutMS = %d, want %d", cfg.Anthropic.TimeoutMS, DefaultAnthropicTimeoutMS)
	}
	if cfg.TestsTimeout == nil || *cfg.TestsTimeout != DefaultTestsTimeout {
		t.Errorf("TestsTimeout = %v, want %v", cfg.TestsTimeout, DefaultTestsTimeout)
	}
	if cfg.AgentRunTimeout == nil || *cfg.AgentRunTimeout != DefaultAgentRunTimeout {
		t.Errorf("AgentRunTimeout = %v, want %v", cfg.AgentRunTimeout, DefaultAgentRunTimeout)
	}
	if cfg.MaxConcurrentAgentRuns != DefaultMaxConcurrentAgentRuns {
		t.Errorf("MaxConcurrentAgentRuns = %d, want %d", cfg.MaxConcurrentAgentRuns, DefaultMaxConcurrentAgentRuns)
	}
	if cfg.MaxConcurrentTests != DefaultMaxConcurrentTests {
		t.Errorf("MaxConcurrentTests = %d, want %d", cfg.MaxConcurrentTests, DefaultMaxConcurrentTests)
	}
}

// TestLoadAgent pins the accepted agent values: every shipped agent loads,
// anything else is rejected with the available choices named.
func TestLoadAgent(t *testing.T) {
	for _, agent := range []string{"claude", "opencode", "pi", "aider", "codex"} {
		cfg, err := Load(writeConfig(t, "agent: "+agent+"\n"))
		if err != nil {
			t.Fatalf("Load(agent: %s): %v", agent, err)
		}
		if cfg.Agent != agent {
			t.Errorf("Agent = %q, want %q", cfg.Agent, agent)
		}
	}

	_, err := Load(writeConfig(t, "agent: cursor\n"))
	if err == nil || !strings.Contains(err.Error(), "unknown agent") {
		t.Fatalf("want unknown-agent error, got %v", err)
	}
}

// TestLoadTestsTimeout pins the tests_timeout parsing: duration strings
// load, and a negative value is rejected up front rather than silently
// becoming "no ceiling" downstream.
func TestLoadTestsTimeout(t *testing.T) {
	cfg, err := Load(writeConfig(t, "tests_timeout: 1h30m\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.TestsTimeout == nil || *cfg.TestsTimeout != 90*time.Minute {
		t.Errorf("TestsTimeout = %v, want 1h30m", cfg.TestsTimeout)
	}

	_, err = Load(writeConfig(t, "tests_timeout: -5m\n"))
	if err == nil || !strings.Contains(err.Error(), "tests_timeout") {
		t.Fatalf("want tests_timeout error, got %v", err)
	}
}

// TestLoadAgentRunTimeout pins the agent_run_timeout parsing: duration
// strings load, and a negative value is rejected up front rather than
// silently widening the ceiling downstream.
func TestLoadAgentRunTimeout(t *testing.T) {
	cfg, err := Load(writeConfig(t, "agent_run_timeout: 1h30m\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.AgentRunTimeout == nil || *cfg.AgentRunTimeout != 90*time.Minute {
		t.Errorf("AgentRunTimeout = %v, want 1h30m", cfg.AgentRunTimeout)
	}
	_, err = Load(writeConfig(t, "agent_run_timeout: -5m\n"))
	if err == nil || !strings.Contains(err.Error(), "agent_run_timeout") {
		t.Fatalf("want agent_run_timeout error, got %v", err)
	}
}

// TestLoadReviewTimeout pins the review_timeout parsing: duration strings
// load, unset falls back to the historical 15-minute reviewer ceiling, and
// a negative value is rejected up front rather than silently widening the
// ceiling downstream.
func TestLoadReviewTimeout(t *testing.T) {
	cfg, err := Load(writeConfig(t, "review_timeout: 25m\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.ReviewTimeout == nil || *cfg.ReviewTimeout != 25*time.Minute {
		t.Errorf("ReviewTimeout = %v, want 25m", cfg.ReviewTimeout)
	}
	if cfg, err := Load(writeConfig(t, "")); err != nil || cfg.ReviewTimeout == nil || *cfg.ReviewTimeout != DefaultReviewTimeout {
		t.Errorf("unset ReviewTimeout = %v (err %v), want %v", cfg.ReviewTimeout, err, DefaultReviewTimeout)
	}
	_, err = Load(writeConfig(t, "review_timeout: -5m\n"))
	if err == nil || !strings.Contains(err.Error(), "review_timeout") {
		t.Fatalf("want review_timeout error, got %v", err)
	}
}

// TestLoadCleanupTimeout pins the cleanup_timeout parsing: duration strings
// load, unset falls back to the default, and a negative value is rejected
// up front rather than silently widening the ceiling downstream.
func TestLoadCleanupTimeout(t *testing.T) {
	cfg, err := Load(writeConfig(t, "cleanup_timeout: 30m\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.CleanupTimeout == nil || *cfg.CleanupTimeout != 30*time.Minute {
		t.Errorf("CleanupTimeout = %v, want 30m", cfg.CleanupTimeout)
	}
	if cfg, err := Load(writeConfig(t, "")); err != nil || cfg.CleanupTimeout == nil || *cfg.CleanupTimeout != DefaultCleanupTimeout {
		t.Errorf("unset CleanupTimeout = %v (err %v), want %v", cfg.CleanupTimeout, err, DefaultCleanupTimeout)
	}
	_, err = Load(writeConfig(t, "cleanup_timeout: -1m\n"))
	if err == nil || !strings.Contains(err.Error(), "cleanup_timeout") {
		t.Fatalf("want cleanup_timeout error, got %v", err)
	}
}

// TestLoadZeroRoundTimeouts pins the explicit-0 resolution: "0s" — the only
// loadable spelling, since a bare 0 is an !!int scalar the decoder refuses
// for a duration field — resolves every round timeout to the
// UnlimitedTimeout sentinel, the ceiling standing in for "no ceiling"
// (Temporal rejects a zero StartToClose outright). An absent key keeps the
// default; that is pinned by the per-key unset cases above.
func TestLoadZeroRoundTimeouts(t *testing.T) {
	cfg, err := Load(writeConfig(t, "tests_timeout: 0s\nagent_run_timeout: 0s\nreview_timeout: 0s\ncleanup_timeout: 0s\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	for name, got := range map[string]*time.Duration{
		"tests_timeout": cfg.TestsTimeout, "agent_run_timeout": cfg.AgentRunTimeout,
		"review_timeout": cfg.ReviewTimeout, "cleanup_timeout": cfg.CleanupTimeout,
	} {
		if got == nil || *got != UnlimitedTimeout {
			t.Errorf("%s = %v, want the UnlimitedTimeout sentinel (an explicit 0s is unlimited)", name, got)
		}
	}

	if _, err := Load(writeConfig(t, "tests_timeout: 0\n")); err == nil {
		t.Error("Load(tests_timeout: 0) = nil error, want the !!int-into-duration refusal — \"0s\" is the only loadable unlimited spelling")
	}
}

// TestLoadMaxConcurrentAgentRuns pins the max_concurrent_agent_runs parsing:
// an explicit value loads, and a negative value is rejected up front rather
// than becoming a zero-capacity (permanently stuck) semaphore downstream.
func TestLoadMaxConcurrentAgentRuns(t *testing.T) {
	cfg, err := Load(writeConfig(t, "max_concurrent_agent_runs: 4\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.MaxConcurrentAgentRuns != 4 {
		t.Errorf("MaxConcurrentAgentRuns = %d, want 4", cfg.MaxConcurrentAgentRuns)
	}

	_, err = Load(writeConfig(t, "max_concurrent_agent_runs: -1\n"))
	if err == nil || !strings.Contains(err.Error(), "max_concurrent_agent_runs") {
		t.Fatalf("want max_concurrent_agent_runs error, got %v", err)
	}
}

// TestLoadSlimClampsAgentConcurrency pins slim mode's concurrency contract:
// slim.enabled: true forces max_concurrent_agent_runs to 1 — normalization
// is the single source, so the env export, the semaphore, and report's slot
// display all just see 1 — while max_concurrent_tests is untouched (native
// suites dial no LLM). Validation precedes the clamp, so an invalid
// negative max_concurrent_agent_runs still errors. The section also loads
// the relay's parser_model, and the historical top-level `slim: true`
// boolean still loads (it decodes into enabled — the README-documented
// migration for the 2026-10-02 reshape), so an upgrading operator's config
// keeps working while the strict decode still rejects a typo'd section key
// and a section-shaped value that is neither. The slim configs carry the
// verdict_repair section — required under slim mode, since the decision
// model classifying marker-less review verdicts is the recovery mechanism
// for slim's marker-less-exit generator.
func TestLoadSlimClampsAgentConcurrency(t *testing.T) {
	cfg, err := Load(writeConfig(t, "slim:\n  enabled: true\n  parser_model: qwen2.5-coder:3b-parser\nverdict_repair:\n  url: http://127.0.0.1:11434/v1\n  model: qwen2.5-coder:3b\nmax_concurrent_agent_runs: 4\nmax_concurrent_tests: 3\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.MaxConcurrentAgentRuns != 1 {
		t.Errorf("slim MaxConcurrentAgentRuns = %d, want 1", cfg.MaxConcurrentAgentRuns)
	}
	if cfg.MaxConcurrentTests != 3 {
		t.Errorf("slim MaxConcurrentTests = %d, want the explicit 3 (suites dial no LLM)", cfg.MaxConcurrentTests)
	}
	if cfg.Slim.ParserModel != "qwen2.5-coder:3b-parser" {
		t.Errorf("slim parser_model = %q, want the configured parser", cfg.Slim.ParserModel)
	}

	cfg, err = Load(writeConfig(t, "slim:\n  enabled: false\nmax_concurrent_agent_runs: 4\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.MaxConcurrentAgentRuns != 4 {
		t.Errorf("non-slim MaxConcurrentAgentRuns = %d, want 4", cfg.MaxConcurrentAgentRuns)
	}

	_, err = Load(writeConfig(t, "slim:\n  enabled: true\nmax_concurrent_agent_runs: -1\n"))
	if err == nil || !strings.Contains(err.Error(), "max_concurrent_agent_runs") {
		t.Fatalf("want max_concurrent_agent_runs error under slim, got %v", err)
	}

	// The legacy top-level boolean spelling loads — it decodes into
	// enabled, so an un-migrated config clamps exactly like the section
	// shape instead of failing with a struct-name decode error.
	cfg, err = Load(writeConfig(t, "slim: true\nverdict_repair:\n  url: http://127.0.0.1:11434/v1\n  model: qwen2.5-coder:3b\nmax_concurrent_agent_runs: 4\n"))
	if err != nil {
		t.Fatalf("Load(legacy slim: true): %v", err)
	}
	if !cfg.Slim.Enabled || cfg.MaxConcurrentAgentRuns != 1 {
		t.Errorf("legacy slim: true = enabled %v, %d runs; want enabled with the clamp to 1", cfg.Slim.Enabled, cfg.MaxConcurrentAgentRuns)
	}
	cfg, err = Load(writeConfig(t, "slim: false\nmax_concurrent_agent_runs: 4\n"))
	if err != nil {
		t.Fatalf("Load(legacy slim: false): %v", err)
	}
	if cfg.Slim.Enabled || cfg.MaxConcurrentAgentRuns != 4 {
		t.Errorf("legacy slim: false = enabled %v, %d runs; want disabled and untouched", cfg.Slim.Enabled, cfg.MaxConcurrentAgentRuns)
	}

	// KnownFields strictness does not reach through a custom unmarshaler,
	// so a typo'd section key must still fail the load — the migration
	// must not reopen the silent-typo hole.
	_, err = Load(writeConfig(t, "slim:\n  enabld: true\n"))
	if err == nil || !strings.Contains(err.Error(), "field enabld not found") {
		t.Errorf("Load(typo'd slim key) error = %v, want the field-not-found rejection", err)
	}

	// A value that is neither the legacy scalar nor a mapping is still a
	// decode error, not a zero-value section.
	_, err = Load(writeConfig(t, "slim:\n  - true\n"))
	if err == nil || !strings.Contains(err.Error(), "cannot unmarshal !!seq into config.SlimConfig") {
		t.Errorf("Load(slim as a sequence) error = %v, want the shape rejection", err)
	}
}

// TestLoadSlimMaxInputTokens pins the slim input gate's ceiling: absent or
// zero resolves to DefaultSlimMaxInputTokens, an explicit value loads
// verbatim, a negative value fails the load up front, and the strict decode
// still rejects a typo'd key. The shipped example documents the default
// itself, so the two cannot drift apart silently.
func TestLoadSlimMaxInputTokens(t *testing.T) {
	if DefaultSlimMaxInputTokens != 4098 {
		t.Errorf("DefaultSlimMaxInputTokens = %d, want the documented 4098 (just over a 4096-token prompt budget)", DefaultSlimMaxInputTokens)
	}

	cfg, err := Load(writeConfig(t, ""))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Slim.MaxInputTokens != 0 {
		t.Errorf("slim MaxInputTokens = %d, want 0 (the key is unset)", cfg.Slim.MaxInputTokens)
	}
	if got := cfg.Slim.MaxInputTokensOrDefault(); got != DefaultSlimMaxInputTokens {
		t.Errorf("MaxInputTokensOrDefault() = %d, want %d", got, DefaultSlimMaxInputTokens)
	}

	cfg, err = Load(writeConfig(t, "slim:\n  max_input_tokens: 8192\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Slim.MaxInputTokens != 8192 || cfg.Slim.MaxInputTokensOrDefault() != 8192 {
		t.Errorf("slim MaxInputTokens = %d (OrDefault %d), want the explicit 8192", cfg.Slim.MaxInputTokens, cfg.Slim.MaxInputTokensOrDefault())
	}

	cfg, err = Load(writeConfig(t, "slim:\n  max_input_tokens: 0\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.Slim.MaxInputTokensOrDefault(); got != DefaultSlimMaxInputTokens {
		t.Errorf("MaxInputTokensOrDefault() with an explicit 0 = %d, want %d", got, DefaultSlimMaxInputTokens)
	}

	_, err = Load(writeConfig(t, "slim:\n  max_input_tokens: -1\n"))
	if err == nil || !strings.Contains(err.Error(), "slim.max_input_tokens") || !strings.Contains(err.Error(), "must not be negative") {
		t.Errorf("Load(negative max_input_tokens) error = %v, want the slim.max_input_tokens rejection", err)
	}

	_, err = Load(writeConfig(t, "slim:\n  max_input_token: 5\n"))
	if err == nil || !strings.Contains(err.Error(), "field max_input_token not found") {
		t.Errorf("Load(typo'd max_input_token) error = %v, want the field-not-found rejection", err)
	}

	path := filepath.Join(t.TempDir(), "config-example.yaml")
	if err := os.WriteFile(path, []byte(ExampleYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err = Load(path)
	if err != nil {
		t.Fatalf("Load(ExampleYAML): %v", err)
	}
	if cfg.Slim.MaxInputTokens != DefaultSlimMaxInputTokens {
		t.Errorf("ExampleYAML slim.max_input_tokens = %d, want the documented default %d", cfg.Slim.MaxInputTokens, DefaultSlimMaxInputTokens)
	}
}

// TestLoadSlimParseSalvageTimeout pins the parse-salvage ceiling end to
// end: unset resolves to DefaultSlimParseSalvageTimeout (both the
// Load-applied default and the raw section's OrDefault), an explicit value
// loads verbatim, an explicit 0s resolves to the UnlimitedTimeout sentinel
// on both paths (the round-timeout precedent), a negative value fails the
// load naming the key, and the strict decode still rejects a typo'd key.
// The disable_plan_review opt-out decodes as its *bool verbatim — nil (the
// key absent), true, and false all carry through Load untouched.
func TestLoadSlimParseSalvageTimeout(t *testing.T) {
	if DefaultSlimParseSalvageTimeout != 30*time.Minute {
		t.Errorf("DefaultSlimParseSalvageTimeout = %d, want the documented 30m", DefaultSlimParseSalvageTimeout)
	}

	cfg, err := Load(writeConfig(t, ""))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Slim.SlimParseSalvageTimeout == nil || *cfg.Slim.SlimParseSalvageTimeout != DefaultSlimParseSalvageTimeout {
		t.Errorf("slim SlimParseSalvageTimeout = %v, want the Load-applied default %v", cfg.Slim.SlimParseSalvageTimeout, DefaultSlimParseSalvageTimeout)
	}
	if got := cfg.Slim.SlimParseSalvageTimeoutOrDefault(); got != DefaultSlimParseSalvageTimeout {
		t.Errorf("SlimParseSalvageTimeoutOrDefault() = %v, want %v", got, DefaultSlimParseSalvageTimeout)
	}
	// A raw, defaults-unapplied section resolves the same way — the helper
	// is the seam runstart and the CLI read.
	if got := (SlimConfig{}).SlimParseSalvageTimeoutOrDefault(); got != DefaultSlimParseSalvageTimeout {
		t.Errorf("SlimConfig{}.SlimParseSalvageTimeoutOrDefault() = %v, want the default", got)
	}
	if cfg.Slim.DisablePlanReview != nil {
		t.Errorf("slim DisablePlanReview = %v, want nil (the key absent keeps the review)", *cfg.Slim.DisablePlanReview)
	}

	cfg, err = Load(writeConfig(t, "slim:\n  parse_salvage_timeout: 45m\n  disable_plan_review: true\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Slim.SlimParseSalvageTimeout == nil || *cfg.Slim.SlimParseSalvageTimeout != 45*time.Minute {
		t.Errorf("slim SlimParseSalvageTimeout = %v, want the explicit 45m", cfg.Slim.SlimParseSalvageTimeout)
	}
	if cfg.Slim.DisablePlanReview == nil || !*cfg.Slim.DisablePlanReview {
		t.Errorf("slim DisablePlanReview = %v, want true", cfg.Slim.DisablePlanReview)
	}

	// An explicit 0s is the unlimited sentinel, on the Load path...
	cfg, err = Load(writeConfig(t, "slim:\n  parse_salvage_timeout: 0s\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Slim.SlimParseSalvageTimeout == nil || *cfg.Slim.SlimParseSalvageTimeout != UnlimitedTimeout {
		t.Errorf("slim SlimParseSalvageTimeout = %v, want the UnlimitedTimeout sentinel", cfg.Slim.SlimParseSalvageTimeout)
	}
	// ...and on the raw section's OrDefault, whose 0-resolution the
	// defaults-unapplied caller relies on.
	zero := 0 * time.Second
	if got := (SlimConfig{SlimParseSalvageTimeout: &zero}).SlimParseSalvageTimeoutOrDefault(); got != UnlimitedTimeout {
		t.Errorf("SlimParseSalvageTimeoutOrDefault() with an explicit 0 = %v, want the UnlimitedTimeout sentinel", got)
	}
	if got := (SlimConfig{SlimParseSalvageTimeout: &zero}).SlimParseSalvageTimeoutOrDefault(); got != cfg.Slim.SlimParseSalvageTimeoutOrDefault() {
		t.Errorf("raw-section OrDefault = %v, want Load's resolution %v", got, cfg.Slim.SlimParseSalvageTimeoutOrDefault())
	}

	// An explicit false is not nil: it states the review stays on.
	cfg, err = Load(writeConfig(t, "slim:\n  disable_plan_review: false\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Slim.DisablePlanReview == nil || *cfg.Slim.DisablePlanReview {
		t.Errorf("slim DisablePlanReview = %v, want an explicit false", cfg.Slim.DisablePlanReview)
	}

	_, err = Load(writeConfig(t, "slim:\n  parse_salvage_timeout: -1s\n"))
	if err == nil || !strings.Contains(err.Error(), "slim.parse_salvage_timeout") || !strings.Contains(err.Error(), "must not be negative") {
		t.Errorf("Load(negative parse_salvage_timeout) error = %v, want the slim.parse_salvage_timeout rejection", err)
	}

	_, err = Load(writeConfig(t, "slim:\n  parse_salvage_timeot: 5m\n"))
	if err == nil || !strings.Contains(err.Error(), "field parse_salvage_timeot not found") {
		t.Errorf("Load(typo'd parse_salvage_timeot) error = %v, want the field-not-found rejection", err)
	}

	_, err = Load(writeConfig(t, "slim:\n  disable_plan_revew: true\n"))
	if err == nil || !strings.Contains(err.Error(), "field disable_plan_revew not found") {
		t.Errorf("Load(typo'd disable_plan_revew) error = %v, want the field-not-found rejection", err)
	}
}

// TestLoadSlimSamplerKnobs pins the slim sampler knob surface end to end.
// SlimSamplerNames is the hands `--sampler` schema verbatim — the single
// list the strict unmarshal, SamplerArgs, and the jailed-round builder's
// stage-time check all answer to — so the pin names its entries exactly.
// The strict decode admits every listed key and rejects a typo'd or
// mistyped one; SamplerArgs renders the set knobs as `k=v` tokens in the
// list's order regardless of the file's key order, an unset knob
// contributes nothing (absence is the don't-send default — pointer
// semantics, so an explicit 0 is a real value, never the sentinel),
// floats render as plain decimal scalars ('f'-formatted, never the
// exponent literal a `--sampler` token cannot carry), value ranges stay
// the serving stack's business (a negative loads), and a non-finite
// float fails the load: NaN/Inf cannot travel as a plain scalar token
// and the stage would hand hands a flag it refuses at launch, failing
// every round instead of the config. The render contract matches: a set
// knob renders, an unset one renders absent (never null), and the render
// round-trips byte for byte with its SamplerArgs intact.
func TestLoadSlimSamplerKnobs(t *testing.T) {
	wantNames := []string{
		"temperature", "top_p", "top_k", "min_p", "seed",
		"frequency_penalty", "presence_penalty", "repetition_penalty",
		"repetition_context_size", "no_repeat_ngram_size", "ngram_window",
		"xtc_probability", "xtc_threshold",
	}
	if !slices.Equal(SlimSamplerNames(), wantNames) {
		t.Errorf("SlimSamplerNames() = %v, want the hands --sampler schema verbatim %v", SlimSamplerNames(), wantNames)
	}

	// The full surface loads through strict decode and renders in the
	// name list's order — deliberately scrambled in the file, with every
	// value distinct so a field/token cross-wiring shows up in the tokens.
	cfg, err := Load(writeConfig(t, "slim:\n"+
		"  xtc_threshold: 0.9\n  temperature: 0.7\n  no_repeat_ngram_size: 20\n"+
		"  top_p: 0.95\n  seed: 12345\n  repetition_context_size: 512\n"+
		"  top_k: 40\n  ngram_window: 8\n  min_p: 0.05\n"+
		"  frequency_penalty: -0.5\n  xtc_probability: 0.1\n"+
		"  presence_penalty: 0.25\n  repetition_penalty: 1.05\n"))
	if err != nil {
		t.Fatalf("Load(all sampler knobs): %v", err)
	}
	if *cfg.Slim.Temperature != 0.7 || *cfg.Slim.TopK != 40 || *cfg.Slim.XTCThreshold != 0.9 || *cfg.Slim.Seed != 12345 {
		t.Errorf("slim knob decode crossed wires: temperature %v top_k %v xtc_threshold %v seed %v",
			cfg.Slim.Temperature, cfg.Slim.TopK, cfg.Slim.XTCThreshold, cfg.Slim.Seed)
	}
	wantArgs := []string{
		"temperature=0.7", "top_p=0.95", "top_k=40", "min_p=0.05", "seed=12345",
		"frequency_penalty=-0.5", "presence_penalty=0.25", "repetition_penalty=1.05",
		"repetition_context_size=512", "no_repeat_ngram_size=20", "ngram_window=8",
		"xtc_probability=0.1", "xtc_threshold=0.9",
	}
	if got := cfg.Slim.SamplerArgs(); !slices.Equal(got, wantArgs) {
		t.Errorf("SamplerArgs(all knobs) = %v, want the name-list order %v", got, wantArgs)
	}

	// A subset renders only its set knobs, still in list order — the
	// worker exports whatever this renders, so the order is the argv
	// order the round receives.
	cfg, err = Load(writeConfig(t, "slim:\n  repetition_penalty: 1.05\n  temperature: 0.7\n"))
	if err != nil {
		t.Fatalf("Load(sampler subset): %v", err)
	}
	if got := cfg.Slim.SamplerArgs(); !slices.Equal(got, []string{"temperature=0.7", "repetition_penalty=1.05"}) {
		t.Errorf("SamplerArgs(subset) = %v, want list order with the unset knobs absent", got)
	}

	// Nothing set renders nothing — SamplerArgs renders only what the
	// section itself sets; the slim defaults arm in ResolvedSampler, not
	// here. (Slim enabled needs its verdict_repair decision model, like
	// every slim-enabled load here.)
	cfg, err = Load(writeConfig(t, "slim:\n  enabled: true\nverdict_repair:\n  url: http://127.0.0.1:11434/v1\n  model: qwen2.5-coder:3b\n"))
	if err != nil {
		t.Fatalf("Load(slim without knobs): %v", err)
	}
	if got := cfg.Slim.SamplerArgs(); len(got) != 0 {
		t.Errorf("SamplerArgs(no knobs) = %v, want empty", got)
	}

	// Pointer semantics: an explicit 0 is a meaningful value (several
	// dials turn off at 0), never the don't-send sentinel; a negative is
	// legal — ranges are the serving stack's business, so no range rule
	// here — and an integral float renders without a trailing .0.
	cfg, err = Load(writeConfig(t, "slim:\n  temperature: 0\n  seed: -1\n  frequency_penalty: -0.5\n"))
	if err != nil {
		t.Fatalf("Load(zero/negative knobs): %v", err)
	}
	if got := cfg.Slim.SamplerArgs(); !slices.Equal(got, []string{"temperature=0", "seed=-1", "frequency_penalty=-0.5"}) {
		t.Errorf("SamplerArgs(zero/negative) = %v, want the explicit values verbatim", got)
	}

	// Floats render 'f'-formatted: a token is always a plain decimal
	// scalar, never an exponent literal.
	cfg, err = Load(writeConfig(t, "slim:\n  min_p: 0.0000001\n"))
	if err != nil {
		t.Fatalf("Load(small float knob): %v", err)
	}
	if got := cfg.Slim.SamplerArgs(); !slices.Equal(got, []string{"min_p=0.0000001"}) {
		t.Errorf("SamplerArgs(small float) = %v, want the plain decimal token", got)
	}

	// A non-finite float fails the load, naming the knob.
	for _, name := range []string{
		"temperature", "top_p", "min_p", "frequency_penalty",
		"presence_penalty", "repetition_penalty", "xtc_probability", "xtc_threshold",
	} {
		for _, lit := range []string{".nan", ".inf", "-.inf"} {
			_, err := Load(writeConfig(t, "slim:\n  "+name+": "+lit+"\n"))
			if err == nil || !strings.Contains(err.Error(), "slim."+name) || !strings.Contains(err.Error(), "finite") {
				t.Errorf("Load(slim.%s: %s) err = %v, want the slim.%s finite rejection", name, lit, err, name)
			}
		}
	}

	// The strict decode still governs the new keys: a typo'd knob is the
	// field-not-found rejection, a mistyped value the decode error.
	_, err = Load(writeConfig(t, "slim:\n  xtc_probablity: 0.5\n"))
	if err == nil || !strings.Contains(err.Error(), "field xtc_probablity not found") {
		t.Errorf("Load(typo'd sampler knob) err = %v, want the field-not-found rejection", err)
	}
	if _, err := Load(writeConfig(t, "slim:\n  top_k: not-an-int\n")); err == nil || !strings.Contains(err.Error(), "cannot unmarshal") {
		t.Errorf("Load(mistyped top_k) err = %v, want a decode error failing the load", err)
	}

	// The render prints a set knob and leaves an unset one absent —
	// `key: null` is a shape no config line means — and the render
	// round-trips byte for byte with its SamplerArgs intact.
	raw, err := LoadRaw(writeConfig(t, "slim:\n  temperature: 0.7\n  min_p: 0.05\n"))
	if err != nil {
		t.Fatalf("LoadRaw: %v", err)
	}
	out, err := raw.RenderYAML()
	if err != nil {
		t.Fatalf("RenderYAML: %v", err)
	}
	for _, want := range []string{"temperature: 0.7", "min_p: 0.05"} {
		if !strings.Contains(out, want) {
			t.Errorf("RenderYAML output is missing %q:\n%s", want, out)
		}
	}
	for _, leaked := range []string{"xtc_probability", "seed", ": null"} {
		if strings.Contains(out, leaked) {
			t.Errorf("RenderYAML printed the unset sampler knob marker %q — an absent knob renders absent:\n%s", leaked, out)
		}
	}
	back, err := LoadRaw(writeConfig(t, out))
	if err != nil {
		t.Fatalf("parse RenderYAML output: %v\n%s", err, out)
	}
	roundTrip, err := back.RenderYAML()
	if err != nil {
		t.Fatalf("RenderYAML round-trip: %v", err)
	}
	if roundTrip != out {
		t.Errorf("RenderYAML round-trip =\n%s\nwant\n%s", roundTrip, out)
	}
	reloaded, err := Load(writeConfig(t, out))
	if err != nil {
		t.Fatalf("Load(render output): %v\n%s", err, out)
	}
	if got := reloaded.Slim.SamplerArgs(); !slices.Equal(got, []string{"temperature=0.7", "min_p=0.05"}) {
		t.Errorf("SamplerArgs(render output) = %v, want the set knobs through the round-trip", got)
	}
}

// TestSlimResolvedSampler pins the slim sampler resolution — the set the
// worker installs at startup and the jailed-round builder stages as
// `--sampler` flags: slim.enabled alone arms the four slim-default
// anti-loop knobs, so a config naming no sampler field at all still
// stages temperature=0.7, min_p=0.05, repetition_penalty=1.1, and
// no_repeat_ngram_size=20 (in staging order); a set knob overrides its
// default per knob with no opt-out; a knob with neither a default nor a
// config value stays unset and stages no flag; and a disabled section
// resolves to the zero value whatever its sampler fields say — a non-slim
// worker stages nothing. Tokens are pinned through SamplerArgs verbatim:
// that string list is exactly what the jailed-round builder renders one
// `--sampler` flag apiece, so a drifted constant fails here before any
// serving stack sees it.
func TestSlimResolvedSampler(t *testing.T) {
	// Acceptance case 1, loaded through the strict decode: a slim-enabled
	// config with no sampler fields arms exactly the four defaults. (A
	// slim-enabled load needs the verdict_repair decision model, like
	// every slim-enabled load here.)
	cfg, err := Load(writeConfig(t, "slim:\n  enabled: true\nverdict_repair:\n  url: http://127.0.0.1:11434/v1\n  model: qwen2.5-coder:3b\n"))
	if err != nil {
		t.Fatalf("Load(slim without sampler fields): %v", err)
	}
	want := []string{
		"temperature=0.7",
		"min_p=0.05",
		"repetition_penalty=1.1",
		"no_repeat_ngram_size=20",
	}
	if got := cfg.Slim.ResolvedSampler().SamplerArgs(); !slices.Equal(got, want) {
		t.Errorf("ResolvedSampler(no sampler fields).SamplerArgs() = %v, want the slim-default prevention set %v", got, want)
	}

	// Acceptance case 2: a set knob overrides its default per knob and a
	// defaultless knob stages only when set — temperature drops to 0.6,
	// the other three defaults stand, and xtc_probability joins.
	cfg, err = Load(writeConfig(t, "slim:\n  enabled: true\n  temperature: 0.6\n  xtc_probability: 0.1\nverdict_repair:\n  url: http://127.0.0.1:11434/v1\n  model: qwen2.5-coder:3b\n"))
	if err != nil {
		t.Fatalf("Load(slim with override): %v", err)
	}
	want = []string{
		"temperature=0.6",
		"min_p=0.05",
		"repetition_penalty=1.1",
		"no_repeat_ngram_size=20",
		"xtc_probability=0.1",
	}
	if got := cfg.Slim.ResolvedSampler().SamplerArgs(); !slices.Equal(got, want) {
		t.Errorf("ResolvedSampler(override).SamplerArgs() = %v, want the override under the standing defaults %v", got, want)
	}

	// The defaultless knobs stay unsent: resolution fills only the four
	// dials that have a default — top_p, seed, and xtc_threshold remain
	// nil on the resolved set, out of the argv and out of the request body.
	resolved := SlimConfig{Enabled: true}.ResolvedSampler()
	if resolved.TopP != nil || resolved.Seed != nil || resolved.XTCThreshold != nil {
		t.Errorf("resolved set filled a defaultless knob: top_p %v seed %v xtc_threshold %v, want them nil", resolved.TopP, resolved.Seed, resolved.XTCThreshold)
	}

	// Pointer semantics meet the defaults: an explicit 0 is an override
	// (several dials turn off at 0), never the don't-send sentinel —
	// resolution keeps it instead of filling the default over it.
	zero := 0.0
	got := SlimConfig{Enabled: true, Temperature: &zero}.ResolvedSampler().SamplerArgs()
	if !slices.Equal(got, []string{
		"temperature=0",
		"min_p=0.05",
		"repetition_penalty=1.1",
		"no_repeat_ngram_size=20",
	}) {
		t.Errorf("ResolvedSampler(explicit 0) = %v, want the explicit 0 kept under the standing defaults", got)
	}

	// A disabled section resolves to the zero value whatever its sampler
	// fields say — slim.enabled alone is the switch, so a non-slim worker
	// installs nothing and stages no flags even with knobs configured.
	temp := 0.9
	if got := (SlimConfig{Temperature: &temp}).ResolvedSampler(); got != (SlimConfig{}) {
		t.Errorf("ResolvedSampler(slim-disabled) = %+v, want the zero value — staging nothing", got)
	}
}

// TestLoadThinkingDisabled pins the thinking toggle's pointer semantics: an
// absent key and an explicit true both mean pi follows its host default;
// only an explicit false disables thinking on jailed pi rounds.
func TestLoadThinkingDisabled(t *testing.T) {
	for _, c := range []struct {
		name string
		yaml string
		want bool
	}{
		{"absent", "", false},
		{"explicit true", "thinking: true\n", false},
		{"explicit false", "thinking: false\n", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg, err := Load(writeConfig(t, c.yaml))
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if got := cfg.ThinkingDisabled(); got != c.want {
				t.Errorf("ThinkingDisabled() = %v (Thinking = %v), want %v", got, cfg.Thinking, c.want)
			}
		})
	}
}

// TestLoadMaxConcurrentTests pins the max_concurrent_tests parsing: an
// explicit value loads, and a negative value is rejected up front rather
// than becoming a zero-capacity (permanently stuck) semaphore downstream.
func TestLoadMaxConcurrentTests(t *testing.T) {
	cfg, err := Load(writeConfig(t, "max_concurrent_tests: 3\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.MaxConcurrentTests != 3 {
		t.Errorf("MaxConcurrentTests = %d, want 3", cfg.MaxConcurrentTests)
	}

	_, err = Load(writeConfig(t, "max_concurrent_tests: -1\n"))
	if err == nil || !strings.Contains(err.Error(), "max_concurrent_tests") {
		t.Fatalf("want max_concurrent_tests error, got %v", err)
	}
}

// TestLoadRejectsReservedTestQueue pins the namespace split: temporal.task_queue
// rejects the shared test queue's name — a main worker polling it would
// receive suite tasks it cannot run, while the test worker holds no
// workflows.
func TestLoadRejectsReservedTestQueue(t *testing.T) {
	_, err := Load(writeConfig(t, "temporal:\n  task_queue: test\n"))
	if err == nil || !strings.Contains(err.Error(), "reserved") {
		t.Fatalf("want reserved-queue error, got %v", err)
	}
	// Any other queue name is fine, including ones merely containing "test".
	if _, err := Load(writeConfig(t, "temporal:\n  task_queue: testflight\n")); err != nil {
		t.Errorf("Load(task_queue: testflight): %v, want accepted", err)
	}
}

func TestLoadOverrides(t *testing.T) {
	cfg, err := Load(writeConfig(t, `
temporal:
  host: temporal.example:7234
  ui_port: 9999
  task_queue: myapp
anthropic:
  url: https://proxy.example
  key: sk-ant-test
  model: claude-opus-5
  heartbeat_model: claude-haiku-test
  timeout_ms: 60000
openai:
  url: https://oa.example/v1
  key: sk-oa-test
  model: gpt-test
fallback:
  enabled: true
  url: https://backup.example
  key: sk-backup-test
  model: glm-backup
  heartbeat_model: glm-backup-air
tests_timeout: 45m
agent_run_timeout: 30m
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.Temporal.Host != "temporal.example:7234" {
		t.Errorf("Temporal.Host = %q, want temporal.example:7234", cfg.Temporal.Host)
	}
	if cfg.Temporal.UIPort != 9999 {
		t.Errorf("Temporal.UIPort = %d, want 9999", cfg.Temporal.UIPort)
	}
	if cfg.Temporal.TaskQueue != "myapp" {
		t.Errorf("Temporal.TaskQueue = %q, want myapp", cfg.Temporal.TaskQueue)
	}
	if got, want := cfg.UIURL(), "http://127.0.0.1:9999"; got != want {
		t.Errorf("UIURL() = %q, want %q", got, want)
	}
	if cfg.Anthropic.Model != "claude-opus-5" {
		t.Errorf("Anthropic.Model = %q, want claude-opus-5", cfg.Anthropic.Model)
	}
	if cfg.Anthropic.TimeoutMS != 60000 {
		t.Errorf("Anthropic.TimeoutMS = %d, want 60000", cfg.Anthropic.TimeoutMS)
	}
	if cfg.OpenAI.Model != "gpt-test" {
		t.Errorf("OpenAI.Model = %q, want gpt-test", cfg.OpenAI.Model)
	}
	if cfg.TestsTimeout == nil || *cfg.TestsTimeout != 45*time.Minute {
		t.Errorf("TestsTimeout = %v, want 45m", cfg.TestsTimeout)
	}
	if cfg.AgentRunTimeout == nil || *cfg.AgentRunTimeout != 30*time.Minute {
		t.Errorf("AgentRunTimeout = %v, want 30m", cfg.AgentRunTimeout)
	}

	env := cfg.AgentEnv()
	// OPENAI_API_BASE carries the same value as OPENAI_BASE_URL (litellm
	// versions disagree on which var they honor), and API_TIMEOUT_MS comes
	// after the openai block: with openai.url set but no openai
	// timeout_ms, the anthropic ceiling still applies.
	want := []string{
		"ANTHROPIC_BASE_URL=https://proxy.example",
		"ANTHROPIC_API_KEY=sk-ant-test",
		"ANTHROPIC_MODEL=claude-opus-5",
		"ANTHROPIC_DEFAULT_HAIKU_MODEL=claude-haiku-test",
		"OPENAI_BASE_URL=https://oa.example/v1",
		"OPENAI_API_KEY=sk-oa-test",
		"OPENAI_MODEL=gpt-test",
		"OPENAI_API_BASE=https://oa.example/v1",
		"API_TIMEOUT_MS=60000",
		"DAEDALUS_FALLBACK_BASE_URL=https://backup.example",
		"DAEDALUS_FALLBACK_API_KEY=sk-backup-test",
		"DAEDALUS_FALLBACK_MODEL=glm-backup",
		"DAEDALUS_FALLBACK_HEARTBEAT_MODEL=glm-backup-air",
	}
	if !slices.Equal(env, want) {
		t.Errorf("AgentEnv() = %v, want %v", env, want)
	}
	if !cfg.Fallback.Active() {
		t.Error("Fallback.Active() = false, want true for enabled fallback")
	}
}

// TestFallbackInactiveOmitted pins that a disabled or absent fallback
// contributes nothing to AgentEnv — the worker only arms failover when the
// config explicitly enables it.
func TestFallbackInactiveOmitted(t *testing.T) {
	for name, doc := range map[string]string{
		"absent":   "",
		"disabled": "fallback:\n  enabled: false\n  url: https://backup.example\n  key: k\n  model: m\n",
	} {
		cfg, err := Load(writeConfig(t, doc))
		if err != nil {
			t.Fatalf("%s: Load: %v", name, err)
		}
		if cfg.Fallback.Active() {
			t.Errorf("%s: Fallback.Active() = true, want false", name)
		}
		for _, kv := range cfg.AgentEnv() {
			if strings.HasPrefix(kv, "DAEDALUS_FALLBACK_") {
				t.Errorf("%s: AgentEnv() leaked %q from inactive fallback", name, kv)
			}
		}
	}
}

// TestManagedWiresEnrollment pins the enrollment read off the resolved
// provider channels: a legacy section's managed_key lands on its own wire,
// the provider section's lands on the channel its type selects, a set
// provider value beats the legacy one per the per-field merge (and an unset
// provider field falls through to the legacy value), and a config that
// enrolls nothing reads empty — every consumer then keeps the unmanaged
// behavior byte-identically.
func TestManagedWiresEnrollment(t *testing.T) {
	t.Run("the legacy sections enroll their own wires", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "anthropic:\n  managed_key: pool\nopenai:\n  managed_key: team-b\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		want := map[string]string{"anthropic": "pool", "openai": "team-b"}
		if got := cfg.ManagedWires(); !maps.Equal(got, want) {
			t.Errorf("ManagedWires() = %v, want %v", got, want)
		}
	})

	t.Run("the provider section enrolls its type's wire", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "provider:\n  type: openai\n  managed_key: team-c\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if got, want := cfg.ManagedWires(), map[string]string{"openai": "team-c"}; !maps.Equal(got, want) {
			t.Errorf("ManagedWires() = %v, want %v", got, want)
		}
	})

	t.Run("the provider section's value wins the merge", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "anthropic:\n  managed_key: legacy-alias\nprovider:\n  type: anthropic\n  managed_key: pool\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if got, want := cfg.ManagedWires(), map[string]string{"anthropic": "pool"}; !maps.Equal(got, want) {
			t.Errorf("ManagedWires() = %v, want the provider section's %v", got, want)
		}
	})

	t.Run("an unset provider field falls through to the legacy value", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "anthropic:\n  managed_key: pool\nprovider:\n  type: anthropic\n  model: claude-x\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if got, want := cfg.ManagedWires(), map[string]string{"anthropic": "pool"}; !maps.Equal(got, want) {
			t.Errorf("ManagedWires() = %v, want the legacy section's %v standing", got, want)
		}
	})

	t.Run("nothing enrolls reads empty", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "anthropic:\n  key: sk\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if got := cfg.ManagedWires(); len(got) != 0 {
			t.Errorf("ManagedWires() = %v, want empty (no wire is managed)", got)
		}
	})
}

// TestLoadManagedKeyValidation pins the two enrollment refusals as load
// errors, never worker-boot puzzles: a managed section carries no endpoint
// of its own (the pool entries own the url and the key material), and the
// pool lives in the metrics relay process. The conflict check runs on the
// resolved channels, so the cross-surface mixes — provider.managed_key over
// a legacy endpoint field, and the inverse — refuse identically, and the
// disabled-relay refusal names the enrolled wires.
func TestLoadManagedKeyValidation(t *testing.T) {
	t.Run("managed_key together with this section's key", func(t *testing.T) {
		_, err := Load(writeConfig(t, "anthropic:\n  key: sk\n  managed_key: pool\n"))
		if err == nil || !strings.Contains(err.Error(), "anthropic: managed_key") ||
			!strings.Contains(err.Error(), `"pool"`) || !strings.Contains(err.Error(), "no key or url of its own") {
			t.Errorf("Load error = %v, want the anthropic conflict naming both facts", err)
		}
	})

	t.Run("managed_key together with this section's url", func(t *testing.T) {
		_, err := Load(writeConfig(t, "openai:\n  url: https://o.example/v1\n  managed_key: team-b\n"))
		if err == nil || !strings.Contains(err.Error(), "openai: managed_key") ||
			!strings.Contains(err.Error(), "no key or url of its own") {
			t.Errorf("Load error = %v, want the openai conflict naming both facts", err)
		}
	})

	t.Run("the conflict reaches across surfaces", func(t *testing.T) {
		// provider.managed_key over the legacy section's endpoint field —
		// or the inverse — lands both facts on one resolved channel, where
		// the pool would silently win while the section's own endpoint went
		// inert.
		for _, yc := range []struct{ name, yaml string }{
			{"provider managed_key over a legacy url", "anthropic:\n  url: https://legacy.example\nprovider:\n  type: anthropic\n  managed_key: pool\n"},
			{"legacy managed_key over the provider url", "provider:\n  type: anthropic\n  url: https://p.example\nanthropic:\n  managed_key: pool\n"},
		} {
			_, err := Load(writeConfig(t, yc.yaml))
			if err == nil || !strings.Contains(err.Error(), "anthropic: managed_key") ||
				!strings.Contains(err.Error(), "no key or url of its own") {
				t.Errorf("%s: Load error = %v, want the resolved-channel conflict", yc.name, err)
			}
		}
	})

	t.Run("managed_key with the metrics relay disabled", func(t *testing.T) {
		_, err := Load(writeConfig(t, "anthropic:\n  managed_key: pool\nopenai:\n  managed_key: team-b\nmetrics:\n  enabled: false\n"))
		if err == nil || !strings.Contains(err.Error(), "metrics relay is disabled") ||
			!strings.Contains(err.Error(), "anthropic=pool, openai=team-b") || !strings.Contains(err.Error(), "re-enable metrics") {
			t.Errorf("Load error = %v, want the disabled-relay refusal naming both enrollments and the remedy", err)
		}
	})

	t.Run("legal enrollments load", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "anthropic:\n  managed_key: pool\n"))
		if err != nil {
			t.Fatalf("Load (legacy pool): %v", err)
		}
		if got := cfg.Anthropic.ManagedKey; got != "pool" {
			t.Errorf("Anthropic.ManagedKey = %q, want pool", got)
		}
		if cfg, err = Load(writeConfig(t, "provider:\n  type: anthropic\n  managed_key: team-a\n")); err != nil {
			t.Fatalf("Load (pinned alias): %v", err)
		}
		if got, want := cfg.ManagedWires(), map[string]string{"anthropic": "team-a"}; !maps.Equal(got, want) {
			t.Errorf("ManagedWires() = %v, want the pinned alias %v", got, want)
		}
	})
}

// TestLoadPriorityValidation pins the deployment's consumer-priority knob
// for the pool's wait arbitration: 1–3 load verbatim, unset (and an
// explicit 0) default to 3 — the pool's own default for an unregistered
// consumer — out-of-range values fail the load naming the range, the
// render carries the value, and a config built without Load folds an
// out-of-range value onto the default through ConsumerPriority.
func TestLoadPriorityValidation(t *testing.T) {
	for _, p := range []int{1, 2, 3} {
		cfg, err := Load(writeConfig(t, "priority: "+strconv.Itoa(p)+"\n"))
		if err != nil {
			t.Fatalf("Load(priority %d): %v", p, err)
		}
		if cfg.Priority != p {
			t.Errorf("Priority = %d, want %d", cfg.Priority, p)
		}
		if got := cfg.ConsumerPriority(); got != p {
			t.Errorf("ConsumerPriority() = %d, want %d", got, p)
		}
	}

	cfg, err := Load(writeConfig(t, ""))
	if err != nil {
		t.Fatalf("Load(unset): %v", err)
	}
	if cfg.Priority != 3 {
		t.Errorf("unset Priority = %d, want the default 3", cfg.Priority)
	}
	if cfg, err = Load(writeConfig(t, "priority: 0\n")); err != nil || cfg.Priority != 3 {
		t.Errorf("explicit priority 0 = (%d, %v), want the default 3 (0 is not in the vocabulary)", cfg.Priority, err)
	}

	for _, lit := range []string{"4", "-1"} {
		_, err := Load(writeConfig(t, "priority: "+lit+"\n"))
		if err == nil || !strings.Contains(err.Error(), "priority: "+lit+" out of range 1-3") {
			t.Errorf("Load(priority %s) error = %v, want the range rejection", lit, err)
		}
	}

	raw, err := LoadRaw(writeConfig(t, "priority: 2\n"))
	if err != nil {
		t.Fatalf("LoadRaw: %v", err)
	}
	out, err := raw.RenderYAML()
	if err != nil {
		t.Fatalf("RenderYAML: %v", err)
	}
	if !strings.Contains(out, "priority: 2") {
		t.Errorf("RenderYAML output is missing the priority:\n%s", out)
	}

	for _, c := range []struct{ priority, want int }{{2, 2}, {9, 3}, {0, 3}, {-5, 3}} {
		if got := (Config{Priority: c.priority}).ConsumerPriority(); got != c.want {
			t.Errorf("Config{Priority: %d}.ConsumerPriority() = %d, want %d", c.priority, got, c.want)
		}
	}
}

// TestProviderEnvVarsIncludesManagedWiresEnv pins the daemon-spawn scrub
// list: DAEDALUS_MANAGED_WIRES rides it with the relay vars, so a stale
// export can never enroll a config that says nothing.
func TestProviderEnvVarsIncludesManagedWiresEnv(t *testing.T) {
	if !slices.Contains(ProviderEnvVars(), ManagedWiresEnv) {
		t.Errorf("ProviderEnvVars() = %v, want %s listed", ProviderEnvVars(), ManagedWiresEnv)
	}
}

// TestLoadFallbackValidation pins that an enabled fallback missing its
// url/key/model fails at config load, before any worker arms failover on
// half-configured values.
func TestLoadFallbackValidation(t *testing.T) {
	for _, doc := range []string{
		"fallback:\n  enabled: true\n",
		"fallback:\n  enabled: true\n  url: https://backup.example\n",
		"fallback:\n  enabled: true\n  url: https://backup.example\n  key: k\n",
	} {
		_, err := Load(writeConfig(t, doc))
		if err == nil {
			t.Fatalf("Load accepted incomplete fallback %q", doc)
		}
		if !strings.Contains(err.Error(), "fallback: enabled fallback needs url, key, and model") {
			t.Errorf("Load(%q) error = %v, want fallback validation message", doc, err)
		}
	}
}

// TestLoadFallbackType pins the fallback.type parsing: absent loads as the
// anthropic default, both accepted styles load through, and an unknown
// style is rejected at load with the accepted choices named — before any
// worker arms failover on a wire style nothing speaks.
func TestLoadFallbackType(t *testing.T) {
	cfg, err := Load(writeConfig(t, ""))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Fallback.Type != DefaultFallbackType {
		t.Errorf("Fallback.Type = %q, want the default %q", cfg.Fallback.Type, DefaultFallbackType)
	}

	for _, typ := range fallbackTypes {
		cfg, err := Load(writeConfig(t, "fallback:\n  type: "+typ+"\n"))
		if err != nil {
			t.Fatalf("Load(fallback.type: %s): %v", typ, err)
		}
		if cfg.Fallback.Type != typ {
			t.Errorf("Fallback.Type = %q, want %q", cfg.Fallback.Type, typ)
		}
	}

	_, err = Load(writeConfig(t, "fallback:\n  type: azure\n"))
	if err == nil || !strings.Contains(err.Error(), `unknown type "azure"`) {
		t.Fatalf("want unknown-fallback-type error, got %v", err)
	}
}

// TestLoadHeartbeatFormat pins the heartbeat field's load contract on both
// sections that carry it: every listed format loads on either wire type
// (the probe's shape is a property of the backend, not of the wire rounds
// speak), unset loads everywhere with the default resolving at the probe,
// and an unknown value is rejected at load with the accepted choices named
// — a probe format no backend serves must fail loud, never sit inert. The
// legacy sections carry no heartbeat knob: strict decoding keeps an
// attempt there a load error too, the format being the provider section's
// alone.
func TestLoadHeartbeatFormat(t *testing.T) {
	for _, typ := range fallbackTypes {
		for _, hb := range provider.HeartbeatFormats {
			cfg, err := Load(writeConfig(t, "provider:\n  type: "+typ+"\n  key: k\n  heartbeat: "+hb+"\n"))
			if err != nil {
				t.Fatalf("Load(provider type %s, heartbeat %s): %v", typ, hb, err)
			}
			if cfg.Provider == nil || cfg.Provider.Heartbeat != hb {
				t.Errorf("provider type %s: Heartbeat = %q, want %q", typ, cfg.Provider.Heartbeat, hb)
			}
		}
	}

	cfg, err := Load(writeConfig(t, "provider:\n  type: anthropic\n  key: k\n"))
	if err != nil || cfg.Provider.Heartbeat != "" {
		t.Errorf("unset provider heartbeat = %q (err %v), want empty (the default resolves at the probe)", cfg.Provider.Heartbeat, err)
	}

	_, err = Load(writeConfig(t, "provider:\n  type: openai\n  heartbeat: bogus\n"))
	if err == nil || !strings.Contains(err.Error(), `unknown heartbeat "bogus"`) ||
		!strings.Contains(err.Error(), "gen-heartbeat") {
		t.Errorf("Load(provider heartbeat bogus) error = %v, want the unknown-format rejection naming the choices", err)
	}

	// The fallback carries the same field with the same rule; its probe
	// runs only when the main probe misses.
	if _, err := Load(writeConfig(t, "fallback:\n  heartbeat: "+provider.HeartbeatGen+"\n")); err != nil {
		t.Errorf("Load(fallback heartbeat gen-heartbeat): %v, want accepted", err)
	}
	_, err = Load(writeConfig(t, "fallback:\n  heartbeat: bogus\n"))
	if err == nil || !strings.Contains(err.Error(), "fallback: unknown heartbeat") ||
		!strings.Contains(err.Error(), "gen-heartbeat") {
		t.Errorf("Load(fallback heartbeat bogus) error = %v, want the fallback's unknown-format rejection", err)
	}

	_, err = Load(writeConfig(t, "anthropic:\n  url: https://x.example\n  key: k\n  model: m\n  heartbeat: gen-heartbeat\n"))
	if err == nil || !strings.Contains(err.Error(), "heartbeat") {
		t.Errorf("Load(legacy anthropic heartbeat) error = %v, want the field-not-found rejection", err)
	}
}

// TestAgentEnvFallbackTypeOverride pins that the fallback's wire style
// travels to the worker only as an override: an openai fallback exports
// DAEDALUS_FALLBACK_TYPE=openai, while the anthropic default — absent or
// explicit — exports nothing, so unset means "use the default" like every
// other field.
func TestAgentEnvFallbackTypeOverride(t *testing.T) {
	const doc = "fallback:\n  enabled: true\n  url: https://backup.example\n  key: sk-backup\n  model: glm-backup\n"

	cfg, err := Load(writeConfig(t, doc+"  type: openai\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !slices.Contains(cfg.AgentEnv(), "DAEDALUS_FALLBACK_TYPE=openai") {
		t.Errorf("AgentEnv() = %v, want DAEDALUS_FALLBACK_TYPE=openai for an openai fallback", cfg.AgentEnv())
	}

	for name, typ := range map[string]string{"absent": "", "explicit anthropic": "  type: anthropic\n"} {
		cfg, err := Load(writeConfig(t, doc+typ))
		if err != nil {
			t.Fatalf("%s: Load: %v", name, err)
		}
		for _, kv := range cfg.AgentEnv() {
			if strings.HasPrefix(kv, "DAEDALUS_FALLBACK_TYPE") {
				t.Errorf("%s: AgentEnv() leaked %q; the default must not be exported", name, kv)
			}
		}
	}
}

func TestAgentEnvOmitsEmpty(t *testing.T) {
	cfg, err := Load(writeConfig(t, "anthropic:\n  key: sk-only\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	env := cfg.AgentEnv()
	want := []string{
		"ANTHROPIC_API_KEY=sk-only",
		"API_TIMEOUT_MS=3000000",
	}
	if !slices.Equal(env, want) {
		t.Errorf("AgentEnv() = %v, want %v", env, want)
	}
}

// agentEnvValue returns the value of name in an AgentEnv slice, "" when
// absent.
func agentEnvValue(t *testing.T, env []string, name string) string {
	t.Helper()
	for _, kv := range env {
		if v, ok := strings.CutPrefix(kv, name+"="); ok {
			return v
		}
	}
	return ""
}

// TestAgentEnvOpenAITimeout pins the API_TIMEOUT_MS selection rule: an
// openai section with a url serves the jailed round's API, so its
// timeout_ms replaces anthropic's — but only when set (zero falls back to
// anthropic's value, which Load defaults, so a ceiling always applies) and
// only when the section is actually serving (url set): an openai section
// without a url exists purely for openai-dialing tooling, and its timeout
// must not reach the anthropic-served rounds.
func TestAgentEnvOpenAITimeout(t *testing.T) {
	for name, doc := range map[string]string{
		"openai url and timeout": "anthropic:\n  timeout_ms: 60000\nopenai:\n  url: https://oa.example/v1\n  timeout_ms: 900000\n",
		"openai url, no timeout": "anthropic:\n  timeout_ms: 60000\nopenai:\n  url: https://oa.example/v1\n",
		"openai timeout, no url": "anthropic:\n  timeout_ms: 60000\nopenai:\n  timeout_ms: 900000\n",
	} {
		cfg, err := Load(writeConfig(t, doc))
		if err != nil {
			t.Fatalf("%s: Load: %v", name, err)
		}
		want := "60000"
		if name == "openai url and timeout" {
			want = "900000"
		}
		if got := agentEnvValue(t, cfg.AgentEnv(), "API_TIMEOUT_MS"); got != want {
			t.Errorf("%s: API_TIMEOUT_MS = %q, want %q", name, got, want)
		}
	}
}

// TestAgentEnvOpenAIBaseMirrorsURL pins the two-var URL export: when the
// openai section is set, OPENAI_API_BASE carries the same value as
// OPENAI_BASE_URL (litellm versions disagree on which var they honor); it
// is omitted entirely when the url is unset, like every other empty
// export.
func TestAgentEnvOpenAIBaseMirrorsURL(t *testing.T) {
	cfg, err := Load(writeConfig(t, "openai:\n  url: https://oa.example/v1\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	env := cfg.AgentEnv()
	if got, want := agentEnvValue(t, env, "OPENAI_API_BASE"), agentEnvValue(t, env, "OPENAI_BASE_URL"); got != want || got == "" {
		t.Errorf("OPENAI_API_BASE = %q, OPENAI_BASE_URL = %q; want both set to the same value", got, want)
	}

	cfg, err = Load(writeConfig(t, "openai:\n  key: sk-only\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	for _, kv := range cfg.AgentEnv() {
		if strings.HasPrefix(kv, "OPENAI_API_BASE=") {
			t.Errorf("AgentEnv() leaked %q with no openai url configured", kv)
		}
	}
}

// TestProviderEnvVarsIncludesOpenAIAPIBase pins that OPENAI_API_BASE is in
// the scrub/restore list: the worker must treat it as a derived provider
// var (cleared and re-exported from config), or a stale inherited value
// would ride along next to the OPENAI_BASE_URL it is supposed to mirror.
func TestProviderEnvVarsIncludesOpenAIAPIBase(t *testing.T) {
	if !slices.Contains(ProviderEnvVars(), "OPENAI_API_BASE") {
		t.Errorf("ProviderEnvVars() = %v, want OPENAI_API_BASE listed", ProviderEnvVars())
	}
}

// TestRoundEnvVarsExcludesWorkerConsumedVars pins the sandbox-door
// exclusion half of the round-env allow-list: the ProviderEnvVars subset
// the worker consumes before the jail spawn (roundEnvWorkerSideVars — the
// fallback section, the reviewer and verdict-repair endpoints, the metrics
// trio, the bug/mirror paths; every one credential-carrying) and the
// worker's own control exports never appear in RoundEnvVars, and the list
// carries no duplicates. OPENCODE_CONFIG is the one WorkerEnvVars member
// allowed through: the daemon scrub removes it, but the opencode bridge
// stages it round-scoped and the jailed CLI reads it there.
func TestRoundEnvVarsExcludesWorkerConsumedVars(t *testing.T) {
	round := RoundEnvVars()
	seen := make(map[string]bool, len(round))
	for _, name := range round {
		if seen[name] {
			t.Errorf("RoundEnvVars() lists %q twice", name)
		}
		seen[name] = true
	}
	for name := range roundEnvWorkerSideVars {
		if seen[name] {
			t.Errorf("RoundEnvVars() carries %q; worker-consumed vars must stop at the spawn gate", name)
		}
	}
	for _, name := range WorkerEnvVars() {
		if name == "OPENCODE_CONFIG" {
			continue
		}
		if seen[name] {
			t.Errorf("RoundEnvVars() carries worker control knob %q", name)
		}
	}
}

// TestRoundEnvVarsCoversServedAndStagedVars pins the admission half: every
// provider-derived var the jailed CLI serves from directly (ProviderEnvVars
// minus roundEnvWorkerSideVars) is allow-listed, so a var added to a
// provider section reaches the round env without a second edit, and the
// named entries the round builder stages or a jailed tool cannot run
// without are listed.
func TestRoundEnvVarsCoversServedAndStagedVars(t *testing.T) {
	round := RoundEnvVars()
	for _, name := range ProviderEnvVars() {
		if roundEnvWorkerSideVars[name] {
			continue
		}
		if !slices.Contains(round, name) {
			t.Errorf("RoundEnvVars() drops %q; a provider var the jail serves from must stay allow-listed", name)
		}
	}
	for _, name := range []string{
		"OPENCODE_CONFIG",               // opencode bridge staging
		"MAX_THINKING_TOKENS",           // claude thinking pin
		"CLAUDE_CODE_MAX_OUTPUT_TOKENS", // claude output budget
		// The otel staging's claude exports: staging writes them
		// onto the round env only when it selected the OTLP path, and an
		// unlisted name is stripped by the jail before the CLI reads it.
		"CLAUDE_CODE_ENABLE_TELEMETRY",
		"OTEL_METRICS_EXPORTER",
		"OTEL_EXPORTER_OTLP_METRICS_PROTOCOL",
		"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
		"OTEL_METRICS_INCLUDE_ACCOUNT_UUID",
		"OTEL_LOGS_EXPORTER",
		"OTEL_TRACES_EXPORTER",
		"OTEL_RESOURCE_ATTRIBUTES",
		"AIDER_MODEL", "AIDER_WEAK_MODEL", "AIDER_EDITOR_MODEL", // slim pins + operator exports
		"CODEX_HOME", "XDG_DATA_HOME", // named agents' in-jail exports
		"PATH", "HOME", "TMPDIR", // exec, identity, scratch
		"HTTPS_PROXY", "SSL_CERT_FILE", // egress trust shape
		"GOPROXY", // a jailed `go test`'s module fetch
		// Conscious vouch (ai-jail 3.4.0 stamp): correct only while the
		// worker-env value matches ai-jail's mounted default
		// ($HOME/go/pkg/mod); presence-gated, so an unset worker env keeps
		// the spawn argv byte-identical.
		"GOMODCACHE",
	} {
		if !slices.Contains(round, name) {
			t.Errorf("RoundEnvVars() drops %q; the round builder or an in-jail tool needs it", name)
		}
	}
}

// TestLoadContextTokens pins the context_tokens knob end to end: a set
// value loads through and exports as ContextTokensEnv (the var jailed
// claude reads and the aider staging consumes), zero/unset exports
// nothing so every agent keeps its own default, and a negative value is
// rejected at load time.
func TestLoadContextTokens(t *testing.T) {
	cfg, err := Load(writeConfig(t, "anthropic:\n  key: sk-ant\n  context_tokens: 131072\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Anthropic.ContextTokens != 131072 {
		t.Errorf("Anthropic.ContextTokens = %d, want 131072", cfg.Anthropic.ContextTokens)
	}
	if got, want := agentEnvValue(t, cfg.AgentEnv(), ContextTokensEnv), "131072"; got != want {
		t.Errorf("AgentEnv() ContextTokensEnv = %q, want %q", got, want)
	}

	for _, doc := range []string{
		"anthropic:\n  key: sk-ant\n  context_tokens: 0\n",
		"anthropic:\n  key: sk-ant\n",
	} {
		cfg, err := Load(writeConfig(t, doc))
		if err != nil {
			t.Fatalf("Load(%q): %v", doc, err)
		}
		for _, kv := range cfg.AgentEnv() {
			if strings.HasPrefix(kv, ContextTokensEnv+"=") {
				t.Errorf("AgentEnv() leaked %q with context_tokens unset/zero (%q)", kv, doc)
			}
		}
	}

	if _, err := Load(writeConfig(t, "anthropic:\n  context_tokens: -1\n")); err == nil ||
		!strings.Contains(err.Error(), "anthropic.context_tokens") ||
		!strings.Contains(err.Error(), "must not be negative") {
		t.Errorf("Load(context_tokens: -1) err = %v, want an anthropic.context_tokens rejection", err)
	}
}

// TestProviderEnvVarsIncludesContextTokens pins that ContextTokensEnv is
// in the scrub/restore list: a daemon must clear an ambient export (agent
// harnesses set the var), or an unset config's context_tokens would be
// silently overridden by whatever the worker's shell inherited.
func TestProviderEnvVarsIncludesContextTokens(t *testing.T) {
	if !slices.Contains(ProviderEnvVars(), ContextTokensEnv) {
		t.Errorf("ProviderEnvVars() = %v, want %s listed", ProviderEnvVars(), ContextTokensEnv)
	}
}

// TestLoadBranchPrefix pins that a configured prefix loads through and an
// unusable one fails at config load, before any run starts.
func TestWorkerName(t *testing.T) {
	// An explicit worker_id names the worker, independently of the queue.
	cfg, err := Load(writeConfig(t, `
worker_id: alpha
temporal:
  task_queue: q7
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.WorkerName(); got != "alpha" {
		t.Errorf("WorkerName() = %q, want alpha (the worker id, not the queue)", got)
	}

	// Without one, the task queue names the worker — the single-queue
	// default keeps working with no id to set.
	cfg, err = Load(writeConfig(t, "temporal:\n  task_queue: alpha\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.WorkerName(); got != "alpha" {
		t.Errorf("WorkerName() = %q, want alpha (the task queue)", got)
	}
}

func TestLoadWorkerID(t *testing.T) {
	// Load rejects ids that cannot key the daemon-dir file names — the same
	// error shape as the other Load-time validations.
	for _, id := range []string{"../evil", "a/b", "a\\b", "a b", ".\t.", "-", ".", ".."} {
		_, err := Load(writeConfig(t, "worker_id: "+strconv.Quote(id)+"\n"))
		if err == nil || !strings.Contains(err.Error(), "worker id") {
			t.Errorf("Load(worker_id %q) err = %v, want a worker-id rejection", id, err)
		}
	}
	for _, id := range []string{"", "alpha", "worker.2", "a-b_c"} {
		if _, err := Load(writeConfig(t, "worker_id: "+strconv.Quote(id)+"\n")); err != nil {
			t.Errorf("Load(worker_id %q): %v, want accepted", id, err)
		}
	}
}

func TestLoadBranchPrefix(t *testing.T) {
	cfg, err := Load(writeConfig(t, "branch_prefix: team/ship\n"))
	if err != nil {
		t.Fatalf("Load(branch_prefix): %v", err)
	}
	if cfg.BranchPrefix != "team/ship" {
		t.Errorf("BranchPrefix = %q, want team/ship", cfg.BranchPrefix)
	}

	_, err = Load(writeConfig(t, "branch_prefix: feat\n"))
	if err == nil || !strings.Contains(err.Error(), "reserved") {
		t.Fatalf("want reserved-namespace error, got %v", err)
	}
}

// TestLoadAuthorship pins the authorship flag: unset stays false (the
// worker's git config authors daedalus's commits) and `authorship: true`
// opts into the forced "daedalus <daedalus@local>" identity.
func TestLoadAuthorship(t *testing.T) {
	cfg, err := Load(writeConfig(t, ""))
	if err != nil {
		t.Fatalf("Load(defaults): %v", err)
	}
	if cfg.Authorship {
		t.Errorf("Authorship = true, want the false default")
	}

	cfg, err = Load(writeConfig(t, "authorship: true\n"))
	if err != nil {
		t.Fatalf("Load(authorship): %v", err)
	}
	if !cfg.Authorship {
		t.Errorf("Authorship = false, want true")
	}
}

// TestValidateBranchPrefix pins the accepted and rejected prefixes, following
// git check-ref-format for the prospective <prefix>/issue-<id>-<ts> plus the
// reserved feat/aborted namespaces.
func TestValidateBranchPrefix(t *testing.T) {
	for _, p := range []string{"daedalus", "team", "team/ship", "v1.x", "a-b_c"} {
		if err := ValidateBranchPrefix(p); err != nil {
			t.Errorf("ValidateBranchPrefix(%q) = %v, want nil", p, err)
		}
	}
	for _, p := range []string{
		"",                 // unset means default, but a flag value must be real
		"-x",               // would read as an option
		"/x", "x/", "a//b", // empty path components
		"a b", "a~b", "a^b", "a:b", "a?b", "a*b", "a[b", `a\b`,
		"a..b",       // range syntax
		"a@{b",       // reflog syntax
		".x", "x/.y", // components may not begin with "."
		"x.lock", "a/b.lock", // lock suffix is reserved
		"feat", "aborted", // daedalus's own namespaces
		"feat/x", "aborted/y", // ... including as a leading component
		"a\x01b", // control characters
	} {
		if err := ValidateBranchPrefix(p); err == nil {
			t.Errorf("ValidateBranchPrefix(%q) = nil, want rejection", p)
		}
	}
}

func TestLoadMissingFile(t *testing.T) {
	if _, err := Load(filepath.Join(t.TempDir(), "absent.yaml")); err == nil {
		t.Fatal("want error for a missing config file")
	}
}

func TestLoadInvalidYAML(t *testing.T) {
	if _, err := Load(writeConfig(t, "temporal: [broken")); err == nil {
		t.Fatal("want error for invalid YAML")
	}
}

// TestLoadRejectsUnknownKeys pins the strict decode: a key the config
// structs do not know — a typo, a plain-scalar document, or a key nested
// one section too deep (thinking: under openai:, which once disabled every
// lever by loading as all-defaults) — fails the load naming the field,
// instead of silently producing default behavior partway into a run. The
// empty document is the sanctioned all-defaults load (TestLoadDefaults).
func TestLoadRejectsUnknownKeys(t *testing.T) {
	cases := []struct{ name, doc, want string }{
		{"unknown top-level key", "tests_timeot: 5m\n", "tests_timeot"},
		{"misplaced section key", "openai:\n  thinking: false\n", "thinking"},
		// key_alias is a provider-section field only: a misplaced one (the
		// legacy sections and role overrides carry no alias) must fail the
		// load, never load as a silent no-op.
		{"key_alias under a legacy section", "anthropic:\n  key_alias: x\n", "key_alias"},
		{"plain scalar document", "just a scalar\n", "cannot unmarshal"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, err := Load(writeConfig(t, c.doc)); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("Load(%s) error = %v, want one containing %q", c.name, err, c.want)
			}
		})
	}

	// LoadRaw shares parse's single decode point, so it is strict too.
	if _, err := LoadRaw(writeConfig(t, "nosuchkey: 1\n")); err == nil || !strings.Contains(err.Error(), "nosuchkey") {
		t.Fatalf("LoadRaw error = %v, want one naming the unknown key", err)
	}
}

// loadCapturingAlerts loads content while capturing the stderr the
// duplicate-key alerts print to, returning the loaded config, the config's
// path (the alerts name it), the captured text, and Load's error. The swap is
// safe here: nothing in the package's tests runs in parallel, and the alerts
// are a few short lines — far under the pipe buffer, so the write never
// blocks on this read.
func loadCapturingAlerts(t *testing.T, content string) (Config, string, string, error) {
	t.Helper()
	path := writeConfig(t, content)
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	saved := os.Stderr
	os.Stderr = w
	cfg, loadErr := Load(path)
	os.Stderr = saved
	w.Close()
	data, err := io.ReadAll(r)
	r.Close()
	if err != nil {
		t.Fatal(err)
	}
	return cfg, path, string(data), loadErr
}

// TestLoadDuplicateKeys pins the tolerated-duplicate contract: a repeated
// key in any section — the slim section's hand-walked unmarshaler included —
// loads with the last value winning, one stderr alert per dropped occurrence
// naming the file, section, key, and winning line. Nothing else loosens: a
// typo'd key still fails the strict decode through the doc a prune leaves
// behind, and an ordinary config still decodes from the file's own bytes, so
// its decode errors keep the file's own line numbers (a re-encode drops the
// blank lines between top-level sections, renumbering everything after the
// first).
func TestLoadDuplicateKeys(t *testing.T) {
	t.Run("duplicate in the slim section keeps the last value, loudly", func(t *testing.T) {
		cfg, path, alerts, err := loadCapturingAlerts(t, "slim:\n  enabled: true\n  enabled: false\n")
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if cfg.Slim.Enabled {
			t.Error("Slim.Enabled = true, want false — the last value wins")
		}
		want := fmt.Sprintf("config alert: duplicate key %q in section %q (%s:3) — the last value wins\n", "enabled", "slim", path)
		if alerts != want {
			t.Errorf("alerts = %q, want exactly %q", alerts, want)
		}
	})

	t.Run("duplicate at the top level — a load error before — keeps the last value", func(t *testing.T) {
		cfg, path, alerts, err := loadCapturingAlerts(t, "agent: claude\nagent: pi\n")
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if cfg.Agent != "pi" {
			t.Errorf("Agent = %q, want pi — the last value wins", cfg.Agent)
		}
		want := fmt.Sprintf("config alert: duplicate key %q in section %q (%s:2) — the last value wins\n", "agent", "top level", path)
		if alerts != want {
			t.Errorf("alerts = %q, want exactly %q", alerts, want)
		}
	})

	t.Run("duplicate in a nested section names the section", func(t *testing.T) {
		cfg, path, alerts, err := loadCapturingAlerts(t, "openai:\n  url: https://a.example/v1\n  url: https://b.example/v1\n")
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if cfg.OpenAI.URL != "https://b.example/v1" {
			t.Errorf("OpenAI.URL = %q, want the last value", cfg.OpenAI.URL)
		}
		want := fmt.Sprintf("config alert: duplicate key %q in section %q (%s:3) — the last value wins\n", "url", "openai", path)
		if alerts != want {
			t.Errorf("alerts = %q, want exactly %q", alerts, want)
		}
	})

	t.Run("a typo still fails through the pruned doc", func(t *testing.T) {
		_, _, alerts, err := loadCapturingAlerts(t, "agent: claude\nagent: pi\ntests_timeot: 5m\n")
		if err == nil || !strings.Contains(err.Error(), "tests_timeot") {
			t.Fatalf("Load error = %v, want the unknown-key rejection to survive the prune's re-encode", err)
		}
		if !strings.Contains(alerts, `duplicate key "agent"`) {
			t.Errorf("alerts = %q, want the duplicate-key alert alongside the rejection", alerts)
		}
	})

	t.Run("a dup-free config decodes the file's own bytes", func(t *testing.T) {
		// The blank line between the sections is what a re-encode would
		// drop, pulling thinking: up to line 3; the decode error must carry
		// the file's own line 4.
		_, err := Load(writeConfig(t, "agent: claude\n\nopenai:\n  thinking: false\n"))
		if err == nil || !strings.Contains(err.Error(), "line 4") {
			t.Fatalf("Load error = %v, want the misplaced-key rejection at the file's own line 4", err)
		}
	})

	t.Run("no duplicate, no alert", func(t *testing.T) {
		_, _, alerts, err := loadCapturingAlerts(t, "agent: claude\nslim:\n  enabled: true\nverdict_repair:\n  url: http://127.0.0.1:11434/v1\n  model: qwen2.5-coder:3b\n")
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if alerts != "" {
			t.Errorf("alerts = %q, want stderr untouched for an ordinary config", alerts)
		}
	})
}

// TestLoadVerdictRepair pins the decision-model repair section's load
// contract. Absent (the default) the section is inert: marker-less review
// rounds keep the pre-repair behavior and nothing is exported. Outside slim
// even a partial section loads — every repair failure fails open, so there
// is nothing to misconfigure into a broken run — but under slim mode url
// and model are required: slim's small models are the marker-less-exit
// generator and the repair layer is its recovery mechanism. Whatever loads
// reaches the review activity only through the env channel: AgentEnv
// exports each value only when set (the key is optional, a local relay
// needs none), and the daemon-spawn scrub list carries all three names so a
// stale export can never outlive its config.
func TestLoadVerdictRepair(t *testing.T) {
	t.Run("slim mode requires url and model", func(t *testing.T) {
		_, err := Load(writeConfig(t, "slim:\n  enabled: true\n"))
		if err == nil || !strings.Contains(err.Error(), "verdict_repair") {
			t.Fatalf("Load(slim without verdict_repair) error = %v, want the verdict_repair requirement", err)
		}
		_, err = Load(writeConfig(t, "slim:\n  enabled: true\nverdict_repair:\n  url: http://127.0.0.1:11434/v1\n"))
		if err == nil || !strings.Contains(err.Error(), "verdict_repair") {
			t.Fatalf("Load(slim, url only) error = %v, want the verdict_repair requirement", err)
		}
		_, err = Load(writeConfig(t, "slim:\n  enabled: true\nverdict_repair:\n  model: qwen2.5-coder:3b\n"))
		if err == nil || !strings.Contains(err.Error(), "verdict_repair") {
			t.Fatalf("Load(slim, model only) error = %v, want the verdict_repair requirement", err)
		}
		cfg, err := Load(writeConfig(t, "slim:\n  enabled: true\nverdict_repair:\n  url: http://127.0.0.1:11434/v1\n  model: qwen2.5-coder:3b\n"))
		if err != nil {
			t.Fatalf("Load(slim, url and model): %v", err)
		}
		if cfg.VerdictRepair.URL != "http://127.0.0.1:11434/v1" || cfg.VerdictRepair.Model != "qwen2.5-coder:3b" {
			t.Errorf("VerdictRepair = %+v, want url and model through", cfg.VerdictRepair)
		}
	})

	t.Run("absent or partial outside slim loads inert", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "agent: claude\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if cfg.VerdictRepair != (VerdictRepairConfig{}) {
			t.Errorf("VerdictRepair = %+v, want the zero section when absent", cfg.VerdictRepair)
		}
		// key alone never satisfies the requirement either, but outside
		// slim a partial section is merely inert, not a load error.
		cfg, err = Load(writeConfig(t, "verdict_repair:\n  url: http://127.0.0.1:11434/v1\n  key: sk-local\n"))
		if err != nil {
			t.Fatalf("Load(non-slim, partial verdict_repair): %v", err)
		}
		if cfg.VerdictRepair.Key != "sk-local" {
			t.Errorf("VerdictRepair.Key = %q, want the partial section through", cfg.VerdictRepair.Key)
		}
	})

	t.Run("AgentEnv exports only the set values", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "verdict_repair:\n  url: http://127.0.0.1:11434/v1\n  model: qwen2.5-coder:3b\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		env := cfg.AgentEnv()
		for _, want := range []string{
			"DAEDALUS_VERDICT_REPAIR_URL=http://127.0.0.1:11434/v1",
			"DAEDALUS_VERDICT_REPAIR_MODEL=qwen2.5-coder:3b",
		} {
			if !slices.Contains(env, want) {
				t.Errorf("AgentEnv() = %v, want %q", env, want)
			}
		}
		// The key is optional: unset, it exports nothing — a local relay
		// needs no Authorization header and must not get an empty one.
		for _, kv := range env {
			if strings.HasPrefix(kv, "DAEDALUS_VERDICT_REPAIR_KEY=") {
				t.Errorf("AgentEnv() = %v, want no key export when the key is unset", env)
			}
		}
	})

	t.Run("ProviderEnvVars scrubs all three from the daemon spawn", func(t *testing.T) {
		for _, name := range []string{
			VerdictRepairURLEnv,
			VerdictRepairModelEnv,
			VerdictRepairKeyEnv,
		} {
			if !slices.Contains(ProviderEnvVars(), name) {
				t.Errorf("ProviderEnvVars() = %v, want %q listed", ProviderEnvVars(), name)
			}
		}
	})
}

// TestExampleYAML pins that loading the example yields exactly the default
// configuration — every field at its default, nothing more.
func TestExampleYAML(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config-example.yaml")
	if err := os.WriteFile(path, []byte(ExampleYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load(ExampleYAML): %v", err)
	}
	if cfg.Agent != DefaultAgent || cfg.BranchPrefix != DefaultBranchPrefix ||
		cfg.Temporal.Host != DefaultTemporalHost ||
		cfg.Temporal.UIPort != DefaultTemporalUIPort || cfg.Temporal.TaskQueue != DefaultTaskQueue ||
		cfg.WorkerID != "" || cfg.Mid {
		t.Errorf("ExampleYAML values = %+v, want the documented defaults (mid false — flagship stays the default with the key present)", cfg)
	}
	if cfg.Anthropic.URL != "" || cfg.Anthropic.Key != "" || cfg.Anthropic.Model != "" ||
		cfg.Anthropic.TimeoutMS != DefaultAnthropicTimeoutMS || cfg.OpenAI != (OpenAIConfig{}) {
		t.Errorf("ExampleYAML provider values = %+v %+v, want empty (inherit the environment) except the timeout default", cfg.Anthropic, cfg.OpenAI)
	}
	// The wire-agnostic section ships typed (the required field) but inert:
	// every value empty, so an example-file deployment inherits the
	// environment exactly as a legacy-only one would.
	if cfg.Provider == nil || cfg.Provider.Type != FallbackTypeAnthropic ||
		cfg.Provider.URL != "" || cfg.Provider.Key != "" || cfg.Provider.Model != "" ||
		cfg.Provider.HeartbeatModel != "" || cfg.Provider.TimeoutMS != DefaultAnthropicTimeoutMS ||
		cfg.Provider.ContextTokens != 0 || cfg.Provider.MaxOutputTokens != 0 ||
		cfg.Provider.TopP != 0 || cfg.Provider.Temperature != 0 || cfg.Provider.PresencePenalty != 0 ||
		cfg.Provider.TopK != 0 || cfg.Provider.MinP != 0 || cfg.Provider.RepetitionPenalty != 0 ||
		cfg.Provider.KeyAlias != "" || cfg.Provider.DisableThinking ||
		cfg.Provider.Heartbeat != "" {
		t.Errorf("ExampleYAML provider section = %+v, want the typed-but-inert defaults", cfg.Provider)
	}
	// The fallback section ships the same way: armed-off, typed at the
	// default, every value empty.
	if fb := cfg.Fallback; fb != (FallbackConfig{Type: DefaultFallbackType}) {
		t.Errorf("ExampleYAML fallback section = %+v, want the typed-but-inert defaults", fb)
	}
	// The jailed ai-memory option ships off — the documented default
	// reproduces the historical behavior byte for byte (no jail mount
	// names ai-memory, nothing is exported, and the state dir resolves to
	// nothing).
	if cfg.AIMemory != (AIMemoryConfig{}) {
		t.Errorf("ExampleYAML ai_memory section = %+v, want the armed-off defaults", cfg.AIMemory)
	}
	if dir, err := cfg.AIMemoryStateDir(); err != nil || dir != "" {
		t.Errorf("ExampleYAML ai_memory resolves (%q, %v), want (\"\", nil) — the example's off shape exports nothing", dir, err)
	}
	// The per-role provider override groups document every field but ship
	// inert: an example-file deployment shares the serving endpoint, model,
	// window, and thinking default exactly as an unconfigured one would.
	for _, g := range []struct {
		name string
		got  RoleOverrideConfig
	}{
		{"dev", cfg.Dev},
		{"reviewer", cfg.Reviewer},
		{"final_reviewer", cfg.FinalReviewer},
	} {
		if g.got != (RoleOverrideConfig{}) {
			t.Errorf("ExampleYAML %s section = %+v, want the documented-but-inert defaults", g.name, g.got)
		}
	}
}

// TestExampleYAMLFor pins ExampleYAMLFor's composition: the base
// configuration in every output (so a profiled file stands alone — Load
// accepts each of them), the slim slices and the prompt slice only when
// requested, the slim slices keeping the example's file order, and both
// profiles reproducing ExampleYAML byte for byte.
func TestExampleYAMLFor(t *testing.T) {
	// Key-level markers, each unique to its piece of the example: the base
	// ones ride exampleBase1/3, the mid toggle rides its always-present
	// block (mid has no profile of its own), and the slim and prompt ones a
	// profile's slices.
	markers := []struct {
		label string
		mark  string
	}{
		{"agent", "\nagent: claude\n"},
		{"thinking", "\nthinking: true\n"},
		{"mid section", "\nmid: false\n"},
		{"slim section", "\nslim:\n"},
		{"openai section", "\nopenai:\n"},
		// The slim slice's anthropic sizing key: anchored to the slice's
		// unique opener comment — a bare "\n  context_tokens: 0\n" would
		// also match the per-role override groups the base carries.
		{"anthropic context_tokens", "\n  # Context window for the jailed agent's model"},
		{"provider section", "\nprovider:\n"},
		{"prompt section", "# Project-wise prompt overrides"},
	}
	inBase := map[string]bool{"agent": true, "thinking": true, "mid section": true, "provider section": true}
	inSlim := map[string]bool{"slim section": true, "openai section": true, "anthropic context_tokens": true}
	inPrompt := map[string]bool{"prompt section": true}

	for _, c := range []struct {
		slim, prompt bool
	}{
		{false, false},
		{true, false},
		{false, true},
		{true, true},
	} {
		out := ExampleYAMLFor(c.slim, c.prompt)
		for _, m := range markers {
			want := inBase[m.label] || (inSlim[m.label] && c.slim) || (inPrompt[m.label] && c.prompt)
			if got := strings.Contains(out, m.mark); got != want {
				t.Errorf("ExampleYAMLFor(slim=%t, prompt=%t) %s present = %v, want %v", c.slim, c.prompt, m.label, got, want)
			}
		}
		// A profiled init's file is a configuration like any other: it must
		// load.
		path := filepath.Join(t.TempDir(), "config-example.yaml")
		if err := os.WriteFile(path, []byte(out), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(path); err != nil {
			t.Errorf("Load(ExampleYAMLFor(slim=%t, prompt=%t)): %v", c.slim, c.prompt, err)
		}
	}

	// Both requested is the whole example, nothing reordered.
	if got := ExampleYAMLFor(true, true); got != ExampleYAML {
		t.Error("ExampleYAMLFor(slim=true, prompt=true) should equal ExampleYAML byte for byte")
	}

	// The slim slices sit where the example puts them: the slim: block
	// before the remaining general fields, the openai: section (and
	// anthropic's sizing) after them and before the base provider plumbing.
	slimOnly := ExampleYAMLFor(true, false)
	first := func(mark string) int { return strings.Index(slimOnly, mark) }
	if a, b, c, d := first("\nslim:\n"), first("max_concurrent_tests: 2"), first("\nopenai:\n"), first("\nfallback:\n"); !(a < b && b < c && c < d) {
		t.Errorf("slim output out of file order: slim@%d max_concurrent_tests@%d openai@%d fallback@%d", a, b, c, d)
	}
}

// TestExampleYAMLMatchesRepoFile keeps the shipped constant and the
// repository's config-example.yaml in lockstep.
func TestExampleYAMLMatchesRepoFile(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "config-example.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != ExampleYAML {
		t.Error("config-example.yaml and config.ExampleYAML drifted apart — update both (or regenerate the file via `daedalus init`)")
	}
}

// TestLoadRawRawView pins LoadRaw's contract: the same read, parse, and
// validation as Load, but the returned Config holds the file's own values —
// set fields verbatim, absent fields at their zero value where Load would
// have filled in the default.
func TestLoadRawRawView(t *testing.T) {
	raw, err := LoadRaw(writeConfig(t, ""))
	if err != nil {
		t.Fatalf("LoadRaw(empty): %v", err)
	}
	if raw.Agent != "" || raw.BranchPrefix != "" || raw.Temporal.Host != "" ||
		raw.Temporal.TaskQueue != "" || raw.TestsTimeout != nil || raw.MaxConcurrentAgentRuns != 0 {
		t.Errorf("LoadRaw(empty) = %+v, want the file's own zero values, not the defaults", raw)
	}

	raw, err = LoadRaw(writeConfig(t, "agent: pi\ntests_timeout: 45m\n"))
	if err != nil {
		t.Fatalf("LoadRaw: %v", err)
	}
	if raw.Agent != "pi" {
		t.Errorf("Agent = %q, want %q", raw.Agent, "pi")
	}
	if raw.TestsTimeout == nil || *raw.TestsTimeout != 45*time.Minute {
		t.Errorf("TestsTimeout = %v, want 45m", raw.TestsTimeout)
	}
	if raw.BranchPrefix != "" {
		t.Errorf("BranchPrefix = %q, want empty (absent from the file stays absent)", raw.BranchPrefix)
	}
}

// TestLoadRawValidates pins that LoadRaw refuses what Load refuses, with
// Load's own diagnostics — `daedalus config` surfaces the same answer to
// "why does this config not work" a jailed run would get.
func TestLoadRawValidates(t *testing.T) {
	for _, doc := range []string{
		"agent: cursor\n",
		"branch_prefix: aborted\n",
		"worker_id: bad id\n",
		"tests_timeout: -5m\n",
		"temporal:\n  task_queue: test\n",
		"provider:\n  type: azure\n",
		"fallback:\n  enabled: true\n  url: https://backup.example\n  key: k\n",
	} {
		path := writeConfig(t, doc)
		_, err := LoadRaw(path)
		if err == nil {
			t.Errorf("LoadRaw(%q) = nil, want rejection", doc)
			continue
		}
		_, lerr := Load(path)
		if lerr == nil || lerr.Error() != err.Error() {
			t.Errorf("LoadRaw(%q) error = %v, want Load's diagnostic verbatim (Load gave %v)", doc, err, lerr)
		}
	}
	if _, err := LoadRaw(filepath.Join(t.TempDir(), "absent.yaml")); err == nil {
		t.Error("LoadRaw accepted a missing config file")
	}
	if _, err := LoadRaw(writeConfig(t, "temporal: [broken")); err == nil {
		t.Error("LoadRaw accepted invalid YAML")
	}
}

// TestLoadRawValidatesDefaultsCopy pins the subtlety in LoadRaw's split:
// validation runs on a defaults-applied copy while the returned view stays
// raw. An enabled fallback with no type passes — validating the raw view
// would reject type "" against the fallback-type whitelist — yet the
// returned Fallback.Type stays empty, and an explicitly bogus type is still
// rejected.
func TestLoadRawValidatesDefaultsCopy(t *testing.T) {
	raw, err := LoadRaw(writeConfig(t, "fallback:\n  enabled: true\n  url: https://backup.example\n  key: k\n  model: m\n"))
	if err != nil {
		t.Fatalf("LoadRaw(enabled fallback without type): %v", err)
	}
	if raw.Fallback.Type != "" {
		t.Errorf("Fallback.Type = %q, want the file's own empty value, not the default", raw.Fallback.Type)
	}

	_, err = LoadRaw(writeConfig(t, "fallback:\n  enabled: true\n  type: bogus\n  url: https://backup.example\n  key: k\n  model: m\n"))
	if err == nil || !strings.Contains(err.Error(), "unknown type") {
		t.Errorf("LoadRaw(bogus fallback type) error = %v, want unknown-type rejection", err)
	}
}

// TestLoadRawZeroRoundTimeouts pins the raw view's third state — the thing
// that keeps the render's unset/explicit-0 distinction possible: an absent
// round-timeout key stays nil, and an explicit 0s stays 0. The sentinel
// substitution is applyDefaults', never the raw view's, or `config render`
// could not keep an unset key apart from an explicit unlimited marker.
func TestLoadRawZeroRoundTimeouts(t *testing.T) {
	raw, err := LoadRaw(writeConfig(t, ""))
	if err != nil {
		t.Fatalf("LoadRaw(empty): %v", err)
	}
	for name, got := range map[string]*time.Duration{
		"tests_timeout": raw.TestsTimeout, "agent_run_timeout": raw.AgentRunTimeout,
		"review_timeout": raw.ReviewTimeout, "cleanup_timeout": raw.CleanupTimeout,
	} {
		if got != nil {
			t.Errorf("LoadRaw(empty) %s = %v, want nil (an absent key stays unset)", name, *got)
		}
	}

	raw, err = LoadRaw(writeConfig(t, "tests_timeout: 0s\nagent_run_timeout: 0s\nreview_timeout: 0s\ncleanup_timeout: 0s\n"))
	if err != nil {
		t.Fatalf("LoadRaw: %v", err)
	}
	for name, got := range map[string]*time.Duration{
		"tests_timeout": raw.TestsTimeout, "agent_run_timeout": raw.AgentRunTimeout,
		"review_timeout": raw.ReviewTimeout, "cleanup_timeout": raw.CleanupTimeout,
	} {
		if got == nil || *got != 0 {
			t.Errorf("LoadRaw(%s: 0s) = %v, want the file's own 0 — the raw view never substitutes the sentinel", name, got)
		}
	}
}

// TestRenderYAML pins the `daedalus config` render of a fully-set config:
// every field in struct order, durations as canonical duration strings
// rather than nanosecond counts, keys unredacted, and the output
// round-tripping back to exactly the Config LoadRaw returned.
func TestRenderYAML(t *testing.T) {
	raw, err := LoadRaw(writeConfig(t, `agent: pi
branch_prefix: feat-
authorship: true
worker_id: w1
tests_timeout: 45m
agent_run_timeout: 1h
review_timeout: 15m
cleanup_timeout: 5m
max_concurrent_agent_runs: 3
max_concurrent_tests: 2
mid: true
verdict_repair:
  url: https://repair.example/v1
  model: tev1:latest
temporal:
  host: temporal.example:7233
  ui_port: 8234
  task_queue: myqueue
anthropic:
  url: https://api.example.com
  key: sk-secret
  model: claude-x
  heartbeat_model: claude-haiku
  timeout_ms: 60000
openai:
  url: https://oai.example.com
  key: sk-oai
  model: gpt-x
fallback:
  enabled: true
  type: openai
  url: https://fb.example.com
  key: fb-key
  model: fb-model
  heartbeat_model: fb-haiku
reviewer:
  url: https://review.example
  key: sk-review
dependency:
  enabled: false
  fallback_branch: dep-fallback
  skip_parked: false
  skip_failed: true
  skip_stuck: true
  skip_canceled: true
prompt: overrides/
`))
	if err != nil {
		t.Fatalf("LoadRaw: %v", err)
	}

	out, err := raw.RenderYAML()
	if err != nil {
		t.Fatalf("RenderYAML: %v", err)
	}

	// Every field, in struct order — the renderConfig mirror's contract.
	prev := -1
	for _, key := range []string{
		"agent:", "branch_prefix:", "authorship:", "worker_id:",
		"tests_timeout:", "agent_run_timeout:", "review_timeout:", "cleanup_timeout:",
		"max_concurrent_agent_runs:", "max_concurrent_tests:",
		"mid:", "temporal:", "anthropic:", "openai:", "fallback:", "reviewer:", "dependency:", "prompt:",
	} {
		i := strings.Index(out, key)
		if i < 0 {
			t.Errorf("RenderYAML output is missing %q:\n%s", key, out)
			continue
		}
		if i <= prev {
			t.Errorf("RenderYAML output has %q out of struct order:\n%s", key, out)
		}
		prev = i
	}

	// Durations render the way config files express them, never as the raw
	// nanosecond count a plain re-marshal would emit.
	for _, want := range []string{
		"tests_timeout: 45m0s", "agent_run_timeout: 1h0m0s",
		"review_timeout: 15m0s", "cleanup_timeout: 5m0s",
		// The mode toggle prints the value it carries, set or not.
		"mid: true",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("RenderYAML output is missing %q:\n%s", want, out)
		}
	}
	for _, leaked := range []string{"2700000000000", "3600000000000"} {
		if strings.Contains(out, leaked) {
			t.Errorf("RenderYAML output leaked the nanosecond count %q:\n%s", leaked, out)
		}
	}

	// Keys print unredacted by design: the operator's own file, their own
	// terminal.
	for _, want := range []string{"key: sk-secret", "key: sk-oai", "key: fb-key", "key: sk-review"} {
		if !strings.Contains(out, want) {
			t.Errorf("RenderYAML output is missing unredacted %q:\n%s", want, out)
		}
	}

	// The render is lossless: parsing it back — strictly, so the render
	// must emit only keys the decoder accepts — yields the same config.
	// Config's tri-state dependency pointers make == compare by address
	// (the known Config-equality wart), so the whole-config pin is the
	// re-render: every field prints, so equal output means equal values.
	back, err := LoadRaw(writeConfig(t, out))
	if err != nil {
		t.Fatalf("parse RenderYAML output: %v\n%s", err, out)
	}
	roundTrip, err := back.RenderYAML()
	if err != nil {
		t.Fatalf("RenderYAML round-trip: %v", err)
	}
	if roundTrip != out {
		t.Errorf("RenderYAML round-trip =\n%s\nwant\n%s", roundTrip, out)
	}
	// The explicit non-defaults survive un-defaulted: the tri-state flags
	// keep their explicit false (and the plain flags and branch name
	// arrive verbatim) — the pointer decode is what the round-trip pins,
	// not the effective default.
	if back.Dependency.EnabledOrDefault() || back.Dependency.SkipParkedOrDefault() {
		t.Errorf("RenderYAML round-trip defaulted the explicit tri-state dependency flags: %+v", back.Dependency)
	}
	if back.Dependency.FallbackBranch != "dep-fallback" || !back.Dependency.SkipFailed ||
		!back.Dependency.SkipStuck || !back.Dependency.SkipCanceled {
		t.Errorf("RenderYAML round-trip lost the explicit dependency values: %+v", back.Dependency)
	}
}

// TestRenderYAMLMetricsEnabledContract pins the metrics section's render
// contract: an unset `enabled` (the tri-state nil — on by default) renders
// absent, never `enabled: null` — a shape no config line means — while an
// explicit false prints its value; both renders load back unchanged.
func TestRenderYAMLMetricsEnabledContract(t *testing.T) {
	render := func(t *testing.T, cfgYAML string) string {
		t.Helper()
		raw, err := LoadRaw(writeConfig(t, cfgYAML))
		if err != nil {
			t.Fatalf("LoadRaw: %v", err)
		}
		out, err := raw.RenderYAML()
		if err != nil {
			t.Fatalf("RenderYAML: %v", err)
		}
		return out
	}

	unset := render(t, "metrics:\n  port: 7801\n")
	if !strings.Contains(unset, "port: 7801") {
		t.Errorf("RenderYAML =\n%s\nwant the metrics section rendered", unset)
	}
	// The absence check is scoped to the metrics section: the family wart
	// this fix does not touch (dependency.enabled et al.) still prints
	// null elsewhere.
	start := strings.Index(unset, "metrics:")
	end := start + strings.Index(unset[start:], "\nprompt:")
	section := unset[start:end]
	if strings.Contains(section, "enabled") {
		t.Errorf("metrics render =\n%s\nwant the unset enabled key absent, not null", section)
	}
	back, err := LoadRaw(writeConfig(t, unset))
	if err != nil {
		t.Fatalf("parse the unset render: %v\n%s", err, unset)
	}
	if back.Metrics.Enabled != nil {
		t.Errorf("round-trip Metrics.Enabled = %v, want nil (unset stays unset)", *back.Metrics.Enabled)
	}

	off := render(t, "metrics:\n  enabled: false\n")
	if !strings.Contains(off, "enabled: false") {
		t.Errorf("RenderYAML =\n%s\nwant the explicit opt-out printed", off)
	}
	back, err = LoadRaw(writeConfig(t, off))
	if err != nil {
		t.Fatalf("parse the opt-out render: %v\n%s", err, off)
	}
	if back.Metrics.Enabled == nil || *back.Metrics.Enabled {
		t.Errorf("round-trip Metrics.Enabled = %v, want false", back.Metrics.Enabled)
	}
}

// TestRenderYAMLUnsetFields pins the pre-defaults view of an empty config:
// the round timeouts render ABSENT — unset and explicit 0 must stay
// distinguishable on the round-trip, and an absent key is what takes the
// documented default on load — while unset strings print empty and the
// inactive fallback prints disabled.
func TestRenderYAMLUnsetFields(t *testing.T) {
	raw, err := LoadRaw(writeConfig(t, ""))
	if err != nil {
		t.Fatalf("LoadRaw(empty): %v", err)
	}
	out, err := raw.RenderYAML()
	if err != nil {
		t.Fatalf("RenderYAML: %v", err)
	}
	for _, want := range []string{
		`agent: ""`, "authorship: false", "enabled: false", "mid: false", `prompt: ""`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("RenderYAML(empty) output is missing %q:\n%s", want, out)
		}
	}
	for _, key := range []string{"tests_timeout", "agent_run_timeout", "review_timeout", "cleanup_timeout"} {
		if strings.Contains(out, key) {
			t.Errorf("RenderYAML(empty) printed the unset %s — an absent key renders absent, never \"0s\" or null:\n%s", key, out)
		}
	}

	// The render must load: a rendered config file the decoder rejects is
	// worse than no render at all. Re-rendering the parse must reproduce
	// the output byte for byte — the absent keys stay absent, so the file
	// is idempotent under `config render`.
	back, err := LoadRaw(writeConfig(t, out))
	if err != nil {
		t.Fatalf("parse RenderYAML(empty) output: %v\n%s", err, out)
	}
	roundTrip, err := back.RenderYAML()
	if err != nil {
		t.Fatalf("RenderYAML round-trip: %v", err)
	}
	if roundTrip != out {
		t.Errorf("RenderYAML(empty) round-trip =\n%s\nwant\n%s", roundTrip, out)
	}
}

// TestRenderYAMLZeroRoundTimeouts pins the explicit-0 render, the mirror of
// TestLoadRawZeroRoundTimeouts: the key was present, so it renders — as
// "0s", its own loadable unlimited marker, never the sentinel's duration
// string — staying distinct from an unset key's absence. The render
// round-trips byte for byte, and Load resolves the rendered 0s back to the
// sentinel: the file an operator renders is the unlimited config they run.
func TestRenderYAMLZeroRoundTimeouts(t *testing.T) {
	raw, err := LoadRaw(writeConfig(t, "tests_timeout: 0s\nagent_run_timeout: 0s\nreview_timeout: 0s\ncleanup_timeout: 0s\n"))
	if err != nil {
		t.Fatalf("LoadRaw: %v", err)
	}
	out, err := raw.RenderYAML()
	if err != nil {
		t.Fatalf("RenderYAML: %v", err)
	}
	for _, want := range []string{
		"tests_timeout: 0s", "agent_run_timeout: 0s", "review_timeout: 0s", "cleanup_timeout: 0s",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("RenderYAML output is missing %q:\n%s", want, out)
		}
	}
	if leaked := UnlimitedTimeout.String(); strings.Contains(out, leaked) {
		t.Errorf("RenderYAML output leaked the sentinel %q:\n%s", leaked, out)
	}

	back, err := LoadRaw(writeConfig(t, out))
	if err != nil {
		t.Fatalf("parse RenderYAML output: %v\n%s", err, out)
	}
	roundTrip, err := back.RenderYAML()
	if err != nil {
		t.Fatalf("RenderYAML round-trip: %v", err)
	}
	if roundTrip != out {
		t.Errorf("RenderYAML round-trip =\n%s\nwant\n%s", roundTrip, out)
	}

	resolved, err := Load(writeConfig(t, out))
	if err != nil {
		t.Fatalf("Load(RenderYAML output): %v\n%s", err, out)
	}
	for name, got := range map[string]*time.Duration{
		"tests_timeout": resolved.TestsTimeout, "agent_run_timeout": resolved.AgentRunTimeout,
		"review_timeout": resolved.ReviewTimeout, "cleanup_timeout": resolved.CleanupTimeout,
	} {
		if got == nil || *got != UnlimitedTimeout {
			t.Errorf("Load(render) %s = %v, want the sentinel (the rendered 0s loads unlimited)", name, got)
		}
	}
}

// TestRenderYAMLSlimParseSalvage pins the slim section's render contract
// for the two new keys: the parse salvage timeout rides the durationValue
// family — unset renders absent, an explicit 0 renders as its own loadable
// "0s" (never the sentinel's duration string, never a nanosecond int) —
// and disable_plan_review renders only when the key was set. The render
// round-trips byte for byte, and Load resolves the rendered file back to
// the values the operator ran.
func TestRenderYAMLSlimParseSalvage(t *testing.T) {
	raw, err := LoadRaw(writeConfig(t, ""))
	if err != nil {
		t.Fatalf("LoadRaw(empty): %v", err)
	}
	out, err := raw.RenderYAML()
	if err != nil {
		t.Fatalf("RenderYAML: %v", err)
	}
	for _, key := range []string{"parse_salvage_timeout", "disable_plan_review"} {
		if strings.Contains(out, key) {
			t.Errorf("RenderYAML(empty) printed the unset %s — an absent key renders absent:\n%s", key, out)
		}
	}
	if leaked := UnlimitedTimeout.String(); strings.Contains(out, leaked) {
		t.Errorf("RenderYAML(empty) leaked the sentinel %q:\n%s", leaked, out)
	}

	// The explicit-0 and explicit-value renders: each present key renders,
	// the output parses back to itself byte for byte, and a Load of the
	// rendered file resolves the values the render displayed.
	for _, c := range []struct {
		name     string
		cfgYAML  string
		want     string
		notWant  string
		resolves func(t *testing.T, cfg Config)
	}{
		{
			name:    "an explicit 0s renders its own unlimited marker",
			cfgYAML: "slim:\n  parse_salvage_timeout: 0s\n",
			want:    "parse_salvage_timeout: 0s",
			notWant: UnlimitedTimeout.String(),
			resolves: func(t *testing.T, cfg Config) {
				if cfg.Slim.SlimParseSalvageTimeout == nil || *cfg.Slim.SlimParseSalvageTimeout != UnlimitedTimeout {
					t.Errorf("Load(render) SlimParseSalvageTimeout = %v, want the sentinel", cfg.Slim.SlimParseSalvageTimeout)
				}
			},
		},
		{
			name:    "an explicit value renders loadable",
			cfgYAML: "slim:\n  parse_salvage_timeout: 45m\n",
			want:    "parse_salvage_timeout: 45m0s",
			resolves: func(t *testing.T, cfg Config) {
				if cfg.Slim.SlimParseSalvageTimeout == nil || *cfg.Slim.SlimParseSalvageTimeout != 45*time.Minute {
					t.Errorf("Load(render) SlimParseSalvageTimeout = %v, want 45m", cfg.Slim.SlimParseSalvageTimeout)
				}
			},
		},
		{
			name:    "an explicit opt-out renders verbatim",
			cfgYAML: "slim:\n  disable_plan_review: true\n",
			want:    "disable_plan_review: true",
			resolves: func(t *testing.T, cfg Config) {
				if cfg.Slim.DisablePlanReview == nil || !*cfg.Slim.DisablePlanReview {
					t.Errorf("Load(render) DisablePlanReview = %v, want true", cfg.Slim.DisablePlanReview)
				}
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			raw, err := LoadRaw(writeConfig(t, c.cfgYAML))
			if err != nil {
				t.Fatalf("LoadRaw: %v", err)
			}
			out, err := raw.RenderYAML()
			if err != nil {
				t.Fatalf("RenderYAML: %v", err)
			}
			if !strings.Contains(out, c.want) {
				t.Errorf("RenderYAML output is missing %q:\n%s", c.want, out)
			}
			if c.notWant != "" && strings.Contains(out, c.notWant) {
				t.Errorf("RenderYAML output leaked %q:\n%s", c.notWant, out)
			}

			back, err := LoadRaw(writeConfig(t, out))
			if err != nil {
				t.Fatalf("parse RenderYAML output: %v\n%s", err, out)
			}
			roundTrip, err := back.RenderYAML()
			if err != nil {
				t.Fatalf("RenderYAML round-trip: %v", err)
			}
			if roundTrip != out {
				t.Errorf("RenderYAML round-trip =\n%s\nwant\n%s", roundTrip, out)
			}

			resolved, err := Load(writeConfig(t, out))
			if err != nil {
				t.Fatalf("Load(RenderYAML output): %v\n%s", err, out)
			}
			c.resolves(t, resolved)
		})
	}
}

// TestLoadMaxOutputTokens pins the max_output_tokens knob end to end: a set
// value loads through and exports as MaxOutputTokensEnv (the var the
// jailed-round builder re-exports for claude and the aider staging
// consumes), zero/unset exports nothing so every agent keeps its own
// default, and a negative value is rejected at load time.
func TestLoadMaxOutputTokens(t *testing.T) {
	cfg, err := Load(writeConfig(t, "anthropic:\n  key: sk-ant\n  max_output_tokens: 16384\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Anthropic.MaxOutputTokens != 16384 {
		t.Errorf("Anthropic.MaxOutputTokens = %d, want 16384", cfg.Anthropic.MaxOutputTokens)
	}
	if got, want := agentEnvValue(t, cfg.AgentEnv(), MaxOutputTokensEnv), "16384"; got != want {
		t.Errorf("AgentEnv() MaxOutputTokensEnv = %q, want %q", got, want)
	}

	for _, doc := range []string{
		"anthropic:\n  key: sk-ant\n  max_output_tokens: 0\n",
		"anthropic:\n  key: sk-ant\n",
	} {
		cfg, err := Load(writeConfig(t, doc))
		if err != nil {
			t.Fatalf("Load(%q): %v", doc, err)
		}
		for _, kv := range cfg.AgentEnv() {
			if strings.HasPrefix(kv, MaxOutputTokensEnv+"=") {
				t.Errorf("AgentEnv() leaked %q with max_output_tokens unset/zero (%q)", kv, doc)
			}
		}
	}

	if _, err := Load(writeConfig(t, "anthropic:\n  max_output_tokens: -1\n")); err == nil ||
		!strings.Contains(err.Error(), "anthropic.max_output_tokens") ||
		!strings.Contains(err.Error(), "must not be negative") {
		t.Errorf("Load(max_output_tokens: -1) err = %v, want an anthropic.max_output_tokens rejection", err)
	}
}

// TestLoadSamplerKnobs pins the openai section's six sampler knobs: a set
// value loads through and exports under its DAEDALUS_* name (the aider
// staging's only channel), zero/unset exports nothing — absent means the
// field is omitted from the staged request, never sent as a default — a
// negative value is rejected for the five whose API range is non-negative,
// while presence_penalty's legal [-2, 2] range makes a negative value a
// valid load, and NaN/Inf are rejected for all six (they would render as
// non-float literals in the staged aider settings).
func TestLoadSamplerKnobs(t *testing.T) {
	knobs := []struct {
		yamlKey string
		envVar  string
		value   string
		negOK   bool
	}{
		{"temperature", TemperatureEnv, "0.2", false},
		{"top_p", TopPEnv, "0.95", false},
		{"presence_penalty", PresencePenaltyEnv, "-0.5", true},
		{"top_k", TopKEnv, "40", false},
		{"min_p", MinPEnv, "0.05", false},
		{"repetition_penalty", RepetitionPenaltyEnv, "1.05", false},
	}
	for _, k := range knobs {
		t.Run(k.yamlKey+" exports when set", func(t *testing.T) {
			cfg, err := Load(writeConfig(t, "openai:\n  "+k.yamlKey+": "+k.value+"\n"))
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if got, want := agentEnvValue(t, cfg.AgentEnv(), k.envVar), k.value; got != want {
				t.Errorf("AgentEnv() %s = %q, want %q", k.envVar, got, want)
			}
		})
		t.Run(k.yamlKey+" omitted when unset", func(t *testing.T) {
			for _, doc := range []string{
				"openai:\n  " + k.yamlKey + ": 0\n",
				"openai:\n  url: https://selfhost.example/v1\n",
			} {
				cfg, err := Load(writeConfig(t, doc))
				if err != nil {
					t.Fatalf("Load(%q): %v", doc, err)
				}
				for _, kv := range cfg.AgentEnv() {
					if strings.HasPrefix(kv, k.envVar+"=") {
						t.Errorf("AgentEnv() leaked %q with %s unset/zero (%q)", kv, k.yamlKey, doc)
					}
				}
			}
		})
		t.Run(k.yamlKey+" negative", func(t *testing.T) {
			_, err := Load(writeConfig(t, "openai:\n  "+k.yamlKey+": -1\n"))
			if k.negOK {
				if err != nil {
					t.Fatalf("Load(%s: -1): %v, want a legal load (API range is [-2, 2])", k.yamlKey, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "openai."+k.yamlKey) ||
				!strings.Contains(err.Error(), "must not be negative") {
				t.Errorf("Load(%s: -1) err = %v, want an openai.%s rejection", k.yamlKey, err, k.yamlKey)
			}
		})
		t.Run(k.yamlKey+" rejects non-finite", func(t *testing.T) {
			for _, lit := range []string{".nan", ".inf", "-.inf"} {
				if _, err := Load(writeConfig(t, "openai:\n  "+k.yamlKey+": "+lit+"\n")); err == nil ||
					!strings.Contains(err.Error(), "openai."+k.yamlKey) ||
					!strings.Contains(err.Error(), "finite") {
					t.Fatalf("Load(%s: %s) err = %v, want an openai.%s rejection", k.yamlKey, lit, err, k.yamlKey)
				}
			}
		})
	}
}

// TestStreamSetting pins the stream toggle's tri-state semantics, the same
// shape as Thinking: an absent key (and an explicit YAML null) reports
// not-set so every agent keeps its own streaming default; an explicit
// true/false reports "on"/"off".
func TestStreamSetting(t *testing.T) {
	for _, c := range []struct {
		name    string
		yaml    string
		wantVal string
		wantOK  bool
	}{
		{"absent", "", "", false},
		{"explicit null", "stream: null\n", "", false},
		{"explicit true", "stream: true\n", "on", true},
		{"explicit false", "stream: false\n", "off", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg, err := Load(writeConfig(t, c.yaml))
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			got, ok := cfg.StreamSetting()
			if got != c.wantVal || ok != c.wantOK {
				t.Errorf("StreamSetting() = (%q, %v), want (%q, %v)", got, ok, c.wantVal, c.wantOK)
			}
		})
	}
}

// TestProviderEnvVarsIncludesKnobExports pins that the seven new knob exports
// are in the scrub/restore list: a daemon must clear ambient values (real
// worker shells carry them once a config sets the knobs), or an unset
// config's knobs would be silently overridden by whatever the invoking
// shell inherited.
func TestProviderEnvVarsIncludesKnobExports(t *testing.T) {
	have := ProviderEnvVars()
	for _, name := range []string{
		MaxOutputTokensEnv,
		TopPEnv,
		TemperatureEnv,
		PresencePenaltyEnv,
		TopKEnv,
		MinPEnv,
		RepetitionPenaltyEnv,
	} {
		if !slices.Contains(have, name) {
			t.Errorf("ProviderEnvVars() = %v, want %s listed", have, name)
		}
	}
}

// TestWorkerEnvVarsExactMembership pins WorkerEnvVars' exact membership,
// both directions: a member dropped from the list stops being scrubbed
// and the ambient value rides the jailed passthrough back into the test
// pins, while a spurious addition is worse — it is dropped from the
// detached daemon's inherited env at spawn forever (AllWorkerEnvVars →
// envWithoutWorkerVars) although runWorker never re-exports it, silently
// changing daemon behavior with every suite green. The list must equal
// exactly these twelve names (set equality + length); OPENCODE_CONFIG is
// the one deliberate non-re-exported member (the opencode bridge stages
// it round-scoped), DAEDALUS_WORKER_DAEMON the daemon marker carried on
// the spawned daemon's env (worker.go's daemonEnv),
// DAEDALUS_AI_MEMORY_STATE the jailed ai-memory option's resolved state
// dir, exported only when the section is enabled, and
// DAEDALUS_CODEX_MCP_PORTS the jailed codex rounds' MCP-forward set —
// the codex config's loopback ports resolved once at worker start and
// comma-joined, exported only when the derivation yields ports (both in
// the mirrors' load-bearing-absence shape — runWorker unsets them
// symmetrically). An intentional addition requires touching this pin,
// which is the point. The add direction against runWorker's actual
// export set is guarded by TestRunWorkerExportsAreScrubbed in
// cmd/daedalus.
func TestWorkerEnvVarsExactMembership(t *testing.T) {
	want := []string{
		"DAEDALUS_WORKER_NAME",
		"DAEDALUS_MAX_CONCURRENT_AGENT_RUNS",
		"DAEDALUS_MAX_CONCURRENT_TESTS",
		"DAEDALUS_SLIM",
		"DAEDALUS_SLIM_PARSER_MODEL",
		"DAEDALUS_THINKING",
		"DAEDALUS_STREAM",
		"DAEDALUS_AGENT",
		"DAEDALUS_AI_MEMORY_STATE",
		"DAEDALUS_CODEX_MCP_PORTS",
		"OPENCODE_CONFIG",
		"DAEDALUS_WORKER_DAEMON",
	}
	have := WorkerEnvVars()
	if len(have) != len(want) {
		t.Errorf("WorkerEnvVars() carries %d names, want exactly %d — a spurious member would be scrubbed from the daemon at spawn but never re-exported", len(have), len(want))
	}
	haveSet := map[string]bool{}
	for _, name := range have {
		haveSet[name] = true
		if !slices.Contains(want, name) {
			t.Errorf("WorkerEnvVars() lists %s, want only the pinned runWorker exports plus the OPENCODE_CONFIG carve-out", name)
		}
	}
	for _, name := range want {
		if !haveSet[name] {
			t.Errorf("WorkerEnvVars() = %v, want %s listed", have, name)
		}
	}
}

// TestAgentEnvKeysAreProviderEnvVars closes the dynamic export loop
// site by construction: runWorker's only variable-argument os.Setenv
// applies exactly the AgentEnv pairs, so every key AgentEnv can emit
// must be in ProviderEnvVars — a new add() family missing from the list
// would ride the jailed os.Environ() passthrough into every jailed
// suite on a serving worker while every suite stays green on dev hosts.
// The scan is a total go/ast walk of the AgentEnv FuncDecl in this
// package's source, not a text regex: a call wrapped across lines and
// a comment mentioning add() cannot be misread, and the FuncDecl anchor
// survives code motion above the function. The walk is total, not
// filtered: every CallExpr callee must be on the explicit allowlist
// (the add/addFloat key helpers and the strconv formatters they call),
// any direct assignment to or append onto the env slice fails, and the
// two helper closures are the only skipped subtrees — their internal
// env appends are the sanctioned mechanism itself. A third helper, a
// direct append, or a new call shape therefore breaks this test loudly
// and forces an intentional pin update instead of riding silently. Key
// sites are counted against wantSites exactly: a renamed closure, a
// helper extraction, or any silent under-count fails.
func TestAgentEnvKeysAreProviderEnvVars(t *testing.T) {
	agentEnvConsts := map[string]string{
		"ContextTokensEnv":      ContextTokensEnv,
		"MaxOutputTokensEnv":    MaxOutputTokensEnv,
		"TopPEnv":               TopPEnv,
		"TemperatureEnv":        TemperatureEnv,
		"PresencePenaltyEnv":    PresencePenaltyEnv,
		"TopKEnv":               TopKEnv,
		"MinPEnv":               MinPEnv,
		"RepetitionPenaltyEnv":  RepetitionPenaltyEnv,
		"ReviewerURLEnv":        ReviewerURLEnv,
		"ReviewerKeyEnv":        ReviewerKeyEnv,
		"VerdictRepairURLEnv":   VerdictRepairURLEnv,
		"VerdictRepairModelEnv": VerdictRepairModelEnv,
		"VerdictRepairKeyEnv":   VerdictRepairKeyEnv,
	}
	const (
		wantSites  = 27
		envVarName = "env"
	)
	// This scan and TestRunWorkerExportsAreScrubbed (cmd/daedalus) are
	// deliberate twins — the same go/ast machinery twice rather than a
	// shared internal package at this size; change both or fold later.
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "config.go", configSource, 0)
	if err != nil {
		t.Fatalf("parse config.go: %v", err)
	}
	var agentEnv *ast.FuncDecl
	for _, decl := range file.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Name.Name == "AgentEnv" && fn.Recv != nil {
			agentEnv = fn
			break
		}
	}
	if agentEnv == nil {
		t.Fatal("AgentEnv not found in config.go — re-anchor the scan")
	}
	sites := 0
	closures := map[string]bool{}
	ast.Inspect(agentEnv.Body, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.AssignStmt:
			for _, lhs := range node.Lhs {
				id, ok := lhs.(*ast.Ident)
				if !ok {
					continue
				}
				if id.Name == envVarName {
					t.Fatalf("AgentEnv: direct assignment to the %s slice — new families must go through the add/addFloat closures or update this pin", envVarName)
				}
				// the sanctioned helper closures: record and skip their
				// bodies (their internal env appends are the mechanism
				// itself, not additional export families)
				if (id.Name == "add" || id.Name == "addFloat") && len(node.Lhs) == 1 && len(node.Rhs) == 1 {
					if _, isLit := node.Rhs[0].(*ast.FuncLit); isLit {
						closures[id.Name] = true
						return false
					}
				}
			}
		case *ast.CallExpr:
			switch fn := node.Fun.(type) {
			case *ast.Ident:
				if fn.Name == "append" && len(node.Args) > 0 {
					if arg0, ok := node.Args[0].(*ast.Ident); ok && arg0.Name == envVarName {
						t.Fatalf("AgentEnv: direct append onto the %s slice — new families must go through the add/addFloat closures or update this pin", envVarName)
					}
				}
				if fn.Name != "add" && fn.Name != "addFloat" {
					t.Fatalf("AgentEnv: call to %s — not on the scan's allowlist; extend the allowlist consciously if this is a new key family", fn.Name)
				}
			case *ast.SelectorExpr:
				// method/package-func calls cannot put a key into the
				// local env slice except through an assignment, and
				// assignments to env are fatal above — no allowlist needed
			default:
				t.Fatalf("AgentEnv: unresolved call expression — extend the scan")
			}
			id, ok := node.Fun.(*ast.Ident)
			if !ok || (id.Name != "add" && id.Name != "addFloat") {
				return true
			}
			if len(node.Args) == 0 {
				t.Fatalf("AgentEnv: %s call without arguments", id.Name)
			}
			sites++
			switch arg := node.Args[0].(type) {
			case *ast.BasicLit:
				if arg.Kind != token.STRING {
					t.Fatalf("AgentEnv: %s first argument is a %s literal, not a string — resolve by hand", id.Name, arg.Kind)
				}
				lit, err := strconv.Unquote(arg.Value)
				if err != nil {
					t.Fatalf("AgentEnv: string literal %s does not unquote: %v", arg.Value, err)
				}
				if !slices.Contains(ProviderEnvVars(), lit) {
					t.Errorf("AgentEnv adds %s, want it listed in ProviderEnvVars() so runWorker's export loop stays inside the scrub set", lit)
				}
			case *ast.Ident:
				resolved, ok := agentEnvConsts[arg.Name]
				if !ok {
					t.Fatalf("AgentEnv adds %s — an env constant the scan does not resolve; extend agentEnvConsts (and ProviderEnvVars, if new)", arg.Name)
				}
				if !slices.Contains(ProviderEnvVars(), resolved) {
					t.Errorf("AgentEnv adds %s, want it listed in ProviderEnvVars() so runWorker's export loop stays inside the scrub set", resolved)
				}
			default:
				t.Fatalf("AgentEnv: %s first argument is an expression the scan does not resolve — extend the scan or the scrub list", id.Name)
			}
		}
		return true
	})
	for _, name := range []string{"add", "addFloat"} {
		if !closures[name] {
			t.Errorf("AgentEnv carries no %s closure definition — the scan's sanctioned mechanism changed; re-anchor the pin", name)
		}
	}
	if sites != wantSites {
		t.Errorf("AgentEnv carries %d add/addFloat key sites, want exactly %d — a silent under-count must fail; adjust wantSites consciously when the family list changes", sites, wantSites)
	}
}

// TestRoleOverrideEnvExports pins the per-role provider override groups'
// env channel (RoleOverrideEnv — the loop runWorker applies and the
// dynamic os.Setenv site TestRunWorkerExportsAreScrubbed re-anchored to
// cover): only explicitly-set fields export, so an all-unset config
// exports nothing and a subset exports exactly its set fields; the
// thinking knobs speak only the off value ("off"); a context window
// exports only when positive. A fully-set config emits exactly the
// RoleOverrideEnvVars family — no stray exports, no dead list entries —
// and every name in that family is in ProviderEnvVars, the scrub set the
// worker's unset-symmetry loop and the daemon spawn both key on (the
// same closure of the dynamic export site TestAgentEnvKeysAreProviderEnvVars
// provides for AgentEnv). A negative context_tokens is a load error on
// each of the three sections — the groups stage the same window var the
// serving section does, so a negative is the same export bug there.
func TestRoleOverrideEnvExports(t *testing.T) {
	if env := (Config{}).RoleOverrideEnv(); len(env) != 0 {
		t.Errorf("RoleOverrideEnv() on an all-unset config = %v, want empty (absent means the fallback chain, never a signal)", env)
	}

	full := Config{
		Dev:           RoleOverrideConfig{URL: "https://dev.example", Key: "sk-dev", Model: "qwen3-dev", ContextTokens: 131072, DisableThinking: true},
		Reviewer:      RoleOverrideConfig{ContextTokens: 65536},
		FinalReviewer: RoleOverrideConfig{URL: "https://final.example", Key: "sk-final", Model: "qwen3-final", ContextTokens: 262144, DisableThinking: true},
	}
	env := full.RoleOverrideEnv()
	got := make([]string, 0, len(env))
	for _, kv := range env {
		name, value, ok := strings.Cut(kv, "=")
		if !ok {
			t.Fatalf("RoleOverrideEnv() entry %q is not key=value", kv)
		}
		got = append(got, name)
		if value == "" {
			t.Errorf("RoleOverrideEnv() exported %s with an empty value; unset fields must export nothing", name)
		}
	}
	want := RoleOverrideEnvVars()
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("fully-set config exported %v, want exactly the RoleOverrideEnvVars family %v", got, want)
	}
	for _, name := range want {
		if !slices.Contains(ProviderEnvVars(), name) {
			t.Errorf("RoleOverrideEnvVars() lists %s, want it in ProviderEnvVars() — an unscrubbed export rides the jailed passthrough", name)
		}
	}

	for _, wantKV := range []string{
		DevURLEnv + "=https://dev.example", DevKeyEnv + "=sk-dev", DevModelEnv + "=qwen3-dev",
		DevContextTokensEnv + "=131072", DevThinkingEnv + "=off",
		ReviewerContextTokensEnv + "=65536",
		FinalReviewerURLEnv + "=https://final.example", FinalReviewerKeyEnv + "=sk-final", FinalReviewerModelEnv + "=qwen3-final",
		FinalReviewerContextTokensEnv + "=262144", FinalReviewerThinkingEnv + "=off",
	} {
		if !slices.Contains(env, wantKV) {
			t.Errorf("RoleOverrideEnv() = %v, want %q", env, wantKV)
		}
	}

	// Subsets: only the set fields travel — a dev model+window config
	// exports exactly two entries, the reviewer window alone one, and a
	// final_reviewer disable_thinking alone the single off signal.
	subset := Config{Dev: RoleOverrideConfig{Model: "qwen3-dev", ContextTokens: 4096}}
	if got, want := subset.RoleOverrideEnv(), []string{DevModelEnv + "=qwen3-dev", DevContextTokensEnv + "=4096"}; !slices.Equal(got, want) {
		t.Errorf("dev subset RoleOverrideEnv() = %v, want %v", got, want)
	}
	subset = Config{Reviewer: RoleOverrideConfig{ContextTokens: 8192}}
	if got, want := subset.RoleOverrideEnv(), []string{ReviewerContextTokensEnv + "=8192"}; !slices.Equal(got, want) {
		t.Errorf("reviewer window subset RoleOverrideEnv() = %v, want %v", got, want)
	}
	subset = Config{FinalReviewer: RoleOverrideConfig{DisableThinking: true}}
	if got, want := subset.RoleOverrideEnv(), []string{FinalReviewerThinkingEnv + "=off"}; !slices.Equal(got, want) {
		t.Errorf("final_reviewer thinking subset RoleOverrideEnv() = %v, want %v", got, want)
	}

	// A zero window and an unset (false) thinking knob export nothing even
	// next to set siblings; a negative window is a load error per section.
	mixed := Config{Dev: RoleOverrideConfig{Model: "qwen3-dev"}, Reviewer: RoleOverrideConfig{DisableThinking: false}}
	for _, kv := range mixed.RoleOverrideEnv() {
		if strings.HasPrefix(kv, DevContextTokensEnv+"=") || strings.HasPrefix(kv, ReviewerContextTokensEnv+"=") ||
			strings.HasPrefix(kv, DevThinkingEnv+"=") || strings.HasPrefix(kv, ReviewerThinkingEnv+"=") {
			t.Errorf("RoleOverrideEnv() leaked an unset-dimension signal %q", kv)
		}
	}
	for _, doc := range []string{
		"dev:\n  context_tokens: -1\n",
		"reviewer:\n  context_tokens: -5\n",
		"final_reviewer:\n  context_tokens: -1\n",
	} {
		if _, err := Load(writeConfig(t, doc)); err == nil || !strings.Contains(err.Error(), "must not be negative") {
			t.Errorf("Load(%q) err = %v, want a negative-context_tokens rejection", doc, err)
		}
	}
}

// TestBugFilingDir pins the effective-dir resolution: off (the section
// absent, or enabled: false) returns "" — the off signal the env export
// and the prompt render sites key on; enabled without a dir keeps the
// historical DefaultBugDir path; an explicit dir loads through verbatim.
func TestBugFilingDir(t *testing.T) {
	for _, tc := range []struct {
		name, doc, want string
	}{
		{name: "absent", doc: "", want: ""},
		{name: "disabled", doc: "bug_filing:\n  enabled: false\n  dir: docs/bugs\n", want: ""},
		{name: "enabled default dir", doc: "bug_filing:\n  enabled: true\n", want: DefaultBugDir},
		{name: "enabled explicit dir", doc: "bug_filing:\n  enabled: true\n  dir: docs/known-bugs\n", want: "docs/known-bugs"},
	} {
		cfg, err := Load(writeConfig(t, tc.doc))
		if err != nil {
			t.Fatalf("%s: Load: %v", tc.name, err)
		}
		if got := cfg.BugFilingDir(); got != tc.want {
			t.Errorf("%s: BugFilingDir() = %q, want %q", tc.name, got, tc.want)
		}
	}
}

// TestValidateBugDir pins the path-safety classes a worktree-relative
// folder must satisfy: absolute paths, ".." escaping the root, and empty
// or dot components are rejected, while equivalent spellings ("a/./b",
// "a//b", trailing slash) normalize to the same clean path and load.
func TestValidateBugDir(t *testing.T) {
	for _, dir := range []string{"backlog/bugs", "docs", "a/./b", "a//b", "a/"} {
		if err := ValidateBugDir(dir); err != nil {
			t.Errorf("ValidateBugDir(%q) = %v, want nil", dir, err)
		}
	}
	for _, dir := range []string{"/abs", "", ".", "..", "../up", "a/../..", "a/..", "~", "~/bugs"} {
		if err := ValidateBugDir(dir); err == nil {
			t.Errorf("ValidateBugDir(%q) = nil, want an error", dir)
		}
	}
}

// TestLoadBugFilingValidation pins that the path-safety gate arms only
// when filing is on: an off toggle never renders a dir anywhere, so a
// garbage dir loads fine disabled but is rejected at load — with the
// section named — once enabled.
func TestLoadBugFilingValidation(t *testing.T) {
	if _, err := Load(writeConfig(t, "bug_filing:\n  enabled: false\n  dir: ../escape\n")); err != nil {
		t.Fatalf("Load (off): %v", err)
	}
	_, err := Load(writeConfig(t, "bug_filing:\n  enabled: true\n  dir: ../escape\n"))
	if err == nil || !strings.Contains(err.Error(), "bug_filing:") || !strings.Contains(err.Error(), "must not escape the worktree root") {
		t.Fatalf("Load (on, escaping dir) error = %v, want a bug_filing path-safety rejection", err)
	}
}

// TestProviderEnvVarsIncludesBugDir pins that DAEDALUS_BUG_DIR is in the
// scrub/restore list: a daemon spawn must clear ambient values, or an
// off-config worker would silently inherit a stale shell export that
// re-enables filing.
func TestProviderEnvVarsIncludesBugDir(t *testing.T) {
	if !slices.Contains(ProviderEnvVars(), BugDirEnv) {
		t.Errorf("ProviderEnvVars() = %v, want %s listed", ProviderEnvVars(), BugDirEnv)
	}
}

// TestLoadSharedTestQueue pins the shared_test_queue toggle's pointer
// semantics: an absent key and an explicit true both report the
// fleet-shared routing — the historical behavior, and what a config from
// before the knob means — and only an explicit false opts this
// deployment's suites onto its own derived queue.
func TestLoadSharedTestQueue(t *testing.T) {
	for _, c := range []struct {
		name string
		yaml string
		want bool
	}{
		{"absent", "", true},
		{"explicit true", "shared_test_queue: true\n", true},
		{"explicit false", "shared_test_queue: false\n", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg, err := Load(writeConfig(t, c.yaml))
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if got := cfg.SharesTestQueue(); got != c.want {
				t.Errorf("SharesTestQueue() = %v (SharedTestQueue = %v), want %v", got, cfg.SharedTestQueue, c.want)
			}
		})
	}
}

// TestLoadDependency pins the dependency section's decode and tri-state
// defaults: an absent section is the historical refusal posture (enabled,
// but with no fallback branch there is nowhere to release to), only an
// explicit false disables, and every skip flag — skip_parked included —
// defaults off: moving past any stopped state, even a park whose work
// survives, is an explicit choice.
func TestLoadDependency(t *testing.T) {
	t.Run("absent section is enabled with no fallback", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, ""))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if !cfg.Dependency.EnabledOrDefault() {
			t.Error("EnabledOrDefault() = false on an absent section, want true")
		}
		if cfg.Dependency.SkipParkedOrDefault() {
			t.Error("SkipParkedOrDefault() = true on an absent section, want false — the skip-parked default rides with every other skip flag now")
		}
		if cfg.Dependency.ReleasePosture() {
			t.Error("ReleasePosture() = true with no fallback_branch, want false — a release with nowhere to land is the refusal")
		}
	})

	t.Run("explicit flags decode", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, ""+
			"dependency:\n"+
			"  enabled: true\n"+
			"  fallback_branch: release-base\n"+
			"  skip_parked: false\n"+
			"  skip_failed: true\n"+
			"  skip_stuck: true\n"+
			"  skip_canceled: true\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if cfg.Dependency.FallbackBranch != "release-base" {
			t.Errorf("FallbackBranch = %q, want release-base", cfg.Dependency.FallbackBranch)
		}
		if cfg.Dependency.Enabled == nil || !*cfg.Dependency.Enabled {
			t.Errorf("Enabled = %v, want the explicit true decoded into the pointer", cfg.Dependency.Enabled)
		}
		if cfg.Dependency.SkipParked == nil || *cfg.Dependency.SkipParked {
			t.Errorf("SkipParked = %v, want the explicit false decoded into the pointer", cfg.Dependency.SkipParked)
		}
		if cfg.Dependency.SkipParkedOrDefault() {
			t.Error("SkipParkedOrDefault() = true, want the explicit false")
		}
		if !cfg.Dependency.SkipFailed || !cfg.Dependency.SkipStuck || !cfg.Dependency.SkipCanceled {
			t.Errorf("skip flags = %v/%v/%v, want all true", cfg.Dependency.SkipFailed, cfg.Dependency.SkipStuck, cfg.Dependency.SkipCanceled)
		}
		if !cfg.Dependency.ReleasePosture() {
			t.Error("ReleasePosture() = false, want true (enabled with a fallback branch)")
		}
	})

	t.Run("an explicit skip_parked true is the one on position", func(t *testing.T) {
		// The default flipped off, so an explicit true is the only way the
		// parked skip can fire — the tri-state must still decode it.
		cfg, err := Load(writeConfig(t, ""+
			"dependency:\n"+
			"  enabled: true\n"+
			"  fallback_branch: release-base\n"+
			"  skip_parked: true\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if cfg.Dependency.SkipParked == nil || !*cfg.Dependency.SkipParked {
			t.Errorf("SkipParked = %v, want the explicit true decoded into the pointer", cfg.Dependency.SkipParked)
		}
		if !cfg.Dependency.SkipParkedOrDefault() {
			t.Error("SkipParkedOrDefault() = false on an explicit true, want true")
		}
	})

	t.Run("explicit enabled false disables the section", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "dependency:\n  enabled: false\n  fallback_branch: release-base\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if cfg.Dependency.EnabledOrDefault() {
			t.Error("EnabledOrDefault() = true on an explicit false, want false")
		}
		if cfg.Dependency.ReleasePosture() {
			t.Error("ReleasePosture() = true while disabled, want false — enabled: false restores the unconditional refusal whatever the other fields say")
		}
	})

	t.Run("unknown key under dependency is rejected", func(t *testing.T) {
		_, err := Load(writeConfig(t, "dependency:\n  fallback_branchn: typo\n"))
		if err == nil || !strings.Contains(err.Error(), "fallback_branchn") {
			t.Errorf("Load(unknown dependency key) err = %v, want the strict-decode rejection naming the key", err)
		}
	})
}

// TestReleasePosture pins the posture gate both the submit preflight and the
// workflow key on: enabled with a resolved fallback branch, and nothing
// else — the zero value (a run whose input predates the field) refuses,
// replay-safe in the loud direction.
func TestReleasePosture(t *testing.T) {
	if (DependencyConfig{}).ReleasePosture() {
		t.Error("zero DependencyConfig is in release posture, want refusal")
	}
	enabledNoBranch := DependencyConfig{SkipParked: new(bool)}
	if enabledNoBranch.ReleasePosture() {
		t.Error("enabled with no fallback branch is in release posture, want refusal")
	}
	disabled := false
	disabledWithBranch := DependencyConfig{FallbackBranch: "b", Enabled: &disabled}
	if disabledWithBranch.ReleasePosture() {
		t.Error("disabled section with a fallback branch is in release posture, want refusal")
	}
	if !(DependencyConfig{FallbackBranch: "b"}).ReleasePosture() {
		t.Error("enabled section with a fallback branch refuses, want release posture")
	}
}

// TestDerivedSuiteQueueName pins TestQueueFor's naming: the deployment's
// main task queue plus the "-test" suffix — the name the "-test"-suffix
// validation (TestLoadRejectsTestSuffixQueue) must keep out of the main
// queue namespace.
func TestDerivedSuiteQueueName(t *testing.T) {
	for queue, want := range map[string]string{
		DefaultTaskQueue: DefaultTaskQueue + "-test",
		"q7":             "q7-test",
	} {
		if got := TestQueueFor(queue); got != want {
			t.Errorf("TestQueueFor(%q) = %q, want %q", queue, got, want)
		}
	}
}

// TestLoadRejectsTestSuffixQueue pins the derived-queue collision gate: a
// main queue carrying the "-test" suffix would derive a suite queue
// colliding with the stem name's deployment, so it is rejected at load
// with the collision named, while names merely containing "test" as a
// substring or prefix stay legal.
func TestLoadRejectsTestSuffixQueue(t *testing.T) {
	_, err := Load(writeConfig(t, "temporal:\n  task_queue: dev-test\n"))
	if err == nil || !strings.Contains(err.Error(), "-test") || !strings.Contains(err.Error(), "dev") {
		t.Fatalf("Load(task_queue: dev-test) err = %v, want a -test-suffix rejection naming the derivation", err)
	}
	for _, q := range []string{"dev-testing", "test-dev", "attest"} {
		if _, err := Load(writeConfig(t, "temporal:\n  task_queue: "+q+"\n")); err != nil {
			t.Errorf("Load(task_queue: %s): %v, want accepted", q, err)
		}
	}
}

// TestRenderYAMLSharedTestQueue pins the toggle's `daedalus config` render:
// an explicit opt-out prints verbatim and parses back to the same
// opt-out. The comparison checks the effective value rather than struct
// equality: two separately parsed Configs carrying an explicit false hold
// distinct *bool pointers, so == would report them unequal (the
// pointer-field wart in Config's comparability), while the round trip's
// contract is about the values.
func TestRenderYAMLSharedTestQueue(t *testing.T) {
	raw, err := LoadRaw(writeConfig(t, "tests_timeout: 45m\nagent_run_timeout: 30m\nreview_timeout: 15m\ncleanup_timeout: 5m\nshared_test_queue: false\n"))
	if err != nil {
		t.Fatalf("LoadRaw: %v", err)
	}
	out, err := raw.RenderYAML()
	if err != nil {
		t.Fatalf("RenderYAML: %v", err)
	}
	if !strings.Contains(out, "shared_test_queue: false") {
		t.Errorf("RenderYAML output is missing the explicit opt-out:\n%s", out)
	}
	// Round-trip through Load, the way `daedalus config` consumers would.
	// The doc pins every duration: the render of an unset duration is a
	// bare 0, which Load's time.Duration decode rejects outright (filed
	// separately), and the round trip here must not stand on that bug.
	back, err := Load(writeConfig(t, out))
	if err != nil {
		t.Fatalf("Load(RenderYAML output): %v\n%s", err, out)
	}
	if back.SharedTestQueue == nil || *back.SharedTestQueue {
		t.Errorf("round-trip SharedTestQueue = %v, want an explicit false", back.SharedTestQueue)
	}
	if back.SharesTestQueue() {
		t.Error("round-trip SharesTestQueue() = true, want false")
	}
}

// TestTestOutputDir pins the effective-dir resolution: off (the section
// absent, or enabled: false) returns "" — the off signal the pipeline
// input carries to the suite activity; enabled without a dir keeps
// DefaultTestOutputDir; an explicit dir loads through verbatim.
func TestTestOutputDir(t *testing.T) {
	for _, tc := range []struct {
		name, doc, want string
	}{
		{name: "absent", doc: "", want: ""},
		{name: "disabled", doc: "test_output:\n  enabled: false\n  dir: dumps\n", want: ""},
		{name: "enabled default dir", doc: "test_output:\n  enabled: true\n", want: DefaultTestOutputDir},
		{name: "enabled explicit dir", doc: "test_output:\n  enabled: true\n  dir: tmp/suite-dumps\n", want: "tmp/suite-dumps"},
	} {
		cfg, err := Load(writeConfig(t, tc.doc))
		if err != nil {
			t.Fatalf("%s: Load: %v", tc.name, err)
		}
		if got := cfg.TestOutputDir(); got != tc.want {
			t.Errorf("%s: TestOutputDir() = %q, want %q", tc.name, got, tc.want)
		}
	}
}

// TestValidateTestOutputDir pins the path-safety classes a worktree-relative
// folder must satisfy: absolute paths, ".." escaping the root, and empty
// or dot components are rejected, while equivalent spellings ("a/./b",
// "a//b", trailing slash) normalize to the same clean path and load.
func TestValidateTestOutputDir(t *testing.T) {
	for _, dir := range []string{".daedalus/test-output", "tmp", "a/./b", "a//b", "a/"} {
		if err := ValidateTestOutputDir(dir); err != nil {
			t.Errorf("ValidateTestOutputDir(%q) = %v, want nil", dir, err)
		}
	}
	for _, dir := range []string{"/abs", "", ".", "..", "../up", "a/../..", "a/..", "~", "~/dumps"} {
		if err := ValidateTestOutputDir(dir); err == nil {
			t.Errorf("ValidateTestOutputDir(%q) = nil, want an error", dir)
		}
	}
}

// TestLoadTestOutputValidation pins that the path-safety gate arms only
// when dumping is on: an off toggle never writes anything, so a garbage
// dir loads fine disabled but is rejected at load — with the section
// named — once enabled.
func TestLoadTestOutputValidation(t *testing.T) {
	if _, err := Load(writeConfig(t, "test_output:\n  enabled: false\n  dir: ../escape\n")); err != nil {
		t.Fatalf("Load (off): %v", err)
	}
	_, err := Load(writeConfig(t, "test_output:\n  enabled: true\n  dir: ../escape\n"))
	if err == nil || !strings.Contains(err.Error(), "test_output:") || !strings.Contains(err.Error(), "must not escape the worktree root") {
		t.Fatalf("Load (on, escaping dir) error = %v, want a test_output path-safety rejection", err)
	}
}

// TestRenderYAMLTestOutput pins that the test_output section renders and
// round-trips: an enabled run with an explicit dir renders the section and
// parses back to the same Config.
func TestRenderYAMLTestOutput(t *testing.T) {
	// The durations are pinned because the render of an unset duration is
	// a bare 0, which Load's time.Duration decode rejects outright (filed
	// separately) — the round trip here must not stand on that bug.
	raw, err := LoadRaw(writeConfig(t, "tests_timeout: 45m\nagent_run_timeout: 30m\nreview_timeout: 15m\ncleanup_timeout: 5m\ntest_output:\n  enabled: true\n  dir: tmp/suite-dumps\n  mirror: /host/dumps\n"))
	if err != nil {
		t.Fatalf("LoadRaw: %v", err)
	}
	out, err := raw.RenderYAML()
	if err != nil {
		t.Fatalf("RenderYAML: %v", err)
	}
	for _, want := range []string{"test_output:", "enabled: true", "dir: tmp/suite-dumps", "mirror: /host/dumps"} {
		if !strings.Contains(out, want) {
			t.Errorf("RenderYAML output is missing %q:\n%s", want, out)
		}
	}
	back, err := Load(writeConfig(t, out))
	if err != nil {
		t.Fatalf("Load(RenderYAML output): %v\n%s", err, out)
	}
	if back.TestOutput != raw.TestOutput {
		t.Errorf("round-trip TestOutput = %+v, want %+v", back.TestOutput, raw.TestOutput)
	}
	if got := back.TestOutputDir(); got != "tmp/suite-dumps" {
		t.Errorf("round-trip TestOutputDir() = %q, want tmp/suite-dumps", got)
	}
}

// TestResolveMirror pins the host-path resolution shared by
// bug_filing.mirror and test_output.mirror: empty stays empty (mirroring
// off), ~/… expands against the user's home, an already-absolute path is
// cleaned verbatim, and a relative path is rejected — the error pointing
// at dir for worktree-relative intent.
func TestResolveMirror(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	for _, tc := range []struct{ in, want string }{
		{"", ""},
		{"~/bugs", filepath.Join(home, "bugs")},
		{"/host/bugs", "/host/bugs"},
		// Cleaning normalizes redundant spellings rather than rejecting.
		{"/host//bugs/./x", "/host/bugs/x"},
	} {
		got, err := ResolveMirror("bug_filing mirror", tc.in)
		if err != nil {
			t.Errorf("ResolveMirror(%q) error = %v, want nil", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("ResolveMirror(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
	_, err := ResolveMirror("bug_filing mirror", "rel/bugs")
	if err == nil || !strings.Contains(err.Error(), "absolute") || !strings.Contains(err.Error(), "dir") {
		t.Errorf("ResolveMirror(%q) error = %v, want a rejection naming the host-path rule and dir", "rel/bugs", err)
	}
}

// TestLoadMirrorValidation pins the load-time mirror gate and its
// asymmetry with dir: a dir's path-safety gate arms only when its section
// is enabled, but a mirror is a host path validated regardless of the
// toggle — a typo fails load even while mirroring is inert, with the
// section named. Accepted shapes (absolute, ~/…) load with the raw value
// intact — resolution is the worker's job, not the load's.
func TestLoadMirrorValidation(t *testing.T) {
	for _, section := range []string{"bug_filing", "test_output"} {
		_, err := Load(writeConfig(t, section+":\n  mirror: rel/bugs\n"))
		if err == nil || !strings.Contains(err.Error(), section) || !strings.Contains(err.Error(), "absolute") {
			t.Errorf("Load(%s mirror: rel) error = %v, want a %s mirror rejection even with the section disabled", section, err, section)
		}
	}
	cfg, err := Load(writeConfig(t, "bug_filing:\n  enabled: true\n  dir: docs/bugs\n  mirror: /host/bugs\ntest_output:\n  enabled: true\n  mirror: ~/dumps\n"))
	if err != nil {
		t.Fatalf("Load (absolute and ~/… mirrors): %v", err)
	}
	if cfg.BugFiling.Mirror != "/host/bugs" {
		t.Errorf("BugFiling.Mirror = %q, want /host/bugs", cfg.BugFiling.Mirror)
	}
	if cfg.TestOutput.Mirror != "~/dumps" {
		t.Errorf("TestOutput.Mirror = %q, want the raw ~/dumps (resolution is the worker's job)", cfg.TestOutput.Mirror)
	}
}

// TestResolveMirrorMountSpecCaps pins the two caps the jail mount puts on
// the resolved host path: the filesystem root is rejected (a root mirror
// would mount a read-write window on the whole host) — including a
// redundant spelling that only cleans down to the root — and so is any
// colon (the mirror is composed into ai-jail's --rw-map <mirror>:<dir>
// mount spec, where a colon would make the SOURCE:DEST split ambiguous),
// including one introduced by tilde expansion.
func TestResolveMirrorMountSpecCaps(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, tc := range []struct{ name, in, wantErr string }{
		{"filesystem root", "/", "filesystem root"},
		{"redundant spelling cleaning to the root", "/host/..", "filesystem root"},
		{"colon in an absolute path", "/host/bugs:1", "rw-map"},
		{"colon introduced by tilde expansion", "~/bugs:1", "rw-map"},
	} {
		_, err := ResolveMirror("bug_filing mirror", tc.in)
		if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
			t.Errorf("%s: ResolveMirror(%q) error = %v, want a rejection naming %q", tc.name, tc.in, err, tc.wantErr)
		}
	}
}

// TestLoadBugDirColonGate pins the dir half of the --rw-map SOURCE:DEST
// split: with a mirror configured, a colon in bug_filing.dir is rejected
// at load (dir is composed into the mount spec's DEST half), while the
// same dir without a mirror still loads — unmounted, its bytes render
// verbatim into the round prompts and no mount spec exists to be
// ambiguous.
func TestLoadBugDirColonGate(t *testing.T) {
	_, err := Load(writeConfig(t, "bug_filing:\n  enabled: true\n  dir: back:log\n  mirror: /host/bugs\n"))
	if err == nil || !strings.Contains(err.Error(), "bug_filing") || !strings.Contains(err.Error(), "back:log") {
		t.Errorf("Load(colon dir with mirror) error = %v, want a bug_filing rejection naming the dir", err)
	}
	cfg, err := Load(writeConfig(t, "bug_filing:\n  enabled: true\n  dir: back:log\n"))
	if err != nil {
		t.Fatalf("Load(colon dir without mirror): %v", err)
	}
	if cfg.BugFiling.Dir != "back:log" {
		t.Errorf("BugFiling.Dir = %q, want back:log kept verbatim without a mirror", cfg.BugFiling.Dir)
	}
}

// TestProviderEnvVarsIncludesMirrorEnvs pins that both mirror env vars
// are in the scrub/restore list: a daemon spawn must clear ambient
// values, or an off-config worker would silently inherit a stale shell
// export pointing its rounds at the wrong host directory.
func TestProviderEnvVarsIncludesMirrorEnvs(t *testing.T) {
	for _, env := range []string{BugMirrorEnv, TestOutputMirrorEnv} {
		if !slices.Contains(ProviderEnvVars(), env) {
			t.Errorf("ProviderEnvVars() = %v, want %s listed", ProviderEnvVars(), env)
		}
	}
}

// TestResolveMirrorBareTilde pins the bare "~" spelling: ResolveMirror
// expands it to the home directory, like the shell (a past implementation
// sliced mirror[2:] on the one-byte string and panicked here, which is
// why this lives apart from TestResolveMirror, last in the file — the
// placement keeps any future panic from masking the table's results).
func TestResolveMirrorBareTilde(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	got, err := ResolveMirror("bug_filing mirror", "~")
	if err != nil {
		t.Fatalf("ResolveMirror(\"~\") error = %v, want nil", err)
	}
	if got != home {
		t.Errorf("ResolveMirror(\"~\") = %q, want %q", got, home)
	}
}

// TestAIMemoryStateDir pins the jailed ai-memory option's resolved host
// state dir — the value the worker exports as DAEDALUS_AI_MEMORY_STATE:
// off (the absent or disabled section) resolves to "" and the load-bearing
// absence is the whole answer (the worker exports nothing, the jailed-round
// builder mounts nothing); enabled with no state_dir resolves the
// ~/.ai-memory default; enabled with a state_dir resolves it through the
// mirrors' host-path rules (~/… against the home, absolute cleaned); and
// the filesystem root — and any other ResolveMirror rejection — fails the
// resolution, never a read-write window on the whole host.
func TestAIMemoryStateDir(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	for _, c := range []struct {
		name    string
		cfg     Config
		wantDir string
		wantErr string
	}{
		{"off section resolves nothing", Config{}, "", ""},
		{"explicitly disabled resolves nothing", Config{AIMemory: AIMemoryConfig{StateDir: "/srv/store"}}, "", ""},
		{"enabled default is the home's .ai-memory", Config{AIMemory: AIMemoryConfig{Enabled: true}}, filepath.Join(home, ".ai-memory"), ""},
		{"enabled ~/… state dir expands against the home", Config{AIMemory: AIMemoryConfig{Enabled: true, StateDir: "~/mem"}}, filepath.Join(home, "mem"), ""},
		{"enabled absolute state dir cleans verbatim", Config{AIMemory: AIMemoryConfig{Enabled: true, StateDir: "/srv//store/./"}}, "/srv/store", ""},
		{"enabled filesystem root rejected", Config{AIMemory: AIMemoryConfig{Enabled: true, StateDir: "/"}}, "", "filesystem root"},
		{"enabled colon state dir rejected", Config{AIMemory: AIMemoryConfig{Enabled: true, StateDir: "/srv/weird:store"}}, "", "rw-map"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := c.cfg.AIMemoryStateDir()
			if c.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), c.wantErr) {
					t.Fatalf("AIMemoryStateDir() = (%q, %v), want a rejection naming %q", got, err, c.wantErr)
				}
				if got != "" {
					t.Errorf("AIMemoryStateDir() dir = %q on error, want empty", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("AIMemoryStateDir() error = %v, want nil", err)
			}
			if got != c.wantDir {
				t.Errorf("AIMemoryStateDir() = %q, want %q", got, c.wantDir)
			}
		})
	}
}

// TestLoadAIMemoryValidation pins the ai_memory load-time gate and its
// asymmetry with the toggle: a state_dir is a host path composed into the
// jail's --rw-map spec, so it is validated regardless of enabled — a
// relative path or a colon fails load even while the option is inert (the
// mirrors' posture) — while accepted shapes load with the raw value
// intact (resolution is the worker's job) and the absent section loads
// off.
func TestLoadAIMemoryValidation(t *testing.T) {
	for _, c := range []struct {
		name    string
		doc     string
		wantErr string
	}{
		{"relative state dir rejected even when disabled", "ai_memory:\n  enabled: false\n  state_dir: rel/store\n", "absolute"},
		{"relative state dir rejected when enabled", "ai_memory:\n  enabled: true\n  state_dir: rel/store\n", "absolute"},
		{"colon state dir rejected", "ai_memory:\n  enabled: true\n  state_dir: /srv/weird:store\n", "rw-map"},
		{"filesystem root rejected", "ai_memory:\n  enabled: true\n  state_dir: /\n", "filesystem root"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := Load(writeConfig(t, c.doc))
			if err == nil || !strings.Contains(err.Error(), "ai_memory") || !strings.Contains(err.Error(), c.wantErr) {
				t.Errorf("Load error = %v, want an ai_memory rejection naming %q", err, c.wantErr)
			}
		})
	}
	cfg, err := Load(writeConfig(t, "ai_memory:\n  enabled: true\n  state_dir: /srv/store\n"))
	if err != nil {
		t.Fatalf("Load (valid enabled section): %v", err)
	}
	if cfg.AIMemory != (AIMemoryConfig{Enabled: true, StateDir: "/srv/store"}) {
		t.Errorf("AIMemory section = %+v, want the raw value kept (resolution is the worker's job)", cfg.AIMemory)
	}
	if cfg, err = Load(writeConfig(t, "")); err != nil {
		t.Fatalf("Load (absent section): %v", err)
	}
	if cfg.AIMemory != (AIMemoryConfig{}) {
		t.Errorf("AIMemory section = %+v, want the zero section — the absent section is off", cfg.AIMemory)
	}
	if dir, err := cfg.AIMemoryStateDir(); err != nil || dir != "" {
		t.Errorf("AIMemoryStateDir() on an off config = (%q, %v), want (\"\", nil)", dir, err)
	}
}

// TestAgentEnvReviewerEndpoint pins the reviewer section's env-only
// channel: a set url/key load through and export as the reviewer env vars
// runJailedRound's override reads, while an absent section exports nothing
// — reviewers then share the implementing agent's endpoint exactly as
// before.
func TestAgentEnvReviewerEndpoint(t *testing.T) {
	cfg, err := Load(writeConfig(t, "reviewer:\n  url: https://review.example\n  key: sk-review\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	env := cfg.AgentEnv()
	if got := agentEnvValue(t, env, ReviewerURLEnv); got != "https://review.example" {
		t.Errorf("AgentEnv() %s = %q, want https://review.example", ReviewerURLEnv, got)
	}
	if got := agentEnvValue(t, env, ReviewerKeyEnv); got != "sk-review" {
		t.Errorf("AgentEnv() %s = %q, want sk-review", ReviewerKeyEnv, got)
	}

	cfg, err = Load(writeConfig(t, "anthropic:\n  key: sk-only\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	for _, kv := range cfg.AgentEnv() {
		if strings.HasPrefix(kv, "DAEDALUS_REVIEWER_") {
			t.Errorf("AgentEnv() leaked %q with no reviewer section configured", kv)
		}
	}
}

// TestProviderEnvVarsIncludesReviewerEnvs pins that the reviewer vars are
// in the scrub/restore list: the worker must treat them as config-derived
// exports, or a stale inherited value would arm (or mis-arm) the reviewer
// override next to the config it is supposed to mirror.
func TestProviderEnvVarsIncludesReviewerEnvs(t *testing.T) {
	for _, name := range []string{ReviewerURLEnv, ReviewerKeyEnv, ReviewerModelEnv} {
		if !slices.Contains(ProviderEnvVars(), name) {
			t.Errorf("ProviderEnvVars() = %v, want %s listed", ProviderEnvVars(), name)
		}
	}
}

// TestProviderEnvVarsIncludesThinkingEnvs pins the wire-level thinking
// channel's three names in the scrub/restore list: the two per-role worker
// exports (DAEDALUS_OPENAI_THINKING / DAEDALUS_REVIEWER_THINKING, from the
// openai and reviewer sections' disable_thinking) must be cleared from a
// daemon's inherited env or a stale export would arm a config that says
// nothing, and the round-env var (DAEDALUS_WIRE_THINKING) rides the same
// list for the jailed passthrough.
func TestProviderEnvVarsIncludesThinkingEnvs(t *testing.T) {
	for _, name := range []string{OpenAIThinkingEnv, ReviewerThinkingEnv, WireThinkingEnv} {
		if !slices.Contains(ProviderEnvVars(), name) {
			t.Errorf("ProviderEnvVars() = %v, want %s listed", ProviderEnvVars(), name)
		}
	}
}

// TestLoadReviewerModelAndThinking pins the reviewer section's model and
// disable_thinking fields plus the openai wire's disable_thinking knob:
// the values load into the struct, absent keys stay at their zero values
// (no signal anywhere), the provider section's knob projects onto the
// openai channel exactly like its sampler knobs (so a provider-typed
// section's setting governs the openai side), and an anthropic-typed
// provider carrying it is a load error — a chat-completions request param
// has no anthropic-wire consumer. The reviewer section is one of the three
// RoleOverrideConfig groups (dev, reviewer, final_reviewer): the sibling
// sections load the same fields, and an absent one loads as the zero
// value.
func TestLoadReviewerModelAndThinking(t *testing.T) {
	cfg, err := Load(writeConfig(t, "reviewer:\n  url: https://review.example\n  model: qwen3-review\n  disable_thinking: true\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Reviewer.Model != "qwen3-review" || !cfg.Reviewer.DisableThinking {
		t.Errorf("Reviewer = %+v, want model qwen3-review with disable_thinking set", cfg.Reviewer)
	}

	cfg, err = Load(writeConfig(t, "dev:\n  url: https://dev.example\n  key: sk-dev\n  model: qwen3-dev\n  context_tokens: 131072\n  disable_thinking: true\nfinal_reviewer:\n  url: https://final.example\n  model: qwen3-final\n"))
	if err != nil {
		t.Fatalf("Load(dev+final_reviewer): %v", err)
	}
	if cfg.Dev != (RoleOverrideConfig{URL: "https://dev.example", Key: "sk-dev", Model: "qwen3-dev", ContextTokens: 131072, DisableThinking: true}) {
		t.Errorf("Dev = %+v, want every field loaded through", cfg.Dev)
	}
	if cfg.FinalReviewer != (RoleOverrideConfig{URL: "https://final.example", Model: "qwen3-final"}) {
		t.Errorf("FinalReviewer = %+v, want url and model loaded through, the rest zero", cfg.FinalReviewer)
	}

	if cfg, err = Load(writeConfig(t, "")); err != nil {
		t.Fatalf("Load: %v", err)
	}
	for _, g := range []struct {
		name string
		got  RoleOverrideConfig
	}{
		{"dev", cfg.Dev},
		{"reviewer", cfg.Reviewer},
		{"final_reviewer", cfg.FinalReviewer},
	} {
		if g.got != (RoleOverrideConfig{}) {
			t.Errorf("absent %s section = %+v, want the zero value", g.name, g.got)
		}
	}

	cfg, err = Load(writeConfig(t, "openai:\n  disable_thinking: true\n"))
	if err != nil {
		t.Fatalf("Load(openai.disable_thinking): %v", err)
	}
	if !cfg.OpenAI.DisableThinking {
		t.Errorf("OpenAI = %+v, want disable_thinking set", cfg.OpenAI)
	}

	cfg, err = Load(writeConfig(t, "provider:\n  type: openai\n  url: https://selfhost.example/v1\n  key: sk\n  disable_thinking: true\n"))
	if err != nil {
		t.Fatalf("Load(provider.disable_thinking): %v", err)
	}
	if !cfg.Provider.DisableThinking {
		t.Errorf("Provider = %+v, want disable_thinking set", cfg.Provider)
	}
	if _, open := cfg.ProviderChannels(); !open.DisableThinking {
		t.Errorf("ProviderChannels() openai channel = %+v, want the provider section's disable_thinking projected", open)
	}

	if _, err = Load(writeConfig(t, "provider:\n  type: anthropic\n  url: https://selfhost.example\n  key: sk\n  disable_thinking: true\n")); err == nil ||
		!strings.Contains(err.Error(), "provider") ||
		!strings.Contains(err.Error(), "disable_thinking") {
		t.Errorf("Load(anthropic-typed provider with disable_thinking) err = %v, want a provider.disable_thinking rejection", err)
	}
}

// TestLoadReviewSkillList pins the review_skill_list parsing: entries load
// in order, an absent key loads empty (the historical default-only
// reviews), a blank entry is rejected at load — a skill-review round with
// no instructions is a config bug, not a review — and the key survives a
// strict render round-trip.
func TestLoadReviewSkillList(t *testing.T) {
	cfg, err := Load(writeConfig(t, "review_skill_list:\n  - /the-style\n  - audit the error handling\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !slices.Equal(cfg.ReviewSkillList, []string{"/the-style", "audit the error handling"}) {
		t.Errorf("ReviewSkillList = %q, want both entries in order", cfg.ReviewSkillList)
	}

	if cfg, err := Load(writeConfig(t, "")); err != nil || len(cfg.ReviewSkillList) != 0 {
		t.Errorf("unset ReviewSkillList = %q (err %v), want empty", cfg.ReviewSkillList, err)
	}

	for _, doc := range []string{
		"review_skill_list:\n  - /ok\n  - \"\"\n",
		"review_skill_list:\n  - /ok\n  - \"   \"\n",
	} {
		_, err := Load(writeConfig(t, doc))
		if err == nil || !strings.Contains(err.Error(), "review_skill_list: entry 2 is empty") {
			t.Errorf("Load(%q) = %v, want the blank-entry rejection", doc, err)
		}
	}

	// Durations set: a render of an all-unset config carries plain 0s the
	// strict parser rejects (the recorded unset-durations render bug), which
	// would fail this round-trip on everything but the key under test.
	raw, err := LoadRaw(writeConfig(t, "tests_timeout: 30m\nagent_run_timeout: 1h\nreview_timeout: 15m\ncleanup_timeout: 5m\nreview_skill_list:\n  - /the-style\n"))
	if err != nil {
		t.Fatalf("LoadRaw: %v", err)
	}
	out, err := raw.RenderYAML()
	if err != nil {
		t.Fatalf("RenderYAML: %v", err)
	}
	if !strings.Contains(out, "review_skill_list:") || !strings.Contains(out, "- /the-style") {
		t.Errorf("RenderYAML output lost the list:\n%s", out)
	}
	back, err := LoadRaw(writeConfig(t, out))
	if err != nil {
		t.Fatalf("parse RenderYAML output: %v\n%s", err, out)
	}
	if !slices.Equal(back.ReviewSkillList, []string{"/the-style"}) {
		t.Errorf("round-trip ReviewSkillList = %q, want [/the-style]", back.ReviewSkillList)
	}
}

// TestLoadProviderSection pins the provider section's type gate and load
// shape: type is required (a missing value is a load error, never a
// silently defaulted wire), an unknown style is rejected naming the
// choices, both accepted styles load through verbatim, and the strict
// decode reaches into the section. The section loads exactly as the file
// names it — an unset timeout_ms stays zero on the loaded config (the
// default lands at resolution time, ProviderChannels), an explicit value
// loads verbatim.
func TestLoadProviderSection(t *testing.T) {
	_, err := Load(writeConfig(t, "provider:\n  url: https://p.example\n"))
	if err == nil || !strings.Contains(err.Error(), "provider: type is required") {
		t.Fatalf("Load(provider without type) error = %v, want the type-required rejection", err)
	}

	_, err = Load(writeConfig(t, "provider:\n  type: azure\n"))
	if err == nil || !strings.Contains(err.Error(), `unknown type "azure"`) ||
		!strings.Contains(err.Error(), "anthropic, openai") {
		t.Fatalf("Load(provider type azure) error = %v, want the unknown-type rejection naming the choices", err)
	}

	for _, typ := range fallbackTypes {
		cfg, err := Load(writeConfig(t, "provider:\n  type: "+typ+"\n  key: k\n"))
		if err != nil {
			t.Fatalf("Load(provider type %s): %v", typ, err)
		}
		if cfg.Provider == nil || cfg.Provider.Type != typ {
			t.Fatalf("Provider = %v, want a section typed %q", cfg.Provider, typ)
		}
		if cfg.Provider.TimeoutMS != 0 {
			t.Errorf("type %s: unset timeout_ms = %d, want the file's own 0 (no default is stamped at load)", typ, cfg.Provider.TimeoutMS)
		}
		// ...while resolution still always exports a ceiling.
		if anth, _ := cfg.ProviderChannels(); anth.TimeoutMS != DefaultAnthropicTimeoutMS {
			t.Errorf("type %s: resolved ceiling = %d, want the default %d", typ, anth.TimeoutMS, DefaultAnthropicTimeoutMS)
		}
	}

	cfg, err := Load(writeConfig(t, "provider:\n  type: openai\n  timeout_ms: 60000\n"))
	if err != nil {
		t.Fatalf("Load(explicit timeout): %v", err)
	}
	if cfg.Provider.TimeoutMS != 60000 {
		t.Errorf("explicit timeout_ms = %d, want 60000", cfg.Provider.TimeoutMS)
	}

	// KnownFields strictness reaches into the new section too: a typo'd key
	// must fail the load, never load as an ignored knob.
	_, err = Load(writeConfig(t, "provider:\n  type: openai\n  heartbeat_mdodel: typo\n"))
	if err == nil || !strings.Contains(err.Error(), "heartbeat_mdodel") {
		t.Errorf("Load(typo'd provider key) error = %v, want the field-not-found rejection", err)
	}

	// key_alias — the metrics grouping label — loads verbatim: free-form,
	// no format or uniqueness rule (it is metadata about the credential,
	// stamped onto the ledger through the worker's registration), and a
	// section naming none stays empty.
	cfg, err = Load(writeConfig(t, "provider:\n  type: openai\n  key: sk\n  key_alias: team-a/big quota\n"))
	if err != nil {
		t.Fatalf("Load(key_alias): %v", err)
	}
	if cfg.Provider.KeyAlias != "team-a/big quota" {
		t.Errorf("Provider.KeyAlias = %q, want the file's own label verbatim", cfg.Provider.KeyAlias)
	}
	if cfg, err = Load(writeConfig(t, "provider:\n  type: openai\n")); err != nil || cfg.Provider.KeyAlias != "" {
		t.Errorf("unset key_alias = %q (err %v), want empty (usage buckets by model as before)", cfg.Provider.KeyAlias, err)
	}
}

// TestLoadProviderFieldValidation pins the section's field rules, mirroring
// the legacy sections' contracts: negative sizing is rejected, the sampler
// knobs reject negative values (presence_penalty's API range [-2, 2]
// excepted) and non-finite floats, and each wire rejects the other wire's
// knob — a knob on a wire without a consumer must fail loud, never sit
// inert. The request ceiling joins the family's negative rejection: a
// negative timeout_ms must never load as a negative API_TIMEOUT_MS export,
// on the provider section or either legacy section.
func TestLoadProviderFieldValidation(t *testing.T) {
	samplers := []struct {
		yamlKey string
		negOK   bool
	}{
		{"top_p", false},
		{"temperature", false},
		{"presence_penalty", true},
		{"top_k", false},
		{"min_p", false},
		{"repetition_penalty", false},
	}

	t.Run("negative sizing", func(t *testing.T) {
		for _, key := range []string{"context_tokens", "max_output_tokens"} {
			_, err := Load(writeConfig(t, "provider:\n  type: openai\n  "+key+": -1\n"))
			if err == nil || !strings.Contains(err.Error(), "provider: "+key) ||
				!strings.Contains(err.Error(), "must not be negative") {
				t.Errorf("Load(provider %s: -1) error = %v, want a provider.%s rejection", key, err, key)
			}
		}
	})

	t.Run("negative timeout_ms across the family", func(t *testing.T) {
		for _, c := range []struct{ name, yaml, want string }{
			{"provider anthropic wire", "provider:\n  type: anthropic\n  timeout_ms: -1\n", "provider: timeout_ms: must not be negative"},
			{"provider openai wire", "provider:\n  type: openai\n  timeout_ms: -1\n", "provider: timeout_ms: must not be negative"},
			{"legacy anthropic", "anthropic:\n  timeout_ms: -5\n", "anthropic.timeout_ms: must not be negative"},
			{"legacy openai", "openai:\n  timeout_ms: -7\n", "openai.timeout_ms: must not be negative"},
		} {
			_, err := Load(writeConfig(t, c.yaml))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("%s: Load error = %v, want one containing %q", c.name, err, c.want)
			}
		}
	})

	for _, s := range samplers {
		t.Run(s.yamlKey+" negative", func(t *testing.T) {
			_, err := Load(writeConfig(t, "provider:\n  type: openai\n  "+s.yamlKey+": -1\n"))
			if s.negOK {
				if err != nil {
					t.Fatalf("Load(presence_penalty: -1): %v, want a legal load (API range is [-2, 2])", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "provider: "+s.yamlKey) ||
				!strings.Contains(err.Error(), "must not be negative") {
				t.Errorf("Load(%s: -1) error = %v, want a provider.%s rejection", s.yamlKey, err, s.yamlKey)
			}
		})
		t.Run(s.yamlKey+" rejects non-finite", func(t *testing.T) {
			for _, lit := range []string{".nan", ".inf", "-.inf"} {
				_, err := Load(writeConfig(t, "provider:\n  type: openai\n  "+s.yamlKey+": "+lit+"\n"))
				if err == nil || !strings.Contains(err.Error(), "provider: "+s.yamlKey) ||
					!strings.Contains(err.Error(), "finite") {
					t.Fatalf("Load(%s: %s) error = %v, want a provider.%s rejection", s.yamlKey, lit, err, s.yamlKey)
				}
			}
		})
	}

	t.Run("heartbeat_model on the openai wire", func(t *testing.T) {
		_, err := Load(writeConfig(t, "provider:\n  type: openai\n  heartbeat_model: hb\n"))
		if err == nil || !strings.Contains(err.Error(), "heartbeat_model") {
			t.Fatalf("Load(openai provider with heartbeat_model) error = %v, want the wire-mismatch rejection", err)
		}
	})

	t.Run("sampler knobs on the anthropic wire", func(t *testing.T) {
		_, err := Load(writeConfig(t, "provider:\n  type: anthropic\n  top_p: 0.9\n"))
		if err == nil || !strings.Contains(err.Error(), "sampler knobs") {
			t.Fatalf("Load(anthropic provider with top_p) error = %v, want the wire-mismatch rejection", err)
		}
	})

	t.Run("each wire's own knobs load", func(t *testing.T) {
		if _, err := Load(writeConfig(t, "provider:\n  type: anthropic\n  heartbeat_model: hb\n")); err != nil {
			t.Errorf("Load(anthropic provider with heartbeat_model): %v, want accepted", err)
		}
		if _, err := Load(writeConfig(t, "provider:\n  type: openai\n  top_p: 0.9\n  min_p: 0.05\n")); err != nil {
			t.Errorf("Load(openai provider with samplers): %v, want accepted", err)
		}
	})
}

// TestLoadProviderPrecedence pins the per-field precedence rule that
// replaced the mixing gates: every provider+legacy mix is legal, same wire
// or across, and each field has a defined winner. A field the provider
// section sets beats the legacy sections' — the same-wire legacy section
// simply loses every contested field — and a field it leaves unset falls
// through to the legacy value. The wire-agnostic knobs are one channel
// whichever wire serves: a set provider ceiling is stamped on both
// channels, so AgentEnv's legacy ordering can never pick a legacy ceiling
// over it, and a set provider sizing value wins over the legacy
// anthropic-side pair per field; an unset provider knob leaves the legacy
// values standing.
func TestLoadProviderPrecedence(t *testing.T) {
	t.Run("same-wire mix is legal and the provider section wins per field", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "anthropic:\n"+
			"  url: https://legacy.example\n"+
			"  key: legacy-key\n"+
			"  model: claude-legacy\n"+
			"  heartbeat_model: legacy-hb\n"+
			"provider:\n"+
			"  type: anthropic\n"+
			"  key: sk-provider\n"))
		if err != nil {
			t.Fatalf("Load(anthropic legacy + anthropic provider): %v", err)
		}
		anth, open := cfg.ProviderChannels()
		want := AnthropicConfig{
			URL:            "https://legacy.example",
			Key:            "sk-provider",
			Model:          "claude-legacy",
			HeartbeatModel: "legacy-hb",
			TimeoutMS:      DefaultAnthropicTimeoutMS,
		}
		if anth != want {
			t.Errorf("anthropic channel = %+v, want the provider's key over the legacy section's remaining fields %+v", anth, want)
		}
		if open != (OpenAIConfig{}) {
			t.Errorf("openai channel = %+v, want untouched (nothing configures it)", open)
		}

		cfg, err = Load(writeConfig(t, "openai:\n"+
			"  url: https://oa-legacy.example/v1\n"+
			"  key: legacy-k\n"+
			"  model: gpt-legacy\n"+
			"provider:\n"+
			"  type: openai\n"+
			"  url: https://oa-provider.example/v1\n"))
		if err != nil {
			t.Fatalf("Load(openai legacy + openai provider): %v", err)
		}
		_, open = cfg.ProviderChannels()
		if open.URL != "https://oa-provider.example/v1" || open.Key != "legacy-k" || open.Model != "gpt-legacy" {
			t.Errorf("openai channel = %+v, want the provider's url with the legacy key and model falling through", open)
		}
	})

	t.Run("samplers and disable_thinking follow the same per-field rule", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "openai:\n"+
			"  top_p: 0.9\n"+
			"  temperature: 0.2\n"+
			"  disable_thinking: true\n"+
			"provider:\n"+
			"  type: openai\n"+
			"  key: k\n"+
			"  top_p: 0.95\n"))
		if err != nil {
			t.Fatalf("Load(openai legacy + openai provider samplers): %v", err)
		}
		_, open := cfg.ProviderChannels()
		if open.TopP != 0.95 {
			t.Errorf("open.TopP = %v, want the provider's 0.95 over the legacy 0.9", open.TopP)
		}
		if open.Temperature != 0.2 {
			t.Errorf("open.Temperature = %v, want the legacy 0.2 (the provider leaves it unset)", open.Temperature)
		}
		if !open.DisableThinking {
			t.Error("open.DisableThinking = false, want the legacy true (false and unset are the same no-signal, so the legacy true stands)")
		}
	})

	t.Run("cross-wire legacy sections stay legal", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "openai:\n  url: https://oa.example/v1\n  key: k\nprovider:\n  type: anthropic\n  key: sk\n"))
		if err != nil {
			t.Fatalf("Load(openai legacy + anthropic provider): %v", err)
		}
		anth, open := cfg.ProviderChannels()
		if anth.Key != "sk" || anth.URL != "" {
			t.Errorf("anthropic channel = %+v, want the provider section's values", anth)
		}
		if open.URL != "https://oa.example/v1" || open.Key != "k" {
			t.Errorf("openai channel = %+v, want the legacy section passed through", open)
		}

		cfg, err = Load(writeConfig(t, "anthropic:\n  key: sk\n  model: claude-x\nprovider:\n  type: openai\n  url: https://oa.example/v1\n  key: k\n"))
		if err != nil {
			t.Fatalf("Load(anthropic legacy + openai provider): %v", err)
		}
		anth, open = cfg.ProviderChannels()
		if open.URL != "https://oa.example/v1" || open.Key != "k" {
			t.Errorf("openai channel = %+v, want the provider section's values", open)
		}
		if anth.Key != "sk" || anth.Model != "claude-x" {
			t.Errorf("anthropic channel = %+v, want the legacy section passed through", anth)
		}
	})

	t.Run("sizing: the provider value wins per field over the legacy pair", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "anthropic:\n"+
			"  key: k\n"+
			"  context_tokens: 4096\n"+
			"  max_output_tokens: 512\n"+
			"provider:\n"+
			"  type: openai\n"+
			"  url: https://oa.example/v1\n"+
			"  key: k\n"+
			"  context_tokens: 131072\n"))
		if err != nil {
			t.Fatalf("Load(both sides sizing): %v", err)
		}
		anth, _ := cfg.ProviderChannels()
		if anth.ContextTokens != 131072 || anth.MaxOutputTokens != 512 {
			t.Errorf("anthropic channel sizing = %d/%d, want the provider's 131072 over the legacy context and the legacy 512 falling through for output", anth.ContextTokens, anth.MaxOutputTokens)
		}
		env := cfg.AgentEnv()
		if got := agentEnvValue(t, env, ContextTokensEnv); got != "131072" {
			t.Errorf("%s = %q, want 131072 (the provider value)", ContextTokensEnv, got)
		}
		if got := agentEnvValue(t, env, MaxOutputTokensEnv); got != "512" {
			t.Errorf("%s = %q, want 512 (the legacy fall-through)", MaxOutputTokensEnv, got)
		}
	})

	t.Run("ceiling: a set provider timeout wins over either legacy section's", func(t *testing.T) {
		// The provider ceiling is stamped on both channels, so AgentEnv's
		// legacy ordering (the openai channel's timeout wins when its URL
		// is set) can never pick a legacy ceiling over it.
		cfg, err := Load(writeConfig(t, "openai:\n"+
			"  url: https://oa.example/v1\n"+
			"  timeout_ms: 900000\n"+
			"provider:\n"+
			"  type: anthropic\n"+
			"  key: k\n"+
			"  timeout_ms: 60000\n"))
		if err != nil {
			t.Fatalf("Load(openai legacy ceiling + anthropic provider ceiling): %v", err)
		}
		anth, open := cfg.ProviderChannels()
		if anth.TimeoutMS != 60000 || open.TimeoutMS != 60000 {
			t.Errorf("channels' ceilings = %d/%d, want the provider's 60000 stamped on both", anth.TimeoutMS, open.TimeoutMS)
		}
		if got := agentEnvValue(t, cfg.AgentEnv(), "API_TIMEOUT_MS"); got != "60000" {
			t.Errorf("API_TIMEOUT_MS = %q, want 60000 (the provider ceiling, never the legacy openai 900000)", got)
		}

		cfg, err = Load(writeConfig(t, "anthropic:\n"+
			"  timeout_ms: 60000\n"+
			"provider:\n"+
			"  type: openai\n"+
			"  url: https://oa.example/v1\n"+
			"  key: k\n"+
			"  timeout_ms: 900000\n"))
		if err != nil {
			t.Fatalf("Load(anthropic legacy ceiling + openai provider ceiling): %v", err)
		}
		anth, open = cfg.ProviderChannels()
		if anth.TimeoutMS != 900000 || open.TimeoutMS != 900000 {
			t.Errorf("channels' ceilings = %d/%d, want the provider's 900000 stamped on both", anth.TimeoutMS, open.TimeoutMS)
		}
	})

	t.Run("an unset provider ceiling falls through to the legacy value", func(t *testing.T) {
		// The formerly rejected timeout-only legacy section: legal now, and
		// its value stands wherever the provider leaves the ceiling unset.
		cfg, err := Load(writeConfig(t, "anthropic:\n  timeout_ms: 123\nprovider:\n  type: anthropic\n  key: k\n"))
		if err != nil {
			t.Fatalf("Load(anthropic timeout-only + anthropic provider): %v", err)
		}
		if got := agentEnvValue(t, cfg.AgentEnv(), "API_TIMEOUT_MS"); got != "123" {
			t.Errorf("API_TIMEOUT_MS = %q, want 123 (the legacy value survives the unset provider ceiling)", got)
		}
	})
}

// TestProviderChannels pins the channel resolution every consumer keys on
// (AgentEnv's exports and the status probe's spec): a legacy-only config
// resolves to its own sections verbatim; a provider section owns the
// channel its type names while the other wire's legacy section passes
// through; the wire-agnostic knobs are one channel whichever wire serves —
// the sizing pair rides the anthropic-side struct and the request ceiling
// is stamped on both — with the provider's set values landing
// preferentially and its unset fields falling through to the legacy ones.
func TestProviderChannels(t *testing.T) {
	t.Run("legacy-only resolves verbatim", func(t *testing.T) {
		cfg := Config{
			Anthropic: AnthropicConfig{URL: "https://a.example", Key: "k"},
			OpenAI:    OpenAIConfig{URL: "https://o.example/v1", TopP: 0.9},
		}
		anth, open := cfg.ProviderChannels()
		if anth != cfg.Anthropic || open != cfg.OpenAI {
			t.Errorf("ProviderChannels() = %+v, %+v; want the sections verbatim", anth, open)
		}
	})

	t.Run("anthropic-typed provider owns the anthropic channel", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "provider:\n"+
			"  type: anthropic\n"+
			"  url: https://p.example\n"+
			"  key: sk\n"+
			"  model: claude-x\n"+
			"  heartbeat_model: hb\n"+
			"  timeout_ms: 60000\n"+
			"  context_tokens: 131072\n"+
			"  max_output_tokens: 16384\n"+
			"openai:\n"+
			"  url: https://oa.example/v1\n"+
			"  top_p: 0.9\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		anth, open := cfg.ProviderChannels()
		want := AnthropicConfig{
			URL:             "https://p.example",
			Key:             "sk",
			Model:           "claude-x",
			HeartbeatModel:  "hb",
			TimeoutMS:       60000,
			ContextTokens:   131072,
			MaxOutputTokens: 16384,
		}
		if anth != want {
			t.Errorf("anthropic channel = %+v, want the provider section's projection %+v", anth, want)
		}
		// The legacy openai section passes through with one exception: the
		// request ceiling is one channel whichever wire serves, so the
		// provider's stamps it here too.
		wantOpen := cfg.OpenAI
		wantOpen.TimeoutMS = 60000
		if open != wantOpen {
			t.Errorf("openai channel = %+v, want the legacy section with the provider's ceiling %+v", open, wantOpen)
		}
	})

	t.Run("openai-typed provider owns the openai channel and sizes cross-wire", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "anthropic:\n"+
			"  key: sk\n"+
			"  model: claude-x\n"+
			"provider:\n"+
			"  type: openai\n"+
			"  url: https://oa.example/v1\n"+
			"  key: k\n"+
			"  model: gpt-x\n"+
			"  timeout_ms: 60000\n"+
			"  context_tokens: 131072\n"+
			"  max_output_tokens: 16384\n"+
			"  top_p: 0.9\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		anth, open := cfg.ProviderChannels()
		wantOpen := OpenAIConfig{
			URL:       "https://oa.example/v1",
			Key:       "k",
			Model:     "gpt-x",
			TimeoutMS: 60000,
			TopP:      0.9,
		}
		if open != wantOpen {
			t.Errorf("openai channel = %+v, want the provider section's projection %+v", open, wantOpen)
		}
		// The legacy anthropic section passes through verbatim except the
		// wire-agnostic knobs the provider section owns: the sizing pair
		// rides this side of the struct whichever wire serves, and the
		// provider's ceiling is stamped here too.
		wantAnth := cfg.Anthropic
		wantAnth.TimeoutMS = 60000
		wantAnth.ContextTokens = 131072
		wantAnth.MaxOutputTokens = 16384
		if anth != wantAnth {
			t.Errorf("anthropic channel = %+v, want the legacy section with the provider's sizing %+v", anth, wantAnth)
		}
	})

	t.Run("legacy sizing survives an unsized provider", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "anthropic:\n  key: sk\n  context_tokens: 131072\nprovider:\n  type: openai\n  url: https://oa.example/v1\n  key: k\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		anth, _ := cfg.ProviderChannels()
		if anth.ContextTokens != 131072 {
			t.Errorf("anthropic channel context_tokens = %d, want the legacy 131072 (provider sizes nothing)", anth.ContextTokens)
		}
	})
}

// TestAgentEnvProviderSection pins the provider section's env channel: the
// values export under the same names the equivalent legacy section uses, on
// the channel the type selects — so every consumer serves a provider-served
// round exactly as it would a legacy one. The sizing pair is deliberately
// wire-agnostic (it exports on the same vars either way), an openai-typed
// provider carries the sampler exports, an empty field exports nothing, and
// a cross-wire mix exports both channels.
func TestAgentEnvProviderSection(t *testing.T) {
	t.Run("anthropic-typed provider exports the anthropic channel", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "provider:\n"+
			"  type: anthropic\n"+
			"  url: https://proxy.example\n"+
			"  key: sk-ant-test\n"+
			"  model: claude-opus-5\n"+
			"  heartbeat_model: claude-haiku-test\n"+
			"  timeout_ms: 60000\n"+
			"  context_tokens: 131072\n"+
			"  max_output_tokens: 16384\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		want := []string{
			"ANTHROPIC_BASE_URL=https://proxy.example",
			"ANTHROPIC_API_KEY=sk-ant-test",
			"ANTHROPIC_MODEL=claude-opus-5",
			"ANTHROPIC_DEFAULT_HAIKU_MODEL=claude-haiku-test",
			ContextTokensEnv + "=131072",
			MaxOutputTokensEnv + "=16384",
			"API_TIMEOUT_MS=60000",
		}
		if env := cfg.AgentEnv(); !slices.Equal(env, want) {
			t.Errorf("AgentEnv() = %v, want %v", env, want)
		}
	})

	t.Run("openai-typed provider exports the openai channel and the wire-agnostic sizing", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "provider:\n"+
			"  type: openai\n"+
			"  url: https://selfhost.example/v1\n"+
			"  key: sk-oa-test\n"+
			"  model: gpt-test\n"+
			"  timeout_ms: 900000\n"+
			"  context_tokens: 131072\n"+
			"  max_output_tokens: 16384\n"+
			"  top_p: 0.95\n"+
			"  temperature: 0.2\n"+
			"  presence_penalty: -0.5\n"+
			"  top_k: 40\n"+
			"  min_p: 0.05\n"+
			"  repetition_penalty: 1.05\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		want := []string{
			ContextTokensEnv + "=131072",
			MaxOutputTokensEnv + "=16384",
			TopPEnv + "=0.95",
			TemperatureEnv + "=0.2",
			PresencePenaltyEnv + "=-0.5",
			TopKEnv + "=40",
			MinPEnv + "=0.05",
			RepetitionPenaltyEnv + "=1.05",
			"OPENAI_BASE_URL=https://selfhost.example/v1",
			"OPENAI_API_KEY=sk-oa-test",
			"OPENAI_MODEL=gpt-test",
			"OPENAI_API_BASE=https://selfhost.example/v1",
			"API_TIMEOUT_MS=900000",
		}
		if env := cfg.AgentEnv(); !slices.Equal(env, want) {
			t.Errorf("AgentEnv() = %v, want %v", env, want)
		}
	})

	t.Run("unset fields export nothing", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "provider:\n  type: anthropic\n  key: sk-only\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		want := []string{"ANTHROPIC_API_KEY=sk-only", "API_TIMEOUT_MS=3000000"}
		if env := cfg.AgentEnv(); !slices.Equal(env, want) {
			t.Errorf("AgentEnv() = %v, want %v (unset means inherit, the legacy rule)", env, want)
		}
	})

	t.Run("cross-wire mix exports both channels", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "anthropic:\n"+
			"  url: https://proxy.example\n"+
			"  key: sk-ant-test\n"+
			"  model: claude-opus-5\n"+
			"provider:\n"+
			"  type: openai\n"+
			"  url: https://selfhost.example/v1\n"+
			"  key: sk-oa-test\n"+
			"  model: gpt-test\n"+
			"  timeout_ms: 900000\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		want := []string{
			"ANTHROPIC_BASE_URL=https://proxy.example",
			"ANTHROPIC_API_KEY=sk-ant-test",
			"ANTHROPIC_MODEL=claude-opus-5",
			"OPENAI_BASE_URL=https://selfhost.example/v1",
			"OPENAI_API_KEY=sk-oa-test",
			"OPENAI_MODEL=gpt-test",
			"OPENAI_API_BASE=https://selfhost.example/v1",
			"API_TIMEOUT_MS=900000",
		}
		if env := cfg.AgentEnv(); !slices.Equal(env, want) {
			t.Errorf("AgentEnv() = %v, want %v", env, want)
		}
	})
}

// TestLoadRawProviderRawView pins LoadRaw's raw view for the config's one
// pointer field: the provider section is only ever read (ProviderChannels
// merges from it at resolution time) and applyDefaults writes no pointer
// fields, so the returned raw view keeps the file's own unset timeout_ms
// at zero even though Load's serving channels resolve a default from it.
func TestLoadRawProviderRawView(t *testing.T) {
	raw, err := LoadRaw(writeConfig(t, "provider:\n  type: anthropic\n  key: k\n"))
	if err != nil {
		t.Fatalf("LoadRaw(provider without timeout_ms): %v", err)
	}
	if raw.Provider == nil {
		t.Fatal("raw Provider = nil, want the section the file named")
	}
	if raw.Provider.TimeoutMS != 0 {
		t.Errorf("raw Provider.TimeoutMS = %d, want the file's own 0, not the default", raw.Provider.TimeoutMS)
	}
}

// TestRenderYAMLProvider pins the section's `daedalus config` render: it
// prints between openai: and fallback: with the fields in struct order and
// the key unredacted, and the output round-trips to the same section. A
// config without the section renders provider-less — the defaulted pointer
// key renders absent, never `provider: null`, a shape no config line means
// — and reloads provider-less, so a legacy config's render stays a legacy
// config.
func TestRenderYAMLProvider(t *testing.T) {
	// The durations are pinned because the render of an unset duration is a
	// bare 0, which Load's time.Duration decode rejects outright (filed
	// separately) — the round trips here must not stand on that bug.
	raw, err := LoadRaw(writeConfig(t, "tests_timeout: 45m\nagent_run_timeout: 30m\nreview_timeout: 15m\ncleanup_timeout: 5m\nprovider:\n"+
		"  type: openai\n"+
		"  url: https://oai.example.com\n"+
		"  key: sk-prov\n"+
		"  model: gpt-x\n"+
		"  timeout_ms: 60000\n"+
		"  context_tokens: 4096\n"+
		"  max_output_tokens: 512\n"+
		"  top_p: 0.9\n"))
	if err != nil {
		t.Fatalf("LoadRaw: %v", err)
	}
	out, err := raw.RenderYAML()
	if err != nil {
		t.Fatalf("RenderYAML: %v", err)
	}

	// The section sits between openai: and fallback:, fields in struct
	// order, the key unredacted by design.
	prev := -1
	for _, key := range []string{
		"openai:", "provider:", "type: openai", "url: https://oai.example.com",
		"key: sk-prov", "model: gpt-x", "timeout_ms: 60000",
		"context_tokens: 4096", "max_output_tokens: 512", "top_p: 0.9", "fallback:",
	} {
		i := strings.Index(out, key)
		if i < 0 {
			t.Errorf("RenderYAML output is missing %q:\n%s", key, out)
			continue
		}
		if i <= prev {
			t.Errorf("RenderYAML output has %q out of struct order:\n%s", key, out)
		}
		prev = i
	}

	// The render is lossless: parsing it back yields the same section.
	back, err := LoadRaw(writeConfig(t, out))
	if err != nil {
		t.Fatalf("parse RenderYAML output: %v\n%s", err, out)
	}
	if back.Provider == nil || *back.Provider != *raw.Provider {
		t.Errorf("round-trip Provider = %+v, want %+v", back.Provider, raw.Provider)
	}
	roundTrip, err := back.RenderYAML()
	if err != nil {
		t.Fatalf("RenderYAML round-trip: %v", err)
	}
	if roundTrip != out {
		t.Errorf("RenderYAML round-trip =\n%s\nwant\n%s", roundTrip, out)
	}

	// The unset render is provider-less: the defaulted pointer key renders
	// absent (same duration pinning as above).
	emptyRaw, err := LoadRaw(writeConfig(t, "tests_timeout: 45m\nagent_run_timeout: 30m\nreview_timeout: 15m\ncleanup_timeout: 5m\n"))
	if err != nil {
		t.Fatalf("LoadRaw(empty): %v", err)
	}
	empty, err := emptyRaw.RenderYAML()
	if err != nil {
		t.Fatalf("RenderYAML(empty): %v", err)
	}
	if strings.Contains(empty, "provider") {
		t.Errorf("RenderYAML(empty) prints the unset provider:\n%s", empty)
	}
	reloaded, err := Load(writeConfig(t, empty))
	if err != nil {
		t.Fatalf("Load(empty render): %v\n%s", err, empty)
	}
	if reloaded.Provider != nil {
		t.Errorf("reloaded Provider = %+v, want nil (the render of a legacy config stays legacy)", reloaded.Provider)
	}
}

// TestRenderYAMLDefaultedPointerKeys pins the omitempty family's render
// contract: a defaulted pointer key unset renders absent — `key: null` is
// a shape no config line means — while an explicit false renders and
// round-trips as the opt-out it is. Covers every defaulted pointer key the
// render can print (shared_test_queue, provider, dependency.enabled,
// dependency.skip_parked) beyond the metrics sibling
// TestRenderYAMLMetricsEnabledContract and the provider section
// TestRenderYAMLProvider pin alone.
func TestRenderYAMLDefaultedPointerKeys(t *testing.T) {
	// The durations are pinned because the render of an unset duration is
	// a bare 0, which Load's time.Duration decode rejects outright (filed
	// separately) — the round trips here must not stand on that bug.
	const durations = "tests_timeout: 45m\nagent_run_timeout: 30m\nreview_timeout: 15m\ncleanup_timeout: 5m\n"

	t.Run("unset keys render absent", func(t *testing.T) {
		raw, err := LoadRaw(writeConfig(t, durations+"dependency:\n  skip_failed: true\n"))
		if err != nil {
			t.Fatalf("LoadRaw: %v", err)
		}
		out, err := raw.RenderYAML()
		if err != nil {
			t.Fatalf("RenderYAML: %v", err)
		}
		for _, key := range []string{"shared_test_queue", "provider"} {
			if strings.Contains(out, key) {
				t.Errorf("RenderYAML output prints the unset %s:\n%s", key, out)
			}
		}
		if !strings.Contains(out, "dependency:") {
			t.Fatalf("RenderYAML output dropped the dependency section:\n%s", out)
		}
		dep := out[strings.Index(out, "dependency:"):]
		for _, key := range []string{"enabled", "skip_parked"} {
			if strings.Contains(dep, key) {
				t.Errorf("RenderYAML output prints the unset dependency.%s:\n%s", key, out)
			}
		}
	})

	t.Run("explicit false renders and round-trips", func(t *testing.T) {
		raw, err := LoadRaw(writeConfig(t, durations+
			"shared_test_queue: false\n"+
			"provider:\n  type: openai\n  url: https://o.example\n"+
			"dependency:\n  enabled: false\n  skip_parked: false\n"))
		if err != nil {
			t.Fatalf("LoadRaw: %v", err)
		}
		out, err := raw.RenderYAML()
		if err != nil {
			t.Fatalf("RenderYAML: %v", err)
		}
		for _, key := range []string{"shared_test_queue: false", "enabled: false", "skip_parked: false"} {
			if !strings.Contains(out, key) {
				t.Errorf("RenderYAML output is missing the explicit opt-out %q:\n%s", key, out)
			}
		}
		back, err := Load(writeConfig(t, out))
		if err != nil {
			t.Fatalf("Load(render): %v\n%s", err, out)
		}
		if back.SharedTestQueue == nil || *back.SharedTestQueue {
			t.Errorf("round-trip SharedTestQueue = %v, want an explicit false", back.SharedTestQueue)
		}
		if back.Dependency.Enabled == nil || *back.Dependency.Enabled {
			t.Errorf("round-trip Dependency.Enabled = %v, want an explicit false", back.Dependency.Enabled)
		}
		if back.Dependency.SkipParked == nil || *back.Dependency.SkipParked {
			t.Errorf("round-trip Dependency.SkipParked = %v, want an explicit false", back.Dependency.SkipParked)
		}
		if back.Provider == nil || *back.Provider != *raw.Provider {
			t.Errorf("round-trip Provider = %+v, want %+v", back.Provider, raw.Provider)
		}
	})
}

// TestLoadMid pins the mid toggle's load contract: the boolean decodes both
// ways; slim.enabled and mid are mutually exclusive at load, naming both
// keys, with the legacy top-level slim boolean tripping the same gate (it
// decodes into enabled, so the migration must not reopen a both-set hole);
// verdict_repair's url and model are required exactly as under slim; and mid
// adds no concurrency clamp of its own — the deployment's agent-run capacity
// survives mid unchanged.
func TestLoadMid(t *testing.T) {
	const vr = "verdict_repair:\n  url: http://127.0.0.1:11434/v1\n  model: tev1:latest\n"

	t.Run("the boolean loads both ways", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "mid: true\n"+vr))
		if err != nil {
			t.Fatalf("Load(mid: true): %v", err)
		}
		if !cfg.Mid {
			t.Error("Mid = false, want true")
		}
		cfg, err = Load(writeConfig(t, "mid: false\n"))
		if err != nil {
			t.Fatalf("Load(mid: false): %v", err)
		}
		if cfg.Mid {
			t.Error("Mid = true, want the flagship default false")
		}
	})

	t.Run("slim.enabled and mid are mutually exclusive", func(t *testing.T) {
		for _, c := range []struct {
			name string
			yaml string
		}{
			{"section shape", "slim:\n  enabled: true\nmid: true\n"},
			{"legacy boolean shape", "slim: true\nmid: true\n"},
		} {
			_, err := Load(writeConfig(t, c.yaml))
			if err == nil || !strings.Contains(err.Error(), "slim.enabled and mid are mutually exclusive") {
				t.Errorf("Load(%s, slim+mid) error = %v, want the mutual-exclusion naming both keys", c.name, err)
			}
		}
		// Mid alone is a legal posture.
		if _, err := Load(writeConfig(t, "mid: true\n"+vr)); err != nil {
			t.Errorf("Load(mid alone): %v", err)
		}
	})

	t.Run("mid requires verdict_repair url and model", func(t *testing.T) {
		for _, c := range []struct {
			name string
			yaml string
		}{
			{"absent", "mid: true\n"},
			{"url only", "mid: true\nverdict_repair:\n  url: http://127.0.0.1:11434/v1\n"},
			{"model only", "mid: true\nverdict_repair:\n  model: tev1:latest\n"},
		} {
			_, err := Load(writeConfig(t, c.yaml))
			if err == nil || !strings.Contains(err.Error(), "verdict_repair") {
				t.Errorf("Load(mid, %s) error = %v, want the verdict_repair requirement", c.name, err)
			}
		}
		cfg, err := Load(writeConfig(t, "mid: true\n"+vr))
		if err != nil {
			t.Fatalf("Load(mid, url and model): %v", err)
		}
		if cfg.VerdictRepair.URL != "http://127.0.0.1:11434/v1" || cfg.VerdictRepair.Model != "tev1:latest" {
			t.Errorf("VerdictRepair = %+v, want url and model through", cfg.VerdictRepair)
		}
	})

	t.Run("mid adds no concurrency clamp", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "mid: true\n"+vr+"max_concurrent_agent_runs: 4\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if cfg.MaxConcurrentAgentRuns != 4 {
			t.Errorf("mid MaxConcurrentAgentRuns = %d, want the configured 4 (the single-round clamp is slim's, not mid's)", cfg.MaxConcurrentAgentRuns)
		}
	})
}

// TestAgentWireConflict pins the launch gate's matrix over the config's
// serving channels. The gate answers the repo's documented wiring, not the
// wire names: claude dials ANTHROPIC_* and is served by an anthropic url or
// a key alone (the public base with that key); codex, opencode, and aider
// have no anthropic channel at all; pi is staged on the openai channel only,
// though a bare anthropic key still reaches it through the exported env; hands
// takes either wire through its own staged provider block and is exempt. A
// conflict fires only when a serving endpoint exists and no channel serves
// the agent — an all-unset config is the ambient posture and never trips it.
// A serving endpoint must also be whole: an openai url without a model is
// half-specified — the round would dial the bridged endpoint with the
// agent's own default model — so it leaves the openai-wire agents unserved
// the same way a missing endpoint does, while claude and hands stay
// indifferent to the model's absence.
func TestAgentWireConflict(t *testing.T) {
	anthURL := AnthropicConfig{URL: "https://a.example", Key: "sk-a"}
	anthKey := AnthropicConfig{Key: "sk-a"}
	openURL := OpenAIConfig{URL: "https://o.example/v1", Key: "sk-o", Model: "gpt-x"}
	openURLNoModel := OpenAIConfig{URL: "https://o.example/v1", Key: "sk-o"}
	openKey := OpenAIConfig{Key: "sk-o"}

	postures := []struct {
		name string
		cfg  Config
		// agents the posture leaves unserved; every other agent passes.
		unserved []string
	}{
		{"an all-unset config is the ambient posture", Config{}, nil},
		{"an openai url as the only serving endpoint", Config{OpenAI: openURL}, []string{"claude"}},
		{"a model-less openai url half-serves the wire", Config{OpenAI: openURLNoModel}, []string{"claude", "pi", "codex", "opencode", "aider"}},
		{"an anthropic url as the only serving endpoint", Config{Anthropic: anthURL}, []string{"pi", "codex", "opencode", "aider"}},
		{"an anthropic key alone serves the public base", Config{Anthropic: anthKey}, nil},
		{"an openai key alone serves nothing", Config{OpenAI: openKey}, nil},
		{"both channels served", Config{Anthropic: anthURL, OpenAI: openURL}, nil},
		{"an anthropic url beside a model-less openai url serves claude alone", Config{Anthropic: anthURL, OpenAI: openURLNoModel}, []string{"pi", "codex", "opencode", "aider"}},
		{"an openai url beside an anthropic key serves both wires", Config{Anthropic: anthKey, OpenAI: openURL}, nil},
		{"an anthropic url beside an openai key still leaves the openai-wire agents unserved", Config{Anthropic: anthURL, OpenAI: openKey}, []string{"pi", "codex", "opencode", "aider"}},
	}
	agents := []string{"claude", "pi", "codex", "opencode", "aider", "hands"}
	for _, p := range postures {
		t.Run(p.name, func(t *testing.T) {
			for _, agent := range agents {
				err := p.cfg.AgentWireConflict(agent)
				if !slices.Contains(p.unserved, agent) {
					if err != nil {
						t.Errorf("AgentWireConflict(%s) = %v, want nil", agent, err)
					}
					continue
				}
				if err == nil {
					t.Errorf("AgentWireConflict(%s) = nil, want the unserved-agent refusal", agent)
					continue
				}
				// The refusal names the agent it failed — the launch
				// diagnostic's whole point.
				if !strings.Contains(err.Error(), fmt.Sprintf("agent %q", agent)) {
					t.Errorf("AgentWireConflict(%s) error %q should name the agent", agent, err)
				}
			}
		})
	}

	// Each arm's refusal names the wire that cannot serve and the remedy.
	if err := (Config{OpenAI: openURL}).AgentWireConflict("claude"); err == nil ||
		!strings.Contains(err.Error(), "OpenAI-wire") || !strings.Contains(err.Error(), "anthropic") {
		t.Errorf("claude refusal = %v, want it to name the OpenAI wire and the anthropic remedy", err)
	}
	if err := (Config{Anthropic: anthURL}).AgentWireConflict("opencode"); err == nil ||
		!strings.Contains(err.Error(), "anthropic wire") || !strings.Contains(err.Error(), "openai") {
		t.Errorf("opencode refusal = %v, want it to name the anthropic wire and the openai remedy", err)
	}
	if err := (Config{OpenAI: openURLNoModel}).AgentWireConflict("aider"); err == nil ||
		!strings.Contains(err.Error(), "url without a model") || !strings.Contains(err.Error(), "provider.model") {
		t.Errorf("aider refusal = %v, want it to name the half-specified channel and the provider.model remedy", err)
	}

	// The provider section serves through the same projection, so its
	// channel counts for the gate exactly as the legacy section's would —
	// including the model requirement.
	t.Run("the provider section's channels count", func(t *testing.T) {
		cfg, err := Load(writeConfig(t, "provider:\n  type: openai\n  url: https://oa.example/v1\n  key: k\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if err := cfg.AgentWireConflict("claude"); err == nil {
			t.Error("AgentWireConflict(claude, openai-typed provider) = nil, want the unserved-agent refusal")
		}
		for _, agent := range []string{"pi", "codex", "opencode", "aider"} {
			if err := cfg.AgentWireConflict(agent); err == nil {
				t.Errorf("AgentWireConflict(%s, model-less openai-typed provider) = nil, want the half-specified-channel refusal", agent)
			}
		}

		cfg, err = Load(writeConfig(t, "provider:\n  type: openai\n  url: https://oa.example/v1\n  key: k\n  model: gpt-x\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		for _, agent := range []string{"pi", "codex", "opencode", "aider"} {
			if err := cfg.AgentWireConflict(agent); err != nil {
				t.Errorf("AgentWireConflict(%s, fully specified openai-typed provider) = %v, want nil", agent, err)
			}
		}

		// The model requirement reads the resolved channel, not the
		// provider section alone: a legacy openai.model survives the
		// per-field merge and completes a model-less provider url.
		cfg, err = Load(writeConfig(t, "openai:\n  model: legacy-m\nprovider:\n  type: openai\n  url: https://oa.example/v1\n  key: k\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		for _, agent := range []string{"pi", "codex", "opencode", "aider"} {
			if err := cfg.AgentWireConflict(agent); err != nil {
				t.Errorf("AgentWireConflict(%s, provider url over legacy openai.model) = %v, want nil", agent, err)
			}
		}

		cfg, err = Load(writeConfig(t, "provider:\n  type: anthropic\n  url: https://pa.example\n  key: sk\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		for _, agent := range []string{"pi", "codex", "opencode", "aider"} {
			if err := cfg.AgentWireConflict(agent); err == nil {
				t.Errorf("AgentWireConflict(%s, anthropic-typed provider) = nil, want the unserved-agent refusal", agent)
			}
		}
		if err := cfg.AgentWireConflict("claude"); err != nil {
			t.Errorf("AgentWireConflict(claude, anthropic-typed provider) = %v, want nil", err)
		}
	})
}

// TestLoadMetricsDefaults pins the metrics subsystem's defaults: an unset
// section is on (the Enabled tri-state's nil — see MetricsEnabled), an
// explicit enabled: false is the opt-out, and the daemon's two listeners
// default to the decided ports (7777 dashboard, 7778 loopback relay) so
// an absent section is loadable and live.
func TestLoadMetricsDefaults(t *testing.T) {
	cfg, err := Load(writeConfig(t, ""))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Metrics.Enabled != nil {
		t.Errorf("Metrics.Enabled = %v on an absent section, want nil (unset)", *cfg.Metrics.Enabled)
	}
	if !cfg.MetricsEnabled() {
		t.Error("MetricsEnabled() = false on an absent section, want the unset default on")
	}
	cfg, err = Load(writeConfig(t, "metrics:\n  enabled: false\n"))
	if err != nil {
		t.Fatalf("Load(explicit off): %v", err)
	}
	if cfg.MetricsEnabled() {
		t.Error("MetricsEnabled() = true with enabled: false, want the explicit opt-out honored")
	}
	if cfg.Metrics.Port != DefaultMetricsUIPort {
		t.Errorf("Metrics.Port = %d, want the default %d", cfg.Metrics.Port, DefaultMetricsUIPort)
	}
	if cfg.Metrics.RelayPort != DefaultMetricsRelayPort {
		t.Errorf("Metrics.RelayPort = %d, want the default %d", cfg.Metrics.RelayPort, DefaultMetricsRelayPort)
	}
}

// TestLoadMetricsSection pins the section's parsing: enabled and both ports
// load through verbatim.
func TestLoadMetricsSection(t *testing.T) {
	cfg, err := Load(writeConfig(t, "metrics:\n  enabled: true\n  port: 7801\n  relay_port: 7802\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !cfg.MetricsEnabled() || cfg.Metrics.Port != 7801 || cfg.Metrics.RelayPort != 7802 {
		t.Errorf("Metrics = %+v, want enabled with ports 7801/7802", cfg.Metrics)
	}
}

// TestLoadMetricsOtelRemoval pins the section's hand-checked mapping, the
// custom unmarshaler the removed otel key required: `otel: true` loads as
// the no-op it became (the agent-native path it switched on is the
// default), while `otel: false` fails naming the migration — silently
// ignoring it would revoke an explicit opt-out without a trace — a typo'd
// section key still fails with the yaml-style not-found error KnownFields
// strictness can no longer catch through the custom unmarshaler, a null
// section loads as the absent one, and a non-mapping section is rejected.
func TestLoadMetricsOtelRemoval(t *testing.T) {
	cfg, err := Load(writeConfig(t, "metrics:\n  otel: true\n  enabled: true\n"))
	if err != nil {
		t.Fatalf("Load(otel: true) = %v, want the on-value accepted as the no-op it became", err)
	}
	if !cfg.MetricsEnabled() {
		t.Error("MetricsEnabled() = false, want the section's enabled through beside the dead key")
	}

	_, err = Load(writeConfig(t, "metrics:\n  otel: false\n"))
	if err == nil || !strings.Contains(err.Error(), "metrics.otel was removed") {
		t.Errorf("Load(otel: false) error = %v, want the migration named", err)
	}

	_, err = Load(writeConfig(t, "metrics:\n  otel2: true\n"))
	if err == nil || !strings.Contains(err.Error(), "field otel2 not found in type config.MetricsConfig") {
		t.Errorf("Load(otel2) error = %v, want the yaml-style not-found rejection", err)
	}

	cfg, err = Load(writeConfig(t, "metrics:\n"))
	if err != nil {
		t.Errorf("Load(null section) = %v, want the absent section", err)
	} else if cfg.Metrics.Enabled != nil {
		t.Errorf("null section Enabled = %v, want nil", *cfg.Metrics.Enabled)
	}

	_, err = Load(writeConfig(t, "metrics: nope\n"))
	if err == nil || !strings.Contains(err.Error(), "cannot unmarshal") {
		t.Errorf("Load(scalar section) error = %v, want the shape rejection", err)
	}

	// The render contract: the rendered section carries no otel line, so
	// an otel-true config renders into a file that loads again.
	raw, err := LoadRaw(writeConfig(t, "metrics:\n  otel: true\n  enabled: true\n"))
	if err != nil {
		t.Fatalf("LoadRaw: %v", err)
	}
	out, err := raw.RenderYAML()
	if err != nil {
		t.Fatalf("RenderYAML: %v", err)
	}
	if strings.Contains(out, "otel") {
		t.Errorf("RenderYAML =\n%s\nwant the removed key rendered absent", out)
	}
	if _, err := Load(writeConfig(t, out)); err != nil {
		t.Errorf("the rendered file does not load back: %v\n%s", err, out)
	}
}

// TestLoadMetricsPortCollision pins the two-listener gate: an explicit
// port == relay_port is rejected, and so is a config naming only the
// relay_port that equals the defaulted UI port — validate runs after the
// defaults filled the unset side. Distinct values (explicit or defaulted)
// load.
func TestLoadMetricsPortCollision(t *testing.T) {
	for _, doc := range []string{
		"metrics:\n  port: 7801\n  relay_port: 7801\n",
		"metrics:\n  relay_port: 7777\n", // collides with the defaulted UI port
		"metrics:\n  port: 7778\n",       // collides with the defaulted relay port
	} {
		_, err := Load(writeConfig(t, doc))
		if err == nil || !strings.Contains(err.Error(), "collide on") {
			t.Errorf("Load(%q) error = %v, want a port-collision rejection", doc, err)
		}
	}

	cfg, err := Load(writeConfig(t, "metrics:\n  port: 7778\n  relay_port: 7779\n"))
	if err != nil {
		t.Fatalf("Load(distinct ports): %v", err)
	}
	if cfg.Metrics.Port != 7778 || cfg.Metrics.RelayPort != 7779 {
		t.Errorf("Metrics = %+v, want the distinct ports through", cfg.Metrics)
	}
}

// TestLoadMetricsNegativePorts pins the negativity gate on both listeners.
func TestLoadMetricsNegativePorts(t *testing.T) {
	for _, doc := range []string{
		"metrics:\n  port: -1\n",
		"metrics:\n  relay_port: -1\n",
	} {
		_, err := Load(writeConfig(t, doc))
		if err == nil || !strings.Contains(err.Error(), "must not be negative") {
			t.Errorf("Load(%q) error = %v, want a negative-port rejection", doc, err)
		}
	}
}

// TestLoadMetricsStorageBackend pins the golens embed's retention knobs:
// both load through verbatim when set, an unset backend is empty (the
// daemon side defaults it to sqlite), an unknown backend is a load error
// naming the field, and storage_path next to storage_backend: memory is
// named together as the contradiction it is — while a path with the
// defaulted backend loads.
func TestLoadMetricsStorageBackend(t *testing.T) {
	cfg, err := Load(writeConfig(t, "metrics:\n  enabled: true\n"))
	if err != nil {
		t.Fatalf("Load(unset): %v", err)
	}
	if cfg.Metrics.StorageBackend != "" || cfg.Metrics.StoragePath != "" {
		t.Errorf("unset knobs = (%q, %q), want both empty (the daemon defaults the backend)",
			cfg.Metrics.StorageBackend, cfg.Metrics.StoragePath)
	}

	cfg, err = Load(writeConfig(t, "metrics:\n  storage_backend: sqlite\n  storage_path: /var/daedalus/golens.db\n"))
	if err != nil {
		t.Fatalf("Load(sqlite): %v", err)
	}
	if cfg.Metrics.StorageBackend != "sqlite" || cfg.Metrics.StoragePath != "/var/daedalus/golens.db" {
		t.Errorf("knobs = (%q, %q), want both verbatim", cfg.Metrics.StorageBackend, cfg.Metrics.StoragePath)
	}

	cfg, err = Load(writeConfig(t, "metrics:\n  storage_backend: memory\n"))
	if err != nil {
		t.Fatalf("Load(memory): %v", err)
	}
	if cfg.Metrics.StorageBackend != "memory" {
		t.Errorf("backend = %q, want memory", cfg.Metrics.StorageBackend)
	}

	// A path alone is fine — the backend it rides defaults to sqlite.
	if _, err := Load(writeConfig(t, "metrics:\n  storage_path: /var/daedalus/golens.db\n")); err != nil {
		t.Errorf("Load(path only) = %v, want the defaulted backend to accept it", err)
	}

	for _, doc := range []string{
		"metrics:\n  storage_backend: redis\n",
		"metrics:\n  storage_backend: SQLITE\n", // the vocabulary is lowercase
	} {
		_, err := Load(writeConfig(t, doc))
		if err == nil || !strings.Contains(err.Error(), "storage_backend must be sqlite or memory") {
			t.Errorf("Load(%q) error = %v, want the backend-vocabulary rejection", doc, err)
		}
	}

	_, err = Load(writeConfig(t, "metrics:\n  storage_backend: memory\n  storage_path: /var/daedalus/golens.db\n"))
	if err == nil || !strings.Contains(err.Error(), "drop one of the two") {
		t.Errorf("Load(memory + path) error = %v, want the named-together rejection", err)
	}

	// The rendered section carries the knobs back: a round-trip keeps them.
	raw, err := LoadRaw(writeConfig(t, "metrics:\n  storage_backend: sqlite\n  storage_path: /var/daedalus/golens.db\n"))
	if err != nil {
		t.Fatalf("LoadRaw: %v", err)
	}
	out, err := raw.RenderYAML()
	if err != nil {
		t.Fatalf("RenderYAML: %v", err)
	}
	for _, want := range []string{"storage_backend: sqlite", "storage_path: /var/daedalus/golens.db"} {
		if !strings.Contains(out, want) {
			t.Errorf("RenderYAML output is missing %q:\n%s", want, out)
		}
	}
}

// TestLoadMetricsLedgerMaxAge pins the ledger retention knob: unset is nil
// (the daemon resolves DefaultLedgerMaxAge — the decided 45 days — at use),
// an explicit duration loads through, an explicit 0s is the keep-forever
// value and distinct from nil, a negative age is a load error, and the knob
// named together with the memory backend is the contradiction it is — there
// is no ledger on disk to age.
func TestLoadMetricsLedgerMaxAge(t *testing.T) {
	if DefaultLedgerMaxAge != 45*24*time.Hour {
		t.Fatalf("DefaultLedgerMaxAge = %s, want the decided 45 days (720h)", DefaultLedgerMaxAge)
	}

	cfg, err := Load(writeConfig(t, "metrics:\n  enabled: true\n"))
	if err != nil {
		t.Fatalf("Load(unset): %v", err)
	}
	if cfg.Metrics.LedgerMaxAge != nil {
		t.Errorf("unset LedgerMaxAge = %v, want nil (the daemon resolves the default)", *cfg.Metrics.LedgerMaxAge)
	}

	cfg, err = Load(writeConfig(t, "metrics:\n  ledger_max_age: 1h\n"))
	if err != nil {
		t.Fatalf("Load(1h): %v", err)
	}
	if cfg.Metrics.LedgerMaxAge == nil || *cfg.Metrics.LedgerMaxAge != time.Hour {
		t.Errorf("LedgerMaxAge = %v, want 1h through", cfg.Metrics.LedgerMaxAge)
	}

	cfg, err = Load(writeConfig(t, "metrics:\n  ledger_max_age: 0s\n"))
	if err != nil {
		t.Fatalf("Load(0s): %v", err)
	}
	if cfg.Metrics.LedgerMaxAge == nil || *cfg.Metrics.LedgerMaxAge != 0 {
		t.Errorf("LedgerMaxAge = %v, want an explicit 0s kept forever — a value, not the unset nil", cfg.Metrics.LedgerMaxAge)
	}

	for _, doc := range []string{
		"metrics:\n  ledger_max_age: -1h\n",
		"metrics:\n  ledger_max_age: -1s\n",
	} {
		_, err := Load(writeConfig(t, doc))
		if err == nil || !strings.Contains(err.Error(), "ledger_max_age must not be negative") {
			t.Errorf("Load(%q) error = %v, want the negativity rejection", doc, err)
		}
	}

	if _, err := Load(writeConfig(t, "metrics:\n  storage_backend: sqlite\n  ledger_max_age: 1h\n")); err != nil {
		t.Errorf("Load(sqlite + age) = %v, want the pair to load", err)
	}
	_, err = Load(writeConfig(t, "metrics:\n  storage_backend: memory\n  ledger_max_age: 1h\n"))
	if err == nil || !strings.Contains(err.Error(), "no ledger on disk to age") {
		t.Errorf("Load(memory + age) error = %v, want the named-together rejection", err)
	}
}

// TestRenderYAMLMetricsLedgerMaxAge pins the ledger age's render: it prints
// as the duration string a config file expresses it with ("1h30m0s", "0s" —
// never a nanosecond count, which yaml.v3 refuses to decode back into a
// duration), an unset age renders the key absent, and the rendered file
// reloads to the same value.
func TestRenderYAMLMetricsLedgerMaxAge(t *testing.T) {
	render := func(t *testing.T, doc string) string {
		t.Helper()
		raw, err := LoadRaw(writeConfig(t, doc))
		if err != nil {
			t.Fatalf("LoadRaw(%q): %v", doc, err)
		}
		out, err := raw.RenderYAML()
		if err != nil {
			t.Fatalf("RenderYAML(%q): %v", doc, err)
		}
		return out
	}

	out := render(t, "metrics:\n  ledger_max_age: 1080h\n")
	if !strings.Contains(out, "ledger_max_age: 1080h0m0s") {
		t.Errorf("RenderYAML =\n%s\nwant the age as a loadable duration string", out)
	}
	cfg, err := Load(writeConfig(t, out))
	if err != nil {
		t.Fatalf("the rendered file does not load back: %v\n%s", err, out)
	}
	if cfg.Metrics.LedgerMaxAge == nil || *cfg.Metrics.LedgerMaxAge != 1080*time.Hour {
		t.Errorf("reloaded LedgerMaxAge = %v, want 1080h", cfg.Metrics.LedgerMaxAge)
	}

	out = render(t, "metrics:\n  ledger_max_age: 0s\n")
	if !strings.Contains(out, "ledger_max_age: 0s") {
		t.Errorf("RenderYAML =\n%s\nwant the explicit forever value rendered loadable", out)
	}
	cfg, err = Load(writeConfig(t, out))
	if err != nil {
		t.Fatalf("the rendered 0s does not load back: %v\n%s", err, out)
	}
	if cfg.Metrics.LedgerMaxAge == nil || *cfg.Metrics.LedgerMaxAge != 0 {
		t.Errorf("reloaded LedgerMaxAge = %v, want the explicit 0s kept", cfg.Metrics.LedgerMaxAge)
	}

	out = render(t, "metrics:\n  enabled: true\n")
	if strings.Contains(out, "ledger_max_age") {
		t.Errorf("RenderYAML =\n%s\nwant the unset age rendered absent, not null", out)
	}
}

// TestRenderYAMLMetrics pins the render: the metrics section round-trips —
// an explicit section re-renders with its values, and the rendered file
// loads back to the same section.
func TestRenderYAMLMetrics(t *testing.T) {
	raw, err := LoadRaw(writeConfig(t, "metrics:\n  enabled: true\n  port: 7801\n  relay_port: 7802\n"))
	if err != nil {
		t.Fatalf("LoadRaw: %v", err)
	}
	out, err := raw.RenderYAML()
	if err != nil {
		t.Fatalf("RenderYAML: %v", err)
	}
	for _, want := range []string{"metrics:", "enabled: true", "port: 7801", "relay_port: 7802"} {
		if !strings.Contains(out, want) {
			t.Errorf("RenderYAML output is missing %q:\n%s", want, out)
		}
	}
	cfg, err := Load(writeConfig(t, out))
	if err != nil {
		t.Fatalf("parse rendered metrics section: %v\n%s", err, out)
	}
	if !cfg.MetricsEnabled() || cfg.Metrics.Port != 7801 || cfg.Metrics.RelayPort != 7802 {
		t.Errorf("reloaded Metrics = %+v, want the rendered values", cfg.Metrics)
	}
}

// TestLoadMetricsBind pins the dashboard bind host's parsing: unset is the
// empty string (the daemon resolves that to the all-interface wildcard —
// ":port"), and an explicit value loads verbatim, pinning the listener to
// that host (127.0.0.1 the loopback-only posture, 0.0.0.0 the
// all-interface one).
func TestLoadMetricsBind(t *testing.T) {
	cfg, err := Load(writeConfig(t, "metrics:\n  port: 7801\n"))
	if err != nil {
		t.Fatalf("Load(unset bind): %v", err)
	}
	if cfg.Metrics.Bind != "" {
		t.Errorf("Metrics.Bind = %q unset, want the empty default — the daemon resolves it to the wildcard", cfg.Metrics.Bind)
	}

	cfg, err = Load(writeConfig(t, "metrics:\n  bind: 0.0.0.0\n  port: 7801\n"))
	if err != nil {
		t.Fatalf("Load(bind): %v", err)
	}
	if cfg.Metrics.Bind != "0.0.0.0" {
		t.Errorf("Metrics.Bind = %q, want the explicit value verbatim", cfg.Metrics.Bind)
	}
}

// TestRenderYAMLMetricsBind pins the bind host's render contract: an unset
// bind renders absent — never `bind: null`, a shape no config line means —
// while an explicit bind prints its value; both renders load back
// unchanged.
func TestRenderYAMLMetricsBind(t *testing.T) {
	render := func(t *testing.T, doc string) string {
		t.Helper()
		raw, err := LoadRaw(writeConfig(t, doc))
		if err != nil {
			t.Fatalf("LoadRaw(%q): %v", doc, err)
		}
		out, err := raw.RenderYAML()
		if err != nil {
			t.Fatalf("RenderYAML(%q): %v", doc, err)
		}
		return out
	}
	metricsSection := func(doc string) string {
		out := render(t, doc)
		start := strings.Index(out, "metrics:")
		if start < 0 {
			t.Fatalf("RenderYAML has no metrics section:\n%s", out)
		}
		end := start + strings.Index(out[start:], "\nprompt:")
		return out[start:end]
	}

	section := metricsSection("metrics:\n  port: 7801\n")
	if strings.Contains(section, "bind") {
		t.Errorf("metrics render =\n%s\nwant the unset bind absent, not null", section)
	}

	out := render(t, "metrics:\n  bind: 0.0.0.0\n  port: 7801\n")
	if !strings.Contains(out, "bind: 0.0.0.0") {
		t.Errorf("RenderYAML =\n%s\nwant the explicit bind printed", out)
	}
	cfg, err := Load(writeConfig(t, out))
	if err != nil {
		t.Fatalf("the rendered file does not load back: %v\n%s", err, out)
	}
	if cfg.Metrics.Bind != "0.0.0.0" || cfg.Metrics.Port != 7801 {
		t.Errorf("reloaded Metrics.Bind/Port = (%q, %d), want the rendered values through", cfg.Metrics.Bind, cfg.Metrics.Port)
	}
}

// TestProviderEnvVarsIncludesMetricsRelayEnvs pins that both relay roots
// and the registration token are in the scrub list — a stale export must
// not survive the daemon spawn's provider-var hygiene (a worker restarted
// with metrics off would otherwise keep staging rounds onto a dead relay,
// or carry a dead registration's secret into its rounds).
func TestProviderEnvVarsIncludesMetricsRelayEnvs(t *testing.T) {
	for _, name := range []string{MetricsRelayAnthropicEnv, MetricsRelayOpenAIEnv, MetricsRelayTokenEnv} {
		if !slices.Contains(ProviderEnvVars(), name) {
			t.Errorf("ProviderEnvVars() = %v, want %s listed", ProviderEnvVars(), name)
		}
	}
}

// TestAgentsAdmitsItsOwnList pins the agent dropdown's source: every name
// Agents() returns is admitted by ValidateAgent, and the returned slice is
// a clone — mutating it must not corrupt the package's list or a
// subsequent validation.
func TestAgentsAdmitsItsOwnList(t *testing.T) {
	list := Agents()
	if len(list) == 0 {
		t.Fatal("Agents() is empty")
	}
	for _, name := range list {
		if err := ValidateAgent(name); err != nil {
			t.Errorf("ValidateAgent(%q) = %v, want admitted", name, err)
		}
	}
	list[0] = "mutated"
	if err := ValidateAgent("mutated"); err == nil {
		t.Error("mutating the returned slice leaked into the package's list")
	}
	again := Agents()
	if again[0] == "mutated" {
		t.Errorf("Agents() = %v, the clone did not hold", again)
	}
	if err := ValidateAgent(again[0]); err != nil {
		t.Errorf("ValidateAgent(%q) = %v after the caller-side mutation", again[0], err)
	}
}

// TestAgentsListIncludesHands pins hands's admission to the agent set: the
// list is the dashboard New-Task dropdown's single source, so dropping the
// name from it would silently make the agent configurable only by hand —
// the round-trip above validates whatever the list holds, it cannot catch
// a name going missing.
func TestAgentsListIncludesHands(t *testing.T) {
	if !slices.Contains(Agents(), "hands") {
		t.Errorf("Agents() = %v, want hands listed", Agents())
	}
	if err := ValidateAgent("hands"); err != nil {
		t.Errorf("ValidateAgent(%q) = %v, want admitted", "hands", err)
	}
}

// TestLoadMaxRequestsPerMinuteValidation pins the rate cap's
// enforceability gate: the cap loads with the shapes the worker's relay
// can serve — agent pi or opencode, both staged through the relay, plus an
// openai url to resolve its upstream against — and fails at load, naming
// the key, on every silently-inert shape: a negative value, no openai url,
// and an agent whose rounds never read the relay's staged URL.
func TestLoadMaxRequestsPerMinuteValidation(t *testing.T) {
	for _, agent := range []string{"pi", "opencode"} {
		ok := "agent: " + agent + "\nmax_requests_per_minute: 15\nopenai:\n  url: http://127.0.0.1:11434/v1\n  model: m\n"
		if _, err := Load(writeConfig(t, ok)); err != nil {
			t.Fatalf("Load (%s + openai url): %v", agent, err)
		}
	}
	for _, yc := range []struct{ name, yaml, want string }{
		{"negative", "agent: pi\nmax_requests_per_minute: -1\n", "must not be negative"},
		{"no openai url", "agent: pi\nmax_requests_per_minute: 15\n", "no openai url"},
		{"non-relay agent", "agent: claude\nmax_requests_per_minute: 15\nopenai:\n  url: http://127.0.0.1:11434/v1\n  model: m\n", "only pi rounds"},
	} {
		_, err := Load(writeConfig(t, yc.yaml))
		if err == nil || !strings.Contains(err.Error(), "max_requests_per_minute") || !strings.Contains(err.Error(), yc.want) {
			t.Errorf("Load (%s) error = %v, want a max_requests_per_minute rejection naming %q", yc.name, err, yc.want)
		}
	}
}
