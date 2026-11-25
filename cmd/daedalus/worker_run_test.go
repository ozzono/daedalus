package main

import (
	"embed"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ozzono/daedalus/internal/version"

	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/metricsrelay"
)

// pkgSources is this package's own production source, embedded at
// build: the reconciliation scan anchors on it, immune to both the
// process cwd and -trimpath (a runtime.Caller path is module-relative
// under trimpath; a cwd-relative read breaks outside the package dir).
// The embed pattern cannot express the test-file negation — the scan's
// walk skips _test.go names itself.
//
//go:embed all:*.go
var pkgSources embed.FS

// TestWorkerTypePollerSelection pins the run type → poller mapping: the
// empty type starts both pollers (there is deliberately no "all" spelling),
// dev drops the test-queue poller, and test drops the main-queue poller —
// each type always keeps exactly one poller.
func TestWorkerTypePollerSelection(t *testing.T) {
	for _, c := range []struct {
		workerType   string
		wantPipeline bool
		wantTest     bool
	}{
		{"", true, true},
		{workerTypeDev, true, false},
		{workerTypeTest, false, true},
	} {
		if got := wantsPipelineWorker(c.workerType); got != c.wantPipeline {
			t.Errorf("wantsPipelineWorker(%q) = %v, want %v", c.workerType, got, c.wantPipeline)
		}
		if got := wantsTestWorker(c.workerType); got != c.wantTest {
			t.Errorf("wantsTestWorker(%q) = %v, want %v", c.workerType, got, c.wantTest)
		}
	}
}

// TestPublishWorkerStatusRecordsVersion pins the publish side of the
// VERSION column: the status file a worker writes names the version of the
// binary doing the writing (with its pid), so `worker status` can show a
// daemon still running a pre-upgrade build. A closed stop channel makes
// the publisher do its one up-front write and return synchronously.
func TestPublishWorkerStatusRecordsVersion(t *testing.T) {
	useDaemonDir(t)
	stop := make(chan struct{})
	close(stop)
	publishWorkerStatus("pub", "q9", stop)

	data, err := os.ReadFile(filepath.Join(daemonDir, "worker-pub.status"))
	if err != nil {
		t.Fatalf("read published status: %v", err)
	}
	var st workerStatus
	if err := json.Unmarshal(data, &st); err != nil {
		t.Fatalf("parse published status %s: %v", data, err)
	}
	if st.Version != version.String() {
		t.Errorf("published version = %q, want the running build %q", st.Version, version.String())
	}
	if st.PID != os.Getpid() {
		t.Errorf("published pid = %d, want this process's %d", st.PID, os.Getpid())
	}
}

// TestPublishBootMarker pins the boot marker's document: the file lands
// beside the pid and status files as worker-<name>.booting, naming this
// process's pid and the registration retry deadline in UTC — the deadline
// doubling as the marker's freshness for the status reader.
func TestPublishBootMarker(t *testing.T) {
	dir := useDaemonDir(t)
	if got, want := bootMarkerPath("w1"), filepath.Join(dir, "worker-w1.booting"); got != want {
		t.Fatalf("bootMarkerPath = %q, want %q", got, want)
	}

	deadline := time.Now().Add(metricsRegistrationRetryWait)
	publishBootMarker(bootMarkerPath("w1"), deadline)

	data, err := os.ReadFile(bootMarkerPath("w1"))
	if err != nil {
		t.Fatalf("read boot marker: %v", err)
	}
	var bs workerBootState
	if err := json.Unmarshal(data, &bs); err != nil {
		t.Fatalf("parse boot marker %s: %v", data, err)
	}
	if bs.PID != os.Getpid() {
		t.Errorf("marker pid = %d, want this process's %d", bs.PID, os.Getpid())
	}
	if !bs.Deadline.Equal(deadline.UTC()) {
		t.Errorf("marker deadline = %v, want the published budget %v", bs.Deadline, deadline.UTC())
	}
}

// restoreProcessEnv snapshots the named variables and restores them at
// cleanup, so runWorker's exports cannot leak into sibling tests.
func restoreProcessEnv(t *testing.T, names ...string) {
	t.Helper()
	old := make(map[string]string, len(names))
	for _, n := range names {
		old[n] = os.Getenv(n)
	}
	t.Cleanup(func() {
		for _, n := range names {
			if v := old[n]; v != "" {
				os.Setenv(n, v)
			} else {
				os.Unsetenv(n)
			}
		}
	})
}

// TestRunWorkerSlimEnvExports pins the tri-state env channels at worker
// startup: a slim config exports DAEDALUS_SLIM=1, an explicit thinking:
// false exports DAEDALUS_THINKING=off (the sole thinking value daedalus
// ever sends), an explicit stream: true/false exports DAEDALUS_STREAM=
// on/off, and a config that says off/absent clears each. The daemon spawn
// scrub (config.AllWorkerEnvVars) covers all of them, and these set/unset
// branches are the second path guarding the same hazard — neither
// redundant: the scrub clears the daemon's inherited env at spawn, the
// branches clear what a process that kept the inherit semantics (worker
// foreground) carried in. The slim tool relay's
// DAEDALUS_TOOL_RELAY_URL obeys the same tri-state rule and additionally
// needs an openai-channel upstream (the provider section's url when its
// type is openai, else the legacy openai section's); slim.parser_model
// only arms the relay's lift job on top of the always-on request-side
// hygiene, and the slim parse
// seat's DAEDALUS_SLIM_PARSER_MODEL follows the set-or-unset rule alone:
// a configured slim.parser_model exports it (the parse-salvage activity's
// dial), an unconfigured one clears it. runWorker is driven to
// its first failure (an empty task queue fails worktree preflight before
// any Temporal dial) purely to observe the exports.
func TestRunWorkerSlimEnvExports(t *testing.T) {
	// API_TIMEOUT_MS is in the list because a zero config still exports it
	// (AgentEnv's strconv.Itoa(0) passes the non-empty gate) — a value
	// production configs can never produce, since Load always defaults
	// timeout_ms. The OPENAI vars are in it because the relay segment
	// below sets openai.url, which AgentEnv exports.
	restoreProcessEnv(t, "DAEDALUS_SLIM", "DAEDALUS_THINKING", "DAEDALUS_STREAM", "DAEDALUS_AGENT",
		"DAEDALUS_MAX_CONCURRENT_AGENT_RUNS", "DAEDALUS_MAX_CONCURRENT_TESTS", "DAEDALUS_WORKER_NAME",
		"API_TIMEOUT_MS", config.ToolRelayURLEnv, config.SlimParserModelEnv, "OPENAI_BASE_URL", "OPENAI_API_BASE")

	// Stale exports must not outlive a config that says off.
	t.Setenv("DAEDALUS_SLIM", "1")
	t.Setenv("DAEDALUS_THINKING", "off")
	t.Setenv("DAEDALUS_STREAM", "on")
	t.Setenv(config.ToolRelayURLEnv, "http://127.0.0.1:1/stale-relay")
	t.Setenv(config.SlimParserModelEnv, "stale-parser-model")
	if err := runWorker(config.Config{Metrics: config.MetricsConfig{Enabled: boolPtr(false)}}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	if got := os.Getenv("DAEDALUS_SLIM"); got != "" {
		t.Errorf("DAEDALUS_SLIM = %q after a slim-off config, want the stale export cleared", got)
	}
	if got := os.Getenv("DAEDALUS_THINKING"); got != "" {
		t.Errorf("DAEDALUS_THINKING = %q after a thinking-on config, want the stale export cleared", got)
	}
	if got := os.Getenv("DAEDALUS_STREAM"); got != "" {
		t.Errorf("DAEDALUS_STREAM = %q after a stream-absent config, want the stale export cleared", got)
	}
	if got := os.Getenv(config.ToolRelayURLEnv); got != "" {
		t.Errorf("%s = %q after a relay-off config, want the stale export cleared", config.ToolRelayURLEnv, got)
	}
	if got := os.Getenv(config.SlimParserModelEnv); got != "" {
		t.Errorf("%s = %q after a config without parser_model, want the stale export cleared — a stale shell export must not arm the parse salvage a config says nothing about", config.SlimParserModelEnv, got)
	}

	// The on-config exports all three — but this config names no
	// openai-channel upstream, so the relay never starts and the staged
	// URL stays unset, the pre-relay behavior.
	off := false
	if err := runWorker(config.Config{Slim: config.SlimConfig{Enabled: true}, Thinking: &off, Metrics: config.MetricsConfig{Enabled: boolPtr(false)}}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	if got := os.Getenv("DAEDALUS_SLIM"); got != "1" {
		t.Errorf("DAEDALUS_SLIM = %q after a slim config, want 1", got)
	}
	if got := os.Getenv("DAEDALUS_THINKING"); got != "off" {
		t.Errorf("DAEDALUS_THINKING = %q after a thinking-false config, want off", got)
	}
	if got := os.Getenv(config.ToolRelayURLEnv); got != "" {
		t.Errorf("%s = %q after a slim config without parser_model, want it unset (relay off)", config.ToolRelayURLEnv, got)
	}

	// The full relay arming — slim enabled, a parser model, and an openai
	// upstream — starts the loopback relay and stages its URL: the relay's
	// own 127.0.0.1 port plus the upstream's path prefix, so pi's request
	// paths land on the relay exactly as they would land on the upstream.
	if err := runWorker(config.Config{
		Slim:     config.SlimConfig{Enabled: true, Parser: config.SlimParserConfig{Model: "qwen2.5-coder:3b-parser"}},
		Provider: &config.ProviderConfig{Type: config.FallbackTypeOpenAI, URL: "http://127.0.0.1:11434/v1"},
		Thinking: &off,
		Metrics:  config.MetricsConfig{Enabled: boolPtr(false)},
	}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	staged, err := url.Parse(os.Getenv(config.ToolRelayURLEnv))
	if err != nil {
		t.Fatalf("parse staged %s: %v", config.ToolRelayURLEnv, err)
	}
	if staged.Scheme != "http" || staged.Hostname() != "127.0.0.1" {
		t.Errorf("staged relay URL %q, want a loopback http address", staged)
	}
	if staged.Path != "/v1" {
		t.Errorf("staged relay URL %q, want the upstream's /v1 path prefix preserved", staged)
	}
	if got := os.Getenv(config.SlimParserModelEnv); got != "qwen2.5-coder:3b-parser" {
		t.Errorf("%s = %q after a slim.parser_model config, want the parse seat's model exported", config.SlimParserModelEnv, got)
	}

	// The stream toggle exports both spellings, and an explicit false is
	// an export, not a clear.
	for _, c := range []struct {
		stream bool
		want   string
	}{
		{true, "on"},
		{false, "off"},
	} {
		if err := runWorker(config.Config{Stream: &c.stream, Metrics: config.MetricsConfig{Enabled: boolPtr(false)}}, ""); err == nil {
			t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
		}
		if got := os.Getenv("DAEDALUS_STREAM"); got != c.want {
			t.Errorf("DAEDALUS_STREAM = %q after stream: %v, want %q", got, c.stream, c.want)
		}
	}
}

// TestRunWorkerReviewerSplitEnvExports pins the reviewer-split env channel
// at worker startup: a provider.reviewer.model export travels as
// DAEDALUS_PROVIDER_REVIEWER_MODEL (exported only when set), and the
// provider section's disable_thinking arms DAEDALUS_OPENAI_THINKING=off —
// only an explicit disable_thinking: true sends a signal. runWorker is
// driven to its first failure (an empty task queue fails worktree preflight
// before any Temporal dial) purely to observe the exports.
func TestRunWorkerReviewerSplitEnvExports(t *testing.T) {
	restoreProcessEnv(t, config.ProviderReviewerModelEnv, config.OpenAIThinkingEnv,
		"DAEDALUS_AGENT", "DAEDALUS_MAX_CONCURRENT_AGENT_RUNS", "DAEDALUS_MAX_CONCURRENT_TESTS", "DAEDALUS_WORKER_NAME")

	// A reviewer model rides its own var; a provider disable_thinking arms
	// the openai-side thinking knob; the two never merge.
	os.Unsetenv(config.ProviderReviewerModelEnv)
	os.Unsetenv(config.OpenAIThinkingEnv)
	if err := runWorker(config.Config{
		Provider: &config.ProviderConfig{
			Type:            config.FallbackTypeOpenAI,
			Reviewer:        config.ProviderReviewerConfig{Model: "qwen3-review"},
			DisableThinking: true,
		},
		Metrics: config.MetricsConfig{Enabled: boolPtr(false)},
	}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	if got := os.Getenv(config.ProviderReviewerModelEnv); got != "qwen3-review" {
		t.Errorf("%s = %q after a provider.reviewer.model config, want qwen3-review", config.ProviderReviewerModelEnv, got)
	}
	if got := os.Getenv(config.OpenAIThinkingEnv); got != "off" {
		t.Errorf("%s = %q after a provider disable_thinking config, want off", config.OpenAIThinkingEnv, got)
	}

	// A provider section without a reviewer export leaves the reviewer var
	// unset, while the thinking knob still arms on its own.
	os.Unsetenv(config.ProviderReviewerModelEnv)
	os.Unsetenv(config.OpenAIThinkingEnv)
	if err := runWorker(config.Config{
		Provider: &config.ProviderConfig{Type: config.FallbackTypeOpenAI, DisableThinking: true},
		Metrics:  config.MetricsConfig{Enabled: boolPtr(false)},
	}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	if got := os.Getenv(config.ProviderReviewerModelEnv); got != "" {
		t.Errorf("%s = %q with no reviewer model, want unset", config.ProviderReviewerModelEnv, got)
	}
	if got := os.Getenv(config.OpenAIThinkingEnv); got != "off" {
		t.Errorf("%s = %q after a provider disable_thinking config, want off", config.OpenAIThinkingEnv, got)
	}

	// An unconfigured config exports neither var.
	os.Unsetenv(config.ProviderReviewerModelEnv)
	os.Unsetenv(config.OpenAIThinkingEnv)
	if err := runWorker(config.Config{Metrics: config.MetricsConfig{Enabled: boolPtr(false)}}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	if got := os.Getenv(config.ProviderReviewerModelEnv); got != "" {
		t.Errorf("%s = %q after an unconfigured config, want unset", config.ProviderReviewerModelEnv, got)
	}
	if got := os.Getenv(config.OpenAIThinkingEnv); got != "" {
		t.Errorf("%s = %q after an unconfigured config, want unset", config.OpenAIThinkingEnv, got)
	}
}

// TestRunWorkerSlimPlannerEnvExports pins the slim planner stage's env
// channel at worker startup: a configured slim.planner (url/key/model)
// exports all three DAEDALUS_SLIM_PLANNER_* vars — plannerEnv's round-time
// resolution reads them, so absent exports mean the planner stage serves
// on the coding model, the collapse an unset export must not fake its way
// out of — and a config that says nothing clears them symmetrically, so a
// stale shell export cannot arm a planner a config does not configure.
// runWorker is driven to its first failure (an empty task queue fails
// worktree preflight before any Temporal dial) purely to observe the
// exports.
func TestRunWorkerSlimPlannerEnvExports(t *testing.T) {
	restoreProcessEnv(t, config.SlimPlannerURLEnv, config.SlimPlannerKeyEnv, config.SlimPlannerModelEnv,
		"DAEDALUS_AGENT", "DAEDALUS_MAX_CONCURRENT_AGENT_RUNS", "DAEDALUS_MAX_CONCURRENT_TESTS", "DAEDALUS_WORKER_NAME")

	// A configured slim.planner exports the whole group.
	os.Unsetenv(config.SlimPlannerURLEnv)
	os.Unsetenv(config.SlimPlannerKeyEnv)
	os.Unsetenv(config.SlimPlannerModelEnv)
	if err := runWorker(config.Config{
		Slim: config.SlimConfig{Enabled: true, Planner: config.SlimPlannerConfig{
			URL: "https://planner.example", Key: "sk-planner", Model: "glm-planner",
		}},
		Metrics: config.MetricsConfig{Enabled: boolPtr(false)},
	}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	if got := os.Getenv(config.SlimPlannerURLEnv); got != "https://planner.example" {
		t.Errorf("%s = %q after a slim.planner.url config, want https://planner.example", config.SlimPlannerURLEnv, got)
	}
	if got := os.Getenv(config.SlimPlannerKeyEnv); got != "sk-planner" {
		t.Errorf("%s = %q after a slim.planner.key config, want sk-planner", config.SlimPlannerKeyEnv, got)
	}
	if got := os.Getenv(config.SlimPlannerModelEnv); got != "glm-planner" {
		t.Errorf("%s = %q after a slim.planner.model config, want glm-planner", config.SlimPlannerModelEnv, got)
	}

	// A config that says nothing clears all three — including stale shell
	// exports an unset group must not inherit (the collapse shape).
	t.Setenv(config.SlimPlannerURLEnv, "https://stale.example")
	t.Setenv(config.SlimPlannerKeyEnv, "sk-stale")
	t.Setenv(config.SlimPlannerModelEnv, "stale-planner")
	if err := runWorker(config.Config{Metrics: config.MetricsConfig{Enabled: boolPtr(false)}}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	for _, name := range []string{config.SlimPlannerURLEnv, config.SlimPlannerKeyEnv, config.SlimPlannerModelEnv} {
		if got := os.Getenv(name); got != "" {
			t.Errorf("%s = %q after a config without slim.planner, want the stale export cleared — a stale shell export must not stage a planner the config never configured", name, got)
		}
	}
}

// TestRunWorkerManagedBootShadowsReviewerEndpoint pins the Q6 boot face:
// on a managed deployment the dash pool owns reviewer routing, so a config
// that also sets provider.reviewer.url/key boots with those exports
// omitted — the alert names the shadowed config and the fallback rule, and
// the stale shell exports of the two vars are cleared over. A model-only
// reviewer override keeps its export and stays silent (a model-only
// override keeps the relay path), and an unmanaged boot keeps every
// reviewer export exactly as AgentEnv staged it. runWorker is driven to
// its first failure (an empty task queue fails worktree preflight) purely
// to observe the exports.
func TestRunWorkerManagedBootShadowsReviewerEndpoint(t *testing.T) {
	restoreProcessEnv(t, config.ProviderReviewerURLEnv, config.ProviderReviewerKeyEnv,
		config.ProviderReviewerModelEnv, config.ManagedWiresEnv,
		config.MetricsRelayAnthropicEnv, config.MetricsRelayOpenAIEnv, config.MetricsRelayTokenEnv,
		config.MetricsOtelEndpointEnv, "ANTHROPIC_BASE_URL", "ANTHROPIC_API_KEY",
		"OPENAI_BASE_URL", "OPENAI_API_BASE", "OPENAI_API_KEY")
	t.Setenv("ANTHROPIC_BASE_URL", "https://a.example")
	t.Setenv("ANTHROPIC_API_KEY", "sk-a")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent) // the registration is accepted; nothing is read back
	}))
	defer srv.Close()
	port := srv.Listener.Addr().(*net.TCPAddr).Port
	managed := config.Config{
		WorkerID: "w-managed",
		Provider: &config.ProviderConfig{
			Type:       config.FallbackTypeAnthropic,
			ManagedKey: "pool",
			Reviewer: config.ProviderReviewerConfig{
				URL:   "https://reviewer.example",
				Key:   "sk-reviewer",
				Model: "qwen3-review",
			},
		},
		Metrics: config.MetricsConfig{Enabled: boolPtr(true), RelayPort: port},
	}

	// The shadowed boot: the alert prints and both endpoint exports are
	// gone — the model export rides (it keeps the relay path usable).
	out := captureStdout(t, func() {
		if err := runWorker(managed, ""); err == nil {
			t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
		}
	})
	if !strings.Contains(out, "ALERT") || !strings.Contains(out, "provider.reviewer.url/key") ||
		!strings.Contains(out, "dev-class keys serve review rounds") {
		t.Errorf("boot output %q, want the alert naming the shadowed config and the fallback rule", out)
	}
	for _, name := range []string{config.ProviderReviewerURLEnv, config.ProviderReviewerKeyEnv} {
		if got := os.Getenv(name); got != "" {
			t.Errorf("%s = %q after a managed boot, want the shadowed export omitted", name, got)
		}
	}
	if got := os.Getenv(config.ProviderReviewerModelEnv); got != "qwen3-review" {
		t.Errorf("%s = %q after a managed boot, want the model export riding", config.ProviderReviewerModelEnv, got)
	}

	// A model-only reviewer override is no shadow: silent, and the export
	// stands.
	os.Unsetenv(config.ProviderReviewerModelEnv)
	modelOnly := managed
	modelOnly.Provider = &config.ProviderConfig{
		Type:       config.FallbackTypeAnthropic,
		ManagedKey: "pool",
		Reviewer:   config.ProviderReviewerConfig{Model: "qwen3-review"},
	}
	out = captureStdout(t, func() {
		if err := runWorker(modelOnly, ""); err == nil {
			t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
		}
	})
	if strings.Contains(out, "ALERT") {
		t.Errorf("model-only boot output %q, want no alert", out)
	}
	if got := os.Getenv(config.ProviderReviewerModelEnv); got != "qwen3-review" {
		t.Errorf("%s = %q, want the model-only override exported", config.ProviderReviewerModelEnv, got)
	}

	// An unmanaged config owns its reviewer endpoint: no alert, and the
	// url/key exports stand as AgentEnv staged them.
	os.Unsetenv(config.ProviderReviewerModelEnv)
	unmanaged := managed
	unmanaged.Provider = &config.ProviderConfig{
		Type:     config.FallbackTypeAnthropic,
		Reviewer: config.ProviderReviewerConfig{URL: "https://reviewer.example", Key: "sk-reviewer"},
	}
	out = captureStdout(t, func() {
		if err := runWorker(unmanaged, ""); err == nil {
			t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
		}
	})
	if strings.Contains(out, "ALERT") {
		t.Errorf("unmanaged boot output %q, want no alert", out)
	}
	for _, name := range []string{config.ProviderReviewerURLEnv, config.ProviderReviewerKeyEnv} {
		if got := os.Getenv(name); got == "" {
			t.Errorf("%s unset after an unmanaged boot, want AgentEnv's export standing", name)
		}
	}
}

// TestRunWorkerRoleOverrideEnvExports pins the per-role provider override
// TestRunWorkerRoleOverrideEnvExports pins the Dev role-override env channel
// at worker startup (runWorker's dynamic os.Setenv loop over
// config.RoleOverrideEnv, the site TestRunWorkerExportsAreScrubbed
// re-anchored to cover beside the AgentEnv loop): every configured Dev field
// travels as its own var, a subset config exports only its set fields, and
// the whole family unsets symmetrically — a stale shell export of any var
// must not outlive a config that says nothing, or it would retarget dev
// rounds behind the config's back. runWorker is driven to its first failure
// (an empty task queue fails worktree preflight before any Temporal dial)
// purely to observe the exports.
func TestRunWorkerRoleOverrideEnvExports(t *testing.T) {
	restoreProcessEnv(t, config.RoleOverrideEnvVars()...)

	// Stale exports of the Dev family must not outlive a config that says
	// nothing — the set-or-unset symmetry.
	for _, name := range config.RoleOverrideEnvVars() {
		t.Setenv(name, "stale")
	}
	if err := runWorker(config.Config{Metrics: config.MetricsConfig{Enabled: boolPtr(false)}}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	for _, name := range config.RoleOverrideEnvVars() {
		if got := os.Getenv(name); got != "" {
			t.Errorf("%s = %q after an unconfigured config, want the stale export cleared", name, got)
		}
	}

	// The set branches: every configured Dev field rides its own var, and the
	// thinking knob exports only the off value.
	if err := runWorker(config.Config{
		Dev:     config.RoleOverrideConfig{URL: "https://dev.example", Key: "sk-dev", Model: "qwen3-dev", ContextTokens: 131072, DisableThinking: true},
		Metrics: config.MetricsConfig{Enabled: boolPtr(false)},
	}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	for name, wantVal := range map[string]string{
		config.DevURLEnv:           "https://dev.example",
		config.DevKeyEnv:           "sk-dev",
		config.DevModelEnv:         "qwen3-dev",
		config.DevContextTokensEnv: "131072",
		config.DevThinkingEnv:      "off",
	} {
		if got := os.Getenv(name); got != wantVal {
			t.Errorf("%s = %q, want %q", name, got, wantVal)
		}
	}

	// A model-only Dev config exports exactly one field; the unset
	// dimensions stay off (no empty-string signal).
	os.Unsetenv(config.DevURLEnv)
	os.Unsetenv(config.DevKeyEnv)
	os.Unsetenv(config.DevContextTokensEnv)
	os.Unsetenv(config.DevThinkingEnv)
	os.Unsetenv(config.DevModelEnv)
	if err := runWorker(config.Config{
		Dev:     config.RoleOverrideConfig{Model: "qwen3-dev"},
		Metrics: config.MetricsConfig{Enabled: boolPtr(false)},
	}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	if got := os.Getenv(config.DevModelEnv); got != "qwen3-dev" {
		t.Errorf("%s = %q, want qwen3-dev", config.DevModelEnv, got)
	}
	for _, name := range []string{config.DevURLEnv, config.DevKeyEnv, config.DevContextTokensEnv, config.DevThinkingEnv} {
		if got := os.Getenv(name); got != "" {
			t.Errorf("%s = %q with the field unset, want unset", name, got)
		}
	}
}

// TestRunWorkerRelayProviderUpstream pins the relay's upstream resolution
// through the provider channels: an openai-typed provider section serves as
// the relay's upstream exactly as the legacy openai section does (the
// staged URL keeps the upstream's path prefix), an anthropic-typed provider
// leaves the relay off (its wire names no openai channel), and the
// cross-wire mix arms the relay from the legacy openai section.
func TestRunWorkerRelayProviderUpstream(t *testing.T) {
	restoreProcessEnv(t, "DAEDALUS_SLIM", config.ToolRelayURLEnv,
		"OPENAI_BASE_URL", "OPENAI_API_BASE", "OPENAI_API_KEY", "OPENAI_MODEL", "API_TIMEOUT_MS")

	// An openai-typed provider: the relay arms on the section's url.
	// Metrics is opted out explicitly: the default is on, and these pins
	// are about the relay staging, not the metrics boot gate.
	if err := runWorker(config.Config{
		Slim:     config.SlimConfig{Enabled: true, Parser: config.SlimParserConfig{Model: "qwen2.5-coder:3b-parser"}},
		Provider: &config.ProviderConfig{Type: config.FallbackTypeOpenAI, URL: "http://127.0.0.1:11434/v1", Key: "k"},
		Metrics:  config.MetricsConfig{Enabled: boolPtr(false)},
	}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	staged, err := url.Parse(os.Getenv(config.ToolRelayURLEnv))
	if err != nil {
		t.Fatalf("parse staged %s: %v", config.ToolRelayURLEnv, err)
	}
	if staged.Scheme != "http" || staged.Hostname() != "127.0.0.1" || staged.Path != "/v1" {
		t.Errorf("staged relay URL %q, want the loopback relay keeping the provider url's /v1 prefix", staged)
	}

	// An anthropic-typed provider: no openai-channel upstream, the relay
	// stays off and the staged URL unset — the pre-relay behavior.
	if err := runWorker(config.Config{
		Slim:     config.SlimConfig{Enabled: true, Parser: config.SlimParserConfig{Model: "qwen2.5-coder:3b-parser"}},
		Provider: &config.ProviderConfig{Type: config.FallbackTypeAnthropic, URL: "http://127.0.0.1:8082", Key: "k"},
		Metrics:  config.MetricsConfig{Enabled: boolPtr(false)},
	}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	if got := os.Getenv(config.ToolRelayURLEnv); got != "" {
		t.Errorf("%s = %q after an anthropic-typed provider, want it unset (relay off)", config.ToolRelayURLEnv, got)
	}

	// The cross-wire mix is gone: there is no legacy openai section, so an
	// openai-typed provider without a url resolves no openai upstream and
	// the relay stays off.
	if err := runWorker(config.Config{
		Slim:     config.SlimConfig{Enabled: true, Parser: config.SlimParserConfig{Model: "qwen2.5-coder:3b-parser"}},
		Provider: &config.ProviderConfig{Type: config.FallbackTypeOpenAI, Key: "k"},
		Metrics:  config.MetricsConfig{Enabled: boolPtr(false)},
	}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	if got := os.Getenv(config.ToolRelayURLEnv); got != "" {
		t.Errorf("%s = %q after an openai provider without a url, want it unset (relay off)", config.ToolRelayURLEnv, got)
	}
}

// TestRunWorkerRelayArmsOnOpenaiChannelAlone pins the default-on hygiene
// staging: the relay starts on a bare openai channel — the legacy openai
// section's url, or an openai-typed provider section's — with no
// slim.parser_model and no max_requests_per_minute, because its
// request-side hygiene (the oversized tool-result cap and the
// empty-assistant sanitize) is default-on for every round it serves, and
// marker-filling a reasoning-only empty assistant turn is the only
// client-side lever against a strict provider's message validation.
// Without an openai-channel upstream the staged URL stays unset, the
// pre-relay behavior.
func TestRunWorkerRelayArmsOnOpenaiChannelAlone(t *testing.T) {
	restoreProcessEnv(t, "DAEDALUS_SLIM", config.ToolRelayURLEnv,
		"OPENAI_BASE_URL", "OPENAI_API_BASE", "OPENAI_API_KEY", "OPENAI_MODEL", "API_TIMEOUT_MS")

	// The legacy openai section alone: the relay arms on its url.
	if err := runWorker(config.Config{
		Provider: &config.ProviderConfig{Type: config.FallbackTypeOpenAI, URL: "http://127.0.0.1:11434/v1"},
		Metrics:  config.MetricsConfig{Enabled: boolPtr(false)},
	}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	staged, err := url.Parse(os.Getenv(config.ToolRelayURLEnv))
	if err != nil {
		t.Fatalf("parse staged %s: %v", config.ToolRelayURLEnv, err)
	}
	if staged.Scheme != "http" || staged.Hostname() != "127.0.0.1" || staged.Path != "/v1" {
		t.Errorf("staged relay URL %q, want the loopback relay keeping the openai url's /v1 prefix", staged)
	}

	// An openai-typed provider section alone arms it the same way.
	if err := runWorker(config.Config{
		Provider: &config.ProviderConfig{Type: config.FallbackTypeOpenAI, URL: "http://127.0.0.1:11434/v1", Key: "k"},
		Metrics:  config.MetricsConfig{Enabled: boolPtr(false)},
	}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	staged, err = url.Parse(os.Getenv(config.ToolRelayURLEnv))
	if err != nil {
		t.Fatalf("parse staged %s: %v", config.ToolRelayURLEnv, err)
	}
	if staged.Scheme != "http" || staged.Hostname() != "127.0.0.1" || staged.Path != "/v1" {
		t.Errorf("staged relay URL %q, want the loopback relay keeping the provider url's /v1 prefix", staged)
	}
}

// TestRunWorkerRelayArmsOnOpenaiChannelAlone pins the default-on hygiene
// staging: the relay starts on a bare openai channel — the legacy openai
// section's url, or an openai-typed provider section's — with no
// slim.parser_model and no max_requests_per_minute, because its
// request-side hygiene (the oversized tool-result cap and the
// empty-assistant sanitize) is default-on for every round it serves, and
// marker-filling a reasoning-only empty assistant turn is the only
// client-side lever against a strict provider's message validation.
// Without an openai-channel upstream the staged URL stays unset, the
// pre-relay behavior.
func TestRunWorkerRelayArmsOnOpenaiChannelAlone(t *testing.T) {
	restoreProcessEnv(t, "DAEDALUS_SLIM", config.ToolRelayURLEnv,
		"OPENAI_BASE_URL", "OPENAI_API_BASE", "OPENAI_API_KEY", "OPENAI_MODEL", "API_TIMEOUT_MS")

	// The legacy openai section alone: the relay arms on its url.
	if err := runWorker(config.Config{
		OpenAI:  config.OpenAIConfig{URL: "http://127.0.0.1:11434/v1"},
		Metrics: config.MetricsConfig{Enabled: boolPtr(false)},
	}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	staged, err := url.Parse(os.Getenv(config.ToolRelayURLEnv))
	if err != nil {
		t.Fatalf("parse staged %s: %v", config.ToolRelayURLEnv, err)
	}
	if staged.Scheme != "http" || staged.Hostname() != "127.0.0.1" || staged.Path != "/v1" {
		t.Errorf("staged relay URL %q, want the loopback relay keeping the openai url's /v1 prefix", staged)
	}

	// An openai-typed provider section alone arms it the same way.
	if err := runWorker(config.Config{
		Provider: &config.ProviderConfig{Type: config.FallbackTypeOpenAI, URL: "http://127.0.0.1:11434/v1", Key: "k"},
		Metrics:  config.MetricsConfig{Enabled: boolPtr(false)},
	}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	staged, err = url.Parse(os.Getenv(config.ToolRelayURLEnv))
	if err != nil {
		t.Fatalf("parse staged %s: %v", config.ToolRelayURLEnv, err)
	}
	if staged.Scheme != "http" || staged.Hostname() != "127.0.0.1" || staged.Path != "/v1" {
		t.Errorf("staged relay URL %q, want the loopback relay keeping the provider url's /v1 prefix", staged)
	}
}

// TestRunWorkerBootRegistrationInterruptible pins the boot window's
// interruptibility: SIGTERM during the metrics registration retry — the
// window the post-banner signal arm left unhandled, where the signal killed
// the booting process with nothing drained, nothing logged, and a fresh
// relay ghost stretching the next boot by another TTL — exits the worker
// cleanly instead: the stop line is logged, the boot marker is cleared, and
// the registration the abandoned attempt may have landed is handed back to
// the relay. runWorker runs here in earnest, up to the select beside the
// retry loop; the signal travels the same OS channel the forwarder arms.
func TestRunWorkerBootRegistrationInterruptible(t *testing.T) {
	useDaemonDir(t)
	restoreProcessEnv(t, config.AllWorkerEnvVars()...)
	t.Setenv("ANTHROPIC_BASE_URL", "https://a.example") // one staged upstream, so the boot registration actually dials

	// The stub relay: /register holds the contested name until the test
	// releases it — the delayed boot's 409, stretched across the test — and
	// then refuses with a non-conflict so the abandoned attempt exits
	// without a retry loop or a token export; /deregister records the
	// shutdown handoff.
	release := make(chan struct{})
	handoff := struct {
		Worker string `json:"worker"`
		Token  string `json:"token"`
	}{}
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/register":
			<-release
			http.Error(w, "metricsrelay: boot aborted", http.StatusBadRequest)
		case "/deregister":
			var d struct {
				Worker string `json:"worker"`
				Token  string `json:"token"`
			}
			_ = json.NewDecoder(r.Body).Decode(&d)
			mu.Lock()
			handoff = d
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(func() { close(release); srv.Close() })
	port, err := strconv.Atoi(srv.URL[strings.LastIndex(srv.URL, ":")+1:])
	if err != nil {
		t.Fatalf("parse relay port from %s: %v", srv.URL, err)
	}

	// Pre-arm SIGTERM so a send racing the forwarder's own registration can
	// never meet the default disposition — the lost race would kill the
	// suite, not just fail this test. The forwarder's channel receives the
	// same signal beside this one.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM)
	t.Cleanup(func() { signal.Stop(sig) })

	// runWorker logs the stop to stdout, so the pipe holds it until the
	// worker returns.
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	realStdout := os.Stdout
	os.Stdout = stdoutW
	t.Cleanup(func() {
		os.Stdout = realStdout
		stdoutW.Close()
	})
	outCh := make(chan string, 1)
	go func() { b, _ := io.ReadAll(stdoutR); outCh <- string(b) }()

	errs := make(chan error, 1)
	go func() {
		errs <- runWorker(config.Config{
			WorkerID: "bootw",
			Metrics:  config.MetricsConfig{Enabled: boolPtr(true), RelayPort: port},
		}, "")
	}()

	// The marker's appearance means the worker is at the select beside the
	// retry loop — the forwarder armed at the top of runWorker holds its
	// signal registration by then.
	bootFile := bootMarkerPath("bootw")
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(bootFile); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("runWorker never entered the boot registration window — no boot marker appeared")
		}
		time.Sleep(5 * time.Millisecond)
	}
	syscall.Kill(os.Getpid(), syscall.SIGTERM)

	select {
	case err := <-errs:
		if err != nil {
			t.Fatalf("runWorker after SIGTERM = %v, want the clean exit", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runWorker stayed inside the boot registration past SIGTERM")
	}
	os.Stdout = realStdout
	stdoutW.Close()
	out := <-outCh
	if !strings.Contains(out, "stopped by signal during the boot registration") {
		t.Errorf("worker output %q lacks the stop line — the old death was invisible in the log", out)
	}
	if _, err := os.Stat(bootFile); !os.IsNotExist(err) {
		t.Errorf("boot marker still on disk after the interrupted boot: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if handoff.Worker != "bootw" || handoff.Token == "" {
		t.Errorf("relay saw the shutdown handoff %+v, want one dereg for bootw carrying the minted token", handoff)
	}
}

// TestRunWorkerBugDirEnvExports pins the bug-filing toggle's env channel:
// DAEDALUS_BUG_DIR (the effective bug_filing.dir, default applied) is
// exported only when filing is enabled — absent means off — and a stale
// export in the invoking shell is cleared by a config that says off, so
// it can never re-enable filing.
func TestRunWorkerBugDirEnvExports(t *testing.T) {
	restoreProcessEnv(t, "DAEDALUS_SLIM", "DAEDALUS_THINKING", "DAEDALUS_STREAM", "DAEDALUS_BUG_DIR")

	// A stale export must not outlive a config that says off.
	t.Setenv("DAEDALUS_BUG_DIR", "stale/bugs")
	if err := runWorker(config.Config{Metrics: config.MetricsConfig{Enabled: boolPtr(false)}}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	if got := os.Getenv("DAEDALUS_BUG_DIR"); got != "" {
		t.Errorf("DAEDALUS_BUG_DIR = %q after an off config, want the stale export cleared", got)
	}

	// Enabled without an explicit dir exports the historical default;
	// an explicit dir exports verbatim.
	for _, c := range []struct {
		cfg  config.Config
		want string
	}{
		{config.Config{BugFiling: config.BugFilingConfig{Enabled: true}, Metrics: config.MetricsConfig{Enabled: boolPtr(false)}}, config.DefaultBugDir},
		{config.Config{BugFiling: config.BugFilingConfig{Enabled: true, Dir: "docs/known-bugs"}, Metrics: config.MetricsConfig{Enabled: boolPtr(false)}}, "docs/known-bugs"},
	} {
		if err := runWorker(c.cfg, ""); err == nil {
			t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
		}
		if got := os.Getenv("DAEDALUS_BUG_DIR"); got != c.want {
			t.Errorf("DAEDALUS_BUG_DIR = %q after an enabled config, want %q", got, c.want)
		}
	}
}

// TestRunWorkerMirrorEnvExports pins the host-mirror env channel:
// DAEDALUS_BUG_MIRROR and DAEDALUS_TEST_OUTPUT_MIRROR carry the resolved
// bug_filing.mirror / test_output.mirror only when their section is
// enabled AND a mirror is configured — absent means mirroring off, and a
// stale shell export is cleared by a config that says off. The ~/… shape
// is resolved by the worker (against its home), and a relative mirror
// fails the worker startup outright with the resolver's rejection.
func TestRunWorkerMirrorEnvExports(t *testing.T) {
	restoreProcessEnv(t, "DAEDALUS_BUG_MIRROR", "DAEDALUS_TEST_OUTPUT_MIRROR")

	// A stale export must not outlive a config that says off.
	t.Setenv("DAEDALUS_BUG_MIRROR", "stale/host")
	t.Setenv("DAEDALUS_TEST_OUTPUT_MIRROR", "stale/host")
	if err := runWorker(config.Config{Metrics: config.MetricsConfig{Enabled: boolPtr(false)}}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	for _, env := range []string{"DAEDALUS_BUG_MIRROR", "DAEDALUS_TEST_OUTPUT_MIRROR"} {
		if got := os.Getenv(env); got != "" {
			t.Errorf("%s = %q after an off config, want the stale export cleared", env, got)
		}
	}

	home := t.TempDir()
	t.Setenv("HOME", home)
	// The on-config exports both mirrors — the absolute one verbatim, the
	// ~/… one resolved against the worker's home. A section enabled
	// without a mirror, and a mirror configured while its section is
	// disabled, both keep the env absent.
	cfg := config.Config{
		BugFiling:  config.BugFilingConfig{Enabled: true, Dir: "docs/bugs", Mirror: "/host/bugs"},
		TestOutput: config.TestOutputConfig{Enabled: true, Dir: "dumps", Mirror: "~/mirror"},
		Metrics:    config.MetricsConfig{Enabled: boolPtr(false)},
	}
	if err := runWorker(cfg, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	if got := os.Getenv("DAEDALUS_BUG_MIRROR"); got != "/host/bugs" {
		t.Errorf("DAEDALUS_BUG_MIRROR = %q, want /host/bugs", got)
	}
	if got := os.Getenv("DAEDALUS_TEST_OUTPUT_MIRROR"); got != filepath.Join(home, "mirror") {
		t.Errorf("DAEDALUS_TEST_OUTPUT_MIRROR = %q, want %q", got, filepath.Join(home, "mirror"))
	}

	// Enabled without a mirror: the env stays absent.
	if err := runWorker(config.Config{
		BugFiling:  config.BugFilingConfig{Enabled: true, Dir: "docs/bugs"},
		TestOutput: config.TestOutputConfig{Enabled: true, Dir: "dumps"},
		Metrics:    config.MetricsConfig{Enabled: boolPtr(false)},
	}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	for _, env := range []string{"DAEDALUS_BUG_MIRROR", "DAEDALUS_TEST_OUTPUT_MIRROR"} {
		if got := os.Getenv(env); got != "" {
			t.Errorf("%s = %q with no mirror configured, want it absent", env, got)
		}
	}

	// A mirror configured while its section is disabled: absent, whatever
	// the mirror's shape.
	if err := runWorker(config.Config{
		BugFiling:  config.BugFilingConfig{Mirror: "/host/bugs"},
		TestOutput: config.TestOutputConfig{Mirror: "~/mirror"},
		Metrics:    config.MetricsConfig{Enabled: boolPtr(false)},
	}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	for _, env := range []string{"DAEDALUS_BUG_MIRROR", "DAEDALUS_TEST_OUTPUT_MIRROR"} {
		if got := os.Getenv(env); got != "" {
			t.Errorf("%s = %q with the section disabled, want it absent", env, got)
		}
	}

	// A relative mirror fails startup at resolve, before preflight —
	// the error names the resolver, distinguishing it from the empty-queue
	// preflight failure every case above rides on.
	_, relErr := config.ResolveMirror("bug_filing mirror", "rel/bugs")
	if err := runWorker(config.Config{
		BugFiling: config.BugFilingConfig{Enabled: true, Mirror: "rel/bugs"},
		Metrics:   config.MetricsConfig{Enabled: boolPtr(false)},
	}, ""); err == nil || !strings.Contains(err.Error(), "resolve bug_filing.mirror") || err.Error() != "resolve bug_filing.mirror: "+relErr.Error() {
		t.Errorf("runWorker (relative bug mirror) error = %v, want the resolver's rejection wrapped under resolve bug_filing.mirror", err)
	}
}

// TestRunWorkerAIMemoryEnvExports pins the jailed ai-memory option's env
// channel: DAEDALUS_AI_MEMORY_STATE carries the resolved host state dir
// (ai_memory.state_dir, or the ~/.ai-memory default) only when the section
// is enabled — absent means the option is off and the jailed-round builder
// mounts nothing, and a stale shell export is cleared by a config that
// says off (the mirrors' load-bearing-absence shape, symmetric unset
// included). A disabled section with a state_dir configured stays absent,
// a broken state_dir fails startup at resolve before preflight, and the
// env name is in the scrub list so a daemon spawn clears it too
// (TestWorkerEnvVarsExactMembership pins the list side).
func TestRunWorkerAIMemoryEnvExports(t *testing.T) {
	// runWorker touches both load-bearing-absence exports (the ai-memory
	// state dir and the codex MCP-forward set — every runWorker call here
	// re-runs its symmetric set/unset), so both are restored at cleanup.
	restoreProcessEnv(t, config.AIMemoryStateEnv, config.CodexMCPPortsEnv)

	// A stale export must not outlive a config that says off.
	t.Setenv(config.AIMemoryStateEnv, "stale/store")
	if err := runWorker(config.Config{Metrics: config.MetricsConfig{Enabled: boolPtr(false)}}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	if got := os.Getenv(config.AIMemoryStateEnv); got != "" {
		t.Errorf("%s = %q after an off config, want the stale export cleared", config.AIMemoryStateEnv, got)
	}

	// Enabled exports the resolved dir — the explicit one verbatim, the
	// empty one as the ~/.ai-memory default under the worker's home.
	home := t.TempDir()
	t.Setenv("HOME", home)
	for _, c := range []struct {
		cfg  config.Config
		want string
	}{
		{config.Config{AIMemory: config.AIMemoryConfig{Enabled: true}, Metrics: config.MetricsConfig{Enabled: boolPtr(false)}}, filepath.Join(home, ".ai-memory")},
		{config.Config{AIMemory: config.AIMemoryConfig{Enabled: true, StateDir: "/srv/ai-memory"}, Metrics: config.MetricsConfig{Enabled: boolPtr(false)}}, "/srv/ai-memory"},
	} {
		if err := runWorker(c.cfg, ""); err == nil {
			t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
		}
		if got := os.Getenv(config.AIMemoryStateEnv); got != c.want {
			t.Errorf("%s = %q after an enabled config, want %q", config.AIMemoryStateEnv, got, c.want)
		}
	}

	// A state_dir configured while the section is disabled: absent, even
	// though the value itself would resolve.
	if err := runWorker(config.Config{
		AIMemory: config.AIMemoryConfig{StateDir: "/srv/ai-memory"},
		Metrics:  config.MetricsConfig{Enabled: boolPtr(false)},
	}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	if got := os.Getenv(config.AIMemoryStateEnv); got != "" {
		t.Errorf("%s = %q with the section disabled, want it absent", config.AIMemoryStateEnv, got)
	}

	// A state_dir that cannot resolve fails startup at resolve, before
	// preflight — the error names the config key, distinguishing it from
	// the empty-queue preflight failure every case above rides on.
	_, relErr := config.ResolveMirror("ai_memory state_dir", "rel/store")
	if err := runWorker(config.Config{
		AIMemory: config.AIMemoryConfig{Enabled: true, StateDir: "rel/store"},
		Metrics:  config.MetricsConfig{Enabled: boolPtr(false)},
	}, ""); err == nil || err.Error() != "resolve ai_memory.state_dir: "+relErr.Error() {
		t.Errorf("runWorker (relative ai_memory.state_dir) error = %v, want the resolver's rejection wrapped under resolve ai_memory.state_dir", err)
	}
	if got := os.Getenv(config.AIMemoryStateEnv); got != "" {
		t.Errorf("%s = %q after a failed resolve, want it absent", config.AIMemoryStateEnv, got)
	}
}

// TestRunWorkerCodexMCPPortsEnvExports pins the jailed codex rounds'
// MCP-forward env channel: DAEDALUS_CODEX_MCP_PORTS carries the
// comma-joined ports activities.CodexMCPPorts derives from the codex
// config at worker start only when the derivation names any — absent
// means no forwards and the jailed-round builder mounts none, and a stale
// shell export is cleared by a config that derives nothing (the ai-memory
// state dir's load-bearing-absence shape, symmetric unset included). The
// scrub-list side is pinned by TestWorkerEnvVarsExactMembership and
// TestRunWorkerExportsAreScrubbed; the derivation itself — including an
// unreadable codex config's failure — is pinned by TestCodexMCPPorts.
func TestRunWorkerCodexMCPPortsEnvExports(t *testing.T) {
	// runWorker touches both load-bearing-absence exports (the ai-memory
	// state dir and this one — every runWorker call re-runs both symmetric
	// set/unsets), so both are restored at cleanup.
	restoreProcessEnv(t, config.AIMemoryStateEnv, config.CodexMCPPortsEnv)

	// A stale export must not outlive a config that derives nothing — a
	// CODEX_HOME with no config.toml (an absent [mcp_servers.*] entry is
	// the same empty derivation) clears it.
	codexHome := t.TempDir()
	t.Setenv("CODEX_HOME", codexHome)
	t.Setenv(config.CodexMCPPortsEnv, "45999")
	if err := runWorker(config.Config{Metrics: config.MetricsConfig{Enabled: boolPtr(false)}}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	if got := os.Getenv(config.CodexMCPPortsEnv); got != "" {
		t.Errorf("%s = %q after a config deriving no ports, want the stale export cleared", config.CodexMCPPortsEnv, got)
	}

	// A declaring config exports exactly the derivation, comma-joined in
	// file order.
	cfg := "[mcp_servers.a]\nurl = \"http://127.0.0.1:45921/mcp\"\n[mcp_servers.b]\nurl = \"http://localhost:45922/sse\"\n"
	if err := os.WriteFile(filepath.Join(codexHome, "config.toml"), []byte(cfg), 0o644); err != nil {
		t.Fatalf("write config.toml: %v", err)
	}
	if err := runWorker(config.Config{Metrics: config.MetricsConfig{Enabled: boolPtr(false)}}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	if got := os.Getenv(config.CodexMCPPortsEnv); got != "45921,45922" {
		t.Errorf("%s = %q after a declaring config, want the derivation comma-joined (45921,45922)", config.CodexMCPPortsEnv, got)
	}
}

// TestRunWorkerExportsAreScrubbed pins the add-direction reconciliation
// between the worker daemon's env exports and the test-suite scrub
// lists: every env name the non-test sources of this package set must
// be in config.AllWorkerEnvVars, else a new export rides the jailed
// os.Environ() passthrough into every jailed `go test` — green on dev
// hosts and CI, failing only on a serving worker. This scans the
// sources' os.Setenv call sites instead of executing runWorker against
// a representative config: most export sites sit behind metrics/daemon
// liveness gates a sandboxed subprocess cannot reach, so a behavioral
// probe would silently under-observe while this static walk sees every
// site. The walk is a go/ast parse of every non-test file in the
// package, embedded at build (pkgSources) so the scan is immune to both
// the process cwd and -trimpath — a text scan would misread a call
// wrapped across lines as absent, a comment mentioning os.Setenv as a
// site, and a cwd/trimpath-relative read as an empty package. Receiver
// idents resolve through the file's import table (any import whose path
// is os, named or aliased); a .Setenv on an unknown receiver fails
// loudly. Coverage by first-argument shape: a string literal is checked
// directly; a config-package env constant is resolved through envConsts;
// any other expression fails unless it is one of the two pinned dynamic
// sites — runWorker's AgentEnv application loop and its RoleOverrideEnv
// application loop (both pairs of ident arguments key, value), anchored
// by enclosing function, so a rename, a move to a helper, or a third
// dynamic site fails loudly and forces a re-anchor (and a scrub-list
// decision) instead of passing silently. The AgentEnv site is safe by
// construction because TestAgentEnvKeysAreProviderEnvVars
// (internal/config) pins AgentEnv's whole key family into
// ProviderEnvVars; the RoleOverrideEnv site's twin is
// TestRoleOverrideEnvExports (internal/config), which pins
// RoleOverrideEnvVars into ProviderEnvVars and a fully-set config's
// emitted keys onto that family exactly. Package-level func-literal
// bodies — direct or nested
// in composite literals, the outermost walked per literal — run at init
// and are real export sites, under the same rules; a dynamic one there
// can never be the pinned loop. A name assembled at runtime beyond that
// loop would evade this scan. This scan and the AgentEnv key scan in
// internal/config/config_test.go are deliberate twins — the same
// go/ast machinery twice rather than a shared internal package at this
// size; change both or fold them later.
func TestRunWorkerExportsAreScrubbed(t *testing.T) {
	// envConsts resolves the os.Setenv call sites whose first argument
	// is a config-package env constant.
	envConsts := map[string]string{
		"MetricsRelayAnthropicEnv": config.MetricsRelayAnthropicEnv,
		"MetricsRelayOpenAIEnv":    config.MetricsRelayOpenAIEnv,
		"MetricsRelayTokenEnv":     config.MetricsRelayTokenEnv,
		"MetricsOtelEndpointEnv":   config.MetricsOtelEndpointEnv,
		"ToolRelayURLEnv":          config.ToolRelayURLEnv,
		"SlimParserModelEnv":       config.SlimParserModelEnv,
		"SlimParserURLEnv":         config.SlimParserURLEnv,
		"SlimParserKeyEnv":         config.SlimParserKeyEnv,
		"BugDirEnv":                config.BugDirEnv,
		"BugMirrorEnv":             config.BugMirrorEnv,
		"TestOutputMirrorEnv":      config.TestOutputMirrorEnv,
		"AIMemoryStateEnv":         config.AIMemoryStateEnv,
		"CodexMCPPortsEnv":         config.CodexMCPPortsEnv,
	}
	const dynamicFunc = "runWorker"
	scrubbed := config.AllWorkerEnvVars()
	dynamics := 0
	// checkSetenv inspects one os.Setenv call found in fname's scope:
	// the receiver must be the file's os import, string-literal and
	// config-constant first arguments are resolved against the scrub
	// set, and any other expression is the single pinned dynamic site.
	checkSetenv := func(fname string, fset *token.FileSet, srcName string, imports map[string]string, call *ast.CallExpr) {
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return
		}
		if sel.Sel.Name != "Setenv" {
			return
		}
		recv, ok := sel.X.(*ast.Ident)
		if !ok {
			return
		}
		ipath, isImport := imports[recv.Name]
		if !isImport {
			t.Fatalf("%s: .Setenv on unknown receiver %s — resolve the receiver or extend the scan", srcName, recv.Name)
		}
		if ipath != "os" {
			return // another package's Setenv
		}
		if len(call.Args) == 0 {
			t.Fatalf("%s: os.Setenv without arguments", srcName)
		}
		requireScrubbed := func(envName string) {
			if !slices.Contains(scrubbed, envName) {
				t.Errorf("%s sets %s, want it listed in config.AllWorkerEnvVars() so the test scrubs clear it", srcName, envName)
			}
		}
		switch arg := call.Args[0].(type) {
		case *ast.BasicLit:
			if arg.Kind != token.STRING {
				t.Fatalf("%s: os.Setenv first argument is a %s literal, not a string — resolve by hand", srcName, arg.Kind)
			}
			lit, err := strconv.Unquote(arg.Value)
			if err != nil {
				t.Fatalf("%s: os.Setenv string literal %s does not unquote: %v", srcName, arg.Value, err)
			}
			requireScrubbed(lit)
		case *ast.SelectorExpr:
			pkg, ok := arg.X.(*ast.Ident)
			if !ok || pkg.Name != "config" {
				t.Fatalf("%s: os.Setenv first argument at %s is a selector the scan does not resolve — extend envConsts or the scrub lists", srcName, fset.Position(arg.Pos()))
			}
			resolved, ok := envConsts[arg.Sel.Name]
			if !ok {
				t.Fatalf("%s sets config.%s — an env constant the scan does not resolve; extend envConsts (and the scrub lists, if new)", srcName, arg.Sel.Name)
			}
			requireScrubbed(resolved)
		default:
			dynamics++
			first, ok := arg.(*ast.Ident)
			// a 1-argument os.Setenv lookalike (a build-tag-excluded file
			// is parsed even though it never compiles) must hit this
			// re-anchor failure, not an index panic
			second, ok2 := (*ast.Ident)(nil), false
			if len(call.Args) >= 2 {
				second, ok2 = call.Args[1].(*ast.Ident)
			}
			if fname != dynamicFunc || !ok || !ok2 || first.Name != "key" || second.Name != "value" {
				t.Fatalf("%s: dynamic os.Setenv in %s — outside the two pinned export loops (AgentEnv, RoleOverrideEnv) in %s; extend the scrub lists and re-anchor the pin", srcName, fname, dynamicFunc)
			}
		}
	}
	// walk the embedded package sources; the embed pattern cannot
	// express the test-file negation, so the walk skips _test.go itself
	entries, err := fs.ReadDir(pkgSources, ".")
	if err != nil {
		t.Fatalf("list embedded package sources: %v", err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		srcBytes, err := fs.ReadFile(pkgSources, name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, name, srcBytes, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		// the file's import table: local name → import path, so an
		// aliased os import is recognized and a foreign .Setenv is loud
		imports := map[string]string{}
		for _, imp := range file.Imports {
			ipath := strings.Trim(imp.Path.Value, `"`)
			local := ipath[strings.LastIndexByte(ipath, '/')+1:]
			if imp.Name != nil {
				local = imp.Name.Name
			}
			imports[local] = ipath
		}
		for _, decl := range file.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Body == nil {
					continue
				}
				ast.Inspect(d.Body, func(n ast.Node) bool {
					call, ok := n.(*ast.CallExpr)
					if !ok {
						return true
					}
					checkSetenv(d.Name.Name, fset, name, imports, call)
					return true
				})
			case *ast.GenDecl:
				// package-level func literals run at init: an os.Setenv
				// inside one is a real export site, walked under the same
				// rules (a dynamic one can never be the pinned loop).
				// FuncLits nested in composite literals are collected by
				// subtree walk; only outermost literals are walked so a
				// nested one is not counted twice.
				for _, spec := range d.Specs {
					vs, ok := spec.(*ast.ValueSpec)
					if !ok {
						continue
					}
					for _, value := range vs.Values {
						var lits []*ast.FuncLit
						ast.Inspect(value, func(n ast.Node) bool {
							if lit, ok := n.(*ast.FuncLit); ok {
								lits = append(lits, lit)
							}
							return true
						})
						for _, lit := range lits {
							contained := false
							for _, outer := range lits {
								if outer != lit && outer.Pos() < lit.Pos() && lit.End() < outer.End() {
									contained = true
									break
								}
							}
							if contained {
								continue
							}
							owner := vs.Names[0].Name + " (package var)"
							ast.Inspect(lit.Body, func(n ast.Node) bool {
								call, ok := n.(*ast.CallExpr)
								if !ok {
									return true
								}
								checkSetenv(owner, fset, name, imports, call)
								return true
							})
						}
					}
				}
			}
		}
	}
	if dynamics != 2 {
		t.Errorf("scanned package sources carry %d dynamic os.Setenv sites, want exactly the two pinned export loops (AgentEnv, RoleOverrideEnv) in %s", dynamics, dynamicFunc)
	}
}

// TestRunWorkerOtelEndpointExport pins the otel staging's boot export
// seam: with metrics on, the OTLP endpoint rides its own var, pointed at
// the live relay's /v1/metrics — one the override paths never strip, so
// fallback and override rounds keep telemetry coverage. The export is
// ungated beside the relay roots (the per-round selector, not a config
// toggle, picks the capture path), so an inherited value is replaced, and
// metrics off whole unsets it (the stale-export hazard the relay roots'
// unset path exists to prevent). runWorker is driven only to observe the
// boot exports: all three land at the boot seam, before registration. The
// config deliberately names no worker (no WorkerID, no task queue), so
// registration posts an empty worker name and the relay refuses it with a
// 400 — a non-conflict error the boot retry returns immediately, ending
// runWorker before preflight. A constant worker name here would instead
// make the second call collide with the first's still-live registration
// and stall in the 409 boot-retry wedge for the retry budget.
func TestRunWorkerOtelEndpointExport(t *testing.T) {
	restoreProcessEnv(t,
		config.MetricsOtelEndpointEnv,
		config.MetricsRelayAnthropicEnv, config.MetricsRelayOpenAIEnv, config.MetricsRelayTokenEnv,
		"OPENAI_BASE_URL", "OPENAI_API_BASE", "OPENAI_API_KEY", "ANTHROPIC_BASE_URL", "ANTHROPIC_API_KEY")

	// A real relay on a real port: the boot gate probes the port and the
	// boot registration posts to it — the exports under test sit between.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve a port: %v", err)
	}
	port := lis.Addr().(*net.TCPAddr).Port
	lis.Close()
	relay, err := metricsrelay.Start(port, &metricsrelay.Ledger{}, metricsrelay.NewRegistry(time.Minute))
	if err != nil {
		t.Fatalf("start the relay: %v", err)
	}
	t.Cleanup(func() { relay.Close() })

	// The registration names an upstream off the env's provider base URL;
	// a dead one is fine — the relay stores it, it never dials it here.
	t.Setenv("OPENAI_BASE_URL", "http://127.0.0.1:1/v1")
	t.Setenv("OPENAI_API_KEY", "sk-reg")

	// Metrics on: the endpoint exports beside the relay roots, replacing
	// any stale value the invoking shell carried.
	t.Setenv(config.MetricsOtelEndpointEnv, "http://stale.example/v1/metrics")
	cfg := config.Config{
		Provider: &config.ProviderConfig{Type: config.FallbackTypeOpenAI, URL: "http://127.0.0.1:1/v1", Key: "k"},
		Metrics:  config.MetricsConfig{Enabled: boolPtr(true), RelayPort: port},
	}
	if err := runWorker(cfg, ""); err == nil {
		t.Fatal("runWorker with no worker name should fail boot registration, got nil")
	}
	want := "http://127.0.0.1:" + strconv.Itoa(port) + "/v1/metrics"
	if got := os.Getenv(config.MetricsOtelEndpointEnv); got != want {
		t.Errorf("%s = %q, want the stale value replaced with %q", config.MetricsOtelEndpointEnv, got, want)
	}

	// Metrics off whole: the stale value must not survive.
	if err := runWorker(config.Config{Metrics: config.MetricsConfig{Enabled: boolPtr(false)}}, ""); err == nil {
		t.Fatal("runWorker with an empty task queue should fail worktree preflight, got nil")
	}
	if got := os.Getenv(config.MetricsOtelEndpointEnv); got != "" {
		t.Errorf("%s = %q with metrics disabled, want it unset", config.MetricsOtelEndpointEnv, got)
	}
}
