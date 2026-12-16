package activities

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/metricsrelay"
)

// TestParseVersion pins the --version extract: the first dotted numeric run
// in the output, as ints — whatever prefixes or suffixes the CLI decorates
// it with. No digits, or a run with an empty part, is unparsable.
func TestParseVersion(t *testing.T) {
	cases := []struct {
		out  string
		want []int
		ok   bool
	}{
		{"2.1.308 (Claude Code)", []int{2, 1, 308}, true},
		{"codex-cli 0.160.0", []int{0, 160, 0}, true},
		{"2.0", []int{2, 0}, true},
		{"1.2.3.4-x", []int{1, 2, 3, 4}, true},
		{"no version here", nil, false},
		{"", nil, false},
		{"1..2", nil, false},
	}
	for _, c := range cases {
		got, ok := parseVersion(c.out)
		if ok != c.ok || !slices.Equal(got, c.want) {
			t.Errorf("parseVersion(%q) = (%v, %v), want (%v, %v)", c.out, got, ok, c.want, c.ok)
		}
	}
}

// writeVersionBin drops an executable named bin into a fresh PATH dir that
// prints the given --version output, and points the process at the dir —
// probeOTelVersion resolves through LookPath, so a fake bin on a fake PATH
// is the whole probe surface, deterministically, with no host CLI involved.
func writeVersionBin(t *testing.T, bin, out string) {
	t.Helper()
	dir := t.TempDir()
	if prev, ok := os.LookupEnv("PATH"); ok && strings.Contains(prev, dir) {
		t.Fatalf("PATH already carries %q", dir)
	}
	t.Setenv("PATH", dir+string(filepath.ListSeparator)+os.Getenv("PATH"))
	path := filepath.Join(dir, bin)
	if err := os.WriteFile(path, []byte("#!/bin/sh\ncat <<'EOF'\n"+out+"EOF\n"), 0o755); err != nil {
		t.Fatal(err)
	}
}

// TestProbeOTelVersionFloors pins the capability probe against the staged
// floors: at or above the floor is capable, below it — or a shorter
// version, an unparsable one, or a missing binary — is not, the state the
// fallback exists for (below the floor the CLIs drop the staged config
// silently, indistinguishable from working).
func TestProbeOTelVersionFloors(t *testing.T) {
	claudeFloor := otelVersionFloors["claude"]
	codexFloor := otelVersionFloors["codex"]

	t.Run("at and above the floor", func(t *testing.T) {
		writeVersionBin(t, "claude", "2.1.304 (Claude Code)\n")
		if !probeOTelVersion("claude", claudeFloor) {
			t.Errorf("claude 2.1.304 probed not capable; the floor itself must pass")
		}
		writeVersionBin(t, "claude2", "2.2.0 (Claude Code)\n")
		if !probeOTelVersion("claude2", claudeFloor) {
			t.Errorf("claude 2.2.0 probed not capable")
		}
	})

	t.Run("below the floor", func(t *testing.T) {
		writeVersionBin(t, "claude", "2.1.303 (Claude Code)\n")
		if probeOTelVersion("claude", claudeFloor) {
			t.Errorf("claude 2.1.303 probed capable")
		}
	})

	t.Run("shorter than the floor", func(t *testing.T) {
		writeVersionBin(t, "codex", "codex-cli 0.160\n")
		if probeOTelVersion("codex", codexFloor) {
			t.Errorf("a two-part 0.160 probed capable against the three-part floor")
		}
	})

	t.Run("unparsable and missing", func(t *testing.T) {
		writeVersionBin(t, "codex", "codex-cli (dev build)\n")
		if probeOTelVersion("codex", codexFloor) {
			t.Errorf("an unparsable version probed capable")
		}
		if probeOTelVersion("ghost-cli", codexFloor) {
			t.Errorf("a missing binary probed capable")
		}
	})
}

// TestMetricsRoundEnvManagedWireKeepsTheRelay pins the managed wire's hold
// on the relay path: a managed wire (config managed_key) keeps its rounds
// on the relay even for an OTLP-capable CLI — an OTLP-only round presents
// no registration token, which the relay's managed path requires before
// spending a pool credential — so the one-capture-path-per-round contract
// keeps holding through the relay. The hold binds only while a relay root
// is still staged: the override and fallback paths strip the roots and keep
// the otel endpoint, and such a round keeps the agent-native path.
func TestMetricsRoundEnvManagedWireKeepsTheRelay(t *testing.T) {
	// The probe caches process-wide on first use; reset it so this test's
	// fake bin is the one probed, and leave the cache pristine afterwards.
	writeVersionBin(t, "claude", "2.1.304 (Claude Code)\n")
	otelProbeOnce = sync.Once{}
	otelCapable = nil
	t.Cleanup(func() { otelProbeOnce = sync.Once{}; otelCapable = nil })

	endpoint := "http://127.0.0.1:7778/v1/metrics"
	managedEnv := func() []string {
		return append(metricsRoundBaseEnv(),
			config.MetricsOtelEndpointEnv+"="+endpoint,
			config.ManagedWiresEnv+"=anthropic")
	}

	t.Run("a managed wire holds the relay path", func(t *testing.T) {
		keyedRoundEnv(t, func(ctx context.Context) []string {
			identity := metricsAttributionKey(ctx, RoleDev)
			got, args, capture := metricsRoundEnv(ctx, slices.Clone(managedEnv()), RoleDev, "claude")
			if identity == "" {
				t.Fatal("no attribution key built inside the activity context")
			}
			if args != nil {
				t.Errorf("otel args = %v, want none (the managed round stays on the relay)", args)
			}
			if capture != "" {
				t.Errorf("capture endpoint = %q, want none surfaced (the relay path rides the staged URLs)", capture)
			}
			want := metricsrelay.StagedManagedBase("http://127.0.0.1:7778", "w-metrics", metricsrelay.WireAnthropic)
			if base := envValue(got, "ANTHROPIC_BASE_URL"); base != want {
				t.Errorf("ANTHROPIC_BASE_URL = %q, want the managed staged %q", base, want)
			}
			if key := envValue(got, "ANTHROPIC_API_KEY"); key != identity+"-rk-regtok" {
				t.Errorf("ANTHROPIC_API_KEY = %q, want the synthetic key with the token tail", key)
			}
			for _, name := range []string{"CLAUDE_CODE_ENABLE_TELEMETRY", "OTEL_RESOURCE_ATTRIBUTES"} {
				if slices.ContainsFunc(got, func(kv string) bool { return strings.HasPrefix(kv, name+"=") }) {
					t.Errorf("%s staged on a managed round, want the relay path only", name)
				}
			}
			return nil
		})
	})

	t.Run("stripped roots release the hold", func(t *testing.T) {
		env := managedEnv()
		env = removeEnvVar(env, config.MetricsRelayAnthropicEnv)
		env = removeEnvVar(env, config.MetricsRelayOpenAIEnv)

		got, args, capture := metricsRoundEnv(context.Background(), env, RoleDev, "claude")
		if args != nil {
			t.Errorf("otel args = %v, want none (claude stages env, not argv)", args)
		}
		if capture != endpoint {
			t.Errorf("capture endpoint = %q, want %q (the override shape keeps telemetry coverage)", capture, endpoint)
		}
		if base := envValue(got, "ANTHROPIC_BASE_URL"); base != "https://primary.example" {
			t.Errorf("ANTHROPIC_BASE_URL = %q, want the round's own endpoint untouched", base)
		}
		if attrs := envValue(got, "OTEL_RESOURCE_ATTRIBUTES"); !strings.HasPrefix(attrs, "service.name=claude-code,daedalus.worker=w-metrics,") {
			t.Errorf("OTEL_RESOURCE_ATTRIBUTES = %q, want the agent-native staging", attrs)
		}
	})
}

// TestClaudeOtelEnvStagesTheEightNames pins the metrics-on claude staging:
// the eight documented env names with their exact values — the enable
// switch, the otlp http/json exporter pointed at the endpoint, the
// cardinality trim, the explicitly-disabled traces and logs, and the
// resource attributes the receiver's provenance check reads, the worker
// the usage-by-worker fold groups by named beside the attribution parts —
// staged over the round's env without disturbing anything else, and
// re-staging replaces rather than duplicates.
func TestClaudeOtelEnvStagesTheEightNames(t *testing.T) {
	endpoint := "http://127.0.0.1:7778/v1/metrics"
	env := claudeOtelEnv([]string{"ANTHROPIC_BASE_URL=https://primary.example", "ANTHROPIC_API_KEY=sk-primary"}, endpoint, "w-one", "wf-one", "dev", "3")

	want := map[string]string{
		"CLAUDE_CODE_ENABLE_TELEMETRY":        "1",
		"OTEL_METRICS_EXPORTER":               "otlp",
		"OTEL_EXPORTER_OTLP_METRICS_PROTOCOL": "http/json",
		"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": endpoint,
		"OTEL_METRICS_INCLUDE_ACCOUNT_UUID":   "false",
		"OTEL_LOGS_EXPORTER":                  "none",
		"OTEL_TRACES_EXPORTER":                "none",
		"OTEL_RESOURCE_ATTRIBUTES":            "service.name=claude-code,daedalus.worker=w-one,daedalus.task=wf-one,daedalus.role=dev,daedalus.round=3",
		"ANTHROPIC_BASE_URL":                  "https://primary.example",
		"ANTHROPIC_API_KEY":                   "sk-primary",
	}
	for name, wantVal := range want {
		if got := envValue(env, name); got != wantVal {
			t.Errorf("%s = %q, want %q", name, got, wantVal)
		}
	}
	for name := range want {
		n := 0
		for _, kv := range env {
			if strings.HasPrefix(kv, name+"=") {
				n++
			}
		}
		if n != 1 {
			t.Errorf("%s appears %d times in the staged env, want staged once", name, n)
		}
	}

	// Re-staging over an already-staged env replaces in place — a retry
	// over a retry's env must not grow the env — and the new parts win.
	restaged := claudeOtelEnv(slices.Clone(env), endpoint, "w-one", "wf-one", "test", "4")
	for name := range want {
		n := 0
		for _, kv := range restaged {
			if strings.HasPrefix(kv, name+"=") {
				n++
			}
		}
		if n != 1 {
			t.Errorf("%s appears %d times after re-staging, want one", name, n)
		}
	}
	if got := envValue(restaged, "OTEL_RESOURCE_ATTRIBUTES"); got != "service.name=claude-code,daedalus.worker=w-one,daedalus.task=wf-one,daedalus.role=test,daedalus.round=4" {
		t.Errorf("re-staged OTEL_RESOURCE_ATTRIBUTES = %q, want the new parts", got)
	}
}

// TestMetricsRoundEnvClaudeStagesTheWorker pins the selector's capable-
// claude branch end to end: with the endpoint staged, the round's claude
// env names the worker the worker boot exported (DAEDALUS_WORKER_NAME,
// already on the round env) beside the attribution parts — the usage-by-
// worker fold's key rides the staging, not just the leaf fn's parameter.
func TestMetricsRoundEnvClaudeStagesTheWorker(t *testing.T) {
	writeVersionBin(t, "claude", "2.1.304 (Claude Code)\n")
	// The probe caches process-wide on first use; reset it so this test's
	// fake bin is the one probed, and leave the cache pristine afterwards.
	otelProbeOnce = sync.Once{}
	otelCapable = nil
	t.Cleanup(func() { otelProbeOnce = sync.Once{}; otelCapable = nil })

	env := append(metricsRoundBaseEnv(), config.MetricsOtelEndpointEnv+"=http://127.0.0.1:7778/v1/metrics")
	keyedRoundEnv(t, func(ctx context.Context) []string {
		task, roleName, round, _ := metricsAttributionParts(ctx, RoleDev)
		got, args, _ := metricsRoundEnv(ctx, slices.Clone(env), RoleDev, "claude")
		if args != nil {
			t.Errorf("otel args = %v, want none (claude stages env, not argv)", args)
		}
		want := "service.name=claude-code,daedalus.worker=w-metrics,daedalus.task=" + task +
			",daedalus.role=" + roleName + ",daedalus.round=" + round
		if attrs := envValue(got, "OTEL_RESOURCE_ATTRIBUTES"); attrs != want {
			t.Errorf("OTEL_RESOURCE_ATTRIBUTES = %q, want %q", attrs, want)
		}
		return nil
	})
}

// TestCodexOtelArgsStagesTheOverrides pins the metrics-on codex staging:
// the four -c overrides — the otlp-http exporter (which also silences
// codex's statsig default), its endpoint and protocol sub-keys, and the
// environment label the receiver's provenance check reads — in argv form,
// the only route codex honors.
func TestCodexOtelArgsStagesTheOverrides(t *testing.T) {
	endpoint := "http://127.0.0.1:7778/v1/metrics"
	want := []string{
		"-c", `otel.metrics_exporter="otlp-http"`,
		"-c", `otel.metrics_exporter.otlp-http.endpoint="` + endpoint + `"`,
		"-c", `otel.metrics_exporter.otlp-http.protocol="json"`,
		"-c", `otel.environment="daedalus"`,
	}
	if got := codexOtelArgs(endpoint); !slices.Equal(got, want) {
		t.Errorf("codexOtelArgs = %v, want %v", got, want)
	}
}

// TestMetricsAttributionParts pins the attribution's four parts at their
// shared source: the workflow id scrubbed of the parse anchors, the role
// named (an empty one as none, matching the key's naming), the activity id
// as the round number, and the workflow's Temporal run id — the shape the
// synthetic key encodes (the otel resource attributes carry the first
// three). Outside a real activity context the task, round, and run are
// empty: the key is "" and staged resource attributes classify as foreign
// at the receiver.
func TestMetricsAttributionParts(t *testing.T) {
	if got := attributionScrub.Replace("task-x-role-y-round-z"); got != "task-x_role_y_round_z" {
		t.Errorf("attributionScrub = %q, want the parse anchors rewritten", got)
	}

	task, roleName, round, run := metricsAttributionParts(context.Background(), RoleDev)
	if task != "" || round != "" || run != "" {
		t.Errorf("outside an activity: task=%q round=%q run=%q, want empty", task, round, run)
	}
	if roleName != "dev" {
		t.Errorf("roleName = %q, want dev", roleName)
	}
	if _, roleName, _, _ := metricsAttributionParts(context.Background(), ""); roleName != "none" {
		t.Errorf("empty role named %q, want none", roleName)
	}

	keyedRoundEnv(t, func(ctx context.Context) []string {
		workflowID, activityID := activityIdentity(ctx)
		_, runID := taskLogIdentity(ctx)
		task, roleName, round, run := metricsAttributionParts(ctx, RoleTest)
		if task != attributionScrub.Replace(workflowID) {
			t.Errorf("task = %q, want the workflow id scrubbed of the parse anchors", task)
		}
		if roleName != "test" {
			t.Errorf("roleName = %q, want test", roleName)
		}
		if round != activityID {
			t.Errorf("round = %q, want the activity id %q", round, activityID)
		}
		if run != runID {
			t.Errorf("run = %q, want the workflow's run id %q", run, runID)
		}
		// The synthetic key encodes the parts, the run segment last before
		// any -rk- tail the staging appends.
		if key := metricsAttributionKey(ctx, RoleTest); key != "task-"+task+"-role-"+roleName+"-round-"+round+"-run-"+run {
			t.Errorf("key %q diverges from the parts (%q %q %q %q)", key, task, roleName, round, run)
		}
		return nil
	})
}

// TestMetricsRoundEnvWithoutTheEndpoint pins the selector's deterministic
// faces: without the endpoint var (metrics off — the worker exports it
// whenever metrics is on) the staging is the relay's — for every agent,
// however capable the binary might be — and a non-otel agent with the
// endpoint staged keeps the relay too. The claude/codex capable branches
// dispatch on a host binary probe (agentOTelCapable), so they are pinned
// at their parts instead: claudeOtelEnv, codexOtelArgs, and
// probeOTelVersion above.
func TestMetricsRoundEnvWithoutTheEndpoint(t *testing.T) {
	t.Run("no endpoint stages the relay even for claude", func(t *testing.T) {
		env := metricsRoundBaseEnv()
		got, args, _ := metricsRoundEnv(context.Background(), slices.Clone(env), RoleDev, "claude")
		if args != nil {
			t.Errorf("otel args = %v, want none with no endpoint staged", args)
		}
		want := metricsrelay.StagedBase("http://127.0.0.1:7778", "w-metrics", metricsrelay.WireAnthropic, "https://primary.example")
		if gotVal := envValue(got, "ANTHROPIC_BASE_URL"); gotVal != want {
			t.Errorf("ANTHROPIC_BASE_URL = %q, want the relay's staged %q", gotVal, want)
		}
	})

	t.Run("an empty endpoint value counts as off", func(t *testing.T) {
		env := append(metricsRoundBaseEnv(), config.MetricsOtelEndpointEnv+"=")
		got, args, _ := metricsRoundEnv(context.Background(), slices.Clone(env), RoleDev, "claude")
		if args != nil {
			t.Errorf("otel args = %v, want none with the endpoint empty", args)
		}
		want := metricsrelay.StagedBase("http://127.0.0.1:7778", "w-metrics", metricsrelay.WireOpenAI, "https://oai.example/v1")
		if gotVal := envValue(got, "OPENAI_BASE_URL"); gotVal != want {
			t.Errorf("OPENAI_BASE_URL = %q, want the relay's staged %q", gotVal, want)
		}
	})

	t.Run("a non-otel agent keeps the relay with the endpoint staged", func(t *testing.T) {
		env := append(metricsRoundBaseEnv(), config.MetricsOtelEndpointEnv+"=http://127.0.0.1:7778/v1/metrics")
		for _, agent := range []string{"aider", "opencode", "hands"} {
			got, args, _ := metricsRoundEnv(context.Background(), slices.Clone(env), RoleDev, agent)
			if args != nil {
				t.Errorf("%s: otel args = %v, want none (the agent has no otel surface)", agent, args)
			}
			want := metricsrelay.StagedBase("http://127.0.0.1:7778", "w-metrics", metricsrelay.WireAnthropic, "https://primary.example")
			if gotVal := envValue(got, "ANTHROPIC_BASE_URL"); gotVal != want {
				t.Errorf("%s: ANTHROPIC_BASE_URL = %q, want the relay's staged %q", agent, gotVal, want)
			}
		}
	})
}
