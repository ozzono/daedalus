// Per-round metrics-relay staging: when the worker enabled metrics it
// exported the relay roots (config.MetricsRelayAnthropicEnv /
// MetricsRelayOpenAIEnv) and registered its upstreams — including the
// real API keys — with the metrics daemon, minting the registration's
// secret restoration token itself and exporting it on
// config.MetricsRelayTokenEnv (the relay stores it, never returns it).
// metricsRelayEnv rewrites a round's
// provider environment so the round dials the relay instead of
// its provider (staged path /relay/<worker>/<wire><upstream-path>) and,
// on a keyed round, swaps the credential slot for the round's synthetic
// attribution key task-<workflow-id>-role-<role>-round-<activity-id>
// with the registration token as its -rk- tail — the worker's
// attribution encoding, which the relay reads for the ledger and, on the
// token matching the registration, restores the registered real key
// from, never second-guessing the parts. An unkeyed round (OAuth pass-through) keeps its own
// credentials untouched and attributes at worker level. Rounds whose
// endpoint was explicitly overridden — fallback, the per-role provider
// sections (reviewer / dev / final-reviewer) — had the relay vars removed
// upstream of here (see fallbackEnv / applyRoleOverride: the registry's
// upstreams are the primary's, so staging a round dialed elsewhere would
// silently misroute it back to the primary) and stage nothing.
//
// metricsRoundEnv is the selector above it: with metrics enabled (the
// worker exported config.MetricsOtelEndpointEnv beside the relay roots)
// a claude or codex round whose binary probes at or above its version
// floor stages agent-native OTLP instead — claude the eight OTLP env
// names (claudeOtelEnv), codex the per-invocation -c overrides
// (codexOtelArgs) — and skips the relay rewrite: exactly one capture
// path per round, with the receiver folding those exports back into the
// same ledger (internal/metricsrelay's otel.go). The endpoint var is
// deliberately not stripped by the override paths (see its config
// comment): an otel-staged round dials the daemon directly, so fallback
// and override rounds keep telemetry coverage.
package activities

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/metricsrelay"
	"go.temporal.io/sdk/activity"
)

// RelayPoolLivenessActivity reads the relay's replay-safe pool summary. It
// deliberately fails closed: an unavailable or pre-pool relay means the
// workflow keeps its hourly exhaustion heartbeat rather than guessing that
// capacity exists.
func RelayPoolLivenessActivity(ctx context.Context) (bool, error) {
	type poolState struct {
		Live int `json:"live"`
	}
	var doc struct {
		Pools map[string]poolState `json:"pools"`
	}
	var managed []string
	for _, wire := range strings.Split(envLookup(os.Environ(), config.ManagedWiresEnv), ",") {
		if wire = strings.TrimSpace(wire); wire != "" {
			managed = append(managed, wire)
		}
	}
	if len(managed) == 0 {
		return false, nil
	}
	client := &http.Client{Timeout: 5 * time.Second}
	for _, root := range []string{envLookup(os.Environ(), config.MetricsRelayAnthropicEnv), envLookup(os.Environ(), config.MetricsRelayOpenAIEnv)} {
		if root == "" {
			continue
		}
		u, err := url.Parse(root)
		if err != nil || u.Host == "" {
			continue
		}
		u.Path = "/status"
		u.RawQuery = ""
		u.Fragment = ""
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			continue
		}
		resp, err := client.Do(req)
		if err != nil {
			continue
		}
		decodeErr := json.NewDecoder(resp.Body).Decode(&doc)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || decodeErr != nil {
			continue
		}
		allLive := true
		for _, wire := range managed {
			if doc.Pools[wire].Live == 0 {
				allLive = false
				break
			}
		}
		if allLive {
			return true, nil
		}
	}
	return false, nil
}

// metricsRoundEnv selects and stages the round's capture path: the
// agent-native OTLP path when the worker exported the otel endpoint
// (metrics on), the resolved agent is claude or codex, and the binary
// probes at or above its version floor — one capture path per round, so
// the staged round skips the relay rewrite entirely (claude's staging
// rides the env; codex's comes back as -c overrides for the argv build).
// The third return surfaces the resolved capture endpoint for the jail's
// egress derivation: the sandbox must reach it, and the env cannot carry
// it for codex (argv-only), so the value passes through explicitly. The
// relay path needs no surfacing — its loopback listener rides the staged
// base URLs the env already carries.
// Everything else stages the relay exactly as before. The one dark
// corner is the keyed-only fallback's pinned consequence: metrics on,
// an otel agent below its floor, and an unkeyed round (no activity
// identity — the synthetic attribution's contract) stages nothing and
// the round is invisible to the ledger, exactly as the design accepted.
func metricsRoundEnv(ctx context.Context, env []string, role SessionRole, agent string) (out []string, otelArgs []string, captureEndpoint string) {
	endpoint := envLookup(env, config.MetricsOtelEndpointEnv)
	if endpoint == "" || (agent != "claude" && agent != "codex") {
		return metricsRelayEnv(ctx, env, role), nil, ""
	}
	// A managed wire (the key pool enrolled, config managed_key) keeps its
	// rounds on the relay path even for an OTLP-capable CLI: the relay's
	// managed path refuses an unkeyed request — an OTLP-only round
	// presents no registration token to gate the pool credential with —
	// so the one-capture-path-per-round contract keeps holding through
	// the relay, whose ledger rows also stamp the serving entry's alias.
	// That hold binds only while a relay root is still staged: the
	// override and fallback paths strip the roots and keep the otel
	// endpoint (see its config comment), and such a round serves through
	// its own endpoint, so it keeps the agent-native path — OTLP capture
	// never touches provider routing, and the receiver folds it into the
	// same ledger. Gating it here would only blind the ledger.
	if (metricsRelayRoot(env) == "" || len(managedWiresOf(env)) == 0) && agentOTelCapable(agent) {
		if agent == "claude" {
			worker := envLookup(env, "DAEDALUS_WORKER_NAME")
			task, roleName, round, _ := metricsAttributionParts(ctx, role)
			return claudeOtelEnv(env, endpoint, worker, task, roleName, round), nil, endpoint
		}
		return env, codexOtelArgs(endpoint), endpoint
	}
	if metricsAttributionKey(ctx, role) == "" {
		return env, nil, ""
	}
	return metricsRelayEnv(ctx, env, role), nil, ""
}

// managedWiresOf reads the worker's managed-key-pool enrollment off the
// round env (the worker exports the wire names at boot,
// config.ManagedWiresEnv): wire → present. Empty when the worker enrolls
// nothing — every staging path then behaves exactly as before.
func managedWiresOf(env []string) map[string]bool {
	wires := map[string]bool{}
	for _, w := range strings.Split(envLookup(env, config.ManagedWiresEnv), ",") {
		if w = strings.TrimSpace(w); w != "" {
			wires[w] = true
		}
	}
	return wires
}

// metricsRelayRoot returns the round's staged relay root: one root serves
// both wires, so either var's presence means the worker staged metrics on
// — empty when metrics are off, or when an override stripped the vars.
func metricsRelayRoot(env []string) string {
	if root := envLookup(env, config.MetricsRelayAnthropicEnv); root != "" {
		return root
	}
	return envLookup(env, config.MetricsRelayOpenAIEnv)
}

// claudeOtelEnv stages the eight documented env names a metrics-on
// claude round exports to the receiver: the enable switch, the otlp
// metrics exporter over http/json pointed at the endpoint, the
// account-uuid cardinality trim, the explicitly-disabled traces and logs
// (nothing unexpected dials the endpoint), and the resource attributes
// the receiver's provenance check reads (D4) — the same parts the
// synthetic attribution key encodes plus the worker the usage-by-worker
// fold groups by — staged as literal values (the round env is never
// shell-expanded, so ${}-forms would export unexpanded). Temporality
// stays at claude's delta default.
func claudeOtelEnv(env []string, endpoint, worker, task, role, round string) []string {
	env = setEnvVar(env, "CLAUDE_CODE_ENABLE_TELEMETRY", "1")
	env = setEnvVar(env, "OTEL_METRICS_EXPORTER", "otlp")
	env = setEnvVar(env, "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL", "http/json")
	env = setEnvVar(env, "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", endpoint)
	env = setEnvVar(env, "OTEL_METRICS_INCLUDE_ACCOUNT_UUID", "false")
	env = setEnvVar(env, "OTEL_LOGS_EXPORTER", "none")
	env = setEnvVar(env, "OTEL_TRACES_EXPORTER", "none")
	env = setEnvVar(env, "OTEL_RESOURCE_ATTRIBUTES",
		"service.name=claude-code,daedalus.worker="+worker+",daedalus.task="+task+",daedalus.role="+role+",daedalus.round="+round)
	return env
}

// codexOtelArgs are the per-invocation -c overrides staging a
// metrics-on codex round's OTLP export: the otlp-http metrics exporter (which also
// silences codex's statsig default — its release build otherwise ships
// metrics to OpenAI), its exporter table's endpoint and protocol
// sub-keys, and the environment label the receiver's provenance check
// reads (D4). Argv is the only route — codex ignores [otel] in
// project-local config, and -c overrides already are the codex staging
// mechanism (stageCodexProvider).
func codexOtelArgs(endpoint string) []string {
	return []string{
		"-c", `otel.metrics_exporter="otlp-http"`,
		"-c", "otel.metrics_exporter.otlp-http.endpoint=" + tomlQuote(endpoint),
		"-c", `otel.metrics_exporter.otlp-http.protocol="json"`,
		"-c", `otel.environment="daedalus"`,
	}
}

// otelVersionFloors are the probe-verified minimum versions whose OTLP
// surface the staging requires: below them the CLIs ignore the staged
// config silently — unknown env names dropped, unknown -c keys ignored,
// no telemetry, no error — exactly the indistinguishable-from-working
// state the probe exists to prevent.
var otelVersionFloors = map[string][]int{
	"claude": {2, 1, 304},
	"codex":  {0, 160, 0},
}

var (
	otelProbeOnce sync.Once
	otelCapable   map[string]bool
)

// agentOTelCapable reports whether the agent binary on PATH probes at or
// above its floor. Probed once per process, both binaries at the first
// ask, so an otel-enabled deployment pays one --version pair, not one per
// round. A LookPath miss, an unparsable --version, or a below-floor
// version all read not-capable; the round falls back per
// metricsRoundEnv.
func agentOTelCapable(agent string) bool {
	otelProbeOnce.Do(func() {
		otelCapable = make(map[string]bool, len(otelVersionFloors))
		for name, floor := range otelVersionFloors {
			otelCapable[name] = probeOTelVersion(name, floor)
		}
	})
	return otelCapable[agent]
}

// probeOTelVersion resolves bin host-side (the jail maps the same binaries
// in) and runs --version, bounded by a short timeout — a wedged --version
// must not stall round staging.
func probeOTelVersion(bin string, floor []int) bool {
	path, err := exec.LookPath(bin)
	if err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, path, "--version").Output()
	if err != nil {
		return false
	}
	v, ok := parseVersion(string(out))
	if !ok {
		return false
	}
	for i, f := range floor {
		if i >= len(v) {
			return false // shorter than the floor cannot reach it
		}
		if v[i] != f {
			return v[i] > f
		}
	}
	return true
}

// parseVersion extracts the first dotted numeric run in a --version
// output — "2.1.304 (Claude Code)", "codex-cli 0.160.0" — as ints.
func parseVersion(out string) ([]int, bool) {
	start := -1
	for i := 0; i < len(out); i++ {
		if out[i] >= '0' && out[i] <= '9' {
			start = i
			break
		}
	}
	if start < 0 {
		return nil, false
	}
	end := start
	for end < len(out) && (out[end] == '.' || (out[end] >= '0' && out[end] <= '9')) {
		end++
	}
	var v []int
	for _, part := range strings.Split(out[start:end], ".") {
		n, err := strconv.Atoi(part)
		if err != nil {
			return nil, false
		}
		v = append(v, n)
	}
	return v, len(v) > 0
}

// metricsRelayEnv stages a round's provider environment onto the metrics
// relay. Called from runJailedRoundFolders right after reviewerEnv and
// wireThinkingEnv, before any provider staging reads the env; a no-op
// when the relay vars are absent (metrics disabled, or an override
// removed them upstream).
func metricsRelayEnv(ctx context.Context, env []string, role SessionRole) []string {
	// One relay root serves both wires; either var's presence means the
	// worker staged metrics on.
	root := metricsRelayRoot(env)
	if root == "" {
		return env
	}
	worker := envLookup(env, "DAEDALUS_WORKER_NAME")
	if worker == "" {
		// No registry segment to stage under — leave the round on its
		// direct provider path.
		return env
	}
	key := metricsAttributionKey(ctx, role)
	// The registration token rides the synthetic key's tail (the relay's
	// parseAttribution splits it back off): the credential slot is the one
	// channel a jailed CLI reliably presents — headers are the CLI's own
	// construction from env, and no CLI takes a custom one — and it is
	// what gates the relay's key restoration. Without it (a worker
	// registered against a daemon predating the token) the bare shape
	// stages and a token-checking relay refuses to restore.
	if token := envLookup(env, config.MetricsRelayTokenEnv); key != "" && token != "" {
		key += "-rk-" + token
	}
	managed := managedWiresOf(env)
	// Anthropic wire: claude-family rounds. A managed wire stages the
	// relay path constructed from the root alone — its section carries no
	// provider base URL (the pool entries own the endpoints) — and the
	// synthetic key installs even into an empty credential slot, since no
	// local real key exists to displace and an unkeyed managed round
	// would be refused. The identity-less corner (no activity context —
	// tests) stays unstaged: the round rides ambient rather than a
	// guaranteed relay refusal.
	if managed[metricsrelay.WireAnthropic] {
		if key != "" {
			env = stageManagedWire(env, root, worker, metricsrelay.WireAnthropic,
				"ANTHROPIC_BASE_URL", "ANTHROPIC_API_KEY", key)
		}
	} else if base := envLookup(env, "ANTHROPIC_BASE_URL"); base != "" {
		if staged := metricsrelay.StagedBase(root, worker, metricsrelay.WireAnthropic, base); staged != "" {
			env = setEnvVar(env, "ANTHROPIC_BASE_URL", staged)
			// Keyed round: the synthetic key rides the credential slot
			// for the relay to read; an unkeyed round keeps its own
			// (absent — the CLI then uses its ambient OAuth token).
			if key != "" && envLookup(env, "ANTHROPIC_API_KEY") != "" {
				env = setEnvVar(env, "ANTHROPIC_API_KEY", key)
			}
		}
	}
	// OpenAI wire: pi, aider, codex-family rounds. OPENAI_API_BASE rides
	// the same value as OPENAI_BASE_URL when present (litellm versions
	// disagree on which they honor — see fallbackEnv).
	if managed[metricsrelay.WireOpenAI] {
		if key != "" {
			env = stageManagedWire(env, root, worker, metricsrelay.WireOpenAI,
				"OPENAI_BASE_URL", "OPENAI_API_KEY", key)
			env = setEnvVar(env, "OPENAI_API_BASE", envLookup(env, "OPENAI_BASE_URL"))
		}
	} else {
		base := envLookup(env, "OPENAI_BASE_URL")
		if base == "" {
			base = envLookup(env, "OPENAI_API_BASE")
		}
		if base != "" {
			if staged := metricsrelay.StagedBase(root, worker, metricsrelay.WireOpenAI, base); staged != "" {
				env = setEnvVar(env, "OPENAI_BASE_URL", staged)
				if envLookup(env, "OPENAI_API_BASE") != "" {
					env = setEnvVar(env, "OPENAI_API_BASE", staged)
				}
				if key != "" && envLookup(env, "OPENAI_API_KEY") != "" {
					env = setEnvVar(env, "OPENAI_API_KEY", key)
				}
			}
		}
	}
	return env
}

// stageManagedWire points one managed wire's round at the relay path and
// installs the synthetic attribution key: the base URL is constructed from
// the relay root alone (StagedManagedBase — no upstream path prefix to
// preserve, the serving pool entry's origin carries whatever path the CLI
// appends), and the credential slot takes the synthetic key even though
// the slot was empty. The relay's managed path substitutes the serving
// entry's credential and stamps its alias on the ledger row.
func stageManagedWire(env []string, root, worker, wire, baseVar, keyVar, key string) []string {
	env = setEnvVar(env, baseVar, metricsrelay.StagedManagedBase(root, worker, wire))
	env = setEnvVar(env, keyVar, key)
	return env
}

// AttributionScrub is the key builder's parse-anchor scrub: the workflow
// id is stripped of the delimiters the relay's parseAttribution splits on
// so the first "-role-" always starts the role part. Exported for the
// dash's pool orchestration, which maps a listed workflow id to the
// ledger's task spelling with the same replacement (forward only — the
// scrub is not invertible, and the forward direction is all anyone
// needs).
var AttributionScrub = strings.NewReplacer("-role-", "_role_", "-round-", "_round_")

// attributionScrub is the package-local spelling of AttributionScrub, kept
// because the suite pins the scrub under this name.
var attributionScrub = AttributionScrub

// metricsAttributionParts returns the synthetic attribution's four parts
// — the workflow id scrubbed of the parse anchors, the role (empty named
// none, matching the key's naming), the activity id as the round number,
// and the Temporal run id — the shape both the attribution key and the
// otel resource attributes carry. The run id disambiguates the relay's
// per-round capture: two executions of one workflow share the workflow id
// and the first RunJailedAgentActivity's activity id, so only the run id
// keeps both runs' captures standing. Empty task/round outside a real
// activity context (tests): the key is "" and staged resource attributes
// classify as foreign at the receiver.
func metricsAttributionParts(ctx context.Context, role SessionRole) (task, roleName, round, run string) {
	workflowID, runID := taskLogIdentity(ctx)
	task = AttributionScrub.Replace(workflowID)
	round = metricsActivityID(ctx)
	roleName = string(role)
	if roleName == "" {
		roleName = "none"
	}
	return task, roleName, round, runID
}

// metricsAttributionKey builds the synthetic per-round API key the relay
// parses for the ledger. The activity id is Temporal's per-schedule id —
// stable across retries, unique per round, so it is the round number;
// the run id rides the -run- segment, ahead of the optional -rk- token
// tail (the relay splits the token off first, then cuts on -run-) so
// concurrent executions of one workflow file distinct captures. "" when
// identity is unavailable (outside a real activity context — tests): the
// round then stages the relay path only and attributes at worker level.
func metricsAttributionKey(ctx context.Context, role SessionRole) string {
	task, roleName, round, run := metricsAttributionParts(ctx, role)
	if task == "" || round == "" || run == "" {
		return ""
	}
	// The delimiters are the relay's parse anchors (see
	// metricsrelay.parseAttribution).
	return "task-" + task + "-role-" + roleName + "-round-" + round + "-run-" + run
}

// metricsActivityID recovers the scheduled activity's id; "" outside an
// activity context (taskLogIdentity's same recover discipline).
func metricsActivityID(ctx context.Context) string {
	defer func() { recover() }()
	return activity.GetInfo(ctx).ActivityID
}
