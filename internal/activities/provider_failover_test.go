package activities

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ozzono/daedalus/internal/config"
)

// TestMain scrubs the ambient worker environment once for the whole
// package: runWorker exports config.ProviderEnvVars plus its own vars
// (config.WorkerEnvVars — all but OPENCODE_CONFIG, which runWorker
// deliberately never re-exports: the opencode bridge stages it
// round-scoped) into the worker's process env. A suite running under a
// serving worker inherits all of them, and this package reads them
// in-process — DAEDALUS_FALLBACK_* arms failover through fallbackConfigured,
// the reviewer vars arm reviewerEnv, DAEDALUS_AGENT steers jailedAgentCLI,
// the metrics trio feeds metricsRelayEnv — so an ambient value would arm
// all of that in every test. The hazards behind that list: DAEDALUS_FALLBACK_* arms
// failover for every jailed-round test — and combined with the dry holds
// the exhaustion tests leave in the package-global providerState, fails
// unrelated tests with "both providers in dry holds"; the reviewer vars
// would silently arm the reviewer override in every test;
// DAEDALUS_SLIM=1 would silently arm aider pinning and
// DAEDALUS_THINKING=off would inject a thinking flag in every round
// test; DAEDALUS_STREAM would inject --stream/--no-stream into every
// aider round test; CLAUDE_CODE_MAX_CONTEXT_TOKENS /
// DAEDALUS_MAX_OUTPUT_TOKENS replace the staged metadata's input and
// output sides, so an ambient export — agent harnesses set the claude
// one — would silently rewrite every pinned budget; the DAEDALUS_*
// sampler exports would stage sampler params into every pinned settings
// file. DAEDALUS_AGENT is read by jailedAgentCLI(""): an ambient value
// (aider on an aider-serving worker) silently switches every unpinned
// round test to that agent's argv/env/scratch-dir wiring, failing them
// on shapes the claude default never produces. The openai exports
// (runWorker exports the openai section for tooling) ride the
// passthrough into every round's child env, so an ambient value breaks
// the tests that pin the no-openai wiring exactly. The metrics relay
// roots plus DAEDALUS_WORKER_NAME stage every round onto the serving
// worker's relay, rewriting every pinned endpoint. With the vars unset,
// fallbackConfigured() is false package-wide, poisoned holds are inert,
// staged metadata uses the constants, and unpinned rounds resolve the
// claude default; tests that need a fallback, a slim profile, a context
// window, or a non-claude agent arm one explicitly (armFallback or
// t.Setenv).
//
// The jail-side half of the old hazard — the same values riding the
// round-env passthrough into a jailed child — is now the round-env
// allow-list gate's job (roundEnvAllowlist at the spawn; see
// roundenv_test.go), which also covers target-repo suites served by a
// worker that carry no TestMain of their own. This scrub stays for the
// in-process readers above; it is belt-and-suspenders for the spawn.
func TestMain(m *testing.M) {
	for _, name := range config.AllWorkerEnvVars() {
		os.Unsetenv(name)
	}
	// The egress derivation reads three go/proxy ambients the worker-var
	// scrub above does not cover (none is config-derived): left set, they
	// would move the pinned --allow-host/--forward-port grants per host.
	// HTTPS_PROXY and https_proxy are one knob in the two spellings the
	// derivation honors (uppercase first, lowercase fallback — an ambient
	// sandbox export of the lowercase member alone must not grant a
	// --forward-port into every exact-argv pin either). Tests that need
	// one arm it explicitly (t.Setenv).
	os.Unsetenv("GOPROXY")
	os.Unsetenv("HTTPS_PROXY")
	os.Unsetenv("https_proxy")
	os.Exit(m.Run())
}

// resetProviderState clears the per-worker failover state around a test so
// one test's holds cannot leak into another's.
func resetProviderState(t *testing.T) {
	t.Helper()
	providerState.Lock()
	providerState.primary = providerAvailability{}
	providerState.fallback = providerAvailability{}
	providerState.Unlock()
}

// armFallback points the worker environment at a fallback provider and
// returns a cleanup restoring the previous values.
func armFallback(t *testing.T) {
	t.Helper()
	t.Setenv("DAEDALUS_FALLBACK_BASE_URL", "https://backup.example")
	t.Setenv("DAEDALUS_FALLBACK_API_KEY", "sk-backup")
	t.Setenv("DAEDALUS_FALLBACK_MODEL", "glm-backup")
	t.Setenv("DAEDALUS_FALLBACK_HEARTBEAT_MODEL", "glm-backup-air")
}

// exhaustedStubBody fails the round with the z.ai quota text when it sees
// the primary key, and succeeds otherwise — the fallback side of the
// branch is what makes failover observable.
const exhaustedStubBody = `if [ "$ANTHROPIC_API_KEY" = "sk-primary" ]; then
  echo '{"type":"result","is_error":true,"result":"API Error: Request rejected (429) · [1308][Usage limit reached for 5 hour. Your limit will reset at 2099-01-01 09:13:00]"}'
  exit 1
fi
exit 0
`

// TestRunJailedFailsOverOnExhaustion pins the failover contract end to
// end: a round that dies on the primary's quota is retried once on the
// fallback's url/key/model, the retry's success clears the error, and the
// primary is benched until the parsed reset stamp.
func TestRunJailedFailsOverOnExhaustion(t *testing.T) {
	resetProviderState(t)
	armFallback(t)
	t.Setenv("ANTHROPIC_API_KEY", "sk-primary")
	log := newStubLog(t)
	stubBin(t, "ai-jail", exhaustedStubBody)

	_, err := runJailed(context.Background(), "", t.TempDir(), "do the thing")
	if err != nil {
		t.Fatalf("runJailed: %v", err)
	}
	calls := readCalls(t, log)
	if len(calls) != 2 {
		t.Fatalf("got %d jailed calls, want 2 (primary then fallback)", len(calls))
	}
	if got := calls[0].Env["ANTHROPIC_API_KEY"]; got != "sk-primary" {
		t.Errorf("first round key = %q, want the primary's", got)
	}
	if got := calls[1].Env["ANTHROPIC_API_KEY"]; got != "sk-backup" {
		t.Errorf("retry round key = %q, want the fallback's", got)
	}
	if got := calls[1].Env["ANTHROPIC_BASE_URL"]; got != "https://backup.example" {
		t.Errorf("retry round base url = %q, want the fallback's", got)
	}
	if got := calls[1].Env["ANTHROPIC_MODEL"]; got != "glm-backup" {
		t.Errorf("retry round model = %q, want the fallback's", got)
	}
	if got := calls[1].Env["ANTHROPIC_DEFAULT_HAIKU_MODEL"]; got != "glm-backup-air" {
		t.Errorf("retry round heartbeat model = %q, want the fallback's", got)
	}
	// The egress grant and env riders re-derive per attempt from that
	// attempt's env: the primary round (key only) grants the explicit
	// anthropic default host, and the fallback's swapped base URL moves
	// the grant — a stale primary grant on the retry would dial the
	// benched provider.
	if contains(calls[0].Args, "--network") || contains(calls[1].Args, "--network") {
		t.Errorf("failover argvs carry --network (%v / %v), want filtered --allow-host egress", calls[0].Args, calls[1].Args)
	}
	if !argvCarriesPair(calls[0].Args, "--allow-host", "api.anthropic.com") {
		t.Errorf("primary argv %v carries no anthropic default-host grant", calls[0].Args)
	}
	if !argvCarriesPair(calls[0].Args, "--env", "ANTHROPIC_API_KEY") {
		t.Errorf("primary argv %v carries no key rider", calls[0].Args)
	}
	if !argvCarriesPair(calls[1].Args, "--allow-host", "backup.example") {
		t.Errorf("retry argv %v carries no grant for the fallback's swapped base URL", calls[1].Args)
	}
	if argvCarriesPair(calls[1].Args, "--allow-host", "api.anthropic.com") {
		t.Errorf("retry argv %v still grants the primary's host", calls[1].Args)
	}
	for _, name := range []string{"ANTHROPIC_API_KEY", "ANTHROPIC_BASE_URL", "ANTHROPIC_MODEL", "ANTHROPIC_DEFAULT_HAIKU_MODEL"} {
		if !argvCarriesPair(calls[1].Args, "--env", name) {
			t.Errorf("retry argv %v carries no rider for the fallback's %s", calls[1].Args, name)
		}
	}
	if argvCarriesPair(calls[1].Args, "--env", "OPENAI_API_KEY") {
		t.Errorf("retry argv %v carries an openai rider with no openai staging", calls[1].Args)
	}
	providerState.Lock()
	defer providerState.Unlock()
	if providerState.primary.up(time.Now()) {
		t.Error("primary still up after an exhausted round; want it benched until the reset stamp")
	}
	if !providerState.fallback.up(time.Now()) {
		t.Error("fallback benched; it succeeded")
	}
}

// primaryExhaustedFallbackFailsStubBody fails the primary round with the
// z.ai quota text and the fallback round with a plain non-exhaustion
// failure — the retry branch's "keep the primary's classification" case.
const primaryExhaustedFallbackFailsStubBody = `if [ "$ANTHROPIC_API_KEY" = "sk-primary" ]; then
  echo '{"type":"result","is_error":true,"result":"API Error: Request rejected (429) · [1308][Usage limit reached for 5 hour. Your limit will reset at 2099-01-01 09:13:00]"}'
  exit 1
fi
echo "agent killed by signal"
exit 1
`

// alwaysExhaustedStubBody fails every round with the z.ai quota text —
// both sides of the failover exhaust.
const alwaysExhaustedStubBody = `echo '{"type":"result","is_error":true,"result":"API Error: Request rejected (429) · [1308][Usage limit reached for 5 hour. Your limit will reset at 2099-01-01 09:13:00]"}'
exit 1
`

// generationArtifactEvents is the ride script's terminal face of a hands
// round declaring class "retriable" with an incomplete_tool_call reason —
// the report agentAPIError classifies as the generation-artifact kind, the
// face the dry-hold exemption spares.
var generationArtifactEvents = []handsServeStep{
	serveStarted(0, "conv-artifact").step(),
	serveFailed(1, "retriable", "incomplete_tool_call: the tool call arrived truncated").step(),
}

// deliveredEvents is the ride script of a successful hands round — the
// fallback side of the branch, what makes the primary's exemption
// observable.
var deliveredEvents = []handsServeStep{
	serveStarted(0, "conv-fallback").step(),
	serveUsage(1).step(),
	serveDelivered(2, "fallback delivered").step(),
}

// alwaysArtifactEvents fails every ride with the hands generation-
// artifact stream — both sides of the failover artifact.
var alwaysArtifactEvents = generationArtifactEvents

// TestRunJailedSkipsFallbackRetryWhenBudgetShort pins the deadline gate:
// with less than fallbackRetryFloor of activity budget left, an exhausted
// primary round is not retried on the fallback — the primary's exhaustion
// is returned unchanged and the fallback stays untouched for the workflow's
// hourly loop to reach.
func TestRunJailedSkipsFallbackRetryWhenBudgetShort(t *testing.T) {
	resetProviderState(t)
	armFallback(t)
	t.Setenv("ANTHROPIC_API_KEY", "sk-primary")
	log := newStubLog(t)
	stubBin(t, "ai-jail", exhaustedStubBody)

	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(time.Minute))
	defer cancel()
	_, err := runJailed(ctx, "", t.TempDir(), "prompt")
	if !errors.Is(err, ErrAPIExhausted) {
		t.Fatalf("runJailed error = %v, want ErrAPIExhausted returned unchanged", err)
	}
	if calls := readCalls(t, log); len(calls) != 1 {
		t.Fatalf("got %d jailed calls, want 1 (retry skipped: budget nearly spent)", len(calls))
	}
	providerState.Lock()
	defer providerState.Unlock()
	if providerState.primary.up(time.Now()) {
		t.Error("primary still up; the exhausted round must still bench it")
	}
	if !providerState.fallback.up(time.Now()) {
		t.Error("fallback benched; the skipped retry must not touch it")
	}
}

// TestRunJailedFallbackFailureKeepsPrimaryClassification pins the "never
// overwrite the classification" claim: a fallback round that fails any way
// other than exhaustion leaves the returned error the primary's
// ErrAPIExhausted — the workflow answers killed/busy rounds differently,
// and what matters downstream is that the primary is dry. The fallback is
// not benched by a non-exhaustion failure.
func TestRunJailedFallbackFailureKeepsPrimaryClassification(t *testing.T) {
	resetProviderState(t)
	armFallback(t)
	t.Setenv("ANTHROPIC_API_KEY", "sk-primary")
	log := newStubLog(t)
	stubBin(t, "ai-jail", primaryExhaustedFallbackFailsStubBody)

	_, err := runJailed(context.Background(), "", t.TempDir(), "prompt")
	if !errors.Is(err, ErrAPIExhausted) {
		t.Fatalf("runJailed error = %v, want the primary's ErrAPIExhausted", err)
	}
	if strings.Contains(err.Error(), "agent killed by signal") {
		t.Errorf("error = %q; the fallback's own failure must not leak into the returned error", err)
	}
	calls := readCalls(t, log)
	if len(calls) != 2 {
		t.Fatalf("got %d jailed calls, want 2 (primary round then fallback retry)", len(calls))
	}
	if got := calls[1].Env["ANTHROPIC_API_KEY"]; got != "sk-backup" {
		t.Errorf("retry round key = %q, want the fallback's", got)
	}
	providerState.Lock()
	defer providerState.Unlock()
	if providerState.primary.up(time.Now()) {
		t.Error("primary still up; its exhausted round must bench it")
	}
	if !providerState.fallback.up(time.Now()) {
		t.Error("fallback benched by a non-exhaustion failure; only exhaustion benches")
	}
}

// TestRunJailedFallbackAlsoExhaustedBenchesBoth pins the both-dry path: a
// fallback retry that also exhausts benches the fallback, so the next round
// fast-fails, and the returned error is still the exhaustion sentinel.
func TestRunJailedFallbackAlsoExhaustedBenchesBoth(t *testing.T) {
	resetProviderState(t)
	armFallback(t)
	t.Setenv("ANTHROPIC_API_KEY", "sk-primary")
	log := newStubLog(t)
	stubBin(t, "ai-jail", alwaysExhaustedStubBody)

	_, err := runJailed(context.Background(), "", t.TempDir(), "prompt")
	if !errors.Is(err, ErrAPIExhausted) {
		t.Fatalf("runJailed error = %v, want ErrAPIExhausted", err)
	}
	calls := readCalls(t, log)
	if len(calls) != 2 {
		t.Fatalf("got %d jailed calls, want 2 (primary round then fallback retry)", len(calls))
	}
	if got := calls[0].Env["ANTHROPIC_API_KEY"]; got != "sk-primary" {
		t.Errorf("first round key = %q, want the primary's", got)
	}
	if got := calls[1].Env["ANTHROPIC_API_KEY"]; got != "sk-backup" {
		t.Errorf("retry round key = %q, want the fallback's", got)
	}
	providerState.Lock()
	defer providerState.Unlock()
	if providerState.primary.up(time.Now()) || providerState.fallback.up(time.Now()) {
		t.Error("both providers must be benched after each side exhausted a round")
	}
}

// TestRunJailedArtifactRoundKeepsPrimaryUp pins the dry-hold exemption's
// primary side: a hands ride that dies on the generation-artifact face
// still fails over (the face keeps ErrAPIExhausted on its chain) but does
// not bench the primary — the artifact says the model's turn came back
// broken, not the wire, and holding the provider here would park the
// workflow's capped short retries through the hourly crawl under a false
// exhaustion label. The exact negative of TestRunJailedFailsOverOnExhaustion's
// hold assertions, on the branch-on-key failover shape — observable
// serve-side as two rides on the one worktree daemon: the daemon's grants
// derive from the primary and fallback faces together at the first spawn,
// so the leg transition recycles nothing and the fallback ride joins the
// primary's daemon, tagged -fb on the transport.
func TestRunJailedArtifactRoundKeepsPrimaryUp(t *testing.T) {
	resetProviderState(t)
	armFallback(t)
	handsNoDeliveryRoundEnv(t)
	t.Setenv("ANTHROPIC_API_KEY", "sk-primary")
	log := newStubLog(t)
	wt := shortGitRepo(t)
	t.Cleanup(func() { StopHandsServeDaemon(wt) })
	transport := stubHandsServeDaemon(t, handsServeScriptOf(
		round(
			generationArtifactEvents...,
		),
		roundTagged("-fb",
			deliveredEvents...,
		),
	))

	if _, err := runJailed(context.Background(), "", wt, "do the thing"); err != nil {
		t.Fatalf("runJailed: %v", err)
	}
	calls := readCalls(t, log)
	if len(calls) != 1 {
		t.Fatalf("got %d jailed calls, want 1 — one daemon spawn for both legs: the grants derive from both provider faces at the first spawn, so the failover leg's egress matches and the daemon is reused", len(calls))
	}
	frames := readServeTransport(t, transport)
	if len(frames) != 2 {
		t.Fatalf("transport holds %d frames, want two start frames (primary, fallback — the start auto-attaches, no attach follows)", len(frames))
	}
	primaryID := frames[0].Request.RoundID
	if frames[1].Request == nil || frames[1].Request.RoundID != primaryID+"-fb" {
		t.Errorf("fallback round id = %v, want the primary's id tagged -fb — the leg tag keeps the failover round from colliding with the terminal-failed round it follows", frames[1].Request)
	}
	// The fallback family here is anthropic (armFallback's default), so
	// the fallback leg's staged config resolves to the openai section the
	// ambient env still carries — the anthropic override never reaches
	// hands's openai-family bridge. The jail does not change legs either:
	// the grant union already carries both provider hosts at the first
	// spawn (hosts collapse on first sight), so the key is leg-stable and
	// the daemon serves both rides — that is the calls==1 face above.
	f, _ := readStagedHandsConfig(t, wt)
	if f.Provider.Type != "openai" || f.Provider.URL != "https://selfhost.example/v1" || f.Provider.Key != "sk-local" {
		t.Errorf("staged provider after the failover = %+v, want the openai wiring the ambient env still stages under an anthropic-family fallback", f.Provider)
	}
	providerState.Lock()
	defer providerState.Unlock()
	if !providerState.primary.up(time.Now()) {
		t.Error("primary benched after a generation-artifact round; only real exhaustion holds a provider")
	}
	if !providerState.fallback.up(time.Now()) {
		t.Error("fallback benched; it succeeded")
	}
}

// TestRunJailedFallbackAlsoArtifactBenchesNeither pins the exemption's
// fallback side: a fallback ride that also dies on a generation artifact
// benches neither provider, and the round returns the typed artifact face.
// The exact negative of TestRunJailedFallbackAlsoExhaustedBenchesBoth's
// both-benched assertion, on the same always-fail shape — without the
// artifact kind this stream would bench both sides and strand the short
// retries on a benched pool.
func TestRunJailedFallbackAlsoArtifactBenchesNeither(t *testing.T) {
	resetProviderState(t)
	armFallback(t)
	handsNoDeliveryRoundEnv(t)
	t.Setenv("ANTHROPIC_API_KEY", "sk-primary")
	log := newStubLog(t)
	wt := shortGitRepo(t)
	t.Cleanup(func() { StopHandsServeDaemon(wt) })
	transport := stubHandsServeDaemon(t, handsServeScriptOf(
		round(
			generationArtifactEvents...,
		),
		roundTagged("-fb",
			alwaysArtifactEvents...,
		),
	))

	if _, err := runJailed(context.Background(), "", wt, "prompt"); err == nil {
		t.Fatal("want error when both rides die on a generation artifact")
	} else {
		var ae *APIError
		if !errors.As(err, &ae) || ae.Kind != APIGenerationArtifact {
			t.Fatalf("error = %v, want the typed artifact face", err)
		}
		if !strings.Contains(err.Error(), "generation artifact") || strings.Contains(err.Error(), "api exhausted") {
			t.Errorf("error %q must ride the artifact label, never the exhaustion wording the hourly crawl routes on", err)
		}
	}
	calls := readCalls(t, log)
	if len(calls) != 1 {
		t.Fatalf("got %d jailed calls, want 1 — the grants are leg-stable (both provider faces derive at the first spawn), so the fallback ride joins the primary's daemon without a recycle", len(calls))
	}
	frames := readServeTransport(t, transport)
	if len(frames) != 2 {
		t.Fatalf("transport holds %d frames, want two start frames (primary, fallback — the start auto-attaches, no attach follows)", len(frames))
	}
	if frames[1].Request == nil || !strings.HasSuffix(frames[1].Request.RoundID, "-fb") {
		t.Errorf("fallback round id = %v, want the -fb leg tag — the fallback-side gate is the branch under test", frames[1].Request)
	}
	providerState.Lock()
	defer providerState.Unlock()
	if !providerState.primary.up(time.Now()) || !providerState.fallback.up(time.Now()) {
		t.Error("both providers must stay up after artifact rounds — the dry-hold exemption covers the fallback side too")
	}
}

// TestRunJailedHeldPrimarySkipsStraightToFallback pins the sticky side:
// while the primary is benched, rounds start on the fallback directly —
// no wasted primary round — and revert automatically once the hold
// expires.
func TestRunJailedHeldPrimarySkipsStraightToFallback(t *testing.T) {
	resetProviderState(t)
	armFallback(t)
	t.Setenv("ANTHROPIC_API_KEY", "sk-primary")
	log := newStubLog(t)
	stubBin(t, "ai-jail", "exit 0")

	providerState.Lock()
	providerState.primary.downUntil = time.Now().Add(time.Hour)
	providerState.Unlock()

	if _, err := runJailed(context.Background(), "", t.TempDir(), "prompt"); err != nil {
		t.Fatalf("runJailed: %v", err)
	}
	calls := readCalls(t, log)
	if len(calls) != 1 {
		t.Fatalf("got %d jailed calls, want 1", len(calls))
	}
	if got := calls[0].Env["ANTHROPIC_API_KEY"]; got != "sk-backup" {
		t.Errorf("round key = %q, want the fallback's while the primary is held", got)
	}

	// The hold expiring reverts rounds to the primary.
	providerState.Lock()
	providerState.primary.downUntil = time.Now().Add(-time.Second)
	providerState.Unlock()
	if _, err := runJailed(context.Background(), "", t.TempDir(), "prompt"); err != nil {
		t.Fatalf("runJailed: %v", err)
	}
	calls = readCalls(t, log)
	if len(calls) != 2 {
		t.Fatalf("got %d jailed calls, want 2", len(calls))
	}
	if got := calls[1].Env["ANTHROPIC_API_KEY"]; got != "sk-primary" {
		t.Errorf("round key = %q after the hold expired, want the primary's", got)
	}
}

// TestRunJailedBothHeldFastFails pins that a round arriving while both
// providers are benched returns the exhaustion sentinel without launching
// an agent at all — the workflow's hourly loop is the recheck.
func TestRunJailedBothHeldFastFails(t *testing.T) {
	resetProviderState(t)
	armFallback(t)
	log := newStubLog(t)
	stubBin(t, "ai-jail", "exit 0")

	providerState.Lock()
	providerState.primary.downUntil = time.Now().Add(time.Hour)
	providerState.fallback.downUntil = time.Now().Add(time.Hour)
	providerState.Unlock()

	_, err := runJailed(context.Background(), "", t.TempDir(), "prompt")
	if !errors.Is(err, ErrAPIExhausted) {
		t.Fatalf("runJailed error = %v, want ErrAPIExhausted", err)
	}
	// The stub never ran, so its log may not exist — no file IS the
	// zero-call assertion.
	if _, statErr := os.Stat(log); statErr == nil {
		if calls := readCalls(t, log); len(calls) != 0 {
			t.Fatalf("got %d jailed calls, want 0 while both providers are held", len(calls))
		}
	}
}

// TestRunJailedWithoutFallbackKeepsLegacyBehavior pins that with no
// fallback armed, an exhausted round is exactly what it was before
// failover existed: one round, the exhaustion error, no benching that
// changes the next round's provider.
func TestRunJailedWithoutFallbackKeepsLegacyBehavior(t *testing.T) {
	resetProviderState(t)
	t.Setenv("ANTHROPIC_API_KEY", "sk-primary")
	log := newStubLog(t)
	stubBin(t, "ai-jail", exhaustedStubBody)

	_, err := runJailed(context.Background(), "", t.TempDir(), "prompt")
	if !errors.Is(err, ErrAPIExhausted) {
		t.Fatalf("runJailed error = %v, want ErrAPIExhausted", err)
	}
	if calls := readCalls(t, log); len(calls) != 1 {
		t.Fatalf("got %d jailed calls, want 1 (no fallback to retry on)", len(calls))
	}
}

// TestMarkProviderDryEscalation pins the 20m/40m/60m hold schedule for
// exhaustion output with no parseable reset stamp, and the 5h cumulative
// cap after which holds stop extending.
func TestMarkProviderDryEscalation(t *testing.T) {
	resetProviderState(t)
	// Freeze the schedule's reference times by driving drySince directly.
	now := time.Now()
	providerState.Lock()
	providerState.primary.drySince = now
	providerState.Unlock()

	for _, want := range []time.Duration{20 * time.Minute, 40 * time.Minute, time.Hour, time.Hour} {
		until := markProviderDry(sidePrimary, "no reset stamp in here")
		providerState.Lock()
		got := until.Sub(now)
		spent := now.Sub(providerState.primary.drySince)
		providerState.Unlock()
		_ = spent
		// The hold is measured from each call's now; the first three land
		// within the same instant in a test, so compare against the
		// schedule entry with slack for the call-to-call drift.
		if got < want-time.Minute || got > want+time.Minute {
			t.Errorf("hold = %v, want %v", got, want)
		}
	}

	// Past the 5h budget the hold stops extending (step clamps to zero).
	providerState.Lock()
	providerState.primary.drySince = now.Add(-dryHoldBudget - time.Minute)
	providerState.Unlock()
	until := markProviderDry(sidePrimary, "still no stamp")
	if until.After(time.Now().Add(time.Minute)) {
		t.Errorf("hold = %v past the budget, want no extension", time.Until(until))
	}
}

// TestMarkProviderDryParsesResetStamp pins that a parseable reset stamp
// wins over the escalating schedule and never benches into the past.
func TestMarkProviderDryParsesResetStamp(t *testing.T) {
	resetProviderState(t)
	// Far-future stamp in the observed z.ai format (UTC+8).
	until := markProviderDry(sideFallback, `429 · [1308][Usage limit reached for 5 hour. Your limit will reset at 2099-01-01 09:13:00]`)
	want := time.Date(2099, 1, 1, 1, 13, 0, 0, time.UTC)
	if until.Sub(want) > time.Minute || want.Sub(until) > time.Minute {
		t.Errorf("downUntil = %v, want %v", until, want)
	}

	// A stamp already in the past holds nothing. The message carries the
	// z.ai signature so the stamp is actually parsed (a signature-less
	// one takes the escalating schedule instead — pinned in probe_test).
	until = markProviderDry(sideFallback, `429 · [1308][Usage limit reached for 5 hour. Your limit will reset at 2000-01-01 00:00:00]`)
	if until.After(time.Now().Add(time.Minute)) {
		t.Errorf("downUntil = %v for a past stamp, want ~now", until)
	}
}

// TestOtherProviderEnvFallbackSide pins the fallback round's failover
// candidate: with the fallback benched and the primary up, the candidate is
// the primary's env (the auto-revert path), and with both sides benched
// there is no immediate retry in either direction.
func TestOtherProviderEnvFallbackSide(t *testing.T) {
	resetProviderState(t)
	armFallback(t)
	t.Setenv("ANTHROPIC_API_KEY", "sk-primary")

	t.Run("benched fallback reverts to the primary", func(t *testing.T) {
		markProviderDry(sideFallback, `429 · [1308][Usage limit reached for 5 hour. Your limit will reset at 2099-01-01 09:13:00]`)
		env, side := otherProviderEnv(sideFallback)
		if env == nil || side != sidePrimary {
			t.Fatalf("otherProviderEnv(sideFallback) = env:%v side:%s, want the primary env", env, side)
		}
		if got := envValue(env, "ANTHROPIC_API_KEY"); got != "sk-primary" {
			t.Errorf("candidate key = %q, want the primary's", got)
		}
		if got := envValue(env, "ANTHROPIC_BASE_URL"); got == "https://backup.example" {
			t.Errorf("candidate base url = %q; the primary candidate must not carry fallback overrides", got)
		}
	})

	t.Run("both benched suppresses the retry both ways", func(t *testing.T) {
		providerState.Lock()
		providerState.primary.downUntil = time.Now().Add(time.Hour)
		providerState.fallback.downUntil = time.Now().Add(time.Hour)
		providerState.Unlock()
		if env, side := otherProviderEnv(sidePrimary); env != nil || side != sidePrimary {
			t.Errorf("otherProviderEnv(sidePrimary) = env:%v side:%s, want nil with the side unchanged", env, side)
		}
		if env, side := otherProviderEnv(sideFallback); env != nil || side != sideFallback {
			t.Errorf("otherProviderEnv(sideFallback) = env:%v side:%s, want nil with the side unchanged", env, side)
		}
	})
}

// TestFallbackEnvOpenAITypeSetsOpenAIVars pins the openai wire style: the
// fallback's values travel on OPENAI_BASE_URL/OPENAI_API_KEY/OPENAI_MODEL
// (plus OPENAI_API_BASE — litellm versions disagree on which var they
// honor, so both URL vars must carry the fallback endpoint),
// replacing any inherited OpenAI settings, while the primary's ANTHROPIC_*
// settings are left untouched (and the heartbeat override does not apply)
// — so an openai-style fallback serves only agents that dial
// OPENAI_BASE_URL; claude keeps dialing the primary.
func TestFallbackEnvOpenAITypeSetsOpenAIVars(t *testing.T) {
	t.Setenv("DAEDALUS_FALLBACK_TYPE", config.FallbackTypeOpenAI)
	t.Setenv("DAEDALUS_FALLBACK_BASE_URL", "https://backup.example")
	t.Setenv("DAEDALUS_FALLBACK_API_KEY", "sk-backup")
	t.Setenv("DAEDALUS_FALLBACK_MODEL", "glm-backup")
	t.Setenv("DAEDALUS_FALLBACK_HEARTBEAT_MODEL", "")
	t.Setenv("ANTHROPIC_BASE_URL", "https://primary.example")
	t.Setenv("ANTHROPIC_API_KEY", "sk-primary")
	t.Setenv("ANTHROPIC_MODEL", "claude-opus-5")
	t.Setenv("ANTHROPIC_DEFAULT_HAIKU_MODEL", "primary-air")
	t.Setenv("OPENAI_API_KEY", "stale-oa")
	t.Setenv("OPENAI_API_BASE", "https://stale-primary.example")

	env := fallbackEnv()
	for _, want := range []string{
		"OPENAI_BASE_URL=https://backup.example",
		"OPENAI_API_BASE=https://backup.example",
		"OPENAI_API_KEY=sk-backup",
		"OPENAI_MODEL=glm-backup",
		"ANTHROPIC_BASE_URL=https://primary.example",
		"ANTHROPIC_API_KEY=sk-primary",
		"ANTHROPIC_MODEL=claude-opus-5",
		"ANTHROPIC_DEFAULT_HAIKU_MODEL=primary-air",
	} {
		if !slices.Contains(env, want) {
			t.Errorf("fallback env missing %q (env: %v)", want, env)
		}
	}
	// setEnvVar must replace in place, never append: execve/getenv hand
	// the agent the first occurrence, so an appended fix-up would leave
	// the stale inherited value silently in effect while this test's
	// Contains assertions still pass.
	for _, name := range []string{"OPENAI_BASE_URL", "OPENAI_API_BASE", "OPENAI_API_KEY", "OPENAI_MODEL"} {
		count := 0
		for _, kv := range env {
			if n, _, ok := cutEnv(kv); ok && n == name {
				count++
			}
		}
		if count != 1 {
			t.Errorf("fallback env carries %s %d times, want exactly 1 (in-place replacement)", name, count)
		}
	}
}

// envValue returns the value of name in an env slice, "" when absent.
func envValue(env []string, name string) string {
	for _, kv := range env {
		if v, ok := strings.CutPrefix(kv, name+"="); ok {
			return v
		}
	}
	return ""
}

// TestFallbackEnvHeartbeatFallback pins that a fallback round without a
// heartbeat model of its own names the fallback's main model as the
// small/fast model (the neither-set clearing branch is pinned separately,
// in TestFallbackEnvWithoutAnyModelClearsHeartbeatVar).
func TestFallbackEnvHeartbeatFallback(t *testing.T) {
	t.Setenv("DAEDALUS_FALLBACK_BASE_URL", "https://backup.example")
	t.Setenv("DAEDALUS_FALLBACK_API_KEY", "sk-backup")
	t.Setenv("DAEDALUS_FALLBACK_MODEL", "glm-backup")
	t.Setenv("ANTHROPIC_DEFAULT_HAIKU_MODEL", "primary-air")
	t.Setenv("DAEDALUS_FALLBACK_HEARTBEAT_MODEL", "")
	env := fallbackEnv()
	got := ""
	for _, kv := range env {
		if v, ok := strings.CutPrefix(kv, "ANTHROPIC_DEFAULT_HAIKU_MODEL="); ok {
			got = v
		}
	}
	if got != "glm-backup" {
		t.Errorf("fallback heartbeat model = %q, want the fallback main model", got)
	}
}

// TestFallbackEnvWithoutAnyModelClearsHeartbeatVar pins the neither-model
// branch of fallbackEnv: with no fallback heartbeat model and no fallback
// main model, the primary's inherited ANTHROPIC_DEFAULT_HAIKU_MODEL is
// removed from the round env — absence of a new value would not be enough,
// the stale primary value must not survive — so the agent's own default
// applies. Production-dead today (fallbackConfigured requires
// DAEDALUS_FALLBACK_MODEL, so hb is never empty on a real failover round);
// tested directly to pin the defensive behavior, flagged for the reviewer.
func TestFallbackEnvWithoutAnyModelClearsHeartbeatVar(t *testing.T) {
	t.Setenv("DAEDALUS_FALLBACK_BASE_URL", "https://backup.example")
	t.Setenv("DAEDALUS_FALLBACK_API_KEY", "sk-backup")
	t.Setenv("DAEDALUS_FALLBACK_MODEL", "")
	t.Setenv("DAEDALUS_FALLBACK_HEARTBEAT_MODEL", "")
	t.Setenv("ANTHROPIC_DEFAULT_HAIKU_MODEL", "primary-air")
	for _, kv := range fallbackEnv() {
		if name, _, ok := cutEnv(kv); ok && name == "ANTHROPIC_DEFAULT_HAIKU_MODEL" {
			t.Errorf("fallback env still carries %q; the inherited heartbeat model must be removed", kv)
		}
	}
}

// TestSlimAiderEnv pins slim mode's aider wiring: under DAEDALUS_SLIM=1 an
// aider round's weak/editor model wires are pinned to the effective
// AIDER_MODEL (left alone they silently dial a cloud default — a surprise
// paid-API call on an airgapped self-hosted box), explicit operator exports
// of those wires are never overridden, and without an AIDER_MODEL to pin to
// nothing changes at all. Outside slim the environment passes through
// untouched.
func TestSlimAiderEnv(t *testing.T) {
	base := []string{"PATH=/usr/bin", "AIDER_MODEL=glm-small"}

	t.Setenv("DAEDALUS_SLIM", "")
	if got := slimAiderEnv(base); len(got) != len(base) {
		t.Errorf("slim off rewired the env: %v", got)
	}

	t.Setenv("DAEDALUS_SLIM", "1")
	if got := slimAiderEnv([]string{"PATH=/usr/bin"}); envValue(got, "AIDER_WEAK_MODEL") != "" || envValue(got, "AIDER_EDITOR_MODEL") != "" {
		t.Errorf("slim without AIDER_MODEL pinned the wires: %v", got)
	}

	pinned := slimAiderEnv(base)
	if envValue(pinned, "AIDER_WEAK_MODEL") != "glm-small" || envValue(pinned, "AIDER_EDITOR_MODEL") != "glm-small" {
		t.Errorf("slim with AIDER_MODEL did not pin weak/editor to it: %v", pinned)
	}
	if envValue(pinned, "AIDER_MODEL") != "glm-small" {
		t.Errorf("pinning mutated AIDER_MODEL itself: %v", pinned)
	}

	explicit := slimAiderEnv([]string{
		"AIDER_MODEL=glm-small",
		"AIDER_WEAK_MODEL=kept-weak",
		"AIDER_EDITOR_MODEL=kept-editor",
	})
	if envValue(explicit, "AIDER_WEAK_MODEL") != "kept-weak" || envValue(explicit, "AIDER_EDITOR_MODEL") != "kept-editor" {
		t.Errorf("pinning overrode explicit operator exports: %v", explicit)
	}
}

// reviewerRoundBaseEnv is the serving provider's environment a round
// arrives with: primary url/key on both wire families plus a model var
// the override must never touch.
func reviewerRoundBaseEnv() []string {
	return []string{
		"ANTHROPIC_BASE_URL=https://primary.example",
		"ANTHROPIC_API_KEY=sk-primary",
		"ANTHROPIC_MODEL=claude-opus-5",
		"OPENAI_BASE_URL=https://oai.example",
		"OPENAI_API_BASE=https://oai.example",
		"OPENAI_API_KEY=sk-oai",
	}
}

// countEnv returns how many entries of env carry name — the replace-in-place
// probe: execve/getenv hand the last duplicate to the child, so an appended
// (rather than replaced) override would leave the stale primary value
// shadowed but still present.
func countEnv(env []string, name string) int {
	n := 0
	for _, kv := range env {
		if _, _, ok := cutEnv(kv); ok && strings.HasPrefix(kv, name+"=") {
			n++
		}
	}
	return n
}

// TestReviewerEnvOverridesReviewerRoundsOnly pins the reviewer override's
// role gate: the review roles get every provider base-url/key var
// pointed at the config's reviewer endpoint (both wire families, replaced
// in place) while dev and test rounds — and role-less one-shot rounds —
// keep the serving provider's environment untouched, and model vars travel
// through everywhere. RoleFinalReview resolves the same chain — with only
// reviewer vars set, its final_reviewer fields are unset and every pick
// falls back to the reviewer section's, so its staging is byte-identical
// here; the chain's own precedence is TestReviewerEnvFinalReviewFallbackChain's.
// RoleTriage (the entry classification) stages from the same reviewer
// chain — the same per-role wiring a reviewer round dials.
func TestReviewerEnvOverridesReviewerRoundsOnly(t *testing.T) {
	t.Setenv(config.ProviderReviewerURLEnv, "https://review.example")
	t.Setenv(config.ProviderReviewerKeyEnv, "sk-review")

	untouched := reviewerRoundBaseEnv()
	for _, role := range []SessionRole{RoleDev, RoleTest, ""} {
		if got := reviewerEnv(slices.Clone(untouched), role); !slices.Equal(got, untouched) {
			t.Errorf("reviewerEnv(%q) rewired a non-reviewer round: %v", role, got)
		}
	}

	for _, role := range []SessionRole{RoleDevReview, RoleTestReview, RoleFinalReview, RoleTriage} {
		got := reviewerEnv(reviewerRoundBaseEnv(), role)
		for name, want := range map[string]string{
			"ANTHROPIC_BASE_URL": "https://review.example",
			"ANTHROPIC_API_KEY":  "sk-review",
			"OPENAI_BASE_URL":    "https://review.example",
			"OPENAI_API_BASE":    "https://review.example",
			"OPENAI_API_KEY":     "sk-review",
			"ANTHROPIC_MODEL":    "claude-opus-5",
		} {
			if v := envValue(got, name); v != want {
				t.Errorf("reviewerEnv(%q) %s = %q, want %q", role, name, v, want)
			}
			if n := countEnv(got, name); n != 1 {
				t.Errorf("reviewerEnv(%q) left %d entries for %s, want exactly one", role, n, name)
			}
		}
	}
}

// TestReviewerEnvPartialOverride pins the per-value arming: url and key
// override independently, so a reviewer endpoint that reuses the primary's
// credential (or vice versa) overrides only what is set — and with both
// absent (the default) even a reviewer round's environment passes through
// byte-identical.
func TestReviewerEnvPartialOverride(t *testing.T) {
	for _, c := range []struct {
		name string
		url  string
		key  string
		// wantURL/Key hold the anthropic family's expected values; the
		// openai family starts from its own primary values (oai/sk-oai).
		wantURL, wantKey       string
		wantOAIURL, wantOAIKey string
	}{
		{"nothing set", "", "", "https://primary.example", "sk-primary", "https://oai.example", "sk-oai"},
		{"url only", "https://review.example", "", "https://review.example", "sk-primary", "https://review.example", "sk-oai"},
		{"key only", "", "sk-review", "https://primary.example", "sk-review", "https://oai.example", "sk-review"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv(config.ProviderReviewerURLEnv, c.url)
			t.Setenv(config.ProviderReviewerKeyEnv, c.key)
			got := reviewerEnv(reviewerRoundBaseEnv(), RoleDevReview)
			for name, want := range map[string]string{
				"ANTHROPIC_BASE_URL": c.wantURL,
				"ANTHROPIC_API_KEY":  c.wantKey,
				"OPENAI_BASE_URL":    c.wantOAIURL,
				"OPENAI_API_KEY":     c.wantOAIKey,
				"ANTHROPIC_MODEL":    "claude-opus-5",
			} {
				if v := envValue(got, name); v != want {
					t.Errorf("%s = %q, want %q", name, v, want)
				}
			}
		})
	}
}

// TestReviewerEnvModelOverride pins the model dimension of the reviewer
// override: a model-only section retargets just the model id on both wire
// families — replaced in place where the serving env already carries one,
// so the staged claude/aider/pi/codex/opencode model wiring all pick it up
// — while url, key, and the relay vars stay untouched: a model-only round
// dials the serving endpoint, which is exactly what the relays' upstreams
// already are. url and model compose (both applied, relays stripped), and
// non-reviewer roles pass through byte-identical with the model set.
func TestReviewerEnvModelOverride(t *testing.T) {
	const model = "qwen3-review"

	t.Run("model-only keeps endpoint, key, and relays", func(t *testing.T) {
		t.Setenv(config.ProviderReviewerModelEnv, model)
		base := append(reviewerRoundBaseEnv(),
			config.ToolRelayURLEnv+"=http://127.0.0.1:41238/v1",
			config.MetricsRelayAnthropicEnv+"=http://127.0.0.1:7778",
			config.MetricsRelayOpenAIEnv+"=http://127.0.0.1:7778",
		)
		for _, role := range []SessionRole{RoleDevReview, RoleTestReview} {
			got := reviewerEnv(slices.Clone(base), role)
			for name, want := range map[string]string{
				"ANTHROPIC_MODEL":    model,
				"OPENAI_MODEL":       model,
				"ANTHROPIC_BASE_URL": "https://primary.example",
				"ANTHROPIC_API_KEY":  "sk-primary",
				"OPENAI_BASE_URL":    "https://oai.example",
				"OPENAI_API_KEY":     "sk-oai",
			} {
				if v := envValue(got, name); v != want {
					t.Errorf("reviewerEnv(%q) %s = %q, want %q", role, name, v, want)
				}
			}
			for _, name := range []string{
				"ANTHROPIC_MODEL", "OPENAI_MODEL",
				config.ToolRelayURLEnv, config.MetricsRelayAnthropicEnv, config.MetricsRelayOpenAIEnv,
			} {
				if n := countEnv(got, name); n != 1 {
					t.Errorf("reviewerEnv(%q) left %d entries for %s, want exactly one", role, n, name)
				}
			}
		}
	})

	t.Run("url and model compose, relays drop", func(t *testing.T) {
		t.Setenv(config.ProviderReviewerURLEnv, "https://review.example")
		t.Setenv(config.ProviderReviewerModelEnv, model)
		base := append(reviewerRoundBaseEnv(),
			config.ToolRelayURLEnv+"=http://127.0.0.1:41238/v1",
			config.MetricsRelayAnthropicEnv+"=http://127.0.0.1:7778",
			config.MetricsRelayOpenAIEnv+"=http://127.0.0.1:7778",
		)
		got := reviewerEnv(base, RoleDevReview)
		for name, want := range map[string]string{
			"ANTHROPIC_BASE_URL": "https://review.example",
			"OPENAI_BASE_URL":    "https://review.example",
			"ANTHROPIC_MODEL":    model,
			"OPENAI_MODEL":       model,
		} {
			if v := envValue(got, name); v != want {
				t.Errorf("%s = %q, want %q", name, v, want)
			}
		}
		for _, name := range []string{config.ToolRelayURLEnv, config.MetricsRelayAnthropicEnv, config.MetricsRelayOpenAIEnv} {
			for _, kv := range got {
				if n, _, ok := cutEnv(kv); ok && n == name {
					t.Errorf("url+model override env still carries %q; the relay must not route an overridden round", kv)
				}
			}
		}
	})

	t.Run("non-reviewer roles untouched with the model set", func(t *testing.T) {
		t.Setenv(config.ProviderReviewerModelEnv, model)
		untouched := reviewerRoundBaseEnv()
		for _, role := range []SessionRole{RoleDev, RoleTest, ""} {
			if got := reviewerEnv(slices.Clone(untouched), role); !slices.Equal(got, untouched) {
				t.Errorf("reviewerEnv(%q) rewired a non-reviewer round: %v", role, got)
			}
		}
	})
}

// TestReviewerEnvFinalReviewFallbackChain pins the terminal review's
// per-field precedence: a final_reviewer field set wins over the reviewer
// section's for that field alone, an unset field falls back to the
// reviewer section's, and an unset reviewer field leaves the serving
// value — so a final url composes with a reviewer key, the window
// TestReviewerEnvProviderReviewerChain pins the provider.reviewer override:
// reviewer.url/key/model (ProviderReviewerURLEnv / KeyEnv / ModelEnv) rewire
// both wire families for every review role (dev-review, test-review,
// final-review, triage) alike — one level, no per-final-reviewer override —
// while dev/test/role-less rounds pass through untouched. An unset reviewer
// field falls back to the serving provider's value already on the round env,
// so an all-unset group is byte-identical to serving-only behavior. The
// terminal review (RoleFinalReview) is gated by slim.final_review:
// DAEDALUS_SLIM_FINAL_REVIEW=false routes it at the serving provider values
// directly with no reviewer override; unset or true applies the override.
func TestReviewerEnvProviderReviewerChain(t *testing.T) {
	reviewerRoles := []SessionRole{RoleDevReview, RoleTestReview, RoleFinalReview, RoleTriage}
	plainRoles := []SessionRole{RoleDev, RoleTest, ""}

	t.Run("reviewer vars rewire every review role on both wire families", func(t *testing.T) {
		t.Setenv(config.ProviderReviewerURLEnv, "https://review.example")
		t.Setenv(config.ProviderReviewerKeyEnv, "sk-review")
		t.Setenv(config.ProviderReviewerModelEnv, "qwen3-review")
		base := reviewerRoundBaseEnv()
		for _, role := range reviewerRoles {
			got := reviewerEnv(slices.Clone(base), role)
			for name, want := range map[string]string{
				"ANTHROPIC_BASE_URL": "https://review.example",
				"OPENAI_BASE_URL":    "https://review.example",
				"OPENAI_API_BASE":    "https://review.example",
				"ANTHROPIC_API_KEY":  "sk-review",
				"OPENAI_API_KEY":     "sk-review",
				"ANTHROPIC_MODEL":    "qwen3-review",
				"OPENAI_MODEL":       "qwen3-review",
			} {
				if v := envValue(got, name); v != want {
					t.Errorf("reviewerEnv(%q) %s = %q, want %q", role, name, v, want)
				}
				if n := countEnv(got, name); n != 1 {
					t.Errorf("reviewerEnv(%q) left %d entries for %s, want exactly one", role, n, name)
				}
			}
		}
		for _, role := range plainRoles {
			if got := reviewerEnv(slices.Clone(base), role); !slices.Equal(got, base) {
				t.Errorf("reviewerEnv(%q) rewired a non-reviewer round: %v", role, got)
			}
		}
	})

	t.Run("unset fields fall through to the serving provider", func(t *testing.T) {
		t.Setenv(config.ProviderReviewerURLEnv, "https://review.example")
		// key and model unset: serving key/model stand.
		base := reviewerRoundBaseEnv()
		got := reviewerEnv(base, RoleDevReview)
		if v := envValue(got, "ANTHROPIC_BASE_URL"); v != "https://review.example" {
			t.Errorf("reviewer url = %q, want the override", v)
		}
		if v := envValue(got, "ANTHROPIC_API_KEY"); v != "sk-primary" {
			t.Errorf("reviewer key = %q, want the serving key", v)
		}
		if v := envValue(got, "ANTHROPIC_MODEL"); v != "claude-opus-5" {
			t.Errorf("reviewer model = %q, want the serving model", v)
		}
	})

	t.Run("final review gated by slim.final_review", func(t *testing.T) {
		t.Setenv(config.ProviderReviewerURLEnv, "https://review.example")
		t.Setenv(config.ProviderReviewerKeyEnv, "sk-review")
		base := reviewerRoundBaseEnv()

		// unset or true: the override applies.
		got := reviewerEnv(slices.Clone(base), RoleFinalReview)
		if v := envValue(got, "ANTHROPIC_BASE_URL"); v != "https://review.example" {
			t.Errorf("final review (unset gate) url = %q, want the reviewer override", v)
		}
		t.Setenv(config.SlimFinalReviewEnv, "true")
		got = reviewerEnv(slices.Clone(base), RoleFinalReview)
		if v := envValue(got, "ANTHROPIC_BASE_URL"); v != "https://review.example" {
			t.Errorf("final review (true gate) url = %q, want the reviewer override", v)
		}

		// false: the terminal review serves straight, no reviewer override.
		t.Setenv(config.SlimFinalReviewEnv, "false")
		got = reviewerEnv(slices.Clone(base), RoleFinalReview)
		if v := envValue(got, "ANTHROPIC_BASE_URL"); v != "https://primary.example" {
			t.Errorf("final review (false gate) url = %q, want the serving value untouched", v)
		}
		// plain roles are unaffected by the gate either way.
		if got := reviewerEnv(slices.Clone(base), RoleDev); !slices.Equal(got, base) {
			t.Errorf("reviewerEnv(RoleDev) rewired under the final_review gate: %v", got)
		}
	})

	t.Run("all-unset passes through untouched", func(t *testing.T) {
		base := reviewerRoundBaseEnv()
		for _, role := range reviewerRoles {
			if got := reviewerEnv(slices.Clone(base), role); !slices.Equal(got, base) {
				t.Errorf("reviewerEnv(%q) rewired an all-unset chain: %v", role, got)
			}
		}
	})
}

// TestPlannerEnvOverridesPlannerRoundsOnly pins the slim planner chain's
// role gate and dimensions: the planner stage's rounds (RolePlanner — the
// slim plan and re-plan rounds) get both wire families pointed at the
// slim.planner endpoint, keyed, and modeled, while every other role — the
// coding rounds (RoleDev) included, whose flag-keyed planner staging this
// role gate replaces — keeps the serving provider's environment. The relay
// contract matches the other role overrides: an endpoint or key override
// strips the relay vars, an all-unset slim.planner passes through
// byte-identical (the planner then serves on the coding model — the
// collapse the chain exists to break, rendered exactly as the serving
// values, never a synthesized override).
func TestPlannerEnvOverridesPlannerRoundsOnly(t *testing.T) {
	relayBase := append(reviewerRoundBaseEnv(),
		config.ToolRelayURLEnv+"=http://127.0.0.1:41238/v1",
		config.MetricsRelayAnthropicEnv+"=http://127.0.0.1:7778",
		config.MetricsRelayOpenAIEnv+"=http://127.0.0.1:7778",
	)

	t.Run("url and key rewire both families and drop the relays", func(t *testing.T) {
		t.Setenv(config.SlimPlannerURLEnv, "https://planner.example")
		t.Setenv(config.SlimPlannerKeyEnv, "sk-planner")
		got := plannerEnv(slices.Clone(relayBase), RolePlanner)
		for name, want := range map[string]string{
			"ANTHROPIC_BASE_URL": "https://planner.example",
			"ANTHROPIC_API_KEY":  "sk-planner",
			"OPENAI_BASE_URL":    "https://planner.example",
			"OPENAI_API_BASE":    "https://planner.example",
			"OPENAI_API_KEY":     "sk-planner",
			"ANTHROPIC_MODEL":    "claude-opus-5",
		} {
			if v := envValue(got, name); v != want {
				t.Errorf("planner round %s = %q, want %q", name, v, want)
			}
			if n := countEnv(got, name); n != 1 {
				t.Errorf("planner round left %d entries for %s, want exactly one", n, name)
			}
		}
		for _, kv := range got {
			if name, _, ok := cutEnv(kv); ok && name == config.ToolRelayURLEnv {
				t.Errorf("planner override env still carries %q; the relay must not route an overridden round", kv)
			}
		}
	})

	t.Run("model applies and keeps the serving endpoint", func(t *testing.T) {
		t.Setenv(config.SlimPlannerModelEnv, "glm-planner")
		got := plannerEnv(slices.Clone(relayBase), RolePlanner)
		for name, want := range map[string]string{
			"ANTHROPIC_MODEL":    "glm-planner",
			"OPENAI_MODEL":       "glm-planner",
			"ANTHROPIC_BASE_URL": "https://primary.example",
			"ANTHROPIC_API_KEY":  "sk-primary",
		} {
			if v := envValue(got, name); v != want {
				t.Errorf("planner round %s = %q, want %q", name, v, want)
			}
		}
		if n := countEnv(got, config.ToolRelayURLEnv); n != 1 {
			t.Errorf("planner round left %d entries for %s, want exactly one (a model-only override keeps the relay)", n, config.ToolRelayURLEnv)
		}
	})

	t.Run("every other role stays untouched", func(t *testing.T) {
		t.Setenv(config.SlimPlannerURLEnv, "https://planner.example")
		t.Setenv(config.SlimPlannerKeyEnv, "sk-planner")
		t.Setenv(config.SlimPlannerModelEnv, "glm-planner")
		for _, role := range []SessionRole{RoleDev, RoleTest, RoleDevReview, RoleTestReview, RoleFinalReview, RoleTriage, ""} {
			if got := plannerEnv(slices.Clone(relayBase), role); !slices.Equal(got, relayBase) {
				t.Errorf("plannerEnv(%q) rewired a non-planner round: %v", role, got)
			}
		}
	})

	t.Run("all-unset slim.planner passes through untouched", func(t *testing.T) {
		if got := plannerEnv(slices.Clone(relayBase), RolePlanner); !slices.Equal(got, relayBase) {
			t.Errorf("plannerEnv(RolePlanner) rewired an unconfigured slim.planner: %v", got)
		}
	})
}

// TestDevEnvOverridesDevRoundsOnly pins the dev override's role gate and
// dimensions: the implementing agent's rounds (RoleDev) get both wire
// families pointed at the dev section's endpoint and the dev window staged
// onto ContextTokensEnv, while every other role — the review roles
// included: the final review resolves the reviewer chain, never the dev
// section — and role-less one-shots keep the serving environment. The
// relay contract matches the reviewer side: an endpoint or key override
// strips the relay vars, a window-only or model-only override keeps them
// (the relays' upstream is exactly the endpoint such a round still dials),
// and an all-unset section passes through byte-identical.
func TestDevEnvOverridesDevRoundsOnly(t *testing.T) {
	relayVars := []string{config.ToolRelayURLEnv, config.MetricsRelayAnthropicEnv, config.MetricsRelayOpenAIEnv}
	relayBase := append(reviewerRoundBaseEnv(),
		config.ToolRelayURLEnv+"=http://127.0.0.1:41238/v1",
		config.MetricsRelayAnthropicEnv+"=http://127.0.0.1:7778",
		config.MetricsRelayOpenAIEnv+"=http://127.0.0.1:7778",
	)

	t.Run("url and key rewire both families and drop the relays", func(t *testing.T) {
		t.Setenv(config.DevURLEnv, "https://dev.example")
		t.Setenv(config.DevKeyEnv, "sk-dev")
		got := devEnv(slices.Clone(relayBase), RoleDev)
		for name, want := range map[string]string{
			"ANTHROPIC_BASE_URL": "https://dev.example",
			"ANTHROPIC_API_KEY":  "sk-dev",
			"OPENAI_BASE_URL":    "https://dev.example",
			"OPENAI_API_BASE":    "https://dev.example",
			"OPENAI_API_KEY":     "sk-dev",
			"ANTHROPIC_MODEL":    "claude-opus-5",
		} {
			if v := envValue(got, name); v != want {
				t.Errorf("dev round %s = %q, want %q", name, v, want)
			}
			if n := countEnv(got, name); n != 1 {
				t.Errorf("dev round left %d entries for %s, want exactly one", n, name)
			}
		}
		for _, name := range relayVars {
			for _, kv := range got {
				if n, _, ok := cutEnv(kv); ok && n == name {
					t.Errorf("dev override env still carries %q; the relay must not route an overridden round", kv)
				}
			}
		}
	})

	t.Run("model and window apply with the relays kept", func(t *testing.T) {
		t.Setenv(config.DevModelEnv, "qwen3-dev")
		t.Setenv(config.DevContextTokensEnv, "131072")
		got := devEnv(slices.Clone(relayBase), RoleDev)
		for name, want := range map[string]string{
			"ANTHROPIC_MODEL":       "qwen3-dev",
			"OPENAI_MODEL":          "qwen3-dev",
			config.ContextTokensEnv: "131072",
			"ANTHROPIC_BASE_URL":    "https://primary.example",
			"ANTHROPIC_API_KEY":     "sk-primary",
		} {
			if v := envValue(got, name); v != want {
				t.Errorf("dev round %s = %q, want %q", name, v, want)
			}
		}
		for _, name := range relayVars {
			if n := countEnv(got, name); n != 1 {
				t.Errorf("dev round left %d entries for %s, want exactly one (model/window overrides keep the relay)", n, name)
			}
		}
	})

	t.Run("every other role stays untouched", func(t *testing.T) {
		t.Setenv(config.DevURLEnv, "https://dev.example")
		t.Setenv(config.DevKeyEnv, "sk-dev")
		t.Setenv(config.DevModelEnv, "qwen3-dev")
		t.Setenv(config.DevContextTokensEnv, "131072")
		for _, role := range []SessionRole{RoleTest, RoleDevReview, RoleTestReview, RoleFinalReview, ""} {
			if got := devEnv(slices.Clone(relayBase), role); !slices.Equal(got, relayBase) {
				t.Errorf("devEnv(%q) rewired a non-dev round: %v", role, got)
			}
		}
	})

	t.Run("all-unset dev section passes through", func(t *testing.T) {
		if got := devEnv(slices.Clone(relayBase), RoleDev); !slices.Equal(got, relayBase) {
			t.Errorf("devEnv(RoleDev) rewired an unconfigured dev section: %v", got)
		}
	})
}

// TestWireThinkingEnv pins the wire-level thinking knob's role resolution:
// the dev role keys on its own knob, falling back to the provider's
// (OpenAIThinkingEnv) when its knob is unset — exactly dev rounds' pre-role
// behavior — and every other role (reviewer, test, final-review,
// role-less one-shots) keys on the provider's knob alone. Review roles no
// longer carry a per-role thinking override. Only the strict "off" value
// (what runWorker exports for an explicit disable_thinking: true) resolves
// to a signal; an ambient garbage value is never read as an off. The
// resolution is set-or-removed every round, so a stale round-env value
// cannot outlive a knob that says nothing.
func TestWireThinkingEnv(t *testing.T) {
	for _, c := range []struct {
		name        string
		role        SessionRole
		openai, dev string // worker-export values; "" leaves the var unset
		wantSet     bool
	}{
		{"dev round reads the dev knob", RoleDev, "", "off", true},
		{"dev round falls back to the openai knob", RoleDev, "off", "", true},
		{"dev garbage knob falls back to the openai knob", RoleDev, "off", "maybe", true},
		{"dev round dev knob garbage with openai unset sends nothing", RoleDev, "", "maybe", false},
		{"dev round both unset sends nothing", RoleDev, "", "", false},
		{"dev round openai garbage sends nothing", RoleDev, "maybe", "", false},
		{"test round reads the openai knob", RoleTest, "off", "", true},
		{"test round openai unset sends nothing", RoleTest, "", "", false},
		{"reviewer round reads the openai knob", RoleDevReview, "off", "", true},
		{"reviewer round ignores the dev knob", RoleDevReview, "", "off", false},
		{"final-review round reads the openai knob", RoleFinalReview, "off", "", true},
		{"final-review round ignores the dev knob", RoleFinalReview, "", "off", false},
		{"role-less round reads the openai knob", "", "off", "", true},
		{"role-less round openai unset sends nothing", "", "", "", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			if c.openai != "" {
				t.Setenv(config.OpenAIThinkingEnv, c.openai)
			}
			if c.dev != "" {
				t.Setenv(config.DevThinkingEnv, c.dev)
			}
			// A stale round-env value seeds the removal branch; the set
			// branch must replace it in place, not append a second entry.
			env := []string{"PATH=/usr/bin", config.WireThinkingEnv + "=off"}
			got := wireThinkingEnv(env, c.role)
			if !c.wantSet {
				if _, ok := lookupTestEnv(got, config.WireThinkingEnv); ok {
					t.Errorf("wireThinkingEnv(%q) kept %q with the knob unset/garbage: %v", c.role, config.WireThinkingEnv, got)
				}
				return
			}
			if v := envValue(got, config.WireThinkingEnv); v != "off" {
				t.Errorf("wireThinkingEnv(%q) %s = %q, want off", c.role, config.WireThinkingEnv, v)
			}
			if n := countEnv(got, config.WireThinkingEnv); n != 1 {
				t.Errorf("wireThinkingEnv(%q) left %d entries for %s, want exactly one", c.role, n, config.WireThinkingEnv)
			}
		})
	}
}

// lookupTestEnv reports whether env carries name, the removal probe.
func lookupTestEnv(env []string, name string) (string, bool) {
	for _, kv := range env {
		if n, v, ok := cutEnv(kv); ok && n == name {
			return v, true
		}
	}
	return "", false
}

// TestRoundResolvesWireThinking pins the knob's resolution at the round
// boundary: wireThinkingEnv resolves the per-role worker export into the
// round env's DAEDALUS_WIRE_THINKING — reviewer rounds key on the provider's
// knob, the dev role keys on its own knob falling back to the provider's,
// and neither leaks across roles.
func TestRoundResolvesWireThinking(t *testing.T) {
	for _, c := range []struct {
		name        string
		role        SessionRole
		openai, dev string
		want        string
	}{
		{"reviewer round reads the provider knob", RoleDevReview, "off", "", "off"},
		{"dev round falls back to the provider knob", RoleDev, "off", "", "off"},
		{"dev round its own knob wins", RoleDev, "maybe", "off", "off"},
		{"dev round neither set sends nothing", RoleDev, "", "", ""},
		{"reviewer round provider garbage sends nothing", RoleDevReview, "maybe", "", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv(config.OpenAIThinkingEnv, c.openai)
			t.Setenv(config.DevThinkingEnv, c.dev)
			env := []string{"PATH=" + os.Getenv("PATH")}
			got := wireThinkingEnv(env, c.role)
			v := lookupEnv(got, config.WireThinkingEnv)
			if c.want == "" {
				if v != "" {
					t.Errorf("%s: %s = %q, want absent", c.name, config.WireThinkingEnv, v)
				}
			} else if v != c.want {
				t.Errorf("%s: %s = %q, want %q", c.name, config.WireThinkingEnv, v, c.want)
			}
		})
	}
}

// TestReviewerRoundDialsReviewerEndpoint pins the override at the round
// boundary: runJailedRound composes reviewerEnv into the child environment
// for a reviewer role — the url/key the jailed CLI actually sees are the
// reviewer endpoint's on both wire families, with the model untouched —
// while a dev round spawned through the same invoker keeps the primary's.
func TestReviewerRoundDialsReviewerEndpoint(t *testing.T) {
	t.Setenv(config.ProviderReviewerURLEnv, "https://review.example")
	t.Setenv(config.ProviderReviewerKeyEnv, "sk-review")
	log := newStubLog(t)
	stubBin(t, "ai-jail", "exit 0\n")

	// A fixed env, not os.Environ()+overrides: production round envs never
	// carry a name twice (os.Environ() is unique, fallbackEnv starts from
	// it), and a duplicate would let the appended primary shadow the
	// first-occurrence replacement setEnvVar performs. PATH is staged so
	// the stubbed ai-jail resolves; STUB_LOG needs no staging — the stub
	// script carries its own log path (see stubBin), and the allow-list
	// gate would strip the name anyway.
	base := append(reviewerRoundBaseEnv(),
		"PATH="+os.Getenv("PATH"),
	)
	for _, role := range []SessionRole{RoleDevReview, RoleDev} {
		if _, err := runJailedRound(context.Background(), slices.Clone(base), role, "claude", t.TempDir(), "round prompt"); err != nil {
			t.Fatalf("%s: runJailedRound: %v", role, err)
		}
	}
	calls := readCalls(t, log)
	if len(calls) != 2 {
		t.Fatalf("got %d jailed calls, want 2 (reviewer then dev)", len(calls))
	}
	wantReviewer := map[string]string{
		"ANTHROPIC_BASE_URL": "https://review.example",
		"ANTHROPIC_API_KEY":  "sk-review",
		"OPENAI_BASE_URL":    "https://review.example",
		"OPENAI_API_KEY":     "sk-review",
		"ANTHROPIC_MODEL":    "claude-opus-5",
	}
	for name, want := range wantReviewer {
		if got := calls[0].Env[name]; got != want {
			t.Errorf("reviewer round %s = %q, want %q", name, got, want)
		}
	}
	wantDev := map[string]string{
		"ANTHROPIC_BASE_URL": "https://primary.example",
		"ANTHROPIC_API_KEY":  "sk-primary",
		"OPENAI_BASE_URL":    "https://oai.example",
		"OPENAI_API_KEY":     "sk-oai",
	}
	for name, want := range wantDev {
		if got := calls[1].Env[name]; got != want {
			t.Errorf("dev round %s = %q, want %q", name, got, want)
		}
	}
}

// TestRoundRoleStagingDevAndFinalReview pins the two new role resolutions
// at the round boundary — the composition unit tests on reviewerEnv/devEnv
// cannot see: runJailedRound actually applies the dev override for a dev
// round (a dropped call site would silently return dev rounds to the
// serving endpoint), and the final-review round resolves the reviewer
// chain while skipping pi's edit-discipline guardrail (review roles do not
// edit — the guardrail must never leak into the terminal reviewer's
// prompt).
func TestRoundRoleStagingDevAndFinalReview(t *testing.T) {
	t.Run("dev round dials the dev endpoint", func(t *testing.T) {
		t.Setenv(config.DevURLEnv, "https://dev.example")
		t.Setenv(config.DevKeyEnv, "sk-dev")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0\n")
		base := append(reviewerRoundBaseEnv(), "PATH="+os.Getenv("PATH"))
		if _, err := runJailedRound(context.Background(), slices.Clone(base), RoleDev, "claude", t.TempDir(), "dev prompt"); err != nil {
			t.Fatalf("runJailedRound: %v", err)
		}
		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		for name, want := range map[string]string{
			"ANTHROPIC_BASE_URL": "https://dev.example",
			"ANTHROPIC_API_KEY":  "sk-dev",
			"OPENAI_BASE_URL":    "https://dev.example",
			"OPENAI_API_KEY":     "sk-dev",
		} {
			if got := calls[0].Env[name]; got != want {
				t.Errorf("dev round %s = %q, want %q", name, got, want)
			}
		}
	})

	t.Run("final-review round dials the reviewer chain and skips the pi edit guardrail", func(t *testing.T) {
		piTestHome(t)
		stubPiNode(t)
		t.Setenv(config.ProviderReviewerURLEnv, "https://review.example")
		t.Setenv(config.ProviderReviewerKeyEnv, "sk-review")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0\n")
		// The round env carries the serving model (pi cannot bridge an
		// openai section without one); the reviewer chain overrides only
		// the endpoint, so the staged model id stays the serving one.
		base := append(reviewerRoundBaseEnv(),
			"OPENAI_MODEL=qwen2.5-coder:3b",
			"PATH="+os.Getenv("PATH"),
		)
		if _, err := runJailedRound(context.Background(), slices.Clone(base), RoleFinalReview, "pi", t.TempDir(), "review prompt"); err != nil {
			t.Fatalf("runJailedRound: %v", err)
		}
		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		for name, want := range map[string]string{
			"ANTHROPIC_BASE_URL": "https://review.example",
			"ANTHROPIC_API_KEY":  "sk-review",
		} {
			if got := calls[0].Env[name]; got != want {
				t.Errorf("final-review round %s = %q, want %q (the reviewer chain)", name, got, want)
			}
		}
		if calls[0].Stdin != "review prompt" {
			t.Errorf("final-review round stdin = %q, want the bare prompt (review roles never carry the edit guardrail)", calls[0].Stdin)
		}
	})
}

// TestRoundRoleStagingPlanner pins the planner stage's two round-boundary
// resolutions — the composition unit test on plannerEnv cannot see:
// runJailedRound actually applies the slim.planner override for a
// RolePlanner round (a dropped call site would silently collapse the
// planner onto the coding model — the bug this staging exists to break),
// and the planner round skips pi's edit-discipline guardrail (the planner
// stage is pure generation; its deliverable is the plan prose, and the
// guardrail must never leak into it).
func TestRoundRoleStagingPlanner(t *testing.T) {
	t.Run("planner round dials the slim.planner chain", func(t *testing.T) {
		t.Setenv(config.SlimPlannerURLEnv, "https://planner.example")
		t.Setenv(config.SlimPlannerKeyEnv, "sk-planner")
		t.Setenv(config.SlimPlannerModelEnv, "glm-planner")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0\n")
		base := append(reviewerRoundBaseEnv(), "PATH="+os.Getenv("PATH"))
		if _, err := runJailedRound(context.Background(), slices.Clone(base), RolePlanner, "claude", t.TempDir(), "plan prompt"); err != nil {
			t.Fatalf("runJailedRound: %v", err)
		}
		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		for name, want := range map[string]string{
			"ANTHROPIC_BASE_URL": "https://planner.example",
			"ANTHROPIC_API_KEY":  "sk-planner",
			"OPENAI_BASE_URL":    "https://planner.example",
			"OPENAI_API_KEY":     "sk-planner",
			"ANTHROPIC_MODEL":    "glm-planner",
			"OPENAI_MODEL":       "glm-planner",
		} {
			if got := calls[0].Env[name]; got != want {
				t.Errorf("planner round %s = %q, want %q", name, got, want)
			}
		}
	})

	t.Run("planner round skips the pi edit guardrail", func(t *testing.T) {
		piTestHome(t)
		stubPiNode(t)
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0\n")
		base := append(reviewerRoundBaseEnv(),
			"OPENAI_MODEL=qwen2.5-coder:3b",
			"PATH="+os.Getenv("PATH"),
		)
		if _, err := runJailedRound(context.Background(), slices.Clone(base), RolePlanner, "pi", t.TempDir(), "plan prompt"); err != nil {
			t.Fatalf("runJailedRound: %v", err)
		}
		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		if calls[0].Stdin != "plan prompt" {
			t.Errorf("planner round stdin = %q, want the bare prompt (the planner stage is pure generation — no edit guardrail)", calls[0].Stdin)
		}
	})
}

// TestEndpointOverridesDropToolRelayURL pins the relay var's precedence
// rule: the slim tool relay's upstream is pinned to the primary's
// openai.url at worker boot, so any explicit endpoint override must remove
// DAEDALUS_TOOL_RELAY_URL from the round env — otherwise a fallback or
// reviewer round would silently dial the primary's upstream through the
// relay. Absent an override the var survives untouched: the plain round is
// exactly the leg the relay exists to serve.
func TestEndpointOverridesDropToolRelayURL(t *testing.T) {
	t.Run("fallback round", func(t *testing.T) {
		t.Setenv("DAEDALUS_FALLBACK_TYPE", config.FallbackTypeOpenAI)
		t.Setenv("DAEDALUS_FALLBACK_BASE_URL", "https://backup.example")
		t.Setenv("DAEDALUS_FALLBACK_API_KEY", "sk-backup")
		t.Setenv("DAEDALUS_FALLBACK_MODEL", "glm-backup")
		t.Setenv(config.ToolRelayURLEnv, "http://127.0.0.1:41238/v1")
		for _, kv := range fallbackEnv() {
			if name, _, ok := cutEnv(kv); ok && name == config.ToolRelayURLEnv {
				t.Errorf("fallback env still carries %q; the relay must not route a fallback round", kv)
			}
		}
	})

	t.Run("reviewer round with url override", func(t *testing.T) {
		t.Setenv(config.ProviderReviewerURLEnv, "https://review.example")
		base := reviewerRoundBaseEnv()
		base = append(base, config.ToolRelayURLEnv+"=http://127.0.0.1:41238/v1")
		for _, role := range []SessionRole{RoleDevReview, RoleTestReview} {
			for _, kv := range reviewerEnv(slices.Clone(base), role) {
				if name, _, ok := cutEnv(kv); ok && name == config.ToolRelayURLEnv {
					t.Errorf("reviewerEnv(%q) still carries %q; the relay must not swallow the reviewer endpoint", role, kv)
				}
			}
		}
	})

	t.Run("reviewer round without url override keeps the relay", func(t *testing.T) {
		base := reviewerRoundBaseEnv()
		base = append(base, config.ToolRelayURLEnv+"=http://127.0.0.1:41238/v1")
		for _, role := range []SessionRole{RoleDev, RoleTest, ""} {
			if got := reviewerEnv(slices.Clone(base), role); !slices.Equal(got, base) {
				t.Errorf("reviewerEnv(%q) rewired a plain round: %v", role, got)
			}
		}
	})
}

// TestEndpointOverridesDropMetricsRelayURL pins the metrics relay's
// companion rule to TestEndpointOverridesDropToolRelayURL: the registry's
// upstreams are the primary's, so any explicit endpoint override — a
// fallback round on either wire, a reviewer round on url or the key-only
// form — must strip the relay vars, else metricsRelayEnv would stage the
// overridden round onto the primary's upstream (silently misrouting it, or
// swapping its reviewer key for the primary's). A plain round with no
// override keeps the vars: staging is exactly what it is for.
func TestEndpointOverridesDropMetricsRelayURL(t *testing.T) {
	anthropic := config.MetricsRelayAnthropicEnv
	openai := config.MetricsRelayOpenAIEnv
	check := func(t *testing.T, env []string) {
		t.Helper()
		for _, name := range []string{anthropic, openai} {
			for _, kv := range env {
				if n, _, ok := cutEnv(kv); ok && n == name {
					t.Errorf("override env still carries %q; the relay must not route an overridden round", kv)
				}
			}
		}
	}

	t.Run("fallback round on the openai wire", func(t *testing.T) {
		t.Setenv("DAEDALUS_FALLBACK_TYPE", config.FallbackTypeOpenAI)
		t.Setenv("DAEDALUS_FALLBACK_BASE_URL", "https://backup.example")
		t.Setenv("DAEDALUS_FALLBACK_API_KEY", "sk-backup")
		t.Setenv("DAEDALUS_FALLBACK_MODEL", "glm-backup")
		t.Setenv(anthropic, "http://127.0.0.1:7778")
		t.Setenv(openai, "http://127.0.0.1:7778")
		check(t, fallbackEnv())
	})

	t.Run("fallback round on the anthropic wire", func(t *testing.T) {
		t.Setenv("DAEDALUS_FALLBACK_TYPE", config.FallbackTypeAnthropic)
		t.Setenv("DAEDALUS_FALLBACK_BASE_URL", "https://backup.example")
		t.Setenv("DAEDALUS_FALLBACK_API_KEY", "sk-backup")
		t.Setenv("DAEDALUS_FALLBACK_MODEL", "glm-backup")
		t.Setenv(anthropic, "http://127.0.0.1:7778")
		t.Setenv(openai, "http://127.0.0.1:7778")
		check(t, fallbackEnv())
	})

	t.Run("reviewer round with url override", func(t *testing.T) {
		t.Setenv(config.ProviderReviewerURLEnv, "https://review.example")
		base := reviewerRoundBaseEnv()
		base = append(base, anthropic+"=http://127.0.0.1:7778", openai+"=http://127.0.0.1:7778")
		for _, role := range []SessionRole{RoleDevReview, RoleTestReview} {
			check(t, reviewerEnv(slices.Clone(base), role))
		}
	})

	t.Run("reviewer round with the key-only override", func(t *testing.T) {
		t.Setenv(config.ProviderReviewerKeyEnv, "sk-review")
		base := reviewerRoundBaseEnv()
		base = append(base, anthropic+"=http://127.0.0.1:7778", openai+"=http://127.0.0.1:7778")
		for _, role := range []SessionRole{RoleDevReview, RoleTestReview} {
			check(t, reviewerEnv(slices.Clone(base), role))
		}
	})

	t.Run("plain rounds keep the relay vars", func(t *testing.T) {
		base := reviewerRoundBaseEnv()
		base = append(base, anthropic+"=http://127.0.0.1:7778", openai+"=http://127.0.0.1:7778")
		for _, role := range []SessionRole{RoleDev, RoleTest, ""} {
			if got := reviewerEnv(slices.Clone(base), role); !slices.Equal(got, base) {
				t.Errorf("reviewerEnv(%q) rewired a plain round: %v", role, got)
			}
		}
	})
}
