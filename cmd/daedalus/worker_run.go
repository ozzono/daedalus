package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/ozzono/daedalus/internal/activities"
	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/metricsrelay"
	"github.com/ozzono/daedalus/internal/toolrelay"
	"github.com/ozzono/daedalus/internal/version"
	"github.com/ozzono/daedalus/internal/workflows"
)

// workerStopGrace is the daemon's graceful-drain window (SDK
// WorkerStopTimeout): how long in-flight activities may keep finishing
// after SIGTERM before the SDK cancels them — see the worker construction
// in runWorker. It bounds every restart at workerStop's own 30s CLI wait,
// inside which activities' child processes get the first
// activities.ShutdownDrainGrace and then fail cleanly.
const workerStopGrace = 30 * time.Second

// wantsPipelineWorker reports whether a daemon of the given run type starts
// the main-queue poller (jailed dev and reviewer rounds): every type except
// test-only. The empty type (unset) starts both pollers.
func wantsPipelineWorker(workerType string) bool { return workerType != workerTypeTest }

// wantsTestWorker reports whether a daemon of the given run type starts the
// shared test-queue poller (suite executions plus the repro-first gate):
// every type except dev-only.
func wantsTestWorker(workerType string) bool { return workerType != workerTypeDev }

// probeVerdictRepairBoot is the boot-time verdict_repair probe (Q3→A):
// when the layer is armed (url and model staged, the repairConfigured
// rule), it dials the configured endpoint once with the existing
// ProbeDecisionEndpoint face and logs a warning on a non-live result —
// naming what failed, key never on the line — and the boot proceeds
// regardless; an unconfigured layer dials nothing. ponytail: the outcome
// rides the warning log line only — worker status carries live slot
// state, and a boot-once probe fact would need a new permanent field
// there to surface, which the ruling declines; the worst-case cost is the
// probe's own 15s budget on a hung endpoint.
func probeVerdictRepairBoot() {
	url, model := os.Getenv(config.VerdictRepairURLEnv), os.Getenv(config.VerdictRepairModelEnv)
	if url == "" || model == "" {
		return
	}
	if probe := activities.ProbeDecisionEndpoint(context.Background(), url, model, os.Getenv(config.VerdictRepairKeyEnv)); !probe.Live {
		fmt.Printf("worker boot: WARNING — the verdict repair endpoint probe failed (url %s, model %s, status %d): %s — the repair layer stays fail-open and marker-less rounds keep the pre-repair behavior\n",
			url, model, probe.Status, probe.Err)
	}
}

// runWorker registers and runs the pollers the daemon's run type selects
// (workerType: dev, test, or empty for both) and blocks running them. Any
// prompt overrides were resolved and validated by the caller (the one
// `worker foreground` dispatch, which knows the config file's directory)
// before this runs, so a bad override fails the start before any poller
// registers.
func runWorker(cfg config.Config, workerType string) error {
	// The self-managed interrupt channel the Runs and the signal
	// forwarders share, declared before anything that fires halt:
	// whichever Run exits first halts the others, so an asymmetric failure
	// (say, the test worker dying alone on an untyped daemon) stops the
	// survivors too instead of leaving a half-dead daemon with a live pid
	// file and an error nobody reports. Each Run only returns after its
	// in-flight activity outcomes have been reported, and returning on
	// whichever finishes first without halting the others would exit
	// mid-drain — the orphaned-round wedge this shutdown path exists to
	// prevent.
	interrupt := make(chan interface{})
	var haltOnce sync.Once
	halt := func() { haltOnce.Do(func() { close(interrupt) }) }
	// The daemon's drain-restart lever (`worker restart` on a live
	// daemon): SIGHUP sets the restart intent and fires the same halt, so
	// every Run drains its in-flight activities first — the join at the
	// bottom returns only when the worker is idle by construction — and
	// the intent then re-execs the daemon on its config record instead of
	// returning. Armed before the client dial so the whole multi-second
	// boot is covered, and gated on the daemon marker, so a foreground run
	// keeps SIGHUP's default disposition (terminate) — a closed terminal
	// still takes the process down. ponytail: two windows remain where a
	// SIGHUP still kills at default disposition or is dropped — this
	// dispatch's config load before runWorker is entered (covering it
	// means arming in the dispatch and threading the intent down, not
	// worth the plumbing), and after the restart-intent check below but
	// before the process exits (the scheduling CLI has already reported
	// the restart; inherent to check-and-exit, and closing it means
	// blocking the exit on a grace period).
	var restartPending atomic.Bool
	if os.Getenv(daemonEnv) == "1" {
		sighup := make(chan os.Signal, 1)
		signal.Notify(sighup, syscall.SIGHUP)
		go func() {
			for range sighup {
				restartPending.Store(true)
				halt()
			}
		}()
	}
	// The SIGINT/SIGTERM forwarder, armed beside the SIGHUP lever so the
	// whole boot is covered — the delayed boot included. The old post-banner
	// arm left everything before it unhandled: a signal racing the metrics
	// 409 retry window killed the booting process with nothing drained,
	// nothing logged, and the pid file unwritten, and each such death left a
	// fresh relay ghost that stretched the next boot by another TTL — the
	// failure amplifying itself exactly when an operator retried. The
	// received signal halts the shared channel (a close, never a send, so a
	// signal racing halt's close cannot panic the forwarder); during the
	// boot registration the select beside the retry loop turns it into the
	// graceful exit. ponytail: like SIGHUP's, the arm cannot cover this
	// dispatch's config load before runWorker is entered — closing that
	// means arming in the dispatch and threading the channel down, not
	// worth the plumbing.
	go func() { <-worker.InterruptCh(); halt() }()
	// Export provider settings into the worker's environment — but only the
	// ones actually set in the config. A missing key is not an error: the
	// jailed agent may authenticate through the worker's inherited
	// environment or its own login instead. Values never travel through
	// workflow history, activity inputs, or argv.
	for _, kv := range cfg.AgentEnv() {
		if key, value, ok := strings.Cut(kv, "="); ok {
			if err := os.Setenv(key, value); err != nil {
				return fmt.Errorf("set %s: %w", key, err)
			}
		}
	}
	// The dash-managed Decision API entry overrides the config's
	// verdict_repair section at boot (D7/D8): the stored row is the whole
	// config — url, model, and the optional Bearer key re-export from it,
	// an absent field unset, so a config value can never survive beside a
	// saved entry. The names ride the literals, not the config constants —
	// this package's export sites name scrub-list members by literal
	// value (the managed-wires export's convention); the scrub-list scan
	// resolves them against config.AllWorkerEnvVars.
	dashDecisionOff := false
	if vr, ok := decisionManagedOverride(cfg); ok {
		dashDecisionOff = vr.URL == "" || vr.Model == ""
		if vr.URL != "" {
			if err := os.Setenv("DAEDALUS_VERDICT_REPAIR_URL", vr.URL); err != nil {
				return fmt.Errorf("set %s: %w", config.VerdictRepairURLEnv, err)
			}
		} else if err := os.Unsetenv(config.VerdictRepairURLEnv); err != nil {
			return fmt.Errorf("unset %s: %w", config.VerdictRepairURLEnv, err)
		}
		if vr.Model != "" {
			if err := os.Setenv("DAEDALUS_VERDICT_REPAIR_MODEL", vr.Model); err != nil {
				return fmt.Errorf("set %s: %w", config.VerdictRepairModelEnv, err)
			}
		} else if err := os.Unsetenv(config.VerdictRepairModelEnv); err != nil {
			return fmt.Errorf("unset %s: %w", config.VerdictRepairModelEnv, err)
		}
		if vr.Key != "" {
			if err := os.Setenv("DAEDALUS_VERDICT_REPAIR_KEY", vr.Key); err != nil {
				return fmt.Errorf("set %s: %w", config.VerdictRepairKeyEnv, err)
			}
		} else if err := os.Unsetenv(config.VerdictRepairKeyEnv); err != nil {
			return fmt.Errorf("unset %s: %w", config.VerdictRepairKeyEnv, err)
		}
	}
	// The verdict-repair layer's armed state, stated once at boot: the env
	// above is exported here and never re-read — no hot-reload — so a
	// config edit after this process started is invisible until restart.
	// The line is what makes that state (and the reason it stayed off)
	// diagnosable in the worker log instead of surfacing as an
	// undiagnosable marker-less park. Values only — the key never rides a
	// log line, the same scrub contract the exports above answer to.
	if url, model := os.Getenv(config.VerdictRepairURLEnv), os.Getenv(config.VerdictRepairModelEnv); url != "" && model != "" {
		fmt.Printf("worker boot: verdict repair armed (url %s, model %s)\n", url, model)
	} else if dashDecisionOff {
		fmt.Printf("worker boot: verdict repair off — overridden unset by the dash Decision API entry\n")
	} else {
		fmt.Printf("worker boot: verdict repair off — not configured in config\n")
	}
	// Q3→A: the armed layer's endpoint is probed once, here at boot and
	// nowhere else — no per-round staging gate (the repair contract is
	// fail-open, so a dead endpoint degrades rounds to the pre-repair
	// behavior instead of dooming them).
	probeVerdictRepairBoot()
	// The jailed agent selection travels the same channel: activities read
	// DAEDALUS_AGENT when building the ai-jail command line.
	if err := os.Setenv("DAEDALUS_AGENT", cfg.Agent); err != nil {
		return fmt.Errorf("set DAEDALUS_AGENT: %w", err)
	}
	// So does the concurrency cap: activities read
	// DAEDALUS_MAX_CONCURRENT_AGENT_RUNS when sizing the semaphore that
	// bounds concurrent jailed-agent rounds on this worker.
	if err := os.Setenv("DAEDALUS_MAX_CONCURRENT_AGENT_RUNS", strconv.Itoa(cfg.MaxConcurrentAgentRuns)); err != nil {
		return fmt.Errorf("set DAEDALUS_MAX_CONCURRENT_AGENT_RUNS: %w", err)
	}
	// Likewise the test-suite cap for the shared test queue's semaphore.
	if err := os.Setenv("DAEDALUS_MAX_CONCURRENT_TESTS", strconv.Itoa(cfg.MaxConcurrentTests)); err != nil {
		return fmt.Errorf("set DAEDALUS_MAX_CONCURRENT_TESTS: %w", err)
	}
	// Slim mode travels the same env channel: activities read DAEDALUS_SLIM
	// when building a jailed aider round's environment (weak/editor model
	// pinning). Like the concurrency var it is set here from the recorded
	// config; the unset branch matters as much as the set one — both vars
	// are in the daemon spawn scrub (config.AllWorkerEnvVars), so a stale
	// export in the invoking shell is dropped at spawn and the re-export
	// here (or the unset below) is the only channel a value returns on:
	// the daemon's own behavior stays config-driven. Foreground runs keep
	// the inherit semantics by design.
	if cfg.Slim.Enabled {
		if err := os.Setenv("DAEDALUS_SLIM", "1"); err != nil {
			return fmt.Errorf("set DAEDALUS_SLIM: %w", err)
		}
	} else if err := os.Unsetenv("DAEDALUS_SLIM"); err != nil {
		return fmt.Errorf("unset DAEDALUS_SLIM: %w", err)
	}
	// The slim parser seat rides the same channel: the parse-salvage
	// activity reads DAEDALUS_SLIM_PARSER_URL/KEY/MODEL when it
	// transcribes a no-delivery parse round's captured prose (slim.parser;
	// url/key fall back to provider's serving url/key, the model falls
	// back to DAEDALUS_SLIM_PARSER_MODEL as today). Set only when
	// configured — absent means the salvage layer never fires and a
	// no-delivery parse kill parks as before — and unset symmetrically
	// (both in the daemon spawn scrub, config.WorkerEnvVars), so a stale
	// shell export cannot arm a config that says nothing, on the foreground
	// path too.
	if cfg.Slim.Parser.URL != "" {
		if err := os.Setenv(config.SlimParserURLEnv, cfg.Slim.Parser.URL); err != nil {
			return fmt.Errorf("set %s: %w", config.SlimParserURLEnv, err)
		}
	} else if err := os.Unsetenv(config.SlimParserURLEnv); err != nil {
		return fmt.Errorf("unset %s: %w", config.SlimParserURLEnv, err)
	}
	if cfg.Slim.Parser.Key != "" {
		if err := os.Setenv(config.SlimParserKeyEnv, cfg.Slim.Parser.Key); err != nil {
			return fmt.Errorf("set %s: %w", config.SlimParserKeyEnv, err)
		}
	} else if err := os.Unsetenv(config.SlimParserKeyEnv); err != nil {
		return fmt.Errorf("unset %s: %w", config.SlimParserKeyEnv, err)
	}
	if cfg.Slim.Parser.Model != "" {
		if err := os.Setenv(config.SlimParserModelEnv, cfg.Slim.Parser.Model); err != nil {
			return fmt.Errorf("set %s: %w", config.SlimParserModelEnv, err)
		}
	} else if err := os.Unsetenv(config.SlimParserModelEnv); err != nil {
		return fmt.Errorf("unset %s: %w", config.SlimParserModelEnv, err)
	}
	// The slim planner stage rides the same channel: the jailed-round
	// builder resolves DAEDALUS_SLIM_PLANNER_* onto the plan and re-plan
	// rounds' env (plannerEnv — the slim.planner → serving chain; the
	// planner is its own role and its own conversation now, so this
	// export is what decides whether the configured planner model is
	// invoked at all). Set only when configured — absent means the
	// planner stage inherits the serving provider's values, exactly the
	// planner/coder collapse an unset export must not fake its way out of
	// — and unset symmetrically (both in the daemon spawn scrub,
	// config.ProviderEnvVars), so a stale shell export cannot retarget a
	// config that says nothing, on the foreground path too. The names
	// ride the literals, not the config constants — this package's export
	// sites name scrub-list members by literal value (the managed-wires
	// export's convention).
	if cfg.Slim.Planner.URL != "" {
		if err := os.Setenv("DAEDALUS_SLIM_PLANNER_BASE_URL", cfg.Slim.Planner.URL); err != nil {
			return fmt.Errorf("set %s: %w", config.SlimPlannerURLEnv, err)
		}
	} else if err := os.Unsetenv("DAEDALUS_SLIM_PLANNER_BASE_URL"); err != nil {
		return fmt.Errorf("unset %s: %w", config.SlimPlannerURLEnv, err)
	}
	if cfg.Slim.Planner.Key != "" {
		if err := os.Setenv("DAEDALUS_SLIM_PLANNER_API_KEY", cfg.Slim.Planner.Key); err != nil {
			return fmt.Errorf("set %s: %w", config.SlimPlannerKeyEnv, err)
		}
	} else if err := os.Unsetenv("DAEDALUS_SLIM_PLANNER_API_KEY"); err != nil {
		return fmt.Errorf("unset %s: %w", config.SlimPlannerKeyEnv, err)
	}
	if cfg.Slim.Planner.Model != "" {
		if err := os.Setenv("DAEDALUS_SLIM_PLANNER_MODEL", cfg.Slim.Planner.Model); err != nil {
			return fmt.Errorf("set %s: %w", config.SlimPlannerModelEnv, err)
		}
	} else if err := os.Unsetenv("DAEDALUS_SLIM_PLANNER_MODEL"); err != nil {
		return fmt.Errorf("unset %s: %w", config.SlimPlannerModelEnv, err)
	}
	// The slim sampler knobs install as typed worker state, not an env
	// channel: the jailed-round builder renders this resolved set — the
	// slim defaults under the config's own per-knob overrides, armed by
	// slim.enabled alone (a disabled section resolves to the zero value, so
	// a non-slim worker stages no flags) — as repeatable `--sampler k=v`
	// flags on fresh `hands round` command lines. Installed here ahead of
	// activity registration like the cot-progress client below; a worker
	// restart is what picks up a config change, and no stale shell export
	// can speak for this state because nothing reads one.
	activities.SetSlimSampler(cfg.Slim.ResolvedSampler())
	// The metrics relay (config metrics.enabled): the worker's rounds stage
	// their provider calls onto the host metrics daemon's relay
	// (internal/metricsrelay), which keeps the usage ledger the `daedalus
	// metrics` surface reads. Two things happen here: the relay roots are
	// exported on the env channel (per-round staging in activities reads
	// them; symmetric unset plus the daemon-spawn scrub
	// (config.AllWorkerEnvVars) keep a stale export from staging a
	// metrics-disabled worker), and this worker's
	// upstream mapping — base URLs and real API keys per wire, the same
	// values AgentEnv exported above — is registered with the daemon and
	// refreshed on a heartbeat well inside the registration TTL. workerStart
	// gated on the relay already; the probe here covers a bare `worker
	// foreground` too, so a metrics-enabled start fails the same way on
	// either path.
	var metricsRoot, metricsToken string
	if cfg.MetricsEnabled() {
		if err := metricsGateCheck(cfg); err != nil {
			return err
		}
		metricsRoot = fmt.Sprintf("http://127.0.0.1:%d", cfg.Metrics.RelayPort)
		// One mint per process: boot and every heartbeat present the same
		// secret, so a heartbeat refreshes the live registration instead of
		// colliding with it — a fresh mint per call would be refused, the
		// registration would lapse at the TTL, and the post-lapse re-mint
		// would rotate the secret out from under rounds staged before it.
		metricsToken = metricsrelay.NewToken()
		if metricsToken == "" {
			return fmt.Errorf("mint %s: crypto/rand failed", config.MetricsRelayTokenEnv)
		}
	}
	if metricsRoot != "" {
		if err := os.Setenv(config.MetricsRelayAnthropicEnv, metricsRoot); err != nil {
			return fmt.Errorf("set %s: %w", config.MetricsRelayAnthropicEnv, err)
		}
		if err := os.Setenv(config.MetricsRelayOpenAIEnv, metricsRoot); err != nil {
			return fmt.Errorf("set %s: %w", config.MetricsRelayOpenAIEnv, err)
		}
		// The OTLP endpoint rides its own var, staged whenever metrics is
		// on — one the override paths never strip: an otel-staged round
		// dials the daemon directly and needs no relay URL, so fallback
		// and override rounds keep telemetry coverage (see the var's
		// config comment). Per-round selection — a capable claude/codex
		// takes the agent-native path, everything else the relay — reads
		// this var's presence.
		if err := os.Setenv(config.MetricsOtelEndpointEnv, metricsRoot+"/v1/metrics"); err != nil {
			return fmt.Errorf("set %s: %w", config.MetricsOtelEndpointEnv, err)
		}
		// The managed key pool's enrollment (config managed_key on the
		// serving sections): the per-round staging reads this wire list to
		// point the enrolled wires' rounds at the relay path and install
		// the synthetic attribution key even into an empty credential slot
		// — a managed wire registers no local real key, and the relay
		// refuses an unkeyed managed round rather than spend a pool
		// credential ungated. Exported only when metrics is on and at
		// least one wire enrolls; absent means no wire is managed and
		// staging behaves exactly as before. Unset symmetrically (and
		// covered by the daemon-spawn scrub via config.ProviderEnvVars) so
		// a stale export can never enroll a config that says nothing. The
		// name is the literal, not the config constant: config's
		// ManagedWiresEnv mirrors it — this package's export sites name
		// scrub-list members by literal value.
		wires := managedWireList(cfg)
		if len(wires) > 0 {
			if err := os.Setenv("DAEDALUS_MANAGED_WIRES", strings.Join(wires, ",")); err != nil {
				return fmt.Errorf("set %s: %w", config.ManagedWiresEnv, err)
			}
		} else if err := os.Unsetenv(config.ManagedWiresEnv); err != nil {
			return fmt.Errorf("unset %s: %w", config.ManagedWiresEnv, err)
		}
		// Q6: on a managed deployment the dash pool owns reviewer routing
		// — config.yaml's provider.reviewer url/key loads fine but never
		// takes effect on the managed wire. The boot omits the url/key
		// exports (AgentEnv set them above; the _MODEL export rides — a
		// model-only override keeps the relay path, and the round-staged
		// model matches reviewer entries' models) and alerts loudly,
		// naming the shadowed config and the reviewer-pool state.
		// ponytail: the enrolled-reviewer count needs a store read only
		// the daemon holds; the alert names the fallback rule conditionally
		// instead of querying /keys, which could stall the boot on a down
		// relay.
		if len(wires) > 0 && cfg.Provider != nil &&
			(cfg.Provider.Reviewer.URL != "" || cfg.Provider.Reviewer.Key != "") {
			fmt.Printf("worker boot: ALERT — config sets provider.reviewer.url/key but the managed key pool owns reviewer routing on wires %s: DAEDALUS_PROVIDER_REVIEWER_BASE_URL/_API_KEY are omitted from this worker's env and the config values are shadowed (reviewer rounds ride reviewer keys enrolled in the dash pool; with none enrolled, dev-class keys serve review rounds)\n",
				strings.Join(wires, ","))
			for _, name := range []string{config.ProviderReviewerURLEnv, config.ProviderReviewerKeyEnv} {
				if err := os.Unsetenv(name); err != nil {
					return fmt.Errorf("unset %s: %w", name, err)
				}
			}
		}
		// Boot retries a name conflict instead of exiting: a restart inside
		// the registration TTL hits the relay's refusal while the dead
		// process's entry lingers, and the retry budget outlives that window
		// (metricsRegisterBootRetry). A failed boot registration is otherwise
		// fatal here, the wedge the restart-TTL incident rode.
		//
		// The window must stay interruptible and visible. The marker
		// publishes the budget for `worker status`, which otherwise reports
		// the delayed boot as a bare "running" (spawned shape) or a false
		// "not running" (supervised shape, whose pid file is written after
		// this very block). And the retry runs beside the signal channels:
		// the forwarder armed at the top closes interrupt on SIGINT/SIGTERM,
		// and this select abandons the retry the moment it does, so a signal
		// during the window honors its intent — a drain restart re-execs at
		// once, a stop exits cleanly with the pid file cleared — instead of
		// dying unlogged or trapping the stop inside the loop past
		// workerStop's 30s wait. The abandoned goroutine's remaining
		// attempts die with the process; the one race it can lose — a
		// last-gasp registration landing after the shutdown dereg — leaves
		// exactly the ghost the boot retry belt exists to absorb.
		bootFile := bootMarkerPath(cfg.WorkerName())
		publishBootMarker(bootFile, time.Now().Add(metricsRegistrationRetryWait))
		defer os.Remove(bootFile)
		bootReg := make(chan error, 1)
		go func() { bootReg <- metricsRegisterBootRetry(cfg, metricsRoot, metricsToken) }()
		select {
		case err := <-bootReg:
			if err != nil {
				return fmt.Errorf("register with the metrics relay: %w", err)
			}
		case <-interrupt:
			os.Remove(bootFile)
			if restartPending.Load() {
				return restartSelf(cfg.WorkerName())
			}
			// A stop during the boot: hand back a registration the
			// abandoned attempt may already have landed (idempotent when it
			// has not), then exit clean — the dispatch's removeOwnPidFile
			// clears the spawned pid file, and a clean exit keeps the
			// supervised unit's Restart=on-failure hands off. The line is
			// the point: the old death here was invisible in the log.
			fmt.Printf("worker boot: stopped by signal during the boot registration — exiting\n")
			if err := metricsDeregister(metricsRoot, cfg.WorkerName(), metricsToken); err != nil {
				fmt.Printf("metrics relay: deregister: %v\n", err)
			}
			return nil
		}
		os.Remove(bootFile)
		stopReg := make(chan struct{})
		defer close(stopReg)
		go func() {
			ticker := time.NewTicker(metricsHeartbeatInterval)
			defer ticker.Stop()
			for {
				select {
				case <-stopReg:
					return
				case <-ticker.C:
					// A failed refresh only ages the registration toward its
					// TTL; the next tick retries, so log and continue.
					if err := metricsRegister(cfg, metricsRoot, metricsToken); err != nil {
						fmt.Printf("metrics relay: registration refresh failed: %v\n", err)
					}
				}
			}
		}()
	} else {
		for _, name := range []string{config.MetricsRelayAnthropicEnv, config.MetricsRelayOpenAIEnv, config.MetricsRelayTokenEnv, config.MetricsOtelEndpointEnv, config.ManagedWiresEnv} {
			if err := os.Unsetenv(name); err != nil {
				return fmt.Errorf("unset %s: %w", name, err)
			}
		}
	}
	// The worker's provider relay: a loopback reverse proxy between jailed
	// rounds and the openai channel's upstream (internal/toolrelay). It
	// starts whenever an openai channel resolves — the provider section's
	// url when its type is openai, else the legacy openai section's —
	// because its request-side hygiene (the oversized tool-result cap and
	// the empty-assistant sanitize) is default-on for every round it
	// serves: marker-filling a reasoning-only empty assistant turn is the
	// only client-side lever against a strict provider's message
	// validation, and opencode has none of its own. On top of the hygiene
	// it carries two optional jobs — never both required at once: lifting
	// pi's text-encoded tool calls into the native tool_calls wire (slim
	// enabled with a parser model), or pacing the upstream's completions
	// traffic to max_requests_per_minute (a request-counted API tier; the
	// window is shared by agent and reviewer rounds alike, the accounting
	// the tier actually enforces). Without an openai-channel upstream the
	// relay never starts and the env var below stays unset, byte-identical
	// to the pre-relay behavior. The staged URL (relay address plus the
	// upstream's path prefix) travels the env channel like every other
	// knob; unset symmetrically, and scrubbed from the daemon spawn via
	// config.AllWorkerEnvVars, so a stale export can never point a new worker's
	// rounds at a dead relay.
	var relayURL string
	_, open := cfg.ProviderChannels()
	if open.URL != "" {
		// With metrics on, the relay forwards into the metrics relay's
		// staged openai path — pi → relay → metrics relay → upstream —
		// so the round's calls land in the ledger attributed to the
		// round: the synthetic attribution key rides through both relays
		// untouched.
		upstream := open.URL
		if metricsRoot != "" {
			if staged := metricsrelay.StagedBase(metricsRoot, cfg.WorkerName(), metricsrelay.WireOpenAI, open.URL); staged != "" {
				upstream = staged
			}
		}
		r, err := toolrelay.Start(upstream, cfg.Slim.Parser.URL, cfg.Slim.Parser.Key, cfg.Slim.Parser.Model, cfg.MaxRequestsPerMinute)
		if err != nil {
			return fmt.Errorf("start tool relay: %w", err)
		}
		defer r.Close()
		relayURL = r.URL()
	}
	if relayURL != "" {
		if err := os.Setenv(config.ToolRelayURLEnv, relayURL); err != nil {
			return fmt.Errorf("set %s: %w", config.ToolRelayURLEnv, err)
		}
	} else if err := os.Unsetenv(config.ToolRelayURLEnv); err != nil {
		return fmt.Errorf("unset %s: %w", config.ToolRelayURLEnv, err)
	}
	// The thinking toggle: only an explicit thinking: false is exported
	// (as DAEDALUS_THINKING=off, the agent-lever thinking signal —
	// translated per agent to pi/aider/claude's own off lever); unset or
	// true means no agent gets any thinking signal and each follows its
	// own default. The wire-level per-role signals below
	// (DAEDALUS_OPENAI_THINKING, from the provider section's
	// disable_thinking) are the staged-onto-
	// the-request counterpart. Unset symmetrically, for the same
	// stale-export reason as DAEDALUS_SLIM above.
	if cfg.ThinkingDisabled() {
		if err := os.Setenv("DAEDALUS_THINKING", "off"); err != nil {
			return fmt.Errorf("set DAEDALUS_THINKING: %w", err)
		}
	} else if err := os.Unsetenv("DAEDALUS_THINKING"); err != nil {
		return fmt.Errorf("unset DAEDALUS_THINKING: %w", err)
	}
	// The wire-level thinking toggles, one per role (literal Setenv sites
	// for the same pinned-scan reason as DAEDALUS_REVIEWER_MODEL above):
	// only an explicit disable_thinking: true is exported, as "off" —
	// unset means that role's rounds send no thinking signal and the
	// backend's own default stands. The openai-side value reads the
	// projected openai channel (ProviderChannels), not cfg.OpenAI, so a
	// provider-typed section's knob governs. The jailed-round builder
	// resolves the per-role value into the round env
	// (DAEDALUS_WIRE_THINKING), the var the pi and aider stagings read.
	// Unset symmetrically like DAEDALUS_THINKING above.
	if open.DisableThinking {
		if err := os.Setenv("DAEDALUS_OPENAI_THINKING", "off"); err != nil {
			return fmt.Errorf("set DAEDALUS_OPENAI_THINKING: %w", err)
		}
	} else if err := os.Unsetenv("DAEDALUS_OPENAI_THINKING"); err != nil {
		return fmt.Errorf("unset DAEDALUS_OPENAI_THINKING: %w", err)
	}
	// The per-role provider overrides (the dev section, plus the
	// reviewer endpoint chain resolved per round) ride the same env-only
	// channel, one loop for the whole family — a literal site per var would
	// only restate config.RoleOverrideEnvVars. Every var is exported only
	// when its field is set (the unset case is as load-bearing as the set
	// one: absent means that role's rounds resolve down the fallback chain
	// — reviewer → serving — exactly as before), and unset symmetrically
	// with the rest of the scrub set, so a stale shell export
	// can never retarget a config that says nothing. The jailed-round
	// builder resolves per round (activities.reviewerEnv / devEnv /
	// wireThinkingEnv).
	exported := make(map[string]bool)
	for _, kv := range cfg.RoleOverrideEnv() {
		key, value, ok := strings.Cut(kv, "=")
		if !ok {
			return fmt.Errorf("role override export %q: malformed key=value", kv)
		}
		if err := os.Setenv(key, value); err != nil {
			return fmt.Errorf("set %s: %w", key, err)
		}
		exported[key] = true
	}
	for _, name := range config.RoleOverrideEnvVars() {
		if exported[name] {
			continue
		}
		if err := os.Unsetenv(name); err != nil {
			return fmt.Errorf("unset %s: %w", name, err)
		}
	}
	// The streaming toggle: exported (as DAEDALUS_STREAM=on/off) only when
	// explicitly set — absent means every agent follows its own streaming
	// default. The jailed-round builder translates the value per agent
	// (aider --stream/--no-stream). Unset symmetrically, for the same
	// stale-export reason as DAEDALUS_THINKING above.
	if v, ok := cfg.StreamSetting(); ok {
		if err := os.Setenv("DAEDALUS_STREAM", v); err != nil {
			return fmt.Errorf("set DAEDALUS_STREAM: %w", err)
		}
	} else if err := os.Unsetenv("DAEDALUS_STREAM"); err != nil {
		return fmt.Errorf("unset DAEDALUS_STREAM: %w", err)
	}
	// The out-of-scope-bug filing toggle: DAEDALUS_BUG_DIR (the effective
	// bug_filing.dir, default applied) is exported only when filing is
	// enabled — absent means off, and the absence is load-bearing, like
	// DAEDALUS_THINKING's only-off export above. Unset symmetrically (and
	// scrubbed from the daemon spawn via config.AllWorkerEnvVars) so a stale export
	// in the invoking shell can never re-enable filing for a config that
	// says off. The prompt-render sites read it in the worker process. Like
	// DAEDALUS_SLIM and DAEDALUS_WORKER_NAME it passes through to jailed
	// rounds wholesale via os.Environ() — benign on exactly those rounds,
	// since it is exported only when the round's prompt already instructs
	// filing into that folder; the off case is the one that must stay clean,
	// and the symmetric unset plus the scrub above keep it that way.
	if dir := cfg.BugFilingDir(); dir != "" {
		if err := os.Setenv(config.BugDirEnv, dir); err != nil {
			return fmt.Errorf("set %s: %w", config.BugDirEnv, err)
		}
	} else if err := os.Unsetenv(config.BugDirEnv); err != nil {
		return fmt.Errorf("unset %s: %w", config.BugDirEnv, err)
	}
	// The host mirror dirs (config bug_filing.mirror / test_output.mirror,
	// resolved through config.ResolveMirror): each section's worker copies
	// its filed files there after the round that wrote them. Exported only
	// when the section is enabled and a mirror configured — absent means
	// off, the same load-bearing absence as DAEDALUS_BUG_DIR, with the
	// same symmetric unset and daemon-spawn scrub (config.AllWorkerEnvVars). They
	// travel worker env, not pipeline input, because a mirror is a host
	// path: a shared test queue may run a suite on a foreign deployment's
	// worker, and each deployment mirrors onto its own host.
	bugMirror := ""
	if dir := cfg.BugFilingDir(); dir != "" && cfg.BugFiling.Mirror != "" {
		m, err := config.ResolveMirror("bug_filing mirror", cfg.BugFiling.Mirror)
		if err != nil {
			return fmt.Errorf("resolve bug_filing.mirror: %w", err)
		}
		bugMirror = m
	}
	if bugMirror != "" {
		if err := os.Setenv(config.BugMirrorEnv, bugMirror); err != nil {
			return fmt.Errorf("set %s: %w", config.BugMirrorEnv, err)
		}
	} else if err := os.Unsetenv(config.BugMirrorEnv); err != nil {
		return fmt.Errorf("unset %s: %w", config.BugMirrorEnv, err)
	}
	testMirror := ""
	if dir := cfg.TestOutputDir(); dir != "" && cfg.TestOutput.Mirror != "" {
		m, err := config.ResolveMirror("test_output mirror", cfg.TestOutput.Mirror)
		if err != nil {
			return fmt.Errorf("resolve test_output.mirror: %w", err)
		}
		testMirror = m
	}
	if testMirror != "" {
		if err := os.Setenv(config.TestOutputMirrorEnv, testMirror); err != nil {
			return fmt.Errorf("set %s: %w", config.TestOutputMirrorEnv, err)
		}
	} else if err := os.Unsetenv(config.TestOutputMirrorEnv); err != nil {
		return fmt.Errorf("unset %s: %w", config.TestOutputMirrorEnv, err)
	}
	// The jailed ai-memory option (config ai_memory): the resolved host
	// state dir (AIMemoryStateDir — ai_memory.state_dir, or the
	// ~/.ai-memory default) is exported only when the section is enabled —
	// absent means the option is off and the jailed-round builder mounts
	// nothing, the same load-bearing absence as DAEDALUS_BUG_MIRROR, with
	// the same symmetric unset and daemon-spawn scrub
	// (config.AllWorkerEnvVars) so a stale shell export cannot arm a
	// config that says off. The jailed-round builder resolves the
	// ai-memory command itself per round (activities aiMemoryJailMounts);
	// only the state dir needs the config-resolved value, and it is a host
	// path, so it rides worker env like the mirrors.
	stateDir, err := cfg.AIMemoryStateDir()
	if err != nil {
		return fmt.Errorf("resolve ai_memory.state_dir: %w", err)
	}
	if stateDir != "" {
		if err := os.Setenv(config.AIMemoryStateEnv, stateDir); err != nil {
			return fmt.Errorf("set %s: %w", config.AIMemoryStateEnv, err)
		}
	} else if err := os.Unsetenv(config.AIMemoryStateEnv); err != nil {
		return fmt.Errorf("unset %s: %w", config.AIMemoryStateEnv, err)
	}
	// The jailed codex rounds' MCP forwards: the loopback ports the codex
	// config declares for its [mcp_servers.*] servers, resolved HERE —
	// once per worker process, through activities.CodexMCPPorts — and
	// exported comma-separated for the jailed-round builder
	// (activities codexMCPPortsFromEnv). The resolution must not happen per
	// round: the config file the ports are read from is mounted read-write
	// into every jailed codex round (activities codexJailMounts, for auth
	// and session tracking), so a per-round derivation would let one
	// compromised round arm its own host-loopback forwards for every later
	// round — durably, the file outliving the run — by writing one url
	// line into it; resolved at worker start, the set is worker state a
	// round cannot mutate. Exported only when the derivation yields ports
	// — absent means no forwards, the same load-bearing absence as
	// DAEDALUS_AI_MEMORY_STATE, with the same symmetric unset and
	// daemon-spawn scrub (config.AllWorkerEnvVars) so a stale shell export
	// cannot arm forwards the resolution did not name. A resolution
	// failure fails the worker before it ever launches a round: a codex
	// round whose MCP servers would die silently is the gap the forwarding
	// exists to close.
	codexPorts, err := activities.CodexMCPPorts()
	if err != nil {
		return fmt.Errorf("resolve codex MCP ports: %w", err)
	}
	if len(codexPorts) > 0 {
		parts := make([]string, len(codexPorts))
		for i, p := range codexPorts {
			parts[i] = strconv.Itoa(p)
		}
		if err := os.Setenv(config.CodexMCPPortsEnv, strings.Join(parts, ",")); err != nil {
			return fmt.Errorf("set %s: %w", config.CodexMCPPortsEnv, err)
		}
	} else if err := os.Unsetenv(config.CodexMCPPortsEnv); err != nil {
		return fmt.Errorf("unset %s: %w", config.CodexMCPPortsEnv, err)
	}
	// The worker's name is stamped into every round's captured Usage (so
	// `daedalus worker report` aggregates per worker) and keys the status
	// file published below.
	if err := os.Setenv("DAEDALUS_WORKER_NAME", cfg.WorkerName()); err != nil {
		return fmt.Errorf("set DAEDALUS_WORKER_NAME: %w", err)
	}

	if err := activities.PreflightWorktreeRoot(cfg.Temporal.TaskQueue); err != nil {
		return fmt.Errorf("worktree preflight: %w", err)
	}

	// A supervisor-run worker (the systemd unit sets the daemon marker) owns
	// its pid file itself: the marker's exit cleanup (the dispatch's
	// removeOwnPidFile) then works as in the spawned-daemon case, and the
	// CLI's pid-file gates see the supervised worker exactly as a spawned
	// one — `worker start` refuses a double start, `worker stop`/`restart`
	// address it, `worker status` lists it. A plain manual `worker
	// foreground` (no marker) stays pid-file-invisible, as it has always
	// been. The marker also arms the SIGHUP drain restart, so `worker
	// restart` on a supervised worker re-execs in place — invisible to
	// systemd, which only ever sees its ExecStart process exit. The
	// lifecycle contract: the unit owns crashes and boots
	// (Restart=on-failure); the CLI owns stop and restart through the same
	// signals it has always used; a clean SIGTERM drain exits 0 and
	// Restart=on-failure leaves a clean exit alone.
	if os.Getenv(daemonEnv) == "1" {
		pidFile, _, _ := daemonPaths(cfg.WorkerName())
		if err := os.MkdirAll(daemonDir, 0o755); err != nil {
			return fmt.Errorf("create %s: %w", daemonDir, err)
		}
		if err := os.WriteFile(pidFile, []byte(strconv.Itoa(os.Getpid())), 0o644); err != nil {
			return fmt.Errorf("write pid file %s: %w", pidFile, err)
		}
		defer removeOwnPidFile(pidFile)
	}

	c, err := newClient(cfg)
	if err != nil {
		return err
	}
	defer c.Close()

	// The jailed rounds' cot-progress signals dial this same client — the
	// single-dial shape the dependency probe shares. Installed once before
	// any activity can register, so a mid-round transcript advance reaches
	// the run workflow without a second dial.
	activities.SetCotProgressClient(c)

	// The worker registers its own search attributes before any poller
	// comes up: the runs it is about to serve upsert them, and an
	// unregistered attribute fails every workflow task with
	// BadSearchAttributes forever. Idempotent operator call — a second
	// boot (or a sibling worker's) is a quiet no-op; a registered-with-
	// another-type conflict fails the boot.
	if err := workflows.RegisterSearchAttributes(context.Background(), c); err != nil {
		return fmt.Errorf("search attribute registration: %w", err)
	}

	// Each poller gets the same graceful-drain window so a SIGTERM (worker
	// stop or restart) waits for in-flight activities to report their
	// outcome before the SDK cancels anything. Activities give their child
	// processes the first activities.ShutdownDrainGrace of the window to
	// end on their own and then fail cleanly, so the drain always fits —
	// and it matches workerStop's 30s CLI wait, which must not outlive it.
	// Without this bound the SDK's default (0s) makes Stop return without
	// waiting at all: the process exits mid-round, the jailed agent dies
	// unreported, and Temporal holds a ghost attempt no worker will ever
	// serve — the wedge that hung daedalus-issue-status-all.
	opts := worker.Options{WorkerStopTimeout: workerStopGrace}
	var workers []worker.Worker
	if wantsPipelineWorker(workerType) {
		w := worker.New(c, cfg.Temporal.TaskQueue, opts)
		// Each flow registers under its unwrapped function's own type name
		// (WorkflowTypeName), wrapped so a parked run completes green
		// (workflows.CompleteGreen) — the name keeps every past run's
		// history and every start (by the same name) in agreement.
		for _, spec := range workflowRegistry {
			w.RegisterWorkflowWithOptions(workflows.CompleteGreen(spec.Fn),
				workflow.RegisterOptions{Name: workflows.WorkflowTypeName(spec.Fn)})
		}
		w.RegisterActivity(activities.CreateWorktreeActivity)
		w.RegisterActivity(activities.RunJailedAgentActivity)
		// Legacy spelling for the rename: replay matches a scheduled
		// activity task to its recorded history event by type name, and
		// two history classes permanently hold the old spelling — the
		// histories recorded before the rename, and the rename-era
		// histories whose marker rides a schedule the era's registration
		// rewired to the legacy name (jailedAgentActivity maps marker 1
		// back to it). A run that sleeps across the worker upgrade would
		// otherwise wedge on its next round with a nondeterminism failure.
		// The legacy name carries its own wrapper function
		// (RunJailedClaudeActivity), never an alias registration of the
		// renamed function: the SDK rewrites dispatch names through a map
		// keyed on the registered function's own name — by-name schedules
		// included — so aliasing the renamed function would put the legacy
		// spelling on the wire whatever the schedule side picks
		// (jailedAgentActivity's version gate in the workflows package).
		// The wrapper keys that rewrite on the legacy name, the gate's
		// decision reaches the wire verbatim, and both legacy-holding
		// eras still resolve to the same implementation.
		w.RegisterActivity(activities.RunJailedClaudeActivity)
		w.RegisterActivity(activities.RunJailedReviewerActivity)
		w.RegisterActivity(activities.RelayPoolLivenessActivity)
		w.RegisterActivity(activities.DiffDigestActivity)
		w.RegisterActivity(activities.RunNativeTestsActivity)
		w.RegisterActivity(activities.ResolveTestCommandActivity)
		w.RegisterActivity(activities.RunSelfTestActivity)
		w.RegisterActivity(activities.FinalizeWorktreeActivity)
		w.RegisterActivity(activities.CleanupWorktreeActivity)
		w.RegisterActivity(activities.VerifyWriteScopeActivity)
		w.RegisterActivity(activities.ReproFirstGateActivity)
		w.RegisterActivity(activities.SlimParseSalvageActivity)
		// The dependency probe is a closure over this daemon's client (c is
		// dialed above, before registration) — no second dial, no env
		// channel. Its name is pinned as a string on both ends. The
		// dependent-release poke shares the closure shape and the client.
		w.RegisterActivityWithOptions(activities.NewCheckDependencyActivity(c),
			activity.RegisterOptions{Name: activities.CheckDependencyActivityName})
		w.RegisterActivityWithOptions(activities.NewNotifyDependentsActivity(c),
			activity.RegisterOptions{Name: activities.NotifyDependentsActivityName})
		workers = append(workers, w)
	}

	// The test worker serves this deployment's suite queue: it runs only
	// the suite activities — dumb command runners needing no provider
	// environment — so this deployment's suites share one queue and one
	// max_concurrent_tests budget, whatever workers created them. The
	// repro-first gate belongs here too: it runs the suite command in a
	// throwaway base checkout. With shared_test_queue off, the queue is
	// this deployment's own derived "<queue>-test": its suites are then
	// schedulable only by workers started from this config, so restarting
	// this deployment's daemon is sufficient to change which binary
	// executes them (a stale worker of any other deployment can no longer
	// pick them up). With sharing on — the default — it is the Temporal-
	// wide "test" queue, preserving fleet-wide suite borrowing.
	if wantsTestWorker(workerType) {
		suiteQueue := config.ReservedTestTaskQueue
		if !cfg.SharesTestQueue() {
			suiteQueue = config.TestQueueFor(cfg.Temporal.TaskQueue)
		}
		tw := worker.New(c, suiteQueue, opts)
		tw.RegisterActivity(activities.RunTestSuiteActivity)
		tw.RegisterActivity(activities.ReproFirstGateActivity)
		workers = append(workers, tw)
	}

	// Publish slot occupancy next to the pid file for `daedalus worker report`.
	stopPublish := make(chan struct{})
	defer close(stopPublish)
	go publishWorkerStatus(cfg.WorkerName(), cfg.Temporal.TaskQueue, stopPublish)

	// The worker log is opened in append mode by workerStart, so this start
	// record — timestamped, versioned — separates restarts in one file and
	// says which build served each stretch. The line carries the binary's
	// VCS build stamp (commit and build time, when built inside a
	// checkout), so the log names the exact code this daemon serves — a
	// stale daemon is visible next to what `daedalus version` prints,
	// without archaeology.
	build := ""
	if commit := version.Commit(); commit != "" {
		build = fmt.Sprintf(" (build %s at %s)", shortCommit(commit), version.BuildTime())
	}
	fmt.Printf("daedalus worker %s starting %s on task queue %q (temporal %s, UI %s)%s\n",
		version.String(), time.Now().Format(time.RFC3339),
		cfg.Temporal.TaskQueue, cfg.Temporal.Host, cfg.UIURL(), build)
	errs := make(chan error, len(workers))
	for _, wk := range workers {
		go func(w worker.Worker) { err := w.Run(interrupt); halt(); errs <- err }(wk)
	}
	joined := make([]error, 0, len(workers))
	for range workers {
		joined = append(joined, <-errs)
	}
	// Restart intent wins over returning: every poller has joined, every
	// in-flight activity outcome is reported — the worker is idle, and the
	// re-exec brings it back on the (possibly just re-recorded) config,
	// same pid, same log. Only an Exec failure adds to the joined errors.
	if restartPending.Load() {
		if err := restartSelf(cfg.WorkerName()); err != nil {
			return errors.Join(append(joined, err)...)
		}
	}
	// The stop path's registration handoff — reached only when the daemon
	// is exiting for good, since the restart above exec'd away with its own
	// dereg inside restartSelf. Hand the relay the token so the next boot
	// of this name registers on its first attempt instead of waiting out
	// this process's ghost (the 409 delayed boot). Best-effort: a failed
	// dereg leaves the ghost for the boot retry belt
	// (metricsRegisterBootRetry), the documented recovery.
	if metricsRoot != "" {
		if err := metricsDeregister(metricsRoot, cfg.WorkerName(), metricsToken); err != nil {
			fmt.Printf("metrics relay: deregister: %v\n", err)
		}
	}
	return errors.Join(joined...)
}

// restartSelf re-executes this binary as a fresh daemon from the worker's
// config record (restartArgv) — the second half of the drain restart,
// reached only after every poller has joined. Same pid (exec replaces the
// image in place), so the pid file stays valid; stdin/stdout/stderr still
// point at the daemon log, so the new start's banner continues the same
// file. The environment is scrubbed of every worker-exported variable
// (envWithoutWorkerVars, the spawnDaemon shape) with the daemon marker
// re-appended: this process's own environ carries the previous config's
// re-exports, and a plain passthrough would let any value the fresh
// config stops exporting — a rotated-out key, a retracted fallback —
// survive the exec and keep serving rounds from stale memory, exactly
// what the spawn-time scrub exists to prevent. The defers above (client
// close, relay and status goroutines) do not run — exec never returns on
// success — and need not: the drains they guard have completed, and the
// kernel closes what is left. The one deferred cleanup that must happen
// before the image is replaced is the metrics registration handoff: exec
// would leave the registration ghosting for a full TTL and delay this
// same worker's next boot (the 409 delayed boot), so the token goes back
// synchronously first. Root and token ride the worker's own environment
// (set at the boot registration); absent either — metrics off, or a boot
// that never registered — there is nothing to deregister. Best-effort: a
// failed dereg leaves the ghost for the boot retry belt
// (metricsRegisterBootRetry), the documented recovery.
func restartSelf(name string) error {
	self, err := os.Executable()
	if err != nil {
		return fmt.Errorf("resolve executable: %w", err)
	}
	argv := restartArgv(self, name)
	fmt.Printf("drain restart: re-executing %q\n", strings.Join(argv[1:], " "))
	if err := metricsDeregister(os.Getenv(config.MetricsRelayAnthropicEnv), name, os.Getenv(config.MetricsRelayTokenEnv)); err != nil {
		fmt.Printf("metrics relay: deregister: %v\n", err)
	}
	return syscall.Exec(self, argv, append(envWithoutWorkerVars(os.Environ()), daemonEnv+"=1"))
}

// restartArgv builds the re-exec argv from the worker's config record —
// the config path and run type the scheduling `worker restart` just wrote,
// not this process's original invocation (config is re-read at startup, so
// both a CLI re-record and a hand edit take effect). A worker with no
// readable record — started before records existed — re-execs as what it
// is: its own invocation.
func restartArgv(self, name string) []string {
	path, typ := readConfigRecord(name)
	if path == "" {
		return append([]string{self}, os.Args[1:]...)
	}
	argv := []string{self, "worker", "foreground", "-c", path}
	if typ != "" {
		argv = append(argv, "-t", typ)
	}
	return argv
}

// statusPublishInterval is how often the worker rewrites its status file.
const statusPublishInterval = 5 * time.Second

// workerStatus is the JSON document published to worker-<name>.status: the
// worker's live slot state (activities.SlotStats) plus its pid, update
// time, daemon start time, and the build stamp of the binary it is
// executing (version plus the VCS commit and build time), so a reader
// (`daedalus worker report`, `daedalus worker status`) can spot a stale
// file left
// by a crashed worker and one running a build older than the CLI — the
// started-vs-build pair makes a stale daemon visible without archaeology.
type workerStatus struct {
	PID           int       `json:"pid"`
	Updated       time.Time `json:"updated"`
	Version       string    `json:"version,omitempty"`
	Commit        string    `json:"commit,omitempty"`
	BuildTime     string    `json:"build_time,omitempty"`
	Started       time.Time `json:"started,omitempty"`
	TaskQueue     string    `json:"task_queue"`
	SlotsBusy     int       `json:"slots_busy"`
	SlotsTotal    int       `json:"slots_total"`
	RoundsWaiting int       `json:"rounds_waiting"`
}

// bootMarkerPath is the boot marker's file, beside the pid and status
// files: worker-<name>.booting while the worker is inside the boot
// registration's retry window (the delayed boot). Deliberately not the
// status file itself: the status file's first publish is the run path's
// readiness signal (ensureWorkerActive — "up" means about to poll), and a
// document published during the retry window would lie to it.
func bootMarkerPath(name string) string {
	return filepath.Join(daemonDir, "worker-"+name+".booting")
}

// workerBootState is the boot marker's document: the mid-boot process's
// pid and the time its registration retry budget
// (metricsRegistrationRetryWait) lapses. The deadline doubles as the
// marker's freshness — past it the boot either resolved (the file was
// removed) or the process is gone — so a marker left by a crash expires
// itself instead of showing a booting worker that is not there.
type workerBootState struct {
	PID      int       `json:"pid"`
	Deadline time.Time `json:"deadline"`
}

// publishBootMarker writes the boot marker best-effort, write-then-rename
// like the status publisher: a failed write only costs `worker status`'s
// booting state, never the boot itself.
func publishBootMarker(path string, deadline time.Time) {
	if err := os.MkdirAll(daemonDir, 0o755); err != nil {
		return
	}
	data, err := json.Marshal(workerBootState{PID: os.Getpid(), Deadline: deadline.UTC()})
	if err != nil {
		return
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return
	}
	_ = os.Rename(tmp, path)
}

// publishWorkerStatus rewrites the worker's status file every
// statusPublishInterval (and once up front) until stop closes. Best-effort:
// a failed write only ages the file toward its staleness bound, never
// blocks the daemon.
func publishWorkerStatus(name, taskQueue string, stop <-chan struct{}) {
	if err := os.MkdirAll(daemonDir, 0o755); err != nil {
		return
	}
	statusFile := filepath.Join(daemonDir, "worker-"+name+".status")
	// Constant per process: the binary's build stamp and the daemon's
	// start time (this publisher boots with the daemon, just before the
	// pollers run).
	commit, buildTime, started := version.Commit(), version.BuildTime(), time.Now().UTC()
	write := func() {
		busy, total, waiting := activities.SlotStats()
		data, err := json.Marshal(workerStatus{
			PID:           os.Getpid(),
			Updated:       time.Now().UTC(),
			Version:       version.String(),
			Commit:        commit,
			BuildTime:     buildTime,
			Started:       started,
			TaskQueue:     taskQueue,
			SlotsBusy:     busy,
			SlotsTotal:    total,
			RoundsWaiting: waiting,
		})
		if err != nil {
			return
		}
		// Write-then-rename so a reader never sees a torn file.
		tmp := statusFile + ".tmp"
		if err := os.WriteFile(tmp, data, 0o644); err != nil {
			return
		}
		_ = os.Rename(tmp, statusFile)
	}
	write()
	ticker := time.NewTicker(statusPublishInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			write()
		}
	}
}
