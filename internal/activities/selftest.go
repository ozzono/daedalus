package activities

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/ozzono/daedalus/internal/config"
)

// SelfTestResult is one reviewer/tester self-run of the worktree's test
// suite — the scoped test-execution capability (maintainer ruling,
// 2026-12-16): the agent reads the code and knows whether the project has
// tests wired; when nothing is wired it still runs the language's native
// test tooling. The result travels into the round's prompt, and its
// complete output always lands in the run's task log first (the
// no-truncation contract — see RunTestSuiteActivity).
//
// The fields name three verdict-relevant states:
//   - SawCommand true: the suite ran (the wired composition, or the native
//     tooling the composition detector names); Output carries the result
//     and Passed its verdict.
//   - Skipped true with TestsPresent false: the tree genuinely carries no
//     tests — the declared skip the verdict names.
//   - Skipped true with TestsPresent true: the dead-testing finding — the
//     tree carries tests no runnable composition discovered and none ran.
type SelfTestResult struct {
	// SawCommand reports whether a suite entrypoint was resolved and run.
	SawCommand bool
	// Command is the shell command the run executed; empty on a skip.
	Command string
	// Discovery names where the command resolved from — the composition
	// detector's marker ("Makefile (test: rule)", "go.mod", …), the
	// .daedalus.yaml declaration, or the AI discovery round — the evidence
	// line the verdict cites. Empty on a skip.
	Discovery string
	// Skipped reports that nothing ran.
	Skipped bool
	// TestsPresent marks the dead-testing skip face: the worktree carries
	// test files but no runnable composition was discovered, so the round
	// ran nothing. False on a genuine no-tests skip and on every run.
	TestsPresent bool
	// SkippedReason carries the skip's exact cause — the finding or the
	// declaration the verdict cites; empty on a run.
	SkippedReason string
	// Output is the suite's combined stdout+stderr, bounded to the
	// transport limit; the complete record always reaches the task log
	// first (LogPath) and the worktree dump (DumpPath) names the copy the
	// jailed round reads. Empty on a skip.
	Output string
	// Passed is the suite's exit-code verdict (true on exit 0); false on
	// a skip (nothing ran, nothing passed).
	Passed bool
	// LogPath is the run's task-log file holding the complete unbounded
	// output — the host-side durable record (~/.local/state/daedalus,
	// outside every jailed round's sight); DumpPath names the worktree
	// copy a jailed round can read. "" outside a real activity context
	// (unit tests invoke activities directly) or on a failed write —
	// never a path without the record behind it.
	LogPath string
	// DumpPath is the worktree-relative file holding the run's complete
	// unbounded output (config.DefaultTestOutputDir, the same dump
	// RunTestSuiteActivity makes) — readable by any jailed round in this
	// worktree; "" on a failed write, with the task log holding the
	// complete record instead. This is the path the round's prompt cites.
	DumpPath string
}

// SelfTestInput is the self-run's request: the worktree to discover and
// run in — nothing else crosses the boundary.
type SelfTestInput struct {
	WorktreePath string
}

// selfTestTimeout bounds one self-run. The caller's activity ceiling
// already bounds the whole round; this ceiling keeps a hung suite from
// eating every retry of it, failing the round with its captured output
// instead. Generous on purpose: a race-enabled Go suite on a large tree
// takes minutes.
const selfTestTimeout = 10 * time.Minute

// RunSelfTestActivity runs the worktree's own test suite on a round's
// behalf — the jailed tester's self-run capability, scoped to running
// tests (never a general shell): discovery resolves the wired suite
// entrypoint first (nativeTestCommand, the pipeline gate's own resolver —
// declaration, static detection, AI discovery), a tree that resolves
// nothing runs nothing but is never silently green: the skip travels to
// the verdict with its exact cause, and a discovery miss over a
// test-bearing tree is the dead-testing finding the verdict reports. The
// combined output lands complete in the run's task log before anything is
// bounded, and dumps complete into the worktree (dumpSuiteOutput,
// DumpPath) where the jailed round can read it. It answers every
// activity-facing contract RunTestSuiteActivity answers — heartbeat
// throughout, the process-wide test semaphore, and the selfTestTimeout
// ceiling above the caller's activity ceiling — the carrier for any
// scheduling of the self-run; the activity layer's inline legs (the
// tester's and reviewer's pre-round suite execution, which must complete
// before their prompt renders) ride runSelfTest under the same contracts.
func RunSelfTestActivity(ctx context.Context, input SelfTestInput) (SelfTestResult, error) {
	if strings.TrimSpace(input.WorktreePath) == "" {
		return SelfTestResult{}, fmt.Errorf("empty worktree path for the test self-run")
	}
	// Static detection's ErrSuiteRunnerMissing degrades here to the skip
	// face with the reason in hand — never to the AI round: the round's
	// own evidence gathering must not spend a discovery agent round. Every
	// other resolver failure (the AI round dying, a slot wait) is an
	// activity error like every resolver failure — the round fails with
	// it, never silently green.
	argv, err := nativeTestCommand(ctx, input.WorktreePath, "")
	if errors.Is(err, ErrSuiteRunnerMissing) {
		return SelfTestResult{
			Skipped:       true,
			SkippedReason: fmt.Sprintf("test self-run skipped: %v", err),
		}, nil
	}
	if err != nil && !errors.Is(err, ErrNoSuite) {
		return SelfTestResult{}, fmt.Errorf("resolve test command for the self-run: %w", typedAPIError(err))
	}
	var wired string
	if err == nil {
		wired = shellJoin(argv)
	}
	return runSelfTest(ctx, input.WorktreePath, wired)
}

// runSelfTest is the shared execution core behind the self-run faces:
// wiredCmd is the gate-resolved composition to run (the `sh -c` quoted
// join, as ResolveTestCommandActivity returns it) — empty means the
// resolver found nothing, so the skip faces are decided (declared no-tests
// skip vs dead-testing finding) and nothing runs. The run face executes
// the command through the same `sh -c "cd <worktree> && <command>"` shape
// RunTestSuiteActivity uses, captures combined output, mirrors it complete
// to the task log and into the worktree (DumpPath), and returns it
// bounded. It runs under the same contracts as RunTestSuiteActivity —
// heartbeat throughout (a multi-minute suite stays visible to the
// platform's dead-activity detection rather than silently consuming the
// seat's StartToClose budget), the process-wide test semaphore
// (max_concurrent_tests, further suites queued on the slot), and the
// selfTestTimeout ceiling above the caller's activity ceiling.
func runSelfTest(ctx context.Context, worktreePath, wiredCmd string) (SelfTestResult, error) {
	var res SelfTestResult
	if wiredCmd == "" {
		res.Skipped = true
		if testsPresent(worktreePath) {
			res.TestsPresent = true
			res.SkippedReason = "the worktree carries test files but no runnable test composition was discovered — no suite ran (dead testing: tests present, none executed)"
		} else {
			res.SkippedReason = "the worktree carries no tests and no test composition — nothing ran"
		}
		return res, nil
	}
	res.SawCommand = true
	res.Command = wiredCmd
	res.Discovery = testCommandMarker(worktreePath, wiredCmd)
	// setProcessGroup gives the suite its own process group whose Cancel
	// the ctx timer fires — the same worker-restart/kill-group shape every
	// spawned round gets.
	cmd := exec.CommandContext(ctx, "sh", "-c",
		"cd "+shellQuote(worktreePath)+" && "+res.Command)
	setProcessGroup(cmd)
	defer killGroup(cmd)
	// Heartbeat + queue slot, the same two contracts RunTestSuiteActivity
	// runs under: the heartbeat keeps a multi-minute suite visible to the
	// platform's dead-activity detection instead of silently eating the
	// seat's StartToClose budget (the suite's own timer below is its
	// ceiling), and the process-wide test semaphore keeps every suite
	// execution — self-runs included — inside max_concurrent_tests,
	// further ones queued on the slot while heartbeating.
	hbDone := make(chan struct{})
	defer close(hbDone)
	go heartbeatLoop(ctx, hbDone)
	lim := testLimiter()
	select {
	case lim <- struct{}{}:
		defer func() { <-lim }()
	case <-ctx.Done():
		return SelfTestResult{}, fmt.Errorf("test self-run slot: %w", ctx.Err())
	}
	// Bound the run: ctx carries the caller's activity ceiling, this timer
	// the self-run's own — a hung suite is killed through the group and
	// reported red with its captured output, never wedging the round.
	runCtx, cancel := context.WithTimeout(ctx, selfTestTimeout)
	defer cancel()
	cmd.Cancel = func() error {
		if cmd.Process != nil {
			return killGroupProc(cmd)
		}
		return nil
	}
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	logger := activityLogger(ctx)
	start := time.Now()
	if err := cmd.Start(); err != nil {
		return SelfTestResult{}, fmt.Errorf("test self-run (%s): %w", res.Command, err)
	}
	logger.Info("Test self-run started", "Command", res.Command, "Worktree", worktreePath)
	err := waitCommand(runCtx, cmd)
	logger.Info("Test self-run finished", "Duration", time.Since(start).Round(time.Second))
	// Task-log block before any bounding — the complete record reaches the
	// log first, exactly like RunTestSuiteActivity.
	res.LogPath = appendTaskLog(ctx,
		fmt.Sprintf("test self-run (%s) exited after %s: %s", res.Discovery,
			time.Since(start).Round(time.Second), res.Command), out.String())
	// Worktree dump, RunTestSuiteActivity's readability contract: the task
	// log lives on the host, outside every jailed round's sight, so the
	// complete record also lands inside the worktree (same default dir,
	// same git-status exclusion) — DumpPath names the copy a jailed round
	// can read; the task-log path stays in LogPath (the durable host-side
	// record), and a failed dump leaves it alone (never a path that lacks
	// the record).
	if dumpPath := dumpSuiteOutput(ctx, worktreePath, config.DefaultTestOutputDir, out.String()); dumpPath != "" {
		res.DumpPath = dumpPath
	}
	if err != nil && !isWaitDelay(err) {
		// A failing suite is the round's data (Passed=false with the
		// output), never a system error; anything else — the shell itself
		// missing — fails the activity.
		if _, ok := err.(*exec.ExitError); !ok {
			return SelfTestResult{}, fmt.Errorf("test self-run (%s): %w", res.Command, err)
		}
	}
	res.Passed = err == nil || isWaitDelay(err)
	// The over-budget marker names the record a jailed round can read —
	// the worktree dump when it landed, the task log only as the failed-
	// dump fallback (RunTestSuiteActivity's fullLogPath selection).
	fullLogPath := res.LogPath
	if res.DumpPath != "" {
		fullLogPath = res.DumpPath
	}
	res.Output = boundedOutput(fullLogPath, out.String())
	return res, nil
}

// killGroupProc is killGroup's ctx-Cancel form: Setpgid makes the jailed
// suite its own process group leader (pid == pgid), so the group SIGKILL is
// the pid kill.
func killGroupProc(cmd *exec.Cmd) error {
	if cmd.Process != nil {
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	return nil
}

// shellJoin element-wise quotes argv for a shell line — the same face
// ResolveTestCommandActivity returns (nativeTestCommand's
// ["sh", "-c", cmd] wrappers must survive an outer shell).
func shellJoin(argv []string) string {
	quoted := make([]string, len(argv))
	for i, a := range argv {
		quoted[i] = shellQuote(a)
	}
	return strings.Join(quoted, " ")
}

// testCommandMarker names where a resolved command came from, re-reading
// the same markers nativeTestCommand consulted: the declaration, the
// Makefile rules, or the language marker file. It is the evidence line the
// verdict cites ("resolved from Makefile (test: rule)"). An AI-discovered
// command (no marker matches) names the discovery round.
func testCommandMarker(worktreePath, wiredCmd string) string {
	if declared, ok := declaredTestCommand(worktreePath); ok &&
		wiredCmd == shellJoin([]string{"sh", "-c", declared}) {
		return "declared (.daedalus.yaml tests:)"
	}
	if mk, err := os.ReadFile(filepath.Join(worktreePath, "Makefile")); err == nil {
		if makefileHasTarget(string(mk), "test") && wiredCmd == shellJoin([]string{"make", "test"}) {
			return "Makefile (test: rule)"
		}
		if (makefileHasTarget(string(mk), "test-ui") || makefileHasTarget(string(mk), "test-api")) &&
			strings.HasPrefix(wiredCmd, shellQuote("make")+" ") {
			return "Makefile (test-ui/test-api rules)"
		}
	}
	if _, err := os.Stat(filepath.Join(worktreePath, "go.mod")); err == nil &&
		wiredCmd == shellJoin([]string{"go", "test", "./..."}) {
		return "go.mod"
	}
	if _, err := os.Stat(filepath.Join(worktreePath, "package.json")); err == nil &&
		wiredCmd == shellJoin([]string{"npm", "test"}) {
		return "package.json (test script)"
	}
	for _, marker := range []string{"pyproject.toml", "pytest.ini", "setup.cfg"} {
		if _, err := os.Stat(filepath.Join(worktreePath, marker)); err == nil &&
			strings.HasPrefix(wiredCmd, shellQuote("pytest")+" ") {
			return marker
		}
	}
	return "AI test-command discovery round"
}

// testsPresent reports whether the worktree carries test files: Go test
// sources (`*_test.go`), Python test sources (`*_test.py`), and JS/TS
// test specs (`*.test.*` / `*.spec.*`). A pytest config marker alone is
// no evidence — a bare pyproject.toml with zero tests would fabricate the
// dead-testing finding out of a config file — so config files name
// nothing here. The walk is depth-bounded (dot-dirs skipped, vendored
// trees not scanned to their leaves, so the probe stays cheap): tests
// nested deeper than maxDepth directory levels stay invisible, and that
// miss degrades to the declared-skip face — never to a fabricated
// finding — which the skip reason's own wording ("no runnable test
// composition was discovered") already states.
func testsPresent(worktreePath string) bool {
	const maxDepth = 4
	var walk func(dir string, depth int) bool
	walk = func(dir string, depth int) bool {
		if depth > maxDepth {
			return false
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			return false
		}
		for _, e := range entries {
			name := e.Name()
			if strings.HasPrefix(name, ".") {
				continue
			}
			if e.IsDir() {
				if walk(filepath.Join(dir, name), depth+1) {
					return true
				}
				continue
			}
			switch {
			case strings.HasSuffix(name, "_test.go"),
				strings.HasSuffix(name, "_test.py"),
				strings.HasSuffix(name, ".test.js"),
				strings.HasSuffix(name, ".test.ts"),
				strings.HasSuffix(name, ".spec.js"),
				strings.HasSuffix(name, ".spec.ts"):
				return true
			}
		}
		return false
	}
	return walk(worktreePath, 0)
}
