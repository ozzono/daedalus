package activities

import (
	"context"
	"strings"
	"testing"
)

// gateSuiteStub scripts the suite binary the self-run core executes: call
// n runs body[n] (a shell fragment), the last body repeating from there.
// The pre-launch self-run and the post-turn gate both execute
// SelfTestCmd's composition through the real shell, so the stub's
// invocation count is the suite-execution count.
func gateSuiteStub(t *testing.T, bodies ...string) {
	t.Helper()
	script := strings.Join([]string{
		`count_file="$(dirname "$STUB_LOG")/gate-go.count"`,
		`n="$(cat "$count_file" 2>/dev/null || echo 0)"`,
		`n=$((n+1))`,
		`echo "$n" > "$count_file"`,
		`case "$n" in`,
	}, "\n") + "\n"
	for i, body := range bodies {
		script += "  " + string(rune('0'+i+1)) + ") " + body + " ;;\n"
	}
	script += "  *) " + bodies[len(bodies)-1] + " ;;\nesac\n"
	stubBin(t, "go", script)
}

// gateGoCalls counts the suite executions in a stub invocation log: the
// suite stub's argv is ["test", "./..."], distinct from every other
// stubbed binary's.
func gateGoCalls(t *testing.T, log string) int {
	t.Helper()
	n := 0
	for _, c := range readCalls(t, log) {
		if len(c.Args) >= 2 && c.Args[0] == "test" && c.Args[1] == "./..." {
			n++
		}
	}
	return n
}

// gateJailSpawns counts the daemon spawns in a stub invocation log: the
// ai-jail stub's argv ends in "serve" for the hands daemon. The relaunch
// rides the existing daemon — one spawn per activity, never two.
func gateJailSpawns(t *testing.T, log string) int {
	t.Helper()
	n := 0
	for _, c := range readCalls(t, log) {
		if len(c.Args) >= 2 && c.Args[len(c.Args)-2] == "hands" && c.Args[len(c.Args)-1] == "serve" {
			n++
		}
	}
	return n
}

// TestRunJailedAgentActivityPostTurnGateRelaunchesOnce pins the red face
// (Q1's assurance re-scope): a tester round whose edits leave the suite
// red gets exactly one in-activity relaunch carrying the suite face —
// the suite re-executes after the agent's turn (its own edits included),
// the relaunch resumes the conversation the turn reported (hands rides
// the session id on the serve wire's start frame), and the relaunch's
// delivery is the round's result. The gate is bounded: the relaunch's own
// turn is never gated again — no third suite execution, no second
// relaunch — a second red delivery carries the failure as-is and the
// external gate and ceiling govern as today.
func TestRunJailedAgentActivityPostTurnGateRelaunchesOnce(t *testing.T) {
	handsNoDeliveryRoundEnv(t)
	log := newStubLog(t)
	// Pre-launch self-run green (the entry face), post-turn gate red (the
	// round's own edits broke the suite).
	gateSuiteStub(t,
		`echo "tester suite green"; exit 0`,
		`echo "--- FAIL: TestBoom"; echo "boom"; exit 1`)
	transport := stubHandsServeDaemon(t, handsServeScriptOf(
		round(
			serveStarted(0, "sess-gate-1").step(),
			serveDelivered(1, "first delivery").step(),
		),
		round(
			serveStarted(0, "sess-gate-2").step(),
			serveDelivered(1, "fixed delivery").step(),
		),
	))
	wt := shortGitRepo(t)
	t.Cleanup(func() { StopHandsServeDaemon(wt) })

	res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "fix the failing tests",
		SelfTestCmd:  "'go' 'test' './...'",
	})
	if err != nil {
		t.Fatalf("RunJailedAgentActivity: %v", err)
	}
	if res.Text != "fixed delivery" {
		t.Errorf("res.Text = %q, want the relaunch's delivery — the gate's second face is the round's result", res.Text)
	}
	if res.SessionID != "sess-gate-2" {
		t.Errorf("res.SessionID = %q, want the relaunch's own conversation", res.SessionID)
	}

	// Exactly two suite executions inside one activity: the pre-launch
	// self-run and the post-turn gate. The relaunch's turn is never gated
	// again — the bound the StartToClose exposure doubles against.
	if got := gateGoCalls(t, log); got != 2 {
		t.Errorf("suite executions = %d, want 2 (pre-launch self-run, post-turn gate) — the gate is bounded to one re-turn", got)
	}
	// One daemon spawn: the relaunch rides the existing serve daemon.
	if got := gateJailSpawns(t, log); got != 1 {
		t.Errorf("daemon spawns = %d, want 1 — the relaunch is a new ride, not a new daemon", got)
	}

	frames := waitForTransportFrames(t, transport, 2)
	if frames[0].Request == nil || frames[1].Request == nil {
		t.Fatalf("start frames carry no request: %v / %v", frames[0].Request, frames[1].Request)
	}
	// The first launch is the ordinary armed face: the task prompt plus
	// the pre-launch self-run's PASS appendix.
	for _, want := range []string{"fix the failing tests", "Daedalus test self-run", "PASS"} {
		if !strings.Contains(frames[0].Request.Prompt, want) {
			t.Errorf("first launch prompt should carry the self-run's %q", want)
		}
	}
	// The relaunch resumes the conversation the turn reported (the
	// recorded session rides the start frame) and its prompt is the suite
	// face alone — the conversation already carries the task and its
	// delivery contract.
	if frames[1].Request.Session != "sess-gate-1" {
		t.Errorf("relaunch start frame session = %q, want the first turn's recorded sess-gate-1", frames[1].Request.Session)
	}
	for _, want := range []string{
		"Daedalus post-turn suite gate",
		"Fix the failures and deliver again",
		"Command: 'go' 'test' './...'",
		"exit verdict: FAIL",
		"--- FAIL: TestBoom",
	} {
		if !strings.Contains(frames[1].Request.Prompt, want) {
			t.Errorf("relaunch prompt should carry the gate face's %q", want)
		}
	}
	if strings.Contains(frames[1].Request.Prompt, "fix the failing tests") {
		t.Errorf("relaunch prompt re-carries the task prompt %q — the resumed conversation already holds the delivery contract", frames[1].Request.Prompt)
	}
}

// TestRunJailedAgentActivityPostTurnGateGreenDelivers pins the green face:
// a round whose edits leave the suite green relaunches nothing — the gate
// re-executes the suite (its second run), reads PASS, and the original
// turn's delivery is the result, byte-shape unchanged.
func TestRunJailedAgentActivityPostTurnGateGreenDelivers(t *testing.T) {
	handsNoDeliveryRoundEnv(t)
	log := newStubLog(t)
	gateSuiteStub(t, `echo "green throughout"; exit 0`)
	transport := stubHandsServeDaemon(t, handsServeScriptOf(round(
		serveStarted(0, "sess-gate-green").step(),
		serveDelivered(1, "the one delivery").step(),
	)))
	wt := shortGitRepo(t)
	t.Cleanup(func() { StopHandsServeDaemon(wt) })

	res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "write the tests",
		SelfTestCmd:  "'go' 'test' './...'",
	})
	if err != nil {
		t.Fatalf("RunJailedAgentActivity: %v", err)
	}
	if res.Text != "the one delivery" {
		t.Errorf("res.Text = %q, want the single turn's delivery", res.Text)
	}
	// The gate ran (two suite executions: pre-launch self-run and
	// post-turn gate) and relaunch nothing: one daemon spawn, one start
	// frame.
	if got := gateGoCalls(t, log); got != 2 {
		t.Errorf("suite executions = %d, want 2 (pre-launch self-run, post-turn gate)", got)
	}
	if got := gateJailSpawns(t, log); got != 1 {
		t.Errorf("daemon spawns = %d, want 1", got)
	}
	frames := waitForTransportFrames(t, transport, 1)
	if frames[0].Request == nil {
		t.Fatalf("start frame carries no request")
	}
	if !strings.Contains(frames[0].Request.Prompt, "write the tests") || strings.Contains(frames[0].Request.Prompt, "Daedalus post-turn suite gate") {
		t.Errorf("green round's prompt drifted: %q", frames[0].Request.Prompt)
	}
}

// TestRunJailedAgentActivityPostTurnGateFreshFallback pins the two
// resume-less faces of the relaunch channel: a turn that reports no
// session id relaunches fresh on the original prompt with the face
// appended (there is no conversation to resume), and a relaunch whose
// resumed conversation dies anyway falls back fresh through the same
// broken-resume shape the round itself uses below-launch — still bounded
// to the one steered re-turn.
func TestRunJailedAgentActivityPostTurnGateFreshFallback(t *testing.T) {
	t.Run("a session-less turn relaunches fresh with the face appended", func(t *testing.T) {
		handsNoDeliveryRoundEnv(t)
		log := newStubLog(t)
		gateSuiteStub(t,
			`echo "tester suite green"; exit 0`,
			`echo "--- FAIL: TestBoom"; exit 1`)
		transport := stubHandsServeDaemon(t, handsServeScriptOf(
			round(
				serveStarted(0, "").step(),
				serveDelivered(1, "first delivery").step(),
			),
			round(
				serveStarted(0, "").step(),
				serveDelivered(1, "second delivery").step(),
			),
		))
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })

		res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "fix the failing tests",
			SelfTestCmd:  "'go' 'test' './...'",
		})
		if err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}
		if res.Text != "second delivery" {
			t.Errorf("res.Text = %q, want the fresh relaunch's delivery", res.Text)
		}
		frames := waitForTransportFrames(t, transport, 2)
		if frames[1].Request == nil {
			t.Fatalf("relaunch start frame carries no request")
		}
		if frames[1].Request.Session != "" {
			t.Errorf("relaunch start frame session = %q, want empty — a turn that reported no session relaunches fresh", frames[1].Request.Session)
		}
		// The fresh relaunch's prompt is the original task prompt with the
		// face appended: the new conversation must carry the delivery
		// contract the resumed one would have held.
		for _, want := range []string{"fix the failing tests", "Daedalus post-turn suite gate", "exit verdict: FAIL"} {
			if !strings.Contains(frames[1].Request.Prompt, want) {
				t.Errorf("fresh relaunch prompt should carry %q", want)
			}
		}
		if got := gateGoCalls(t, log); got != 2 {
			t.Errorf("suite executions = %d, want 2 — the bound holds on the fresh channel too", got)
		}
	})

	t.Run("a dead resumed conversation falls back fresh once", func(t *testing.T) {
		handsNoDeliveryRoundEnv(t)
		log := newStubLog(t)
		gateSuiteStub(t,
			`echo "tester suite green"; exit 0`,
			`echo "--- FAIL: TestBoom"; exit 1`)
		transport := stubHandsServeDaemon(t, handsServeScriptOf(
			round(
				serveStarted(0, "sess-dead-1").step(),
				serveDelivered(1, "first delivery").step(),
			),
			// The resumed relaunch dies on a dead conversation — a
			// round-level terminal failure the broken-resume classifier
			// reads as the conversation itself being gone.
			round(
				serveStarted(0, "sess-dead-2").step(),
				serveFailed(1, "terminal", "the conversation could not be loaded").step(),
			),
			round(
				serveStarted(0, "").step(),
				serveDelivered(1, "fallback delivery").step(),
			),
		))
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })

		res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "fix the failing tests",
			SelfTestCmd:  "'go' 'test' './...'",
		})
		if err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}
		if res.Text != "fallback delivery" {
			t.Errorf("res.Text = %q, want the fresh fallback's delivery", res.Text)
		}
		frames := waitForTransportFrames(t, transport, 3)
		if frames[1].Request == nil || frames[2].Request == nil {
			t.Fatalf("relaunch frames carry no request: %v / %v", frames[1].Request, frames[2].Request)
		}
		if frames[1].Request.Session != "sess-dead-1" {
			t.Errorf("relaunch start frame session = %q, want the recorded sess-dead-1", frames[1].Request.Session)
		}
		if frames[2].Request.Session != "" {
			t.Errorf("fallback start frame session = %q, want empty — the dead session falls back fresh", frames[2].Request.Session)
		}
		// The fallback's prompt is the original prompt, the face appended,
		// exactly the below-launch broken-resume shape.
		for _, want := range []string{"fix the failing tests", "Daedalus post-turn suite gate"} {
			if !strings.Contains(frames[2].Request.Prompt, want) {
				t.Errorf("fallback prompt should carry %q", want)
			}
		}
		// Still bounded: two suite executions, one steered re-turn total.
		if got := gateGoCalls(t, log); got != 2 {
			t.Errorf("suite executions = %d, want 2 — the fresh fallback is the same single re-turn, not a second gate", got)
		}
	})
}

// TestPostTurnSuiteSteerRendering pins the face the relaunch carries: it
// names the gate, the command and its discovery origin, the FAIL verdict,
// the complete-output path (the worktree dump preferred over the host-side
// task log — the jailed round can read only the dump), and the suite
// output itself.
func TestPostTurnSuiteSteerRendering(t *testing.T) {
	face := postTurnSuiteSteer(SelfTestResult{
		Command:   "'go' 'test' './...'",
		Discovery: "go.mod",
		DumpPath:  ".daedalus-test-output/suite-2.txt",
		LogPath:   "/home/x/.local/state/daedalus/logs/suite-2.txt",
		Output:    "--- FAIL: TestBoom\nboom",
	})
	for _, want := range []string{
		"Daedalus post-turn suite gate",
		"one steered re-turn",
		"Command: 'go' 'test' './...' (resolved from go.mod) — exit verdict: FAIL",
		"Complete output: .daedalus-test-output/suite-2.txt",
		"--- FAIL: TestBoom",
	} {
		if !strings.Contains(face, want) {
			t.Errorf("gate face should carry %q", want)
		}
	}
	if strings.Contains(face, "/home/x/.local/state/daedalus/logs/suite-2.txt") {
		t.Error("gate face cites the host-side task log — the jailed round can read only the worktree dump")
	}
	// A run whose dump write failed falls back to the task-log path — a
	// path without the record behind it is never cited.
	fallback := postTurnSuiteSteer(SelfTestResult{
		Command:   "'go' 'test' './...'",
		Discovery: "go.mod",
		LogPath:   "/home/x/.local/state/daedalus/logs/suite-3.txt",
		Output:    "--- FAIL: TestBoom",
	})
	if !strings.Contains(fallback, "Complete output: /home/x/.local/state/daedalus/logs/suite-3.txt") {
		t.Errorf("dump-less gate face should cite the task log, got %q", fallback)
	}
}

// TestRunJailedAgentActivityNoSuiteRunsNoPostTurnGate pins the no-suite
// face: a round launched without SelfTestCmd (no resolved suite command)
// runs no post-turn suite — the suite stub never executes and the round
// delivers with one launch, even over a tree whose suite would go red.
func TestRunJailedAgentActivityNoSuiteRunsNoPostTurnGate(t *testing.T) {
	handsNoDeliveryRoundEnv(t)
	log := newStubLog(t)
	gateSuiteStub(t, `echo "--- FAIL: TestBoom"; exit 1`)
	transport := stubHandsServeDaemon(t, handsServeScriptOf(round(
		serveStarted(0, "sess-nogate").step(),
		serveDelivered(1, "the unarmed delivery").step(),
	)))
	wt := shortGitRepo(t)
	t.Cleanup(func() { StopHandsServeDaemon(wt) })

	res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "the unarmed prompt",
	})
	if err != nil {
		t.Fatalf("RunJailedAgentActivity: %v", err)
	}
	if res.Text != "the unarmed delivery" {
		t.Errorf("res.Text = %q, want the single launch's delivery", res.Text)
	}
	if got := gateGoCalls(t, log); got != 0 {
		t.Errorf("suite executions = %d, want 0 — no resolved suite command runs no post-turn gate", got)
	}
	frames := waitForTransportFrames(t, transport, 1)
	if frames[0].Request == nil || !strings.Contains(frames[0].Request.Prompt, "the unarmed prompt") {
		t.Errorf("unarmed round's prompt drifted: %v", frames[0].Request)
	}
}
