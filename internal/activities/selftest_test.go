package activities

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.temporal.io/sdk/testsuite"
)

// selfTestGoWorktree is a go-mod worktree whose Makefile carries a plain
// test: rule — static detection resolves `make test` for it (a Makefile
// test: rule wins over the go.mod default), and the existence probe
// (`make -n test`) plus the suite itself both execute whatever stub the
// test installed for make/sh.
func selfTestGoWorktree(t *testing.T) string {
	t.Helper()
	wt := t.TempDir()
	if err := os.WriteFile(filepath.Join(wt, "go.mod"), []byte("module example.com/selftest\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wt, "Makefile"), []byte("test:\n\t@echo suite-executed\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return wt
}

// selfTestPythonWorktree carries a python test file and no Makefile — the
// static-detection miss face the dead-testing finding exists for.
func selfTestPythonWorktree(t *testing.T) string {
	t.Helper()
	wt := t.TempDir()
	if err := os.WriteFile(filepath.Join(wt, "app.py"), []byte("print('app')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wt, "app_test.py"), []byte("def test_app():\n    assert True\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return wt
}

// selfTestEmptyWorktree carries no test file of any face the probe
// reads — the declared no-tests skip's tree.
func selfTestEmptyWorktree(t *testing.T) string {
	t.Helper()
	wt := t.TempDir()
	if err := os.WriteFile(filepath.Join(wt, "README.md"), []byte("nothing here\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return wt
}

// TestRunSelfTestActivityWiredMakefile pins the wired-composition face:
// static detection resolves the worktree's own Makefile test: rule, the
// suite executes inside that worktree (the stub's cwd is the probe of
// it), a passing suite is SawCommand green with the run's output in the
// result, and the result names where the command resolved from — the
// evidence line the verdict cites.
func TestRunSelfTestActivityWiredMakefile(t *testing.T) {
	log := newStubLog(t)
	stubBin(t, "make", "exit 0")
	// The suite executes through `sh -c`, so the sh stub's output IS the
	// suite output this face asserts; the make stub serves only the -n
	// existence probe (exit 0).
	stubBin(t, "sh", "echo 'suite green'; exit 0")
	wt := selfTestGoWorktree(t)

	res, err := RunSelfTestActivity(context.Background(), SelfTestInput{WorktreePath: wt})
	if err != nil {
		t.Fatalf("RunSelfTestActivity: %v", err)
	}
	if res.Skipped {
		t.Fatalf("result skipped (%s), want the wired composition run", res.SkippedReason)
	}
	if !res.SawCommand {
		t.Error("SawCommand = false, want true on a resolved and executed suite")
	}
	if !res.Passed {
		t.Error("Passed = false, want true on exit 0")
	}
	if res.Command != "'make' 'test'" {
		t.Errorf("Command = %q, want the quoted shell join of make test", res.Command)
	}
	if res.Discovery != "Makefile (test: rule)" {
		t.Errorf("Discovery = %q, want the Makefile marker", res.Discovery)
	}
	if !strings.Contains(res.Output, "suite green") {
		t.Errorf("Output %q should contain the suite's output", res.Output)
	}

	calls := readCalls(t, log)
	if len(calls) != 2 {
		t.Fatalf("%d stub calls, want 2 (the make -n existence probe, then the suite via sh -c — the sh stub IS the suite's output face here)", len(calls))
	}
	assertArgs(t, calls[0].Args, []string{"-n", "test"}, "probe")
	if !samePath(calls[0].Cwd, wt) {
		t.Errorf("probe cwd = %q, want the worktree", calls[0].Cwd)
	}
	// The suite executes through `sh -c "cd <wt> && cmd"` — the stub sh
	// IS the shell, so the worktree binding is observable only in the
	// command string, never as the stub process's cwd.
	if !strings.Contains(calls[1].Args[1], "cd "+shellQuote(wt)) {
		t.Errorf("suite command = %q, want the worktree binding (cd %s) inside the sh -c form", calls[1].Args[1], wt)
	}
	if !strings.Contains(calls[1].Args[1], "'make' 'test'") {
		t.Errorf("suite command = %q, want the wired composition (make test) inside the sh -c form", calls[1].Args[1])
	}
}

// TestRunSelfTestActivityRedSuiteIsDataPinsTheVerdict pins that a failing
// self-run is the round's data, never a system error: Passed=false with
// the failure output carried.
func TestRunSelfTestActivityRedSuiteIsDataPinsTheVerdict(t *testing.T) {
	newStubLog(t)
	stubBin(t, "make", "exit 0")
	stubBin(t, "sh", "echo 'FAIL: TestBoom'; exit 1")

	res, err := RunSelfTestActivity(context.Background(), SelfTestInput{WorktreePath: selfTestGoWorktree(t)})
	if err != nil {
		t.Fatalf("a failing suite must not be a system error, got %v", err)
	}
	if res.Skipped || !res.SawCommand {
		t.Fatalf("run face lost: skipped=%v sawCommand=%v", res.Skipped, res.SawCommand)
	}
	if res.Passed {
		t.Error("Passed = true, want false on non-zero exit")
	}
	if !strings.Contains(res.Output, "FAIL: TestBoom") {
		t.Errorf("Output %q should contain the failure", res.Output)
	}
}

// TestRunSelfTestActivityNoMakefileRunsNativeTooling pins the discovery
// fallback: a tree with no Makefile but a go.mod resolves the language's
// native tooling (detectedTestCommand's go.mod marker) and runs it — the
// agent still executes the suite nothing wired. No sh stub: the probe and
// the suite must hit the real shell, or the existence check would pass
// vacuously for any runner (the same hermeticity choice the resolver's
// own tests make).
func TestRunSelfTestActivityNoMakefileRunsNativeTooling(t *testing.T) {
	newStubLog(t)
	stubBin(t, "go", "echo 'native suite green'; exit 0")
	wt := t.TempDir()
	if err := os.WriteFile(filepath.Join(wt, "go.mod"), []byte("module example.com/selftest\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	res, err := RunSelfTestActivity(context.Background(), SelfTestInput{WorktreePath: wt})
	if err != nil {
		t.Fatalf("RunSelfTestActivity: %v", err)
	}
	if res.Skipped {
		t.Fatalf("result skipped (%s), want the native tooling run", res.SkippedReason)
	}
	if !res.SawCommand || !res.Passed {
		t.Errorf("sawCommand=%v passed=%v, want the native run green", res.SawCommand, res.Passed)
	}
	if res.Command != "'go' 'test' './...'" {
		t.Errorf("Command = %q, want the quoted go test ./... join", res.Command)
	}
	if res.Discovery != "go.mod" {
		t.Errorf("Discovery = %q, want the go.mod marker", res.Discovery)
	}
	if !strings.Contains(res.Output, "native suite green") {
		t.Errorf("Output %q should contain the suite's output", res.Output)
	}
}

// TestRunSelfTestActivityGenuinelyTestlessTreeDeclaredSkip pins the first
// skip face: a tree carrying no tests resolves nothing (discovery answers
// NONE — the ErrNoSuite sentinel the activity swallows into the skip), so
// runSelfTest decides the face from the tree itself: Skipped with
// TestsPresent false, the reason naming the tree's emptiness. A skip is
// never a pass: Passed stays false so the verdict can never cite the skip
// as green evidence, and the raw sentinel's text never leaks into the
// reason the round cites.
func TestRunSelfTestActivityGenuinelyTestlessTreeDeclaredSkip(t *testing.T) {
	log := newStubLog(t)
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","subtype":"success","result":"NONE"}'; exit 0`)

	res, err := RunSelfTestActivity(context.Background(), SelfTestInput{WorktreePath: selfTestEmptyWorktree(t)})
	if err != nil {
		t.Fatalf("RunSelfTestActivity: %v (ErrNoSuite is the skip face, never an error)", err)
	}
	if !res.Skipped {
		t.Fatal("Skipped = false, want the declared skip on a test-less tree")
	}
	if res.TestsPresent {
		t.Error("TestsPresent = true, want false — the tree genuinely carries no tests")
	}
	if res.SawCommand || res.Command != "" || res.Output != "" {
		t.Errorf("skip carried run faces: sawCommand=%v command=%q output=%q", res.SawCommand, res.Command, res.Output)
	}
	if res.SkippedReason == "" {
		t.Error("SkippedReason empty, want the named declaration")
	}
	if !strings.Contains(res.SkippedReason, "no tests") {
		t.Errorf("SkippedReason %q should name the tree's no-tests face", res.SkippedReason)
	}
	if strings.Contains(res.SkippedReason, ErrNoSuite.Error()) {
		t.Errorf("SkippedReason %q leaks the raw sentinel's text; the round cites the declaration, not the error", res.SkippedReason)
	}
	if res.Passed {
		t.Error("Passed = true on a skip — a skip is never green evidence")
	}
	if calls := readCalls(t, log); len(calls) != 1 {
		t.Errorf("%d stub calls, want 1 (the discovery round alone — the skip face costs one NONE round, never a suite)", len(calls))
	}
}

// TestRunSelfTestActivityDeadTestingTreeSurfacesTheFinding pins the
// no-dead-testing guard (2026-12-16 ruling): a tree carrying test files
// that discovery resolves nothing for (the discovery round answers NONE)
// yields the dead-testing skip face — Skipped with TestsPresent true and a
// reason that names the finding — so the verdict can never read silently
// green over tests that never ran.
func TestRunSelfTestActivityDeadTestingTreeSurfacesTheFinding(t *testing.T) {
	log := newStubLog(t)
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","subtype":"success","result":"NONE"}'; exit 0`)

	res, err := RunSelfTestActivity(context.Background(), SelfTestInput{WorktreePath: selfTestPythonWorktree(t)})
	if err != nil {
		t.Fatalf("RunSelfTestActivity: %v", err)
	}
	if !res.Skipped {
		t.Fatal("Skipped = false, want the dead-testing skip face on a discovery miss over tests")
	}
	if !res.TestsPresent {
		t.Error("TestsPresent = false, want true — the tree carries test files no composition discovered")
	}
	for _, want := range []string{"test files", "dead testing"} {
		if !strings.Contains(res.SkippedReason, want) {
			t.Errorf("SkippedReason %q should carry the finding face %q", res.SkippedReason, want)
		}
	}
	if res.Passed {
		t.Error("Passed = true on the dead-testing skip — vacuous evidence never certifies the round")
	}
	if calls := readCalls(t, log); len(calls) != 1 {
		t.Errorf("%d stub calls, want 1 (the discovery round alone — the miss is decided from the tree, not another round)", len(calls))
	}
}

// TestRunSelfTestActivityRunnerMissingSkipFace pins the ErrSuiteRunner-
// Missing degradation: static detection resolving a marker whose runner
// cannot run is a skip with the resolution error's reason carried — never
// a fabricated red, never a discovery round spent on the round's own
// evidence gathering.
func TestRunSelfTestActivityRunnerMissingSkipFace(t *testing.T) {
	log := newStubLog(t)
	stubBin(t, "make", "exit 3")
	stubBin(t, "ai-jail", "exit 0")

	res, err := RunSelfTestActivity(context.Background(), SelfTestInput{WorktreePath: selfTestGoWorktree(t)})
	if err != nil {
		t.Fatalf("RunSelfTestActivity: %v (a missing runner is a skip face, never an activity error)", err)
	}
	if !res.Skipped {
		t.Fatalf("Skipped = false, want the skip face carrying %v", ErrSuiteRunnerMissing)
	}
	if res.TestsPresent {
		t.Error("TestsPresent = true, want false — this is the resolution failure face, not the dead-testing one")
	}
	for _, want := range []string{`"make test"`, "Makefile (test: rule)", ".daedalus.yaml"} {
		if !strings.Contains(res.SkippedReason, want) {
			t.Errorf("SkippedReason %q should carry the resolution error's %q", res.SkippedReason, want)
		}
	}
	if calls := readCalls(t, log); len(calls) != 1 {
		t.Errorf("%d stub calls, want 1 (the probe alone — no suite run, no discovery round)", len(calls))
	}
}

// TestRunSelfTestActivityNoSuiteErrorIsTheSkipFace pins that ErrNoSuite —
// discovery's suite-less verdict, arriving here via a fabricated-runner
// degradation (the NONE probe face, tested above, degrades the same way) —
// is the declared skip face rather than an activity error: the round's
// evidence gathering must never fail a round over a tree that honestly has
// no suite. The discovery stub answers a runner that cannot exist, so the
// probe rejects it and the second round answers NONE — ErrNoSuite's
// two-round face.
func TestRunSelfTestActivityNoSuiteErrorIsTheSkipFace(t *testing.T) {
	log := newStubLog(t)
	stubBin(t, "ai-jail",
		`printf '%s\n' '{"type":"result","subtype":"success","result":"make test"}'; exit 0`)
	stubBin(t, "sh", "echo 'suite would run'; exit 0")

	res, err := RunSelfTestActivity(context.Background(), SelfTestInput{WorktreePath: t.TempDir()})
	if err != nil {
		t.Fatalf("RunSelfTestActivity: %v (ErrNoSuite is the skip face, never an error)", err)
	}
	if !res.Skipped || res.TestsPresent {
		t.Errorf("skipped=%v testsPresent=%v, want the declared no-tests skip", res.Skipped, res.TestsPresent)
	}
	if res.SkippedReason == "" || strings.Contains(res.SkippedReason, ErrNoSuite.Error()) {
		t.Errorf("SkippedReason = %q, want the named declaration without the raw sentinel's text", res.SkippedReason)
	}
	if calls := readCalls(t, log); len(calls) != 2 {
		t.Errorf("%d stub calls, want 2 (two discovery rounds — the fabricated runner probes false, then NONE)", len(calls))
	}
}

// TestRunSelfTestActivityEmptyWorktreePathRefused pins the boundary: an
// empty worktree path fails the activity before anything runs.
func TestRunSelfTestActivityEmptyWorktreePathRefused(t *testing.T) {
	newStubLog(t)
	if _, err := RunSelfTestActivity(context.Background(), SelfTestInput{WorktreePath: "   "}); err == nil || !strings.Contains(err.Error(), "empty worktree path") {
		t.Fatalf("want the empty-path refusal, got %v", err)
	}
}

// TestRunSelfTestActivityMirrorsCompleteOutputToTaskLog pins the
// evidence-mirroring contract inside a real activity context: the run's
// complete output reaches the run's task log before any bounding, and the
// result's LogPath names exactly that record — the round's evidence must
// be inspectable after the fact.
func TestRunSelfTestActivityMirrorsCompleteOutputToTaskLog(t *testing.T) {
	dir := useTaskLogDir(t)
	newStubLog(t)
	stubBin(t, "make", "exit 0")
	stubBin(t, "sh", "head -c 200000 /dev/zero | tr '\\0' 'x'; echo 'TAIL-SENTINEL'; exit 0")

	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(RunSelfTestActivity)
	v, err := env.ExecuteActivity(RunSelfTestActivity, SelfTestInput{WorktreePath: selfTestGoWorktree(t)})
	if err != nil {
		t.Fatalf("ExecuteActivity: %v", err)
	}
	var res SelfTestResult
	if err := v.Get(&res); err != nil {
		t.Fatalf("decode SelfTestResult: %v", err)
	}
	if res.Skipped || !res.Passed {
		t.Fatalf("run face lost: skipped=%v passed=%v", res.Skipped, res.Passed)
	}
	if res.LogPath == "" {
		t.Fatal("LogPath empty inside an activity context, want the task log holding the complete record")
	}
	if filepath.Dir(res.LogPath) != dir {
		t.Errorf("LogPath %q is outside the configured dir %q", res.LogPath, dir)
	}
	data, err := os.ReadFile(res.LogPath)
	if err != nil {
		t.Fatalf("the task log at LogPath is not readable: %v", err)
	}
	record := string(data)
	for _, want := range []string{"TAIL-SENTINEL", "test self-run", "'make' 'test'"} {
		if !strings.Contains(record, want) {
			t.Errorf("task log %q lacks %q — the complete output must reach the log", record, want)
		}
	}
}

// TestSelfTestPromptAppendixRendersBothSkipFaces pins the tester leg's
// prompt faces: the dead-testing skip tells the round this is a finding it
// must carry into its reply; the genuine no-tests skip tells it to declare
// the tree's emptiness explicitly — never report an unrun suite as if it
// had run.
func TestSelfTestPromptAppendixRendersBothSkipFaces(t *testing.T) {
	dead := SelfTestResult{Skipped: true, TestsPresent: true,
		SkippedReason: "the worktree carries test files but no runnable test composition was discovered — no suite ran (dead testing: tests present, none executed)"}
	deadAppendix := selfTestPromptAppendix(dead)
	for _, want := range []string{"Nothing ran", "This is a finding you must carry into your reply"} {
		if !strings.Contains(deadAppendix, want) {
			t.Errorf("dead-testing appendix should carry %q, got %q", want, deadAppendix)
		}
	}

	testless := SelfTestResult{Skipped: true, SkippedReason: "the worktree carries no tests and no test composition — nothing ran"}
	testlessAppendix := selfTestPromptAppendix(testless)
	for _, want := range []string{"Nothing ran", "genuinely carries no tests", "never report an unrun suite as if it had run"} {
		if !strings.Contains(testlessAppendix, want) {
			t.Errorf("no-tests appendix should carry %q, got %q", want, testlessAppendix)
		}
	}
	if strings.Contains(testlessAppendix, "This is a finding") {
		t.Errorf("no-tests appendix mislabels the declared skip as the dead-testing finding: %q", testlessAppendix)
	}
}

// TestSelfTestPromptAppendixRendersRunFace pins the run face: the command,
// where it resolved from, the exit verdict, and the bounded output ride
// the prompt so the round can cite its own suite execution.
func TestSelfTestPromptAppendixRendersRunFace(t *testing.T) {
	st := SelfTestResult{
		SawCommand: true,
		Command:    "'make' 'test'",
		Discovery:  "Makefile (test: rule)",
		Passed:     true,
		Output:     "ok\texample.com/selftest\t0.2s",
		LogPath:    "/tmp/daedalus/wf.log",
	}
	appendix := selfTestPromptAppendix(st)
	for _, want := range []string{"'make' 'test'", "Makefile (test: rule)", "PASS", "ok\texample.com/selftest", "/tmp/daedalus/wf.log"} {
		if !strings.Contains(appendix, want) {
			t.Errorf("run-face appendix should carry %q, got %q", want, appendix)
		}
	}

	st.Passed = false
	if !strings.Contains(selfTestPromptAppendix(st), "FAIL") {
		t.Error("a red self-run's appendix should read FAIL")
	}
}

// TestSelfTestPromptAppendixEmptyOnZeroResult pins the replay-safe zero:
// an unset self-run renders nothing — the pre-field rounds' prompt shape
// stays byte-identical.
func TestSelfTestPromptAppendixEmptyOnZeroResult(t *testing.T) {
	if got := selfTestPromptAppendix(SelfTestResult{}); strings.TrimSpace(got) != "" {
		t.Errorf("zero SelfTestResult rendered %q, want an empty appendix", got)
	}
}

// TestRunJailedReviewerActivitySelfRunRidesPrompt pins the test-review
// leg end to end: with SelfTest armed the reviewer activity executes the
// worktree's own suite before the round renders — the stubbed suite run
// executes inside the worktree — and the rendered prompt carries the run
// face the verdict cites (command, discovery marker, verdict, output).
func TestRunJailedReviewerActivitySelfRunRidesPrompt(t *testing.T) {
	log := newStubLog(t)
	// Review collection and digest each use add/diff/reset. The self-run
	// then records its output and excludes the dump before the reviewer
	// launches.
	stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M foo.go\n'; fi
exit 0`)
	stubBin(t, "ai-jail", `printf 'Looks good.\nAPPROVED\n'; exit 0`)
	// No sh stub: the self-run's suite must execute the stubbed runner
	// through the real shell, so the prompt cites the runner's own output.
	stubBin(t, "go", "echo 'reviewer suite green'; exit 0")
	wt := t.TempDir()
	if err := os.WriteFile(filepath.Join(wt, "go.mod"), []byte("module example.com/selftest\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	res, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
		WorktreePath: wt,
		Focus:        "the test suite",
		SelfTest:     &SelfTestResult{},
		SelfTestCmd:  "'go' 'test' './...'",
	})
	if err != nil {
		t.Fatalf("RunJailedReviewerActivity: %v", err)
	}
	if !res.Approved {
		t.Errorf("Approved = false (comments %q), want the stubbed verdict", res.Comments)
	}

	calls := readCalls(t, log)
	if len(calls) != 9 {
		t.Fatalf("%d stub calls, want 9 (six git rides, the self-run, dump exclusion, then the round)", len(calls))
	}
	// The self-run is the seventh call: the suite command executes inside
	// the worktree (the ride order puts it after the diff collection,
	// before the reviewer launch) — the stubbed runner's argv is the
	// resolved composition itself.
	if !samePath(calls[6].Cwd, wt) {
		t.Errorf("self-run cwd = %q, want the worktree — the round executes the tree's own suite", calls[6].Cwd)
	}
	assertArgs(t, calls[6].Args, []string{"test", "./..."}, "self-run runner")
	// The round's prompt (the last call, via stdin) cites the self-run.
	for _, want := range []string{"Your own suite run", "'go' 'test' './...'", "go.mod", "PASS", "reviewer suite green"} {
		if !strings.Contains(calls[len(calls)-1].Stdin, want) {
			t.Errorf("reviewer prompt should cite the self-run's %q", want)
		}
	}
}

// TestRunJailedReviewerActivitySelfRunDeadTestingFace pins the
// no-dead-testing guard at the round boundary: SelfTest armed with an
// empty command over a test-bearing tree renders the dead-testing finding
// — the reviewer is told to verdict CHANGES_REQUESTED, naming the tests
// present and the reason nothing ran — and no suite command executes.
func TestRunJailedReviewerActivitySelfRunDeadTestingFace(t *testing.T) {
	log := newStubLog(t)
	stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M foo.go\n'; fi
exit 0`)
	stubBin(t, "ai-jail", `printf 'Tests never ran.\nCHANGES_REQUESTED\n'; exit 0`)
	wt := selfTestPythonWorktree(t)

	if _, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
		WorktreePath: wt,
		Focus:        "the test suite",
		SelfTest:     &SelfTestResult{},
		SelfTestCmd:  "",
	}); err != nil {
		t.Fatalf("RunJailedReviewerActivity: %v", err)
	}

	calls := readCalls(t, log)
	if len(calls) != 7 {
		t.Fatalf("%d stub calls, want 7 (six git rides, then the round — no suite command over a discovery-miss tree)", len(calls))
	}
	for _, want := range []string{"Nothing ran", "dead-testing finding", "CHANGES_REQUESTED"} {
		if !strings.Contains(calls[6].Stdin, want) {
			t.Errorf("reviewer prompt should carry the dead-testing face's %q", want)
		}
	}
	// The finding names what the tree carries: the tests-present walk's
	// faces are the prompt's own — the fixture carries app_test.py, and
	// the prompt must not claim the tree is testless.
	if strings.Contains(calls[6].Stdin, "genuinely carries no tests") {
		t.Error("dead-testing prompt mislabels the test-bearing tree as testless")
	}
}

// TestRunJailedAgentActivitySelfRunAppendixPinsTesterLeg pins the tester
// leg end to end: a hands tester round launched with SelfTestCmd rides the
// run's face into the round's own prompt — executed before the round
// launches (the appendix rides the serve transport's start frame) — so the
// round sees its own suite execution and reports it.
func TestRunJailedAgentActivitySelfRunAppendixPinsTesterLeg(t *testing.T) {
	handsNoDeliveryRoundEnv(t)
	log := newStubLog(t)
	// No sh stub: the self-run executes the stubbed runner through the
	// real shell, so the prompt cites the runner's own output.
	stubBin(t, "go", "echo 'tester suite green'; exit 0")
	transport := stubHandsServeDaemon(t, handsServeScriptOf(round(
		serveStarted(0, "sess-selftest-1").step(),
		serveDelivered(1, "the tester outcome").step(),
	)))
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
	if res.Text != "the tester outcome" {
		t.Errorf("res.Text = %q, want the round's delivery", res.Text)
	}

	calls := readCalls(t, log)
	// Calls 0 and 2: the armed leg's two suite executions — the pre-launch
	// self-run and the post-turn gate (Q1's assurance re-scope: the gate
	// re-executes the suite after the round's edits, and a green face
	// delivers with no relaunch). Call 1: the stubbed daemon (the jail
	// argv carries "hands serve" — the pid checks' cmdline tail).
	if len(calls) != 3 {
		t.Fatalf("%d stub calls, want 3 (the pre-launch self-run, the daemon-backed round, the post-turn gate)", len(calls))
	}
	if !samePath(calls[0].Cwd, wt) {
		t.Errorf("self-run cwd = %q, want the worktree", calls[0].Cwd)
	}
	// The appendix rode the round's prompt — hands rounds deliver their
	// prompt on the serve transport's start frame, never subprocess stdin,
	// so the pin reads the daemon's logged wire bytes.
	frames := waitForTransportFrames(t, transport, 1)
	if frames[0].Request == nil {
		t.Fatalf("start frame %v carries no request", frames[0])
	}
	for _, want := range []string{"Daedalus test self-run", "'go' 'test' './...'", "PASS", "tester suite green", "fix the failing tests"} {
		if !strings.Contains(frames[0].Request.Prompt, want) {
			t.Errorf("tester prompt should carry the self-run's %q", want)
		}
	}
}

// TestRunJailedAgentActivityUnarmedPromptStaysUntouched pins the zero
// face: without SelfTestCmd the prompt travels byte-identical — no
// appendix, no self-run — so recorded (replay) rounds keep their shape.
func TestRunJailedAgentActivityUnarmedPromptStaysUntouched(t *testing.T) {
	handsNoDeliveryRoundEnv(t)
	log := newStubLog(t)
	transport := stubHandsServeDaemon(t, handsServeScriptOf(round(
		serveStarted(0, "sess-selftest-2").step(),
		serveDelivered(1, "plain outcome").step(),
	)))
	wt := shortGitRepo(t)
	t.Cleanup(func() { StopHandsServeDaemon(wt) })

	if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "the bare prompt",
	}); err != nil {
		t.Fatalf("RunJailedAgentActivity: %v", err)
	}

	calls := readCalls(t, log)
	if len(calls) != 1 {
		t.Fatalf("%d stub calls, want 1 (the round alone — no self-run)", len(calls))
	}
	// The unarmed round's prompt travels the serve transport untouched —
	// hands rounds read their prompt from the start frame, not stdin.
	frames := waitForTransportFrames(t, transport, 1)
	if frames[0].Request == nil {
		t.Fatalf("start frame %v carries no request", frames[0])
	}
	if !strings.Contains(frames[0].Request.Prompt, "the bare prompt") || strings.Contains(frames[0].Request.Prompt, "Daedalus test self-run") {
		t.Errorf("unarmed prompt drifted: %q", frames[0].Request.Prompt)
	}
}
