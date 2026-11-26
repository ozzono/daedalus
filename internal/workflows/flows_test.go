package workflows

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/ozzono/daedalus/internal/activities"
	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/template"
)

// TestFlowScope pins the per-issue scope segment every flow-derived name
// carries: feature-dev (and pre-field inputs) keep the legacy unscoped
// names so existing history, continue, and recapture stay untouched; every
// other flow is namespaced by its name.
func TestFlowScope(t *testing.T) {
	for _, c := range []struct{ flow, want string }{
		{"", ""},
		{"feature-dev", ""},
		{"investigate", "investigate"},
		{"bug-fix", "bug-fix"},
	} {
		if got := FlowScope(c.flow); got != c.want {
			t.Errorf("FlowScope(%q) = %q, want %q", c.flow, got, c.want)
		}
	}
}

// scopeRecorder captures every VerifyWriteScopeActivity call — the run's
// structural write-scope gate — and answers with its preset result, read at
// dispatch time so a test may set res after record() (the slim stub hands
// the recorder out of stubSlimRun, whose tests script violations then).
// Maybe: flows and runs with no gate on their path legitimately never call
// the activity, and the call-count pins live in the tests' explicit
// len(inputs) assertions.
type scopeRecorder struct {
	env    *testsuite.TestWorkflowEnvironment
	res    activities.ScopeResult
	inputs []activities.ScopeCheckInput
}

func (r *scopeRecorder) record() {
	r.env.OnActivity(activities.VerifyWriteScopeActivity, mock.Anything, mock.Anything).Maybe().
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.ScopeCheckInput); ok {
					r.inputs = append(r.inputs, in)
				}
			}
		}).
		Return(func(ctx context.Context, in activities.ScopeCheckInput) (activities.ScopeResult, error) {
			return r.res, nil
		})
}

// reproGateRecorder captures every ReproFirstGateActivity call and plays
// its script in order before falling back to a reproduced verdict.
type reproGateRecorder struct {
	env    *testsuite.TestWorkflowEnvironment
	inputs []activities.ReproGateInput
	script []activities.ReproResult
}

func (r *reproGateRecorder) record() {
	r.env.OnActivity(activities.ReproFirstGateActivity, mock.Anything, mock.Anything).Maybe().
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.ReproGateInput); ok {
					r.inputs = append(r.inputs, in)
				}
			}
		}).
		Return(func(ctx context.Context, in activities.ReproGateInput) (activities.ReproResult, error) {
			if len(r.script) > 0 {
				step := r.script[0]
				r.script = r.script[1:]
				return step, nil
			}
			return activities.ReproResult{Reproduced: true, Logs: "gate ok"}, nil
		})
}

// TestInvestigateWorkflowHappyPath pins the docs-only flow's shape: the
// investigate prompt opens the run, a single approving docs review leads
// through the write-scope gate to finalize, and the flow-scoped input
// namespaces every derived name (branch, worktree path) under the flow.
func TestInvestigateWorkflowHappyPath(t *testing.T) {
	// The expected prompt below pins the no-bug-dir rendering; a worker host
	// with bug_filing enabled exports DAEDALUS_BUG_DIR into this process.
	t.Setenv(config.BugDirEnv, "")
	env := newTestEnv(t)

	var created activities.WorktreeInput
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.WorktreeInput); ok {
					created = in
				}
			}
		}).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/investigate-issue-42"}, nil).Once()

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	scope := &scopeRecorder{env: env}
	scope.record()
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/investigate-issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	in := baseInput()
	in.Flow = "investigate"
	in.AllowedPaths = []string{"*.md", "docs/"}
	env.ExecuteWorkflow(InvestigateWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if created.Flow != "investigate" {
		t.Errorf("WorktreeInput.Flow = %q, want investigate", created.Flow)
	}
	if ok, err := regexp.MatchString(`^feat/investigate-issue-42-\d{8}-\d{4}$`, created.BranchName); err != nil || !ok {
		t.Errorf("BranchName = %q, want the flow-scoped in-flight branch with the now-f timestamp tail (YYYYMMDD-HHMM)", created.BranchName)
	}
	if len(rec.inputs) != 1 {
		t.Fatalf("agent ran %d times, want 1 (investigate)", len(rec.inputs))
	}
	want, err := template.Investigate("implement the feature", "")
	if err != nil {
		t.Fatalf("build expected investigate prompt: %v", err)
	}
	if rec.inputs[0].Prompt != want {
		t.Errorf("investigate prompt = %q, want %q", rec.inputs[0].Prompt, want)
	}
	if got := rec.inputs[0].Role; got != activities.RoleDev {
		t.Errorf("investigate round Role = %q, want %q", got, activities.RoleDev)
	}
	if len(rev.inputs) != 1 {
		t.Fatalf("reviewer ran %d times, want 1 (docs review)", len(rev.inputs))
	}
	ri := rev.inputs[0]
	if ri.Focus != "the documentation. The task:\n\nimplement the feature" || ri.TestLogs != "" || ri.TestsInScope || ri.ReproInScope || ri.AgentReply != "stub agent output" {
		t.Errorf("docs review input = %+v, want the documentation focus with the task text and the dev relay, no test machinery", ri)
	}
	if got := ri.Role; got != activities.RoleDevReview {
		t.Errorf("docs review Role = %q, want %q", got, activities.RoleDevReview)
	}
	if len(scope.inputs) != 1 {
		t.Fatalf("write-scope gate ran %d times, want 1", len(scope.inputs))
	}
	if !reflect.DeepEqual(scope.inputs[0].Allowed, in.AllowedPaths) || len(scope.inputs[0].Frozen) != 0 {
		t.Errorf("scope check input = %+v, want the flow's allowed paths", scope.inputs[0])
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/investigate-issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	env.AssertExpectations(t)
}

// TestInvestigateWorkflowDocsFixLoop pins the review loop: a docs review
// requesting changes feeds its comments back through the investigate-fix
// prompt inside the same dev session, docs-only fence intact.
func TestInvestigateWorkflowDocsFixLoop(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/investigate-issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "cite the files backing each claim"},
		{Approved: true},
	}}
	rev.record()

	scope := &scopeRecorder{env: env}
	scope.record()
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/investigate-issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	in := baseInput()
	in.Flow = "investigate"
	in.AllowedPaths = []string{"*.md", "docs/"}
	env.ExecuteWorkflow(InvestigateWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(rec.inputs) != 2 {
		t.Fatalf("agent ran %d times, want 2 (investigate, docs-fix)", len(rec.inputs))
	}
	fixPrompt := rec.inputs[1].Prompt
	if !strings.Contains(fixPrompt, "Documentation review feedback") ||
		!strings.Contains(fixPrompt, "cite the files backing each claim") {
		t.Errorf("docs-fix prompt %q should carry the review comments", fixPrompt)
	}
	if !strings.Contains(fixPrompt, "production code and tests stay untouched") {
		t.Errorf("docs-fix prompt %q should keep the docs-only fence", fixPrompt)
	}
	if got := rec.inputs[1].Role; got != activities.RoleDev {
		t.Errorf("docs-fix round Role = %q, want %q (one dev conversation)", got, activities.RoleDev)
	}
	env.AssertExpectations(t)
}

// TestInvestigateWorkflowScopeViolationParks pins the structural half of
// docs-only enforcement: an approved diff that left the docs scope parks
// the run for the maintainer — naming the offending paths — instead of
// finalizing or silently stripping files.
func TestInvestigateWorkflowScopeViolationParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/investigate-issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	scope := &scopeRecorder{env: env, res: activities.ScopeResult{Violations: []string{
		"cmd/main.go: outside this flow's allowed paths",
	}}}
	scope.record()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	in := baseInput()
	in.Flow = "investigate"
	in.AllowedPaths = []string{"*.md", "docs/"}
	env.ExecuteWorkflow(InvestigateWorkflow, in)

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from a write-scope violation")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"write-scope violation",
		"cmd/main.go: outside this flow's allowed paths",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if len(rec.inputs) != 1 {
		t.Errorf("agent ran %d times, want 1 (no fix round after a structural park)", len(rec.inputs))
	}
	env.AssertExpectations(t)
}

// TestTestOnlyWorkflowSuiteLoop pins the test-only flow's shape: the run
// opens directly in the test loop (no implementation phase), suite
// executions record coverage, the reviewer sees each round's coverage with
// the delta against the previous one, the tester's reply is relayed, the
// suite runs with the cover flag, and approval leads through the
// write-scope gate (tests allowed, everything else frozen by omission) to
// finalize.
func TestTestOnlyWorkflowSuiteLoop(t *testing.T) {
	// The expected prompts below pin the no-bug-dir rendering; a worker host
	// with bug_filing enabled exports DAEDALUS_BUG_DIR into this process.
	t.Setenv(config.BugDirEnv, "")
	env := newTestEnv(t)

	var created activities.WorktreeInput
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.WorktreeInput); ok {
					created = in
				}
			}
		}).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/test-only-issue-42"}, nil).Once()

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "cover the error path"},
		{Approved: true},
	}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// The first (green) entry is the preflight gate's baseline; the loop's
	// two suite rounds follow it.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: true, Logs: "ok", Coverage: "40.0"}},
		{result: activities.TestResult{Passed: true, Logs: "ok", Coverage: "50.0"}},
	}

	scope := &scopeRecorder{env: env}
	scope.record()
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/test-only-issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	in := baseInput()
	in.Flow = "test-only"
	in.AllowedPaths = activities.TestPathPatterns
	env.ExecuteWorkflow(TestOnlyWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if created.Flow != "test-only" || !strings.HasPrefix(created.BranchName, "feat/test-only-issue-42-") {
		t.Errorf("WorktreeInput = %+v, want the flow-scoped names", created)
	}
	if created.WorkflowID != "default-test-workflow-id" {
		t.Errorf("WorktreeInput WorkflowID = %q, want the run's execution id (the SDK suite's default here), so the preserve commit names the run", created.WorkflowID)
	}
	if len(rec.inputs) != 2 {
		t.Fatalf("agent ran %d times, want 2 (tests, tests-fix — no implementation round)", len(rec.inputs))
	}
	want, err := template.TestsForTask(in.Prompt, bugDir())
	if err != nil {
		t.Fatalf("build expected tests prompt: %v", err)
	}
	if rec.inputs[0].Prompt != want {
		t.Errorf("opening prompt = %q, want the tests-for-task prompt (the flow opens on the task, not a diff)", rec.inputs[0].Prompt)
	}
	if got := rec.inputs[0].Role; got != activities.RoleTest {
		t.Errorf("tests round Role = %q, want %q", got, activities.RoleTest)
	}
	fixPrompt := rec.inputs[1].Prompt
	if !strings.Contains(fixPrompt, "Test review feedback") ||
		!strings.Contains(fixPrompt, "cover the error path") {
		t.Errorf("test-fix prompt %q should carry the review comments", fixPrompt)
	}
	if got := rec.inputs[1].Role; got != activities.RoleTest {
		t.Errorf("test-fix round Role = %q, want %q", got, activities.RoleTest)
	}
	for i, run := range suiteRec.runs {
		if !run.Cover {
			t.Errorf("suite run %d Cover = false, want the test-only flow to record coverage", i)
		}
	}
	if len(rev.inputs) != 2 {
		t.Fatalf("reviewer ran %d times, want 2", len(rev.inputs))
	}
	if rev.inputs[0].TestLogs != "GO STATEMENT COVERAGE THIS ROUND: 40.0%\n\nok" {
		t.Errorf("first test review logs = %q, want the coverage note ahead of the suite output", rev.inputs[0].TestLogs)
	}
	if !strings.Contains(rev.inputs[1].TestLogs,
		"GO STATEMENT COVERAGE THIS ROUND: 50.0% (previous round: 40.0%)") {
		t.Errorf("second test review logs = %q, want this round's coverage with the delta", rev.inputs[1].TestLogs)
	}
	for i, ri := range rev.inputs {
		if ri.Focus != "the test suite. The task:\n\nimplement the feature" || !ri.TestsInScope || ri.ReproInScope || ri.AgentReply != "stub agent output" {
			t.Errorf("test review %d input = %+v, want the suite focus with the task text, tests in scope, and the tester's relay", i, ri)
		}
		if got := ri.Role; got != activities.RoleTestReview {
			t.Errorf("test review %d Role = %q, want %q", i, got, activities.RoleTestReview)
		}
	}
	if len(scope.inputs) != 1 || !reflect.DeepEqual(scope.inputs[0].Allowed, activities.TestPathPatterns) {
		t.Errorf("scope check inputs = %+v, want one check against the test-path policy", scope.inputs)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/test-only-issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	env.AssertExpectations(t)
}

// TestTestOnlyWorkflowRebuildRound pins the flow's one dev-code path: a
// test-review REBUILD — a finding the test-only agent cannot apply because
// the fix is an implementation change — spends a dev-role rebuild round on
// the finding, puts the rebuilt implementation code in front of the code
// reviewer (unreviewed code never finalizes), and resumes the test loop,
// where the reviewer sees the rebuild round's reply — not the pre-rebuild
// tester's — and a green suite plus approval finalizes. Only a spent
// rebuild cap (maxTestPhaseRebuilds) parks the run for the maintainer; a
// single REBUILD never does.
func TestTestOnlyWorkflowRebuildRound(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/test-only-issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "wrote the covering test"}},
		{result: activities.AgentRunResult{Text: "rebuilt the handler"}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: activities.ReviewResult{Rebuild: true, Comments: "handler drops the error path"}},
		{result: activities.ReviewResult{Approved: true}},
	}, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	stubTestPhase(env)

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/test-only-issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Return(nil).Once()

	in := baseInput()
	in.Flow = "test-only"
	in.AllowedPaths = activities.TestPathPatterns
	env.ExecuteWorkflow(TestOnlyWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(rec.inputs) != 2 {
		t.Fatalf("agent ran %d times, want 2 (tests, dev rebuild)", len(rec.inputs))
	}
	if got := rec.inputs[1].Role; got != activities.RoleDev {
		t.Errorf("rebuild round Role = %q, want %q (the flow's one dev-code path)", got, activities.RoleDev)
	}
	if !strings.Contains(rec.inputs[1].Prompt, "handler drops the error path") {
		t.Errorf("rebuild prompt %q should carry the reviewer's finding", rec.inputs[1].Prompt)
	}
	if len(rev.inputs) != 3 {
		t.Fatalf("reviewer ran %d times, want 3 (test review rebuild, code review of the rebuild, test review approval)", len(rev.inputs))
	}
	if got := rev.inputs[1].Role; got != activities.RoleDevReview {
		t.Errorf("post-rebuild review Role = %q, want %q (the rebuilt implementation code is reviewed before the test loop resumes)", got, activities.RoleDevReview)
	}
	if got := rev.inputs[2].Role; got != activities.RoleTestReview {
		t.Errorf("final review Role = %q, want %q (the test loop resumed after the rebuild's code review)", got, activities.RoleTestReview)
	}
	if got := rev.inputs[2].AgentReply; got != "rebuilt the handler" {
		t.Errorf("final review AgentReply = %q, want the rebuild round's reply — the pre-rebuild tester's reply describes a change the reviewer is not looking at", got)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/test-only-issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	env.AssertExpectations(t)
}

// TestTestOnlyWorkflowRebuildLiftsScopeCheckAtFinalize pins the rebuild
// path's finalize side: the AllowedPaths lift happens at finalize, not at
// the rebuild — a run that spent a rebuild skips the structural write-scope
// check for the whole tree (the approved implementation change rides the
// working tree, and the test-path-only policy would park on it), while a
// run without a rebuild keeps the check (pinned by
// TestTestOnlyWorkflowSuiteLoop's one scope call).
func TestTestOnlyWorkflowRebuildLiftsScopeCheckAtFinalize(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/test-only-issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: activities.ReviewResult{Rebuild: true, Comments: "handler drops the error path"}},
	}, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	stubTestPhase(env)

	scope := &scopeRecorder{env: env}
	scope.record()
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/test-only-issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Return(nil).Once()

	in := baseInput()
	in.Flow = "test-only"
	in.AllowedPaths = activities.TestPathPatterns
	env.ExecuteWorkflow(TestOnlyWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(rec.inputs) != 2 {
		t.Fatalf("agent ran %d times, want 2 (tests, dev rebuild)", len(rec.inputs))
	}
	if len(rev.inputs) != 3 {
		t.Fatalf("reviewer ran %d times, want 3 (test rebuild, code review, test approval)", len(rev.inputs))
	}
	if len(scope.inputs) != 0 {
		t.Errorf("write-scope gate ran %d times, want 0 — a rebuild spent lifts the check for the run", len(scope.inputs))
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/test-only-issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	env.AssertExpectations(t)
}

// TestTestOnlyWorkflowRedSuiteSkipsReview pins the red half of the loop:
// the first red routes through the entry classification — the one reviewer
// round a red suite engages — whose move-forward-green directives ride the
// tester fix prompt alongside the failure logs, and the green round after
// the fix is the first suite review, whose approval finalizes through the
// intact test-path scope check.
func TestTestOnlyWorkflowRedSuiteSkipsReview(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/test-only-issue-42"}, nil)

	rec := &agentRecorder{env: env, result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-s1"}}
	rec.record()
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: activities.ReviewResult{Comments: "TestRepair is intended-new: assert the repaired message."}},
	}, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// Green preflight baseline; the loop's round is red; the post-fix
	// round falls back to green.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestRepair\nrepair blew up"}},
	}

	scope := &scopeRecorder{env: env}
	scope.record()
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/test-only-issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	in := baseInput()
	in.Flow = "test-only"
	in.AllowedPaths = activities.TestPathPatterns
	env.ExecuteWorkflow(TestOnlyWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/test-only-issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	if len(rec.inputs) != 2 {
		t.Fatalf("agent ran %d times, want 2 (tests, tests-fix)", len(rec.inputs))
	}
	fixPrompt := rec.inputs[1].Prompt
	for _, want := range []string{
		"Tests failed with output:",
		"--- FAIL: TestRepair",
		"Fix the tests so they pass.",
		"Test review feedback",
		"TestRepair is intended-new",
	} {
		if !strings.Contains(fixPrompt, want) {
			t.Errorf("test-fix prompt %q should contain %q (the red round's logs and the classification's directives)", fixPrompt, want)
		}
	}
	if got := rec.inputs[1].Role; got != activities.RoleTest {
		t.Errorf("test-fix round Role = %q, want %q", got, activities.RoleTest)
	}
	if got := rec.inputs[1].SessionID; got != "test-s1" {
		t.Errorf("test-fix round SessionID = %q, want the tester session", got)
	}
	// The reviewer's two calls: the red round's entry classification, then
	// the post-fix green round's suite review.
	if len(rev.inputs) != 2 {
		t.Fatalf("reviewer ran %d times, want 2 (triage, the green round's test review)", len(rev.inputs))
	}
	triage := rev.inputs[0]
	if got := triage.Role; got != activities.RoleTriage || !triage.Triage {
		t.Errorf("entry classification Role/Triage = %q/%v, want the triage framing on %q", triage.Role, triage.Triage, activities.RoleTriage)
	}
	if triage.TestLogs != "--- FAIL: TestRepair\nrepair blew up" {
		t.Errorf("entry classification TestLogs = %q, want the red round's output", triage.TestLogs)
	}
	if triage.AgentReply != "tester reply" {
		t.Errorf("entry classification AgentReply = %q, want the tester's opener reply (the handoff's account)", triage.AgentReply)
	}
	if triage.Baseline != "green" {
		t.Errorf("entry classification Baseline = %q, want the preflight gate's face", triage.Baseline)
	}
	if got := rev.inputs[1].TestLogs; got != "ok" {
		t.Errorf("test review logs = %q, want the green round's output — the failing logs went to the tester, not a reviewer", got)
	}
	if len(suiteRec.runs) != 3 {
		t.Errorf("suite ran %d times, want 5 (baseline, the red round, post-fix, extra rounds)", len(suiteRec.runs))
	}
	if len(scope.inputs) != 1 {
		t.Errorf("write-scope gate ran %d times, want 1 (no rebuild spent — the red round fixed without one)", len(scope.inputs))
	}
	env.AssertExpectations(t)
}

// TestTestOnlyWorkflowTriageRebuildRearms pins the flow's entry
// classification. The flow opens on its red baseline by identity — so the
// classification's baseline face rides "red" — and the first red loop
// round routes through a RoleTriage round: a REBUILD verdict spends the
// same rebuildRound a test-review REBUILD does, the classification
// inventory riding as the dev round's finding, and the gate re-arms so the
// next red opens a FRESH classification conversation whose
// changes-requested directives ride the tester's fix round. The rebuilt
// state passes the code review before the loop resumes, and the resumed
// test review sees the fix round's reply — never the pre-rebuild tester's.
func TestTestOnlyWorkflowTriageRebuildRearms(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/test-only-issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-s1"}},
		{result: activities.AgentRunResult{Text: "rebuilt the helper", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "updated the stale test", SessionID: "test-s1"}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: activities.ReviewResult{
			Rebuild:   true,
			Comments:  "TestHelper is not allowed: the helper panics on empty input — rebuild the implementation.",
			SessionID: "triage-a",
		}},
		{result: activities.ReviewResult{
			Comments:  "TestStale is allowed to fail: update it to the fixed helper.",
			SessionID: "triage-b",
		}},
		{result: activities.ReviewResult{Approved: true}},
		{result: activities.ReviewResult{Approved: true}},
	}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// The red preflight baseline is the flow's input (the identity
	// exemption opens on it); the loop's round is red and classifies
	// REBUILD; the post-rebuild round is red again and classifies
	// changes-requested; the fixed round falls back to green.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestBase"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestHelper"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestStale"}},
	}

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/test-only-issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	in := baseInput()
	in.Flow = "test-only"
	in.AllowedPaths = activities.TestPathPatterns
	env.ExecuteWorkflow(TestOnlyWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/test-only-issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	// Agent rounds: tests, rebuild, tests-fix.
	if len(rec.inputs) != 3 {
		t.Fatalf("agent ran %d times, want 3 (tests, rebuild, tests-fix)", len(rec.inputs))
	}
	rebuild := rec.inputs[1]
	if got := rebuild.Role; got != activities.RoleDev {
		t.Errorf("rebuild round Role = %q, want %q (the rebuild is this flow's one dev-code path)", got, activities.RoleDev)
	}
	if rebuild.SessionID != "" {
		t.Errorf("rebuild round SessionID = %q, want empty — the test-only flow's rebuild is its first dev round, so the dev conversation opens cold (feature-dev's rebuild resumes the phase-1 dev session; this flow has none to resume)", rebuild.SessionID)
	}
	if !strings.Contains(rebuild.Prompt, "the helper panics on empty input") {
		t.Errorf("rebuild prompt %q should carry the classification's not-allowed inventory as the finding", rebuild.Prompt)
	}
	if !strings.Contains(rec.inputs[2].Prompt, "TestStale is allowed to fail") {
		t.Errorf("fix prompt %q should carry the fresh classification's move-forward-green directives", rec.inputs[2].Prompt)
	}
	// Reviewer rounds: triage, triage, the rebuild's code review, the
	// resumed test review.
	if len(rev.inputs) != 4 {
		t.Fatalf("reviewer ran %d times, want 4 (triage, triage, code, test)", len(rev.inputs))
	}
	first, second := rev.inputs[0], rev.inputs[1]
	if got := first.Role; got != activities.RoleTriage || !first.Triage {
		t.Errorf("first classification Role/Triage = %q/%v, want the triage framing on %q", first.Role, first.Triage, activities.RoleTriage)
	}
	if first.Baseline != "red" {
		t.Errorf("first classification Baseline = %q, want the red preflight face the flow opened on", first.Baseline)
	}
	if first.TestLogs != "--- FAIL: TestHelper" {
		t.Errorf("first classification TestLogs = %q, want the red round's output", first.TestLogs)
	}
	if first.AgentReply != "tester reply" {
		t.Errorf("first classification AgentReply = %q, want the tester's opener reply", first.AgentReply)
	}
	if first.SessionID != "" {
		t.Errorf("first classification SessionID = %q, want empty (each entry opens a fresh conversation)", first.SessionID)
	}
	// The re-arm: no classification verdict (or conversation) survives the
	// dev-loop restart.
	if second.Role != activities.RoleTriage || second.TestLogs != "--- FAIL: TestStale" {
		t.Errorf("second classification = %+v, want a fresh triage round on the post-rebuild red", second)
	}
	if second.SessionID != "" {
		t.Errorf("second classification SessionID = %q, want empty — the re-arm clears the conversation triage-a", second.SessionID)
	}
	if second.AgentReply != "rebuilt the helper" {
		t.Errorf("second classification AgentReply = %q, want the rebuild round's reply (the latest handoff)", second.AgentReply)
	}
	if got := rev.inputs[2].Role; got != activities.RoleDevReview {
		t.Errorf("post-rebuild review Role = %q, want %q (the rebuilt code is reviewed before the loop resumes)", got, activities.RoleDevReview)
	}
	if got := rev.inputs[3].Role; got != activities.RoleTestReview {
		t.Errorf("final review Role = %q, want %q", got, activities.RoleTestReview)
	}
	if got := rev.inputs[3].AgentReply; got != "updated the stale test" {
		t.Errorf("final review AgentReply = %q, want the fix round's reply — the reviewer sees the change actually made", got)
	}
	if len(suiteRec.runs) != 5 {
		t.Errorf("suite ran %d times, want 5 (the red baseline, the two classified reds, the fixed round, extra re-validation)", len(suiteRec.runs))
	}
	env.AssertExpectations(t)
}

// TestTestOnlyWorkflowRedStreakCapParks pins the red path's one bound in
// the flow that lives on it: the eighth consecutive post-entry red suite
// round parks the run for a maintainer restart instead of looping on the
// tester forever. The entry classification sits ahead of the loop (its
// round is the gate, not the loop, and it costs no streak), and after it
// every red counts, raw and consecutive: every red round here fails
// differently (the tester's fix rounds visibly move the failure), and none
// of that progress resets the streak — a green round is the only reset.
// The park carries the last round's failure inventory; the attempt's work
// is preserved (cleanup, no finalize, no reviewer round after the gate).
func TestTestOnlyWorkflowRedStreakCapParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/test-only-issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	// The reviewer's mock is Maybe-registered and self-counting: the entry
	// classification engages it once (the zero verdict routes
	// changes-requested), the post-entry red rounds engage no reviewer, so
	// the one-call assertion below is the pin — and an expectation that
	// requires no call cannot fail AssertExpectations on the run that
	// legitimately never reviews again.
	var reviewCalls int
	env.OnActivity(activities.RunJailedReviewerActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { reviewCalls++ }).
		Return(activities.ReviewResult{}, nil).Maybe()

	_, suiteRec := stubTestPhase(env)
	// Green preflight baseline, the classified entry red, then eight
	// post-entry red rounds whose failures differ round to round — diff
	// progress between reds must not buy the loop another life.
	script := []suiteStep{{result: activities.TestResult{Passed: true, Logs: "ok"}}}
	for i := 1; i <= 9; i++ {
		script = append(script, suiteStep{result: activities.TestResult{
			Passed: false,
			Logs:   fmt.Sprintf("--- FAIL: TestRepair (round %d)", i),
		}})
	}
	suiteRec.script = script

	var cleanupCount int
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { cleanupCount++ }).
		Return(nil).Once()

	// If the cap regresses, the repeating stubs would feed this loop
	// forever — bound the test so the regression fails fast instead of
	// hanging until the go-test timeout.
	env.SetTestTimeout(30 * time.Second)

	in := baseInput()
	in.Flow = "test-only"
	in.AllowedPaths = activities.TestPathPatterns
	env.ExecuteWorkflow(TestOnlyWorkflow, in)

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from the red-streak cap parking the run")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"test phase exceeded 8 consecutive red rounds",
		"last failure inventory:",
		"--- FAIL: TestRepair (round 9)",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// Agent rounds: the opener and one fix per red round except the last —
	// the classified entry red's fix plus one per post-entry red, with the
	// park preceding the ninth round's fix.
	if len(rec.inputs) != 9 {
		t.Errorf("agent ran %d times, want 9 (tests + 8 tests-fix; none after the park)", len(rec.inputs))
	}
	if reviewCalls != 1 {
		t.Errorf("reviewer ran %d times, want 1 (the entry classification only — the post-entry loop is ungated)", reviewCalls)
	}
	if len(suiteRec.runs) != 10 {
		t.Errorf("suite ran %d times, want 11 (baseline + 9 red rounds, extra round)", len(suiteRec.runs))
	}
	if cleanupCount != 1 {
		t.Errorf("cleanup ran %d times, want 1 (the attempt's work is preserved for continue)", cleanupCount)
	}
	env.AssertExpectations(t)
}

// TestTestOnlyWorkflowRedSuiteSkipsReview pins the red half of the loop:
// a red suite engages no reviewer round at all — the failing logs ride the
// tester fix prompt directly — and the green round after the fix is the
// first suite review, whose approval finalizes through the intact
// test-path scope check.
func TestTestOnlyWorkflowRedSuiteSkipsReview(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/test-only-issue-42"}, nil)

	rec := &agentRecorder{env: env, result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-s1"}}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// Green preflight baseline; the loop's round is red; the post-fix
	// round falls back to green.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestRepair\nrepair blew up"}},
	}

	scope := &scopeRecorder{env: env}
	scope.record()
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/test-only-issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	in := baseInput()
	in.Flow = "test-only"
	in.AllowedPaths = activities.TestPathPatterns
	env.ExecuteWorkflow(TestOnlyWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/test-only-issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	if len(rec.inputs) != 2 {
		t.Fatalf("agent ran %d times, want 2 (tests, tests-fix)", len(rec.inputs))
	}
	fixPrompt := rec.inputs[1].Prompt
	for _, want := range []string{
		"Tests failed with output:",
		"--- FAIL: TestRepair",
		"Fix the tests so they pass.",
	} {
		if !strings.Contains(fixPrompt, want) {
			t.Errorf("test-fix prompt %q should contain %q (the red round's logs ride the fix prompt)", fixPrompt, want)
		}
	}
	if strings.Contains(fixPrompt, "Test review feedback") {
		t.Errorf("test-fix prompt %q carries review feedback — a red suite engages no reviewer round", fixPrompt)
	}
	if got := rec.inputs[1].Role; got != activities.RoleTest {
		t.Errorf("test-fix round Role = %q, want %q", got, activities.RoleTest)
	}
	if got := rec.inputs[1].SessionID; got != "test-s1" {
		t.Errorf("test-fix round SessionID = %q, want the tester session", got)
	}
	// The reviewer's one call: the post-fix green round's suite review —
	// the red round engaged no reviewer, triage or otherwise.
	if len(rev.inputs) != 1 {
		t.Fatalf("reviewer ran %d times, want 1 (the green round's test review only)", len(rev.inputs))
	}
	review := rev.inputs[0]
	if got := review.Role; got != activities.RoleTestReview || review.Triage {
		t.Errorf("review Role/Triage = %q/%v, want the test-review framing, not a triage round", review.Role, review.Triage)
	}
	if got := review.TestLogs; got != "ok" {
		t.Errorf("test review logs = %q, want the green round's output — the failing logs went to the tester, not a reviewer", got)
	}
	if len(suiteRec.runs) != 3 {
		t.Errorf("suite ran %d times, want 3 (baseline, the red round, post-fix)", len(suiteRec.runs))
	}
	if len(scope.inputs) != 1 {
		t.Errorf("write-scope gate ran %d times, want 1 (no rebuild spent — the red round fixed without one)", len(scope.inputs))
	}
	env.AssertExpectations(t)
}

// TestTestOnlyWorkflowRedStreakCapParks pins the red path's one bound in
// the flow that lives on it: the eighth consecutive red suite round
// parks the run for a maintainer restart instead of looping on the
// tester forever. There is no entry-classification round: every red
// round counts raw and consecutive from the start, and none of that
// progress resets the streak — a green round is the only reset. The
// park carries the last round's failure inventory; the attempt's work
// is preserved (cleanup, no finalize, no reviewer round after the gate).
func TestTestOnlyWorkflowRedStreakCapParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/test-only-issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()

	_, suiteRec := stubTestPhase(env)
	// Green preflight baseline, then nine red rounds whose failures
	// differ round to round — diff progress between reds must not buy
	// the loop another life. The streak starts from the first red
	// round; the cap at 8 parks after the eighth red round.
	script := []suiteStep{{result: activities.TestResult{Passed: true, Logs: "ok"}}}
	for i := 1; i <= 9; i++ {
		script = append(script, suiteStep{result: activities.TestResult{
			Passed: false,
			Logs:   fmt.Sprintf("--- FAIL: TestRepair (round %d)", i),
		}})
	}
	suiteRec.script = script

	var cleanupCount int
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { cleanupCount++ }).
		Return(nil).Once()

	// If the cap regresses, the repeating stubs would feed this loop
	// forever — bound the test so the regression fails fast instead of
	// hanging until the go-test timeout.
	env.SetTestTimeout(30 * time.Second)

	in := baseInput()
	in.Flow = "test-only"
	in.AllowedPaths = activities.TestPathPatterns
	env.ExecuteWorkflow(TestOnlyWorkflow, in)

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from the red-streak cap parking the run")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"test phase exceeded 8 consecutive red rounds",
		"last failure inventory:",
		"--- FAIL: TestRepair (round 8)",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// Agent rounds: the opener plus one fix per red round that does not
	// park — reds 1 through 7 each get a fix; the eighth parks before its
	// fix would run.
	if len(rec.inputs) != 8 {
		t.Errorf("agent ran %d times, want 8 (1 opener + 7 tests-fix; "+
			"the 8th red round triggers the park before its fix)", len(rec.inputs))
	}
	if len(suiteRec.runs) != 9 {
		t.Errorf("suite ran %d times, want 9 (1 baseline + 8 red rounds; "+
			"the 9th red round never runs, the park triggers after the 8th)", len(suiteRec.runs))
	}
	if cleanupCount != 1 {
		t.Errorf("cleanup ran %d times, want 1 (the attempt's work is preserved for continue)", cleanupCount)
	}
	env.AssertExpectations(t)
}

// TestRefactorWorkflowLoop pins the behavior-frozen flow: the refactor
// prompt opens the run, a red suite still goes to the reviewer (who judges
// structure), both the red logs and the comments travel in the fix prompt,
// and approval leads through the frozen-path gate to finalize.
func TestRefactorWorkflowLoop(t *testing.T) {
	// The expected prompt below pins the no-bug-dir rendering; a worker host
	// with bug_filing enabled exports DAEDALUS_BUG_DIR into this process.
	t.Setenv(config.BugDirEnv, "")
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "extract the parser"},
		{Approved: true},
	}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// The green first entry is the preflight gate's baseline; the loop's
	// red round follows it.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestParse"}},
	}

	scope := &scopeRecorder{env: env}
	scope.record()
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	in := baseInput()
	in.Flow = "refactor"
	in.FrozenPaths = activities.TestPathPatterns
	env.ExecuteWorkflow(RefactorWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(rec.inputs) != 2 {
		t.Fatalf("agent ran %d times, want 2 (refactor, refactor-fix)", len(rec.inputs))
	}
	want, err := template.Refactor("implement the feature", "")
	if err != nil {
		t.Fatalf("build expected refactor prompt: %v", err)
	}
	if rec.inputs[0].Prompt != want {
		t.Errorf("refactor prompt = %q, want %q", rec.inputs[0].Prompt, want)
	}
	fixPrompt := rec.inputs[1].Prompt
	for _, want := range []string{
		"The frozen test suite failed under the refactoring:",
		"--- FAIL: TestParse",
		"Code review feedback on the refactoring:",
		"extract the parser",
	} {
		if !strings.Contains(fixPrompt, want) {
			t.Errorf("refactor-fix prompt %q should contain %q", fixPrompt, want)
		}
	}
	for i, run := range suiteRec.runs {
		if run.Cover {
			t.Errorf("suite run %d Cover = true, want coverage only in the test-only flow", i)
		}
	}
	if len(rev.inputs) != 2 {
		t.Fatalf("reviewer ran %d times, want 2", len(rev.inputs))
	}
	if rev.inputs[0].Focus != "the refactoring. The task:\n\nimplement the feature" || rev.inputs[0].TestLogs != "--- FAIL: TestParse" ||
		rev.inputs[0].TestsInScope || rev.inputs[0].ReproInScope || rev.inputs[0].AgentReply != "stub agent output" {
		t.Errorf("refactor review input = %+v, want the refactoring focus with the task text, the red logs, and the dev relay", rev.inputs[0])
	}
	if len(scope.inputs) != 1 || !reflect.DeepEqual(scope.inputs[0].Frozen, activities.TestPathPatterns) ||
		len(scope.inputs[0].Allowed) != 0 {
		t.Errorf("scope check inputs = %+v, want one check against the frozen test paths", scope.inputs)
	}
	env.AssertExpectations(t)
}

// TestBugFixWorkflowReproGateLoops pins the repro-first gate: a green suite
// whose diff-tests pass on the pre-fix code is not a reviewable diff — the
// gate's reason feeds back as a red round with no review — and only a real
// repro (gate reproduced) reaches the reviewer in the repro framing, then
// finalize without a write-scope gate (the flow has no path policy).
func TestBugFixWorkflowReproGateLoops(t *testing.T) {
	// The expected prompt below pins the no-bug-dir rendering; a worker host
	// with bug_filing enabled exports DAEDALUS_BUG_DIR into this process.
	t.Setenv(config.BugDirEnv, "")
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	gate := &reproGateRecorder{env: env, script: []activities.ReproResult{
		{Reproduced: false, Logs: "REPRO-FIRST GATE FAILED: the diff's test files (repro_test.go) pass on the pre-fix code"},
	}}
	gate.record()

	scope := &scopeRecorder{env: env}
	scope.record()
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	in := baseInput()
	in.Flow = "bug-fix"
	env.ExecuteWorkflow(BugFixWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(rec.inputs) != 2 {
		t.Fatalf("agent ran %d times, want 2 (bug-fix, fix after the gate refusal)", len(rec.inputs))
	}
	want, err := template.BugFix("implement the feature", "")
	if err != nil {
		t.Fatalf("build expected bug-fix prompt: %v", err)
	}
	if rec.inputs[0].Prompt != want {
		t.Errorf("bug-fix prompt = %q, want %q", rec.inputs[0].Prompt, want)
	}
	fixPrompt := rec.inputs[1].Prompt
	if !strings.Contains(fixPrompt,
		"REPRO-FIRST GATE FAILED: the diff's test files (repro_test.go) pass on the pre-fix code") {
		t.Errorf("fix prompt %q should carry the gate's refusal", fixPrompt)
	}
	if strings.Contains(fixPrompt, "Code review feedback") {
		t.Errorf("fix prompt %q should carry no review comments (the gate round never reached a reviewer)", fixPrompt)
	}
	if len(gate.inputs) != 2 {
		t.Fatalf("repro gate ran %d times, want 2 (refused round, reproduced round)", len(gate.inputs))
	}
	if len(suiteRec.runs) != 3 {
		t.Fatalf("suite ran %d times, want 4 (preflight baseline plus one per loop round, extra round)", len(suiteRec.runs))
	}
	if gate.inputs[0].Command != "go test ./..." || gate.inputs[0].RepoPath != "/repo" ||
		gate.inputs[0].WorktreePath != "/wt/issue-42" {
		t.Errorf("gate input = %+v, want the resolved command in the run's worktree", gate.inputs[0])
	}
	if len(rev.inputs) != 1 {
		t.Fatalf("reviewer ran %d times, want 1 (only the reproduced round)", len(rev.inputs))
	}
	ri := rev.inputs[0]
	if ri.Focus != "the bug fix and its reproducing test. The task:\n\nimplement the feature" || !ri.ReproInScope || ri.TestsInScope || ri.AgentReply != "stub agent output" {
		t.Errorf("bug-fix review input = %+v, want the repro framing with the task text and the dev relay", ri)
	}
	if !strings.HasPrefix(ri.TestLogs, "REPRO-FIRST GATE: passed — ") {
		t.Errorf("bug-fix review logs = %q, want the gate's pass note prefixed", ri.TestLogs)
	}
	if len(scope.inputs) != 0 {
		t.Errorf("write-scope gate ran %d times, want 0 (bug-fix has no path policy)", len(scope.inputs))
	}
	env.AssertExpectations(t)
}

// TestBugFixWorkflowRedSuiteSkipsGate pins the gate's precondition: a red
// suite is its own finding and goes straight to the reviewer with its logs —
// the repro gate only means something on a green suite, so it never runs.
func TestBugFixWorkflowRedSuiteSkipsGate(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "the fix is too wide"},
		{Approved: true},
	}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// The green first entry is the preflight gate's baseline; the loop's
	// red round follows it.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestFix"}},
	}

	gate := &reproGateRecorder{env: env}
	gate.record()

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	in := baseInput()
	in.Flow = "bug-fix"
	env.ExecuteWorkflow(BugFixWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	// The gate only runs on a green suite: the red round skips it, the
	// second (green) round runs it and comes back reproduced.
	if len(gate.inputs) != 1 {
		t.Errorf("repro gate ran %d times, want 1 (only on the green round)", len(gate.inputs))
	}
	if len(rec.inputs) != 2 {
		t.Fatalf("agent ran %d times, want 2 (bug-fix, fix after review)", len(rec.inputs))
	}
	fixPrompt := rec.inputs[1].Prompt
	for _, want := range []string{
		"The test suite failed:",
		"--- FAIL: TestFix",
		"Code review feedback on the fix:",
		"the fix is too wide",
	} {
		if !strings.Contains(fixPrompt, want) {
			t.Errorf("fix prompt %q should contain %q", fixPrompt, want)
		}
	}
	if len(rev.inputs) != 2 {
		t.Fatalf("reviewer ran %d times, want 2 (red round, green+reproduced round)", len(rev.inputs))
	}
	if rev.inputs[0].TestLogs != "--- FAIL: TestFix" {
		t.Errorf("red-round review logs = %q, want the failing output without a gate prefix", rev.inputs[0].TestLogs)
	}
	if !strings.HasPrefix(rev.inputs[1].TestLogs, "REPRO-FIRST GATE: passed — ") {
		t.Errorf("green-round review logs = %q, want the gate's pass note prefixed", rev.inputs[1].TestLogs)
	}
	env.AssertExpectations(t)
}

// TestFlowsParkOnNeedsMaintainer pins the halt path in the flows whose
// label differs from feature-dev's: a NEEDS_MAINTAINER verdict parks the
// run with the flow's own halt label and the reviewer's comments.
func TestFlowsParkOnNeedsMaintainer(t *testing.T) {
	flows := []struct {
		name  string
		fn    func(workflowContext, PipelineInput) (string, error)
		flow  string
		label string
	}{
		// feature-dev's labels are pinned in its own tests; the docs and
		// test loops carry differently-worded halts.
		{"investigate", InvestigateWorkflow, "investigate", "docs review halted the run"},
		{"test-only", TestOnlyWorkflow, "test-only", "test review halted the run"},
		{"refactor", RefactorWorkflow, "refactor", "code review halted the run"},
		{"bug-fix", BugFixWorkflow, "bug-fix", "code review halted the run"},
	}
	for _, f := range flows {
		t.Run(f.name, func(t *testing.T) {
			env := newTestEnv(t)
			env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
				Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
			rec := &agentRecorder{env: env}
			rec.record()
			rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
				{NeedsMaintainer: true, Comments: "needs a secret only the maintainer holds"},
			}}
			rev.record()
			stubTestPhase(env)
			gate := &reproGateRecorder{env: env}
			gate.record()
			env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

			in := baseInput()
			in.Flow = f.flow
			env.ExecuteWorkflow(f.fn, in)

			err := env.GetWorkflowError()
			if err == nil {
				t.Fatal("want workflow error from a NEEDS_MAINTAINER verdict")
			}
			for _, want := range []string{
				ErrAwaitingMaintainer.Error(),
				f.label,
				"needs a secret only the maintainer holds",
			} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("park error %q should contain %q", err, want)
				}
			}
			env.AssertExpectations(t)
		})
	}
}

// TestFlowsPreflightGateParksOnRedBaseline pins the gate itself: a suite
// that is red on the untouched worktree parks the run before any session
// starts — no agent or reviewer round runs, the baseline ran once in the
// run's own worktree, and the park names the command whose baseline failed.
// (Investigate's exemption is pinned by its own tests: they complete with
// no test-phase mocks at all, which a gate there would fail on. Test-only's
// identity exemption — the gate opens for it by construction — is pinned by
// TestTestOnlyWorkflowOpensOnRedBaseline below.)
func TestFlowsPreflightGateParksOnRedBaseline(t *testing.T) {
	flows := []struct {
		name string
		fn   func(workflowContext, PipelineInput) (string, error)
		flow string
	}{
		{"feature-dev", FeatureDevWorkflow, ""},
		{"refactor", RefactorWorkflow, "refactor"},
		{"bug-fix", BugFixWorkflow, "bug-fix"},
	}
	for _, f := range flows {
		t.Run(f.name, func(t *testing.T) {
			env := newTestEnv(t)
			env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
				Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
			var agentCalls, reviewCalls int
			env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
				Run(func(args mock.Arguments) { agentCalls++ }).
				Return(activities.AgentRunResult{}, nil).Maybe()
			env.OnActivity(activities.RunJailedReviewerActivity, mock.Anything, mock.Anything).
				Run(func(args mock.Arguments) { reviewCalls++ }).
				Return(activities.ReviewResult{}, nil).Maybe()
			_, suiteRec := stubTestPhase(env)
			suiteRec.script = []suiteStep{
				{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestBase"}},
			}
			var cleanupCount int
			env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
				Run(func(args mock.Arguments) { cleanupCount++ }).
				Return(nil).Once()

			in := baseInput()
			in.Flow = f.flow
			env.ExecuteWorkflow(f.fn, in)

			err := env.GetWorkflowError()
			if err == nil {
				t.Fatal("want workflow error from a red preflight baseline")
			}
			for _, want := range []string{
				ErrAwaitingMaintainer.Error(),
				"preflight gate failed — the suite must be green before a session starts:",
				"go test ./...",
			} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("park error %q should contain %q", err, want)
				}
			}
			if agentCalls != 0 || reviewCalls != 0 {
				t.Errorf("agent ran %d times, reviewer %d — want 0 and 0 (no session may start on a red baseline)",
					agentCalls, reviewCalls)
			}
			if len(suiteRec.runs) != 1 || suiteRec.runs[0].WorktreePath != "/wt/issue-42" {
				t.Errorf("suite runs = %+v, want one baseline run in the run's own worktree", suiteRec.runs)
			}
			if cleanupCount != 1 {
				t.Errorf("cleanup ran %d times, want 1 (the untouched worktree is preserved for continue)", cleanupCount)
			}
			env.AssertExpectations(t)
		})
	}
}

// TestFlowsPreflightSkipOpensOnRedBaseline pins the gate's opt-out: a run
// whose input carries SkipPreflight (`daedalus run --skip-preflight`) opens
// on a red baseline instead of parking — the baseline suite still ran once
// in the run's own worktree and its red result is on record, but every
// gated flow proceeds into its rounds, the worktree's recorded base sha
// rides into every review round, and the run finalizes like any other.
func TestFlowsPreflightSkipOpensOnRedBaseline(t *testing.T) {
	flows := []struct {
		name      string
		fn        func(workflowContext, PipelineInput) (string, error)
		flow      string
		agentRuns int
		reviews   int
	}{
		{"feature-dev", FeatureDevWorkflow, "", 2, 2},
		{"test-only", TestOnlyWorkflow, "test-only", 1, 1},
		{"refactor", RefactorWorkflow, "refactor", 1, 1},
		{"bug-fix", BugFixWorkflow, "bug-fix", 1, 1},
	}
	for _, f := range flows {
		t.Run(f.name, func(t *testing.T) {
			env := newTestEnv(t)
			env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
				Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42", BaseHead: "base111"}, nil)
			rec := &agentRecorder{env: env}
			rec.record()
			rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
			rev.record()
			_, suiteRec := stubTestPhase(env)
			// The red first entry is the preflight gate's baseline; the
			// flow's own rounds run on the green fallback.
			suiteRec.script = []suiteStep{
				{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestBase"}},
			}
			gate := &reproGateRecorder{env: env}
			gate.record()
			env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
				Return("daedalus/issue-42-1", nil).Once()
			env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
				Return(nil).Once()

			in := baseInput()
			in.Flow = f.flow
			in.SkipPreflight = true
			env.ExecuteWorkflow(f.fn, in)

			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow error: %v (a skipped gate opens on the red baseline)", err)
			}
			var branch string
			if err := env.GetWorkflowResult(&branch); err != nil {
				t.Fatalf("workflow result: %v", err)
			}
			if branch != "daedalus/issue-42-1" {
				t.Errorf("workflow result = %q, want the preserved branch name", branch)
			}
			if len(rec.inputs) < f.agentRuns {
				t.Errorf("agent ran %d times, want at least %d (the run opened its sessions)", len(rec.inputs), f.agentRuns)
			}
			if len(rev.inputs) < f.reviews {
				t.Errorf("reviewer ran %d times, want at least %d", len(rev.inputs), f.reviews)
			}
			if len(suiteRec.runs) < 2 || suiteRec.runs[0].WorktreePath != "/wt/issue-42" {
				t.Errorf("suite runs = %+v, want the red baseline in the run's own worktree plus the flow's rounds", suiteRec.runs)
			}
			for i, ri := range rev.inputs {
				if ri.BaseHead != "base111" {
					t.Errorf("review %d BaseHead = %q, want the worktree's recorded base (the empty-diff detector's anchor)", i, ri.BaseHead)
				}
			}
			env.AssertExpectations(t)
		})
	}
}

// workflowContext aliases the workflow context type for the flow tables
// above, keeping the struct literals readable.
type workflowContext = workflow.Context

// TestTestOnlyWorkflowOpensOnRedBaseline pins the test-only flow's gate
// exemption: the flow's identity — recorded on the workflow input, not the
// SkipPreflight flag — opens a red preflight baseline instead of parking,
// because a test-only run exists to repair the suite and the red baseline
// is its input. The baseline still runs once in the run's own worktree and
// stays on record; the flow proceeds into its rounds exactly as the
// SkipPreflight opt-out's test-only row does, so identity and flag open
// indistinguishably. The continued subtest is the exemption's live shape: a
// test-only continue of a never-validated chain re-runs the gate (no
// BaselineValidated to skip on), the preserved worktree's baseline reads
// red, and the run must open on it rather than park — parking there would
// wedge every continue of a red-baselined test-only chain.
func TestTestOnlyWorkflowOpensOnRedBaseline(t *testing.T) {
	t.Run("a fresh run opens by flow identity alone, the flag unset", func(t *testing.T) {
		env := newTestEnv(t)
		env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
			Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
		rec := &agentRecorder{env: env}
		rec.record()
		rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
		rev.record()
		_, suiteRec := stubTestPhase(env)
		// The red first entry is the preflight gate's baseline; the loop's
		// round runs on the green fallback.
		suiteRec.script = []suiteStep{
			{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestBase"}},
		}
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("daedalus/test-only-issue-42-1", nil).Once()
		env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
		scope := &scopeRecorder{env: env}
		scope.record()

		// SkipPreflight stays false — the gate must open on the flow's
		// identity, never on the flag's riders.
		in := baseInput()
		in.Flow = "test-only"
		in.AllowedPaths = activities.TestPathPatterns
		env.ExecuteWorkflow(TestOnlyWorkflow, in)

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v (the test-only flow opens on its red baseline)", err)
		}
		var branch string
		if err := env.GetWorkflowResult(&branch); err != nil {
			t.Fatalf("workflow result: %v", err)
		}
		if branch != "daedalus/test-only-issue-42-1" {
			t.Errorf("workflow result = %q, want the preserved branch name (the run finalized, it did not park)", branch)
		}
		if len(rec.inputs) == 0 {
			t.Error("agent never ran — the exemption must open the first test round, not stall the run")
		}
		if len(suiteRec.runs) < 2 || suiteRec.runs[0].WorktreePath != "/wt/issue-42" {
			t.Errorf("suite runs = %+v, want the red baseline in the run's own worktree plus the loop's rounds", suiteRec.runs)
		}
		env.AssertExpectations(t)
	})

	// The gate executes on a continued run too — the exemption opens the
	// gate's red result, it is not the BaselineValidated skip: the baseline
	// suite ran (the skip would have recorded none), and the round count
	// proves the re-run gate opened rather than parked.
	t.Run("a never-validated continue opens on the preserved worktree's red baseline", func(t *testing.T) {
		env := newTestEnv(t)
		env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
			Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
		rec := &agentRecorder{env: env}
		rec.record()
		rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
		rev.record()
		_, suiteRec := stubTestPhase(env)
		suiteRec.script = []suiteStep{
			{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestBase"}},
		}
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("daedalus/test-only-issue-42-1", nil).Once()
		env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
		scope := &scopeRecorder{env: env}
		scope.record()

		in := baseInput()
		in.Flow = "test-only"
		in.AllowedPaths = activities.TestPathPatterns
		in.BaseBranch = "aborted/test-only-issue-42"
		env.ExecuteWorkflow(TestOnlyWorkflow, in)

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v (a never-validated test-only continue must open on red, not park)", err)
		}
		if len(rec.inputs) == 0 {
			t.Error("agent never ran — the continued run must open its first test round on the red baseline")
		}
		if len(suiteRec.runs) != 2 || suiteRec.runs[0].WorktreePath != "/wt/issue-42" {
			t.Errorf("suite runs = %+v, want the gate's re-run baseline (executed, not skipped) plus the loop's round, in the preserved worktree", suiteRec.runs)
		}
		env.AssertExpectations(t)
	})
}

// TestFlowsAgentErrorFails pins the shared failure path: an agent-round
// system error (not a timeout, kill, slot wait, or exhaustion) fails the
// flow instead of looping, in every flow — the flows share runAgent, but
// each loop body wraps the error with its own stage label.
func TestFlowsAgentErrorFails(t *testing.T) {
	flows := []struct {
		name  string
		fn    func(workflowContext, PipelineInput) (string, error)
		flow  string
		stage string
	}{
		{"investigate", InvestigateWorkflow, "investigate", "initial agent run"},
		{"test-only", TestOnlyWorkflow, "test-only", "initial agent run"},
		{"refactor", RefactorWorkflow, "refactor", "initial agent run"},
		{"bug-fix", BugFixWorkflow, "bug-fix", "initial agent run"},
	}
	for _, f := range flows {
		t.Run(f.name, func(t *testing.T) {
			env := newTestEnv(t)
			env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
				Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
			env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
				Return(activities.AgentRunResult{}, errors.New("agent exploded"))
			// The gated flows run the preflight suite before the first
			// agent round; investigate never touches these activities.
			stubTestPhase(env)
			env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

			in := baseInput()
			in.Flow = f.flow
			env.ExecuteWorkflow(f.fn, in)

			err := env.GetWorkflowError()
			if err == nil || !strings.Contains(err.Error(), f.stage) || !strings.Contains(err.Error(), "agent exploded") {
				t.Errorf("error = %v, want the %s stage wrapping the agent failure", err, f.stage)
			}
			env.AssertExpectations(t)
		})
	}
}

// TestDevOnlyWorkflowHappyPath pins the dev-only flow's shape: the
// implement prompt opens the run, a single approving code review leads
// straight to finalize, and the flow never touches the test phase — no
// suite executions, no command discovery — including no preflight gate,
// whose baseline suite run would show up here. Every derived name scopes
// under the flow.
func TestDevOnlyWorkflowHappyPath(t *testing.T) {
	// The expected prompt below pins the no-bug-dir rendering; a worker host
	// with bug_filing enabled exports DAEDALUS_BUG_DIR into this process.
	t.Setenv(config.BugDirEnv, "")
	env := newTestEnv(t)

	var created activities.WorktreeInput
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.WorktreeInput); ok {
					created = in
				}
			}
		}).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil).Once()

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	disc, suite := stubTestPhase(env)

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/dev-only-issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	in := baseInput()
	in.Flow = "dev-only"
	env.ExecuteWorkflow(DevOnlyWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if created.Flow != "dev-only" {
		t.Errorf("WorktreeInput.Flow = %q, want dev-only", created.Flow)
	}
	if !strings.HasPrefix(created.BranchName, "feat/dev-only-issue-42-") {
		t.Errorf("BranchName = %q, want the flow-scoped in-flight branch", created.BranchName)
	}
	if len(rec.inputs) != 1 {
		t.Fatalf("agent ran %d times, want 1 (implement only)", len(rec.inputs))
	}
	want, err := template.Implement("implement the feature", "")
	if err != nil {
		t.Fatalf("build expected implement prompt: %v", err)
	}
	if rec.inputs[0].Prompt != want {
		t.Errorf("implement prompt = %q, want %q", rec.inputs[0].Prompt, want)
	}
	if got := rec.inputs[0].Role; got != activities.RoleDev {
		t.Errorf("implement round Role = %q, want %q", got, activities.RoleDev)
	}
	if len(rev.inputs) != 1 {
		t.Fatalf("reviewer ran %d times, want 1 (code review)", len(rev.inputs))
	}
	ri := rev.inputs[0]
	if ri.Focus != "the implementation. The task:\n\nimplement the feature" || ri.TestLogs != "" || ri.TestsInScope || ri.ReproInScope || ri.AgentReply != "stub agent output" {
		t.Errorf("code review input = %+v, want the implementation focus with the task text and the dev relay, no test machinery", ri)
	}
	if got := ri.Role; got != activities.RoleDevReview {
		t.Errorf("code review Role = %q, want %q", got, activities.RoleDevReview)
	}
	if len(disc.agents) != 0 || len(suite.runs) != 0 {
		t.Errorf("test phase ran: discovery %d, suites %d — dev-only must land without any suite execution",
			len(disc.agents), len(suite.runs))
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/dev-only-issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	env.AssertExpectations(t)
}

// TestDevOnlyWorkflowReviewLoopParks pins the dev-only review loop and its
// only halt path: a changes-requested round drives an implement-fix round
// carrying the comments, a following NEEDS_MAINTAINER verdict parks the run
// with the halting round's comments — and no fix round after the halt.
func TestDevOnlyWorkflowReviewLoopParks(t *testing.T) {
	t.Setenv(config.BugDirEnv, "")
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "rename foo to bar"},
		{NeedsMaintainer: true, Comments: "the fix needs a secret only the maintainer can provide"},
	}}
	rev.record()

	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	in := baseInput()
	in.Flow = "dev-only"
	env.ExecuteWorkflow(DevOnlyWorkflow, in)

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from a NEEDS_MAINTAINER verdict")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"code review halted the run",
		"the fix needs a secret only the maintainer can provide",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "rename foo to bar") {
		t.Errorf("park error %q should carry the halting round's comments, not an earlier round's", err)
	}
	if len(rec.inputs) != 2 {
		t.Fatalf("agent ran %d times, want 2 (implement plus one fix round; no fix round after a halt)", len(rec.inputs))
	}
	fixPrompt := rec.inputs[1].Prompt
	if !strings.Contains(fixPrompt, "rename foo to bar") {
		t.Errorf("implement-fix prompt %q should carry the review comments", fixPrompt)
	}
	if got := rec.inputs[1].Role; got != activities.RoleDev {
		t.Errorf("implement-fix round Role = %q, want %q (one dev conversation)", got, activities.RoleDev)
	}
	env.AssertExpectations(t)
}

// TestDevOnlyWorkflowJailTaskThreaded pins the dev-only jail carve-out
// threading: a task whose own text names .ai-jail drives the code review
// with TaskTouchesJail (so the reviewer audits the spec), feeds review
// comments back through a fix prompt whose jail branch is unlocked, and
// opts the run's finalize into force-staging a non-empty .ai-jail.
func TestDevOnlyWorkflowJailTaskThreaded(t *testing.T) {
	t.Setenv(config.BugDirEnv, "")
	env := newTestEnv(t)

	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil).Once()

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: activities.ReviewResult{Approved: false, Comments: "duplicate grant entry"}},
		{result: activities.ReviewResult{Approved: true}},
	}}
	rev.record()

	var finalized activities.WorktreeInput
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.WorktreeInput); ok {
					finalized = in
				}
			}
		}).
		Return("daedalus/dev-only-issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	in := baseInput()
	in.Flow = "dev-only"
	in.Prompt = "tighten the .ai-jail grants"
	env.ExecuteWorkflow(DevOnlyWorkflow, in)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}

	if len(rev.inputs) != 2 {
		t.Fatalf("reviewer ran %d times, want 2 (changes, approve)", len(rev.inputs))
	}
	for i, ri := range rev.inputs {
		if !ri.TaskTouchesJail {
			t.Errorf("code review %d TaskTouchesJail = false, want the jail task threaded through", i)
		}
	}
	if len(rec.inputs) != 2 {
		t.Fatalf("agent ran %d times, want 2 (implement, implement-fix)", len(rec.inputs))
	}
	wantFix, err := template.ImplementFix("duplicate grant entry", "", template.Jail{Touches: true})
	if err != nil {
		t.Fatalf("build expected fix prompt: %v", err)
	}
	if rec.inputs[1].Prompt != wantFix {
		t.Errorf("fix prompt = %q, want %q", rec.inputs[1].Prompt, wantFix)
	}
	if !finalized.TaskTouchesJail {
		t.Errorf("FinalizeWorktreeInput.TaskTouchesJail = false, want the finalize force-stage opt-in")
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowJailTaskThreaded pins the feature-dev jail
// carve-out threading — pipeline.go's own wiring, distinct from dev-only's:
// a task whose own text names .ai-jail drives the phase-1 code review with
// TaskTouchesJail (so the reviewer audits the spec), feeds review comments
// back through a fix prompt whose jail branch is unlocked, keeps the
// phase-2 test review locked (its agent is barred from jail edits), and
// opts the run's finalize into force-staging a non-empty .ai-jail.
func TestFeatureDevWorkflowJailTaskThreaded(t *testing.T) {
	t.Setenv(config.BugDirEnv, "")
	env := newTestEnv(t)

	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil).Once()

	rec := &agentRecorder{env: env}
	rec.record()
	// Code review demands changes once, then approves; test review approves.
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "duplicate grant entry"},
		{Approved: true},
		{Approved: true},
	}}
	rev.record()

	stubTestPhase(env)

	var finalized activities.WorktreeInput
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.WorktreeInput); ok {
					finalized = in
				}
			}
		}).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	in := baseInput()
	in.Prompt = "tighten the .ai-jail grants"
	env.ExecuteWorkflow(FeatureDevWorkflow, in)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}

	// The tests round opens before the code gate (the gate rides the green
	// suite), so the fix prompt is the third round.
	if len(rec.inputs) != 3 {
		t.Fatalf("agent ran %d times, want 3 (implement, tests, implement-fix)", len(rec.inputs))
	}
	wantFix, err := template.ImplementFix("duplicate grant entry", "", template.Jail{Touches: true})
	if err != nil {
		t.Fatalf("build expected fix prompt: %v", err)
	}
	if rec.inputs[2].Prompt != wantFix {
		t.Errorf("fix prompt = %q, want %q", rec.inputs[2].Prompt, wantFix)
	}
	if len(rev.inputs) != 3 {
		t.Fatalf("reviewer ran %d times, want 3 (two code reviews, test review)", len(rev.inputs))
	}
	for i, ri := range rev.inputs[:2] {
		if !ri.TaskTouchesJail {
			t.Errorf("code review %d TaskTouchesJail = false, want the jail task threaded through", i)
		}
	}
	if rev.inputs[2].TaskTouchesJail {
		t.Error("test review TaskTouchesJail = true, want phase 2 locked — its agent is barred from jail edits")
	}
	if !finalized.TaskTouchesJail {
		t.Errorf("FinalizeWorktreeInput.TaskTouchesJail = false, want the finalize force-stage opt-in")
	}
	env.AssertExpectations(t)
}

// TestInvestigateWorkflowJailTaskStaysLocked pins the locked-flow side of
// the carve-out: a jail-touching task routed into a flow whose prompts bar
// .ai-jail edits keeps the flag false everywhere — the reviewer never
// audits the jail (a mandate no round could satisfy) and finalize never
// force-stages the file.
func TestInvestigateWorkflowJailTaskStaysLocked(t *testing.T) {
	env := newTestEnv(t)

	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/investigate-issue-42"}, nil).Once()

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	scope := &scopeRecorder{env: env}
	scope.record()
	var finalized activities.WorktreeInput
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.WorktreeInput); ok {
					finalized = in
				}
			}
		}).
		Return("daedalus/investigate-issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	in := baseInput()
	in.Flow = "investigate"
	in.Prompt = "document how the .ai-jail spec works"
	in.AllowedPaths = []string{"*.md", "docs/"}
	env.ExecuteWorkflow(InvestigateWorkflow, in)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}

	if len(rev.inputs) != 1 {
		t.Fatalf("reviewer ran %d times, want 1", len(rev.inputs))
	}
	if rev.inputs[0].TaskTouchesJail {
		t.Error("docs review TaskTouchesJail = true, want a locked flow to keep the blanket exclusion")
	}
	if finalized.TaskTouchesJail {
		t.Error("FinalizeWorktreeInput.TaskTouchesJail = true, want a locked flow to keep plain staging")
	}
	env.AssertExpectations(t)
}
