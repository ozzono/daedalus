package workflows

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/ozzono/daedalus/internal/activities"
)

// TestSuiteStale pins the terminal freshness gate's predicate: an
// execution of the suite postdating the last agent round is the fresh
// state, anything else is stale, and a run with no completed round at all
// (zero lastEdit) is never stale — nothing needs validating, so a park
// before the first successful round must not force a suite run.
func TestSuiteStale(t *testing.T) {
	baseline := time.Date(2026, 10, 14, 8, 0, 0, 0, time.UTC)
	cases := []struct {
		name      string
		lastEdit  time.Time
		lastSuite time.Time
		want      bool
	}{
		{"no edits and no suite is never stale", time.Time{}, time.Time{}, false},
		{"no edits stays never stale with a suite run", time.Time{}, baseline, false},
		{"an edit after the last suite is stale", baseline.Add(time.Hour), baseline, true},
		{"the first edit after a zero suite is stale", baseline, time.Time{}, true},
		{"a suite after the last edit is fresh", baseline, baseline.Add(time.Hour), false},
		{"equal stamps are fresh", baseline, baseline, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := &pipelineRun{lastEdit: c.lastEdit, lastSuite: c.lastSuite}
			if got := r.suiteStale(); got != c.want {
				t.Errorf("suiteStale(lastEdit %v, lastSuite %v) = %v, want %v", c.lastEdit, c.lastSuite, got, c.want)
			}
		})
	}
}

// TestParkRunsSuiteFreshnessGate pins the park side of the terminal
// freshness gate: when agent rounds ran after the last suite execution, the
// park runs the resolved suite once in the run's worktree before parking,
// and the park record names the forced run's outcome — green, RED (the
// final state never passed), a timeout (no verdict — never rendered as
// red), or an execution failure (did not execute, unvalidated). The park
// decision itself is already made either way: every outcome still parks.
//
// The stale state is built on a continued run with BaselineValidated: the
// gate's baseline execution is skipped (its worktree's state was already
// validated when the attempt was preserved), so the implement round's edit
// postdates a never-run suite — structurally stale, independent of the
// test environment's clock, which sits still across back-to-back activity
// completions and would collapse a mainline baseline-plus-round run to
// equal stamps. The code gate now rides the loop's green branch, so a
// reviewer park can no longer precede the first suite execution; the park
// here is the stuck tests round — the first agent round after the
// implement round that stamped the edit — dying before any suite ran.
func TestParkRunsSuiteFreshnessGate(t *testing.T) {
	cases := []struct {
		name       string
		forced     suiteStep
		wantSuffix string
	}{
		{
			name:       "a green force run parks saying so",
			forced:     suiteStep{result: activities.TestResult{Passed: true, Logs: "ok"}},
			wantSuffix: "(suite freshness run at park: green)",
		},
		{
			name:       "a red force run parks saying the state never passed",
			forced:     suiteStep{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestBoom"}},
			wantSuffix: "(suite freshness run at park: RED — the final state never passed the suite)",
		},
		{
			name:       "a timed-out force run produced no verdict, not a red one",
			forced:     suiteStep{err: errTimeoutStub},
			wantSuffix: "(suite freshness run at park timed out — it produced no verdict on the final state)",
		},
		{
			name:       "a failed suite execution parks unvalidated",
			forced:     suiteStep{err: errTestsStub},
			wantSuffix: "(suite freshness run at park did not execute — the final state is unvalidated)",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			env := newTestEnv(t)
			env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
				Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil).Once()
			rec := &agentRecorder{env: env, script: []agentStep{
				// implement: stamps the edit the freshness gate measures
				{result: activities.AgentRunResult{Text: "done", SessionID: "sess-1"}},
				// tests: dies stuck — a park, never re-run
				{err: errStuckStub},
			}}
			rec.record()
			_, suiteRec := stubTestPhase(env)
			// No baseline on a validated continue: the park's forced run is
			// the only suite execution, and it takes the scripted outcome.
			suiteRec.script = []suiteStep{c.forced}
			env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

			in := baseInput()
			in.BaseBranch = "aborted/issue-42"
			in.BaselineValidated = true
			env.ExecuteWorkflow(FeatureDevWorkflow, in)
			err := env.GetWorkflowError()
			if err == nil {
				t.Fatal("want the park error")
			}
			for _, want := range []string{
				ErrAwaitingMaintainer.Error(),
				"agent round stuck",
				`stage "tests"`,
				errStuckStub.Error(),
				c.wantSuffix,
			} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("park error %q should contain %q", err, want)
				}
			}
			// The forced run executed the resolved command in the run's
			// worktree — exactly one freshness run, nothing else.
			if len(suiteRec.runs) != 1 {
				t.Fatalf("suite ran %d times, want 1 (the park's freshness run alone)", len(suiteRec.runs))
			}
			if got := suiteRec.runs[0]; got.Command != "go test ./..." || got.WorktreePath != "/wt/issue-42" {
				t.Errorf("freshness run = %+v, want the resolved command in the run's worktree", got)
			}
			// The park ends the run: the stuck round is the recorder's second
			// and final input — no fix round follows it.
			if len(rec.inputs) != 2 {
				t.Errorf("agent ran %d times, want 2 (implement, the stuck tests round; the park precedes any fix round)", len(rec.inputs))
			}
			env.AssertExpectations(t)
		})
	}
}

// TestParkWithoutSuiteCommandRecordsUnvalidated pins the gate's no-command
// branch through a flow that never resolves a suite: investigate has no
// test phase, so its docs-review park has nothing to force — no suite
// execution may be discovered or run at the terminal transition, and the
// park record must say the final state is unvalidated rather than pass in
// silence.
func TestParkWithoutSuiteCommandRecordsUnvalidated(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/investigate-issue-42"}, nil).Once()
	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{NeedsMaintainer: true, Comments: "the question is unanswerable as stated"},
	}}
	rev.record()
	disc, suiteRec := stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	in := baseInput()
	in.Flow = "investigate"
	env.ExecuteWorkflow(InvestigateWorkflow, in)

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the park error")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"docs review halted the run",
		"(suite freshness run at park did not execute — the final state is unvalidated)",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// Nothing was discovered and nothing ran: the gate must not start
	// spending agent rounds on command discovery at a terminal transition.
	if len(suiteRec.runs) != 0 || len(disc.agents) != 0 {
		t.Errorf("suite ran %d times, discovery %d — want 0 and 0 (nothing to force without a resolved command)", len(suiteRec.runs), len(disc.agents))
	}
	if len(rec.inputs) != 1 {
		t.Errorf("agent ran %d times, want 1 (the investigate round alone)", len(rec.inputs))
	}
	env.AssertExpectations(t)
}

// The park-on-plan idiom: a slim run that parks inside its planner
// conversation on a stuck plan round. The park is the only terminal
// transition the plan-review half of the gate can surface at — the run
// has no sub-task yet, so no approve-side check exists before it — and a
// park is the workflow's own terminal state either way.
func parkOnStuckPlanRun(t *testing.T) (*testsuite.TestWorkflowEnvironment, *agentRecorder, *reviewerRecorder, *suiteRecorder) {
	t.Helper()
	env, agents, reviews, suites, _ := stubSlimRun(t)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Never()
	agents.script = []agentStep{
		{result: activities.AgentRunResult{Text: twoSubtaskProsePlan, SessionID: "plan-1"}},
		// The re-plan round dies stuck: a park, never re-run.
		{err: errStuckStub},
	}
	// The plan review rejects once; the re-review is never reached.
	reviews.stub = []activities.ReviewResult{
		{Approved: false, Comments: "the plan skips the error path"},
	}
	return env, agents, reviews, suites
}

// TestReviewerCompletionStampsSuiteGate pins the defect class the
// digest-gated stamp closes: a non-plan reviewer round whose completion
// postdates the last suite execution stales the terminal freshness gate
// only on digest evidence of a real edit. Here the code gate's first
// attempt re-queues once past a busy slot (the corpus's stand-in for the
// real clock the mock environment's back-to-back completions collapse)
// and its approving verdict carries no DiffDigest — the bare stub — so no
// stamp fires and the run finalizes on the first green pass: the same
// reviewer completion postdating the suite would have staled the gate
// under the pre-digest unconditional stamp, and the digest contract is
// what keeps it from doing so.
//
// Pinned by counts, not the full dispatch journal (that is the
// gateorder corpus's craft): three suite executions (preflight, the
// opener's green pass, the code gate's re-validation), three reviewer
// dispatches (the slot-busy code gate plus its re-queue, then the suite
// reviewer), one finalize. The re-entry legs the pre-digest pin counted
// (fresh pass, re-opened gate's validation) ride digest evidence this
// scenario does not carry.
func TestReviewerCompletionStampsSuiteGate(t *testing.T) {
	env := newTestEnv(t)
	// Arm the terminal freshness gate: the re-entry under test rides it.
	env.OnGetVersion(suiteFreshnessChangeID, workflow.DefaultVersion, 1).Return(workflow.Version(1))
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil).Once()
	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()
	// The code gate's first attempt queues behind a busy slot: the
	// reviewer never launched (the re-queue retries the same focus), and
	// the backoff sleep is what moves the review's completion strictly
	// past the last suite execution's stamp.
	rev.script = []reviewStep{{err: errSlotStub}}
	disc, suiteRec := stubTestPhase(env)
	var finalizeCalls int
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { finalizeCalls++ }).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	// Digest-gate counts: this run arms no stamping reviewer (the
	// reviewer-stamp marker rides DefaultVersion here), and under the
	// digest gate a bare approval would stamp nothing anyway — either way
	// the late completion stales no gate, the run never re-enters, and it
	// finalizes on the first green pass: three suite executions
	// (preflight, the opener's pass, the code gate's re-validation), three
	// reviewer dispatches (the slot-busy attempt, its approving re-queue,
	// the suite review), one finalize. The re-entry legs the pre-digest
	// pins counted exist only on a stamping approval, which this scenario
	// does not carry.
	if len(suiteRec.runs) != 3 {
		t.Fatalf("suite ran %d times, want 3 — the completion stamps nothing (no stamping reviewer armed; the digest gate refuses a bare approval regardless): no re-entry, the run finalizes on the first green pass", len(suiteRec.runs))
	}
	if len(disc.agents) != 3 {
		t.Errorf("discovery ran %d times, want 3 (one per suite round)", len(disc.agents))
	}
	// The recorded dispatches: the slot-busy code gate, its same-focus
	// re-queue (approved — but carrying no digest, so no stamp), and the
	// suite reviewer. Three rounds.
	if len(rev.inputs) != 3 {
		t.Errorf("reviewer rounds = %d, want 3 (the slot-busy code gate plus its re-queue, the suite reviewer)", len(rev.inputs))
	}
	if len(rev.inputs) < 2 || rev.inputs[1].Focus != rev.inputs[0].Focus {
		t.Errorf("slot re-queue changed the review focus: %v", rev.inputs)
	}
	// The final dispatch is the suite review — the run's only suite-review
	// round, no re-entry's code gate ahead of it. Indexed only when the
	// count above held.
	if len(rev.inputs) == 3 && rev.inputs[2].Focus == rev.inputs[0].Focus {
		t.Errorf("the third reviewer round is the suite review, not a code-gate repeat: %q", rev.inputs[2].Focus)
	}
	// The reviewer-edited tree reached exactly one validated finalize.
	if finalizeCalls != 1 {
		t.Errorf("finalize ran %d times, want 1 (the re-entry ends in one approval, never a second finalize)", finalizeCalls)
	}
	env.AssertExpectations(t)
}

// TestPlanReviewDoesNotStaleSuiteGate pins the plan-review exclusion the
// reviewer stamp carries: plan reviews iterate on the plan text, which
// never touches the worktree, so their completions stamp no edit and
// stale no gate — a plan review completing after the last suite
// execution triggers no additional suite execution, at the approve side
// or at a park.
//
// The observable seat is a park immediately after a late plan review: the
// re-plan round's stuck park sits directly behind the plan review in the
// slim flow, before any sub-task — no approve-side check exists ahead of
// it — so with the stamp wrongly applied to plan rounds the park's
// freshness gate would fire here (the stamps' ordering rides the same
// slot-backoff clock advance the approval-side pin uses), forcing a suite
// execution the plan-review pin forbids. The plain park error proves the
// guard.
func TestPlanReviewDoesNotStaleSuiteGate(t *testing.T) {
	env, _, reviews, suites := parkOnStuckPlanRun(t)
	// Arm the gate, so a wrongly-stamped plan review would fire the
	// park's force-run (the pre-guard shape this pin forbids).
	env.OnGetVersion(suiteFreshnessChangeID, workflow.DefaultVersion, 1).Return(workflow.Version(1))
	// The plan review's first attempt queues behind a busy slot — the
	// backoff sleep moves its completion strictly past the preflight
	// suite execution's stamp.
	reviews.script = []reviewStep{{err: errSlotStub}}

	env.ExecuteWorkflow(SlimWorkflow, baseInput())
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the park error")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"agent round stuck",
		`stage "slim-plan-reask"`,
		errStuckStub.Error(),
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// The park's freshness gate must not fire: the plan review stamped no
	// edit, so no force-run rides the park — exactly the preflight
	// execution, nothing attributable to the plan review or the park.
	if len(suites.runs) != 1 {
		t.Fatalf("suite ran %d times, want 1 (the preflight baseline alone; a late plan review stales no gate)", len(suites.runs))
	}
	if got := suites.runs[0]; got.Command != "go test ./..." || got.WorktreePath != "/wt/issue-42" {
		t.Errorf("suite run = %+v, want the resolved command in the run's worktree", got)
	}
	env.AssertExpectations(t)
}

// slimQueue is a well-formed one-sub-task parse round reply, transcribing
// the prose plan: the sub-task loop converges on its first green round.
const slimQueue = `[{"id":1,"type":"implement","target_files":["adder.go"],"description":"add the adder","acceptance_criteria":["adder.go defines Add","Add(2,2) returns 4"]}]`

// TestReviewerStampAppliesToNonPlanReviewsOnly pins the stamp's guard at
// review()'s completion bookkeeping directly: a non-plan review round
// completion advances the gate's edit timestamp, a plan-review round's
// does not — the flag the guard keys on is ReviewInput.PlanReview, so the
// pin reads it off the recorded rounds.
func TestReviewerStampAppliesToNonPlanReviewsOnly(t *testing.T) {
	env, agents, reviews, _, _ := stubSlimRun(t)
	env.OnGetVersion(slimPlanReviewChangeID, workflow.DefaultVersion, 1).Return(workflow.Version(1))
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	agents.script = []agentStep{
		{result: activities.AgentRunResult{Text: twoSubtaskProsePlan, SessionID: "plan-1"}},
		{result: activities.AgentRunResult{Text: slimQueue, SessionID: "dev-2"}},
		{result: activities.AgentRunResult{Text: "step one done", SessionID: "dev-3"}},
	}
	// The plan review approves; the sub-task review approves (the stub
	// repeats).
	reviews.stub = []activities.ReviewResult{{Approved: true}}

	in := baseInput()
	in.Flow = "slim"
	env.ExecuteWorkflow(SlimWorkflow, in)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(reviews.inputs) != 2 {
		t.Fatalf("review rounds = %d, want 2 (the plan review, the sub-task review)", len(reviews.inputs))
	}
	if !reviews.inputs[0].PlanReview {
		t.Errorf("review rounds[0].PlanReview = false, want the plan review to carry it")
	}
	if reviews.inputs[1].PlanReview {
		t.Errorf("review rounds[1].PlanReview = true, want the sub-task review to be a worktree round")
	}
	env.AssertExpectations(t)
}
