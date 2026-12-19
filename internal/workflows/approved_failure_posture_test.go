package workflows

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/ozzono/daedalus/internal/activities"
)

// errSwiftProbeStub is the probe capture failure the posture tests script:
// the cheap change probe dying at its dispatch (a decode mismatch on a
// stale worker, a transient execution error).
var errSwiftProbeStub = errors.New("diff digest capture exploded")

// TestFeatureDevWorkflowSwiftProbeFailureTakesTheFullRound pins the swift
// review probe's best-effort posture: the probe fires once a standing
// verdict exists — at the code-review revalidation after a
// changes-requested round — and when the capture fails the round must fall
// through to the full reviewer round and finalize. The workflow must not
// fail and no park may fire: the probe is optimization evidence, absent
// evidence is never read as disapproval, and the worst case is one bounded
// provider round — never a WORKFLOW_EXECUTION_FAILED on the approved path.
func TestFeatureDevWorkflowSwiftProbeFailureTakesTheFullRound(t *testing.T) {
	env := newTestEnv(t)
	// Arm the swift probe's marker explicitly (the test env's GetVersion
	// defaults to the marker era): the probe rides it, and the suite's
	// post-suite baseline capture dispatches alongside it — the recorder
	// below sees both, one capture per suite round plus the probe.
	env.OnGetVersion(swiftReviewChangeID, workflow.DefaultVersion, 1).Return(workflow.Version(1))
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()

	// Code review demands changes once — the standing verdict the probe
	// re-validates — then approves on the post-probe full round; the test
	// review approves on its first round (no standing verdict of its own,
	// so no probe).
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "rename foo to bar"},
		{Approved: true},
	}}
	rev.record()

	// Every digest capture fails — the swift probe's dispatch included,
	// the posture under test.
	probeRecorderFor(env).stubErr = errSwiftProbeStub

	_, suiteRec := stubTestPhase(env)

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-2", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	// Neither a fatal probe nor a park: both surface as workflow errors
	// (a park as the awaiting-maintainer wrapper), so nil means the run
	// fell through the failed probe to the full round and finalize.
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v — a failed probe must take the full reviewer round, not fail or park the run", err)
	}
	// The probe fired exactly once: one digest dispatch per completed
	// suite round (the post-suite baseline capture) plus the swift probe
	// at the revalidation after the standing changes-requested verdict —
	// not on the first code-review round (no standing verdict yet), not
	// on the test review (a different reviewer key's first round).
	pr := probeRecorderFor(env)
	if got, want := len(pr.probes), len(suiteRec.runs)+1; got != want {
		t.Fatalf("digest dispatched %d times, want %d (one baseline capture per suite round, plus the swift probe at the revalidation)", got, want)
	}
	// The full reviewer round ran after the failed probe: two code-review
	// rounds (the changes-requested one, then the approving one) plus the
	// test review — the swift carry fired nowhere, a failed capture leaves
	// no digest to carry on.
	if got := rev.devReviewCount(); got != 2 {
		t.Fatalf("code reviewer ran %d times, want 2 (changes-requested, then the full round the failed probe fell through to)", got)
	}
	if len(rev.inputs) != 3 {
		t.Fatalf("reviewer ran %d times, want 3 (two code-review rounds, the test review)", len(rev.inputs))
	}
	if got := rev.inputs[1].Role; got != activities.RoleDevReview {
		t.Errorf("second review round role = %q, want the code-review revalidation", got)
	}
	if got := rev.inputs[2].Role; got == activities.RoleDevReview {
		t.Errorf("third review round role = %q, want the test review after the gate approved", got)
	}
	env.AssertExpectations(t)
}

// captureCleanupInputs wires the failure-path cleanup capture: the exit
// defer runs CleanupWorktreeActivity on every exit, and its input is the
// preserve label's source of truth (WorktreeInput.VerdictApproved — what
// preserveAbortedWork words the snapshot commit from).
func captureCleanupInputs(env *testsuite.TestWorkflowEnvironment) *[]activities.WorktreeInput {
	inputs := &[]activities.WorktreeInput{}
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.WorktreeInput); ok {
					*inputs = append(*inputs, in)
				}
			}
		}).
		Return(nil).Once()
	return inputs
}

// TestFeatureDevWorkflowApprovedRunCleanupCarriesTheApproval pins the
// verdict plumbing end to end: an approved run that dies at the bookkeeping
// step (the finalize) exits through the failure-path cleanup, and the
// cleanup input must carry the run's final verdict state — the approved
// wording preserveAbortedWork chooses, not the false "closed without
// approval" label.
func TestFeatureDevWorkflowApprovedRunCleanupCarriesTheApproval(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()

	// Every reviewer approves on the first round (code review, then test
	// review) — the run is approved when the bookkeeping step dies.
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	stubTestPhase(env)

	// The bookkeeping failure the approved run dies at.
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("", errWorktreeStub).Once()
	cleanupInputs := captureCleanupInputs(env)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil || !strings.Contains(err.Error(), "finalize worktree") || !strings.Contains(err.Error(), errWorktreeStub.Error()) {
		t.Fatalf("workflow error %v, want the finalize failure the scenario dies at", err)
	}
	if got := len(*cleanupInputs); got != 1 {
		t.Fatalf("cleanup ran %d times, want 1 (the failure-path preserve)", got)
	}
	if !(*cleanupInputs)[0].VerdictApproved {
		t.Errorf("cleanup input VerdictApproved = false, want the approval carried (both reviews approved before the finalize failed)")
	}
	if got := rev.devReviewCount(); got != 1 {
		t.Errorf("code reviewer ran %d times, want 1 (approved on the first round)", got)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowChangesRequestedRunCleanupCarriesTheNonApproval
// pins the plumbing's other arm: a run whose last verdict was a real
// non-approval (changes-requested) exits through the failure-path cleanup
// with VerdictApproved false — the preserve label stays "closed without
// approval", exactly the wording a non-approval earns.
func TestFeatureDevWorkflowChangesRequestedRunCleanupCarriesTheNonApproval(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	// Implement and tests rounds pass; the review-fix round dies — the run
	// never reaches finalize.
	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output"}},
		{result: activities.AgentRunResult{Text: "stub agent output"}},
		{err: errAgentStub},
	}}
	rec.record()

	// Code review demands changes — the run's final verdict is a real
	// non-approval.
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "rename foo to bar"},
	}}
	rev.record()

	stubTestPhase(env)
	cleanupInputs := captureCleanupInputs(env)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil || !strings.Contains(err.Error(), errAgentStub.Error()) {
		t.Fatalf("workflow error %v, want the review-fix round failure the scenario dies at", err)
	}
	if got := len(*cleanupInputs); got != 1 {
		t.Fatalf("cleanup ran %d times, want 1 (the failure-path preserve)", got)
	}
	if (*cleanupInputs)[0].VerdictApproved {
		t.Errorf("cleanup input VerdictApproved = true, want false (the last verdict was a changes-requested non-approval)")
	}
	if got := rev.devReviewCount(); got != 1 {
		t.Errorf("code reviewer ran %d times, want 1 (the changes-requested round before the fix round died)", got)
	}
	env.AssertExpectations(t)
}
