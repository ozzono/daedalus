package workflows

import (
	"testing"

	"github.com/stretchr/testify/mock"

	"github.com/ozzono/daedalus/internal/activities"
	"github.com/ozzono/daedalus/internal/config"
)

// TestFeatureDevWorkflowSelfRunArmsTesterWithoutPolicy pins Q1's stamped
// re-scope: the tester leg arms on suite discovery alone. A run with the
// ReviewerSelfTest policy off (nil — the opt-out face) still carries the
// resolved composition on every tester round that opens after a suite
// resolution completed, and the pre-resolution rounds stay unarmed — the
// discovery gate is the only gate for this leg. The reviewer leg keeps the
// policy gate unchanged: with the policy off, the test-review seat carries
// no SelfTest arm (the field's original contract, regression-pinned).
func TestFeatureDevWorkflowSelfRunArmsTesterWithoutPolicy(t *testing.T) {
	t.Setenv(config.BugDirEnv, "")
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	// Same routing as the armed twin: the red round's entry classification
	// is the zero verdict; the stub approvals serve the code review and the
	// green round's test review.
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: activities.ReviewResult{}},
	}, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	// Green preflight baseline, red gate round (the fix's trigger); the
	// green re-run after the fix falls back to the recorder's default.
	_, suiteRec := stubTestPhase(env)
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestBoom\nboom"}},
	}

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	// The policy input stays nil — the opt-out face every seat obeyed
	// before the tester leg's re-scope.
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}

	if len(rec.inputs) != 3 {
		t.Fatalf("agent ran %d times, want 3 (implement, tests, tests-fix)", len(rec.inputs))
	}
	// Discovery is the only gate: the opener and the first tester round
	// run before any suite resolution exists and stay unarmed — policy on
	// or off makes no difference to them.
	for _, i := range []int{0, 1} {
		if rec.inputs[i].SelfTestCmd != "" {
			t.Errorf("round %d armed SelfTestCmd = %q with no suite resolution completed, want empty — the discovery gate arms this leg, not the round order", i, rec.inputs[i].SelfTestCmd)
		}
		if rec.inputs[i].Role != roleOfRound(i) {
			t.Errorf("round %d role = %v, want %v", i, rec.inputs[i].Role, roleOfRound(i))
		}
	}
	// The fix round is the round the arm exists for: the composition rides
	// with the policy off — the tester sees its own suite face wherever a
	// resolution completed.
	fix := rec.inputs[2]
	if fix.Role != activities.RoleTest {
		t.Errorf("fix round role = %v, want the tester seat", fix.Role)
	}
	if fix.SelfTestCmd != "go test ./..." {
		t.Errorf("tests-fix SelfTestCmd = %q with the self-test policy off, want the resolved composition — the tester leg arms on discovery alone", fix.SelfTestCmd)
	}

	// The reviewer leg keeps its policy gate: the green round's test review
	// carries no SelfTest arm on an opted-out run.
	if len(rev.inputs) != 3 {
		t.Fatalf("reviewer ran %d times, want 3 (triage, code, green test review)", len(rev.inputs))
	}
	testReview := rev.inputs[2]
	if testReview.Role != activities.RoleTestReview {
		t.Fatalf("third reviewer round role = %v, want the test-review seat", testReview.Role)
	}
	if testReview.SelfTest != nil {
		t.Errorf("green test review carried SelfTest %+v with the policy off, want nil — the reviewer leg alone keeps the policy gate", testReview.SelfTest)
	}
	env.AssertExpectations(t)
}

// roleOfRound names the feature-dev flow's first three agent rounds'
// roles, for the shape assertions above.
func roleOfRound(i int) activities.SessionRole {
	switch i {
	case 0:
		return activities.RoleDev
	case 1, 2:
		return activities.RoleTest
	}
	return ""
}
