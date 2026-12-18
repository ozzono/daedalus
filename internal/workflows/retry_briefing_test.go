package workflows

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/mock"

	"github.com/ozzono/daedalus/internal/activities"
)

// killedRetryBriefingMarker is the briefing sentence's distinguishing
// middle: the warning that the predecessor died mid-round and its
// uncommitted edits may sit in the worktree, so the retry must read the
// touched files' current state before editing (Q2's stamp — it warns, it
// never reaps).
const killedRetryBriefingMarker = "uncommitted edits may already be in the worktree"

// TestFeatureDevWorkflowKilledRetryBriefing pins the retry briefing (Q2's
// stamp): a retry whose predecessor died at the activity's StartToClose
// ceiling — or was killed externally mid-round — carries the one-sentence
// briefing in its continuation prompt, on top of the cutoff explanation
// the continuation always carried; a first attempt never sees it.
func TestFeatureDevWorkflowKilledRetryBriefing(t *testing.T) {
	t.Run("a retry after a timed-out attempt carries the briefing", func(t *testing.T) {
		runKilledRetryWith(t, errTimeoutStub, "timeout ceiling")
	})
	t.Run("a retry after an externally killed attempt carries the briefing", func(t *testing.T) {
		runKilledRetryWith(t, errKilledStub, "killed mid-round")
	})
}

// runKilledRetryWith executes the feature-dev flow whose first agent round
// fails with the given kill-class error and asserts the continuation
// prompt explains the cutoff and carries the briefing sentence, while the
// killed first attempt's own prompt does not.
func runKilledRetryWith(t *testing.T, killErr error, cutoffMarker string) {
	t.Helper()
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	var inputs []activities.AgentRunInput
	var calls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.AgentRunInput); ok {
					inputs = append(inputs, in)
				}
			}
		}).
		Return(func(ctx context.Context, in activities.AgentRunInput) (activities.AgentRunResult, error) {
			calls++
			if calls == 1 {
				return activities.AgentRunResult{}, killErr
			}
			return activities.AgentRunResult{Text: "done"}, nil
		})
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()
	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if calls != 3 {
		t.Fatalf("agent calls = %d, want 3 (killed round, continuation, tests round)", calls)
	}
	if len(inputs) != 3 {
		t.Fatalf("inputs recorded = %d, want 3", len(inputs))
	}
	if !strings.Contains(inputs[1].Prompt, "continuing a previous attempt") || !strings.Contains(inputs[1].Prompt, cutoffMarker) {
		t.Errorf("retry prompt is not the cutoff continuation: %q", inputs[1].Prompt)
	}
	if !strings.Contains(inputs[1].Prompt, killedRetryBriefingMarker) {
		t.Errorf("retry prompt lost the killed-round briefing (read-the-worktree-state warning): %q", inputs[1].Prompt)
	}
	if strings.Contains(inputs[0].Prompt, killedRetryBriefingMarker) {
		t.Errorf("first attempt's prompt carries the briefing: %q", inputs[0].Prompt)
	}
	env.AssertExpectations(t)
}
