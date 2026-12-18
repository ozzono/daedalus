package workflows

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/ozzono/daedalus/internal/activities"
	"github.com/ozzono/daedalus/internal/template"
)

// The pins in this file are the reviewer-gates-on-green reorder's
// discriminative core: the code gate (implementation review) now lives
// inside the test loop's green branch, so its position relative to the
// suite executions and the suite reviewer is the behavior under change.
// Counts and input shapes are pinned by the corpus above; these tests pin
// ORDER — every gated dispatch appends a label to one journal, and each
// test asserts the exact sequence, so a gate that schedules a reviewer
// before the first green suite (or a rebuild that reviews before the suite
// re-validates) fails the sequence match outright.

// orderRecorder journals the pipeline's gated dispatches in execution
// order. Labels: "disc" (test-command discovery), "suite" (suite
// execution), "dev"/"test" (agent rounds by role), "claim"/"code" (reviewer
// rounds: the hand-off confirmation, other implementation reviews),
// "test-review" (suite reviews), "triage" (the test-phase entry
// classification), "finalize". Outcomes: verdicts and suite
// steps are consumed in order with the last entry repeating; agent rounds
// play replies in order and fall back to a plain "ok".
type orderRecorder struct {
	env      *testsuite.TestWorkflowEnvironment
	events   []string
	verdicts []activities.ReviewResult
	suite    []suiteStep
	replies  []agentStep
	// reviewInputs captures every reviewer input beside the event labels,
	// for tests that pin an input field on a specific round (the claim
	// exemption's anchor absence).
	reviewInputs []activities.ReviewInput
	// worktree overrides CreateWorktreeActivity's stub outcome (a
	// continued run's recorded base and deliverable anchor); zero keeps
	// the plain path-only shape the order tests need.
	worktree activities.WorktreeOutput
}

func (o *orderRecorder) record() {
	o.env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(func(ctx context.Context, in activities.WorktreeInput) (activities.WorktreeOutput, error) {
			out := o.worktree
			if out.WorktreePath == "" {
				out.WorktreePath = "/wt/issue-42"
			}
			return out, nil
		})
	o.env.OnActivity(activities.ResolveTestCommandActivity, mock.Anything, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { o.events = append(o.events, "disc") }).
		Return(func(ctx context.Context, path, agent string) (string, error) {
			return "go test ./...", nil
		})
	o.env.OnActivity(activities.RunTestSuiteActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { o.events = append(o.events, "suite") }).
		Return(func(ctx context.Context, in activities.TestRunInput) (activities.TestResult, error) {
			if len(o.suite) > 0 {
				step := o.suite[0]
				o.suite = o.suite[1:]
				return step.result, step.err
			}
			return activities.TestResult{Passed: true, Logs: "ok"}, nil
		})
	o.env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.AgentRunInput); ok {
					if in.Role == activities.RoleDev {
						o.events = append(o.events, "dev")
					} else {
						o.events = append(o.events, "test")
					}
				}
			}
		}).
		Return(func(ctx context.Context, in activities.AgentRunInput) (activities.AgentRunResult, error) {
			if len(o.replies) > 0 {
				step := o.replies[0]
				o.replies = o.replies[1:]
				return step.result, step.err
			}
			return activities.AgentRunResult{Text: "ok"}, nil
		})
	o.env.OnActivity(activities.RunJailedReviewerActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.ReviewInput); ok {
					o.reviewInputs = append(o.reviewInputs, in)
					switch {
					case in.ClaimReview:
						o.events = append(o.events, "claim")
					case in.Role == activities.RoleDevReview:
						o.events = append(o.events, "code")
					case in.Role == activities.RoleTriage:
						o.events = append(o.events, "triage")
					default:
						o.events = append(o.events, "test-review")
					}
				}
			}
		}).
		Return(func(ctx context.Context, in activities.ReviewInput) (activities.ReviewResult, error) {
			if len(o.verdicts) == 0 {
				return activities.ReviewResult{}, errors.New("no stubbed verdicts")
			}
			verdict := o.verdicts[0]
			if len(o.verdicts) > 1 {
				o.verdicts = o.verdicts[1:]
			}
			return verdict, nil
		})
	o.env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { o.events = append(o.events, "finalize") }).
		Return("daedalus/issue-42-1", nil).Once()
	// The deferred cleanup lands after the journal's final entry; it is
	// wiring, not order, so it stays out of the sequence.
	o.env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
}

func (o *orderRecorder) assertOrder(t *testing.T, want []string) {
	t.Helper()
	if strings.Join(o.events, " ") != strings.Join(want, " ") {
		t.Fatalf("activity order =\n  %v\nwant\n  %v", o.events, want)
	}
}

// TestFeatureDevCodeGateFollowsFirstGreenSuite pins the reorder's core: no
// implementation review is scheduled before a suite execution has passed.
// A red-first sequence (the opener round's suite is red) routes through the
// entry classification — the one reviewer round a red suite engages — then
// shows tester rounds only, the fix riding the classification's directives,
// and the first code-gate dispatch is on the green pass, ahead of the suite
// review chain.
func TestFeatureDevCodeGateFollowsFirstGreenSuite(t *testing.T) {
	env := newTestEnv(t)
	o := &orderRecorder{env: env, suite: []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}}, // preflight baseline
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestBoom"}},
		// The post-fix round falls back to green.
	}}
	o.record()
	// The entry classification routes changes-requested (the zero verdict);
	// the code gate approves on the green pass, and the stub's repeat
	// approves the suite review too.
	o.verdicts = []activities.ReviewResult{{}, {Approved: true}}

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	o.assertOrder(t, []string{
		"disc", "suite", // preflight gate
		"dev",           // implement
		"test",          // tests opener
		"disc", "suite", // red round
		"triage",        // the entry classification — the red's one reviewer round
		"test",          // the fix, carrying the classification's directives
		"disc", "suite", // codePhaseSuiteLogs — suite runs before code review
		"disc", "suite", // green pass
		"code",        // the code gate: the next reviewer, after the suite validated the tree
		"test-review", // the suite review chain
		"finalize",
	})
}

// TestFeatureDevRebuildRunsSuiteBeforeCodeGate pins the rebuild side of the
// invariant: rebuildRound itself schedules no review — the rebuilt tree is
// re-validated by the suite first, and only the green branch's code gate
// puts the rebuilt implementation code in front of the implementation
// reviewer, before the resumed test review.
func TestFeatureDevRebuildRunsSuiteBeforeCodeGate(t *testing.T) {
	env := newTestEnv(t)
	o := &orderRecorder{env: env}
	o.record()
	o.verdicts = []activities.ReviewResult{
		{Approved: true}, // the code gate on the first green pass
		{Rebuild: true, Comments: "the handler drops the error path"}, // request rebuild
		{Approved: true}, // code gate re-enters on green after suite re-validation
	}

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	o.assertOrder(t, []string{
		"disc", "suite", // preflight gate
		"dev",           // implement
		"test",          // tests opener
		"disc", "suite", // codePhaseSuiteLogs — suite runs before code review
		"disc", "suite", // code gate inside green branch: suite re-validates before code gate dispatch
		"code",          // the code gate: the next reviewer, after the suite validated the tree
		"test-review",   // the suite review chain
		"dev",           // rebuild round
		"disc", "suite", // suite re-validates the rebuilt tree
		"disc", "suite", // code gate re-enters on green
		"code",        // implementation review after green validation
		"test-review", // the resumed suite review
		"finalize",
	})
}

// TestFeatureDevGateFixRoundRevalidatesSuiteOnGreen pins the stale re-entry
// the gate's own fix rounds force: a code-gate rejection moves the tree
// (the fix round). The gate's ping-pong closes on the fixed tree first —
// codeReviewLoop runs until approval inside the green branch — and the
// branch's suiteStale check then re-enters the phase: the suite re-runs
// (and re-opening the gate on green, the stubbed approval repeats) before
// the suite reviewer is consulted. The fix round's first attempt lands in a
// busy slot whose one-minute backoff advances the mock clock, so the edit
// stamp strictly postdates the last suite execution (the environment's
// clock sits still across back-to-back completions; freshness_test
// documents the collapse).
func TestFeatureDevGateFixRoundRevalidatesSuiteOnGreen(t *testing.T) {
	env := newTestEnv(t)
	// Pin the terminal freshness gate on explicitly: the re-entry under
	// test rides it.
	env.OnGetVersion(suiteFreshnessChangeID, workflow.DefaultVersion, 1).Return(workflow.Version(1))
	o := &orderRecorder{env: env, replies: []agentStep{
		{result: activities.AgentRunResult{Text: "ok"}}, // implement
		{result: activities.AgentRunResult{Text: "ok"}}, // tests opener
		// The gate's fix round: first attempt queued behind a busy slot —
		// the backoff sleep is what moves the edit stamp past the suite's.
		{err: errSlotStub},
		// The re-queued fix round succeeds (the recorder's fallback "ok").
	}}
	o.record()
	o.verdicts = []activities.ReviewResult{
		{Approved: false, Comments: "rename foo to bar"}, // the gate's rejection drives the fix
		{Approved: true}, // the gate approves — repeats over the re-entry and the suite review
	}

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	o.assertOrder(t, []string{
		"disc", "suite", // preflight gate
		"dev",           // implement
		"test",          // tests opener
		"disc", "suite", // green pass
		"disc", "suite", // code gate inside green branch: suite re-validates before code gate dispatch
		"code",       // the gate rejects
		"dev", "dev", // the fix round: slot-busy attempt, then its re-queue
		"disc", "suite", // the gate's ping-pong closes on the fixed tree
		"code",        // re-entered on green, the gate approves again
		"test-review", // the suite reviewer, on a freshly validated tree
		"finalize",
	})
}

// TestFeatureDevHandoffZeroRebuildsSkipsCodeGate pins the handoff carve-out
// on the empty diff: a confirmed test-only hand-off advances into the test
// phase, and a green suite with zero rebuilds opens no implementation
// review — an empty diff would park the blind-collection review instead of
// acting on the task. The only reviewer dispatches are the claim
// confirmation and the suite review.
func TestFeatureDevHandoffZeroRebuildsSkipsCodeGate(t *testing.T) {
	env := newTestEnv(t)
	o := &orderRecorder{env: env, replies: []agentStep{
		{result: activities.AgentRunResult{Text: "only tests are needed\n" + template.TestOnlyHandoff}},
		// The tests opener falls back to "ok".
	}}
	o.record()
	o.verdicts = []activities.ReviewResult{
		{Approved: true}, // the claim confirmation
		{Approved: true}, // the suite review (the stub repeats)
	}

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	o.assertOrder(t, []string{
		"disc", "suite", // preflight gate
		"dev",           // implement — declares test-only
		"claim",         // the hand-off confirmation
		"test",          // the tests opener
		"disc", "suite", // green pass
		// no "code" event: an empty diff never opens the gate
		"test-review", // the suite review
		"finalize",
	})
	for _, e := range o.events {
		if e == "code" {
			t.Fatalf("implementation review scheduled on a handoff run with zero rebuilds: %v", o.events)
		}
	}
}

// TestFeatureDevContinuedRunClaimReviewThreadsAnchor pins the anchor
// threading's reach at the workflow level: a continued run's hand-off
// claim round carries the recorded deliverable anchor and BaseHead exactly
// like every other round (run.go threads the recorded worktree state into
// every ReviewInput unconditionally). The R4 exemption — a claim's empty
// diff is the claim under review, so the branch-diff fallback must stay
// out of it — lives inside the collection activity, which drops the
// anchor for claim and plan rounds (activities_test pins that face); this
// test pins the workflow's own half: never a per-round rewrite that would
// make replay re-derive it differently.
func TestFeatureDevContinuedRunClaimReviewThreadsAnchor(t *testing.T) {
	env := newTestEnv(t)
	o := &orderRecorder{
		env: env,
		worktree: activities.WorktreeOutput{
			WorktreePath:          "/wt/issue-42",
			BaseHead:              "preserved111",
			BaseDeliverableAnchor: "anchor999",
		},
		replies: []agentStep{
			{result: activities.AgentRunResult{Text: "only tests are needed\n" + template.TestOnlyHandoff}},
			// The tests opener falls back to "ok".
		},
	}
	o.record()
	o.verdicts = []activities.ReviewResult{
		{Approved: true}, // the claim confirmation
		{Approved: true}, // the suite review (the stub repeats)
	}

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	o.assertOrder(t, []string{
		"disc", "suite", // preflight gate
		"dev",           // implement — declares test-only
		"claim",         // the hand-off confirmation
		"test",          // the tests opener
		"disc", "suite", // green pass
		"test-review",   // the suite review
		"finalize",
	})
	var claimSeen bool
	for _, a := range o.reviewInputs {
		if !a.ClaimReview {
			continue
		}
		claimSeen = true
		if a.BaseDeliverableAnchor != "anchor999" {
			t.Errorf("claim round BaseDeliverableAnchor = %q, want the worktree's recorded deliverable base — the workflow threads the same anchor into every round (the R4 exemption is the collection activity's own drop)", a.BaseDeliverableAnchor)
		}
		if a.BaseHead != "preserved111" {
			t.Errorf("claim round BaseHead = %q, want the recorded base threaded beside it", a.BaseHead)
		}
	}
	if !claimSeen {
		t.Fatalf("no claim review round among %v", o.events)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevHandoffRebuildOpensCodeGateOnGreen pins the carve-out's
// other edge: once a rebuild has written application code, the green branch
// opens the code gate — the handoff run's first green pass skips it, the
// post-rebuild green pass gets it (after the suite re-validated the rebuilt
// tree), and the suite review closes the run.
func TestFeatureDevHandoffRebuildOpensCodeGateOnGreen(t *testing.T) {
	env := newTestEnv(t)
	o := &orderRecorder{env: env, replies: []agentStep{
		{result: activities.AgentRunResult{Text: "only tests are needed\n" + template.TestOnlyHandoff}},
		// The tests opener and the rebuild round fall back to "ok".
	}}
	o.record()
	o.verdicts = []activities.ReviewResult{
		{Approved: true}, // the claim confirmation
		{Rebuild: true, Comments: "the handler drops the error path"},
		{Approved: true}, // the code gate on the post-rebuild green pass
		{Approved: true}, // the suite review
	}

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	o.assertOrder(t, []string{
		"disc", "suite", // preflight gate
		"dev",           // implement — declares test-only
		"claim",         // confirmed
		"test",          // the tests opener
		"disc", "suite", // first green pass — zero rebuilds, no gate
		"test-review",   // REBUILD verdict
		"dev",           // the rebuild round
		"disc", "suite", // the suite re-validates the rebuilt tree
		"disc", "suite", // the post-rebuild gate pass
		"code",        // the gate opens on the written code, after the suite
		"test-review", // the suite review
		"finalize",
	})
}

// TestTestOnlyRebuildGatesOnGreenAfterSuite pins the same invariant on the
// test-only flow: the flow's rebuild (its one dev-code path) schedules no
// review — the suite re-runs over the rebuilt tree, and the implementation
// review lands only on that green validation, before the resumed test
// review. The first green pass (zero rebuilds) opens no gate.
func TestTestOnlyRebuildGatesOnGreenAfterSuite(t *testing.T) {
	env := newTestEnv(t)
	o := &orderRecorder{env: env}
	o.record()
	// The approval branch's structural write-scope check rides the mocked
	// worktree; its outcome is wiring here, not order.
	scope := &scopeRecorder{env: env}
	scope.record()
	o.verdicts = []activities.ReviewResult{
		{Rebuild: true, Comments: "the handler drops the error path"},
		{Approved: true}, // the code gate after the rebuild
		{Approved: true}, // the resumed test review
	}

	in := baseInput()
	in.Flow = "test-only"
	in.AllowedPaths = activities.TestPathPatterns
	env.ExecuteWorkflow(TestOnlyWorkflow, in)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	o.assertOrder(t, []string{
		"disc", "suite", // preflight gate
		"test",          // the tests opener
		"disc", "suite", // first green pass — zero rebuilds, no gate
		"test-review",   // REBUILD verdict
		"dev",           // the rebuild round — no review rides it
		"disc", "suite", // the suite re-validates the rebuilt tree
		"disc", "suite", // the implementation review, after the green validation
		"code",        // the code gate inside green branch, after suite validation
		"test-review", // the resumed suite review
		"finalize",
	})
}
