package workflows

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/ozzono/daedalus/internal/activities"
)

// visSnapshot is one reading of the run-visibility search attributes, taken
// inside the workflow execution — the same attributes `daedalus`'s list
// rendering decodes from listed executions. Exported fields: the mid-run
// query result crosses the test environment's codec.
type visSnapshot struct {
	Status    string
	HasStatus bool
	LastAt    time.Time
	HasLast   bool
	TaskFile  string
	HasTask   bool
	Repo      string
	HasRepo   bool
}

// readVis reads the attributes from the executing workflow's info — the
// raw payloads, decoded with the default converter exactly the way
// `daedalus`'s list rendering decodes a listed execution. The test
// environment merges every UpsertSearchAttributes command into that view,
// so a read reflects the upserts emitted so far. (The typed reader
// GetTypedSearchAttributes stays blind to untyped upserts in the test
// environment: without the server's per-attribute type metadata it drops
// them.)
func readVis(ctx workflow.Context) visSnapshot {
	dc := converter.GetDefaultDataConverter()
	fields := workflow.GetInfo(ctx).SearchAttributes.GetIndexedFields()
	var s visSnapshot
	if p, ok := fields[DaedalusStatusAttr]; ok {
		var v string
		if err := dc.FromPayload(p, &v); err == nil {
			s.Status, s.HasStatus = v, true
		}
	}
	if p, ok := fields[LastActivityAttr]; ok {
		var v time.Time
		if err := dc.FromPayload(p, &v); err == nil {
			s.LastAt, s.HasLast = v, true
		}
	}
	if p, ok := fields[DaedalusTaskFileAttr]; ok {
		var v string
		if err := dc.FromPayload(p, &v); err == nil {
			s.TaskFile, s.HasTask = v, true
		}
	}
	if p, ok := fields[DaedalusRepoAttr]; ok {
		var v string
		if err := dc.FromPayload(p, &v); err == nil {
			s.Repo, s.HasRepo = v, true
		}
	}
	return s
}

// runVisProbe registers a probe workflow around flow — the same execution,
// the way the worker's CompleteGreen registration wraps it — executes it
// with the given input, and captures the attributes read after the flow
// returned. The probe also serves the "vis" query mid-run, so tests can
// observe the attributes while the run sleeps. The flow's own error still
// fails the workflow; the capture is populated regardless.
func runVisProbe(t *testing.T, env *testsuite.TestWorkflowEnvironment, input PipelineInput, flow func(workflow.Context, PipelineInput) (string, error)) *visSnapshot {
	t.Helper()
	final := new(visSnapshot)
	env.RegisterWorkflowWithOptions(func(ctx workflow.Context, in PipelineInput) (string, error) {
		if err := workflow.SetQueryHandler(ctx, "vis", func() (visSnapshot, error) {
			return readVis(ctx), nil
		}); err != nil {
			return "", err
		}
		branch, err := flow(ctx, in)
		*final = readVis(ctx)
		return branch, err
	}, workflow.RegisterOptions{Name: "visProbe"})
	env.ExecuteWorkflow("visProbe", input)
	return final
}

// stubWorktree wires the worktree bookkeeping every outcome shares: the
// created worktree and the deferred cleanup. The finalize stub is left to
// each test — a failed or parked flow never reaches it, and a .Once()
// expectation on an unreached call fails AssertExpectations.
func stubWorktree(t *testing.T, env *testsuite.TestWorkflowEnvironment) {
	t.Helper()
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Return(nil).Once()
}

// TestCompleteGreenStampsTerminalStatuses pins the terminal stamps at the
// CompleteGreen choke point: parks, approvals, and failures each end with
// their own DaedalusStatus — the gap the attribute exists to fill, since
// parks and approvals are both Completed in the raw Temporal enum — and
// every run carries the LastActivityAt stamp its rounds touched.
func TestCompleteGreenStampsTerminalStatuses(t *testing.T) {
	t.Run("an approved run stamps approved", func(t *testing.T) {
		env := newTestEnv(t)
		stubWorktree(t, env)
		rec := &agentRecorder{env: env}
		rec.record()
		rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
		rev.record()
		stubTestPhase(env)
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("daedalus/issue-42-1", nil).Once()

		final := runVisProbe(t, env, baseInput(), CompleteGreen(FeatureDevWorkflow))

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if final.Status != string(StatusApproved) {
			t.Errorf("final DaedalusStatus = %q, want %q", final.Status, StatusApproved)
		}
		if !final.HasLast || final.LastAt.IsZero() {
			t.Errorf("LastActivityAt = %v (present %v), want a stamped round time", final.LastAt, final.HasLast)
		}
		env.AssertExpectations(t)
	})

	t.Run("a parked run stamps parked", func(t *testing.T) {
		env := newTestEnv(t)
		stubWorktree(t, env)
		rec := &agentRecorder{env: env}
		rec.record()
		rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
			{NeedsMaintainer: true, Comments: "needs the maintainer's secret"},
		}}
		rev.record()
		stubTestPhase(env)

		final := runVisProbe(t, env, baseInput(), CompleteGreen(FeatureDevWorkflow))

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if final.Status != string(StatusParked) {
			t.Errorf("final DaedalusStatus = %q, want %q", final.Status, StatusParked)
		}
		env.AssertExpectations(t)
	})

	t.Run("a failed run stamps failed", func(t *testing.T) {
		env := newTestEnv(t)
		stubWorktree(t, env)
		rec := &agentRecorder{env: env, stubErr: errAgentStub}
		rec.record()
		stubTestPhase(env)

		final := runVisProbe(t, env, baseInput(), CompleteGreen(FeatureDevWorkflow))

		if err := env.GetWorkflowError(); err == nil {
			t.Fatal("want the workflow to fail on the agent error")
		}
		if final.Status != string(StatusFailed) {
			t.Errorf("final DaedalusStatus = %q, want %q", final.Status, StatusFailed)
		}
		env.AssertExpectations(t)
	})
}

// TestPipelineRunLeavesRunningStatus pins that the terminal stamp belongs
// to the CompleteGreen wrapper alone: a flow registered unwrapped (the
// pre-visibility registration shape, or any non-pipeline registrant)
// finishes with the live-state running attribute startRun stamped, which
// the list rendering must then not let shadow the raw enum of a closed run.
func TestPipelineRunLeavesRunningStatus(t *testing.T) {
	env := newTestEnv(t)
	stubWorktree(t, env)
	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()
	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()

	final := runVisProbe(t, env, baseInput(), FeatureDevWorkflow)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if final.Status != string(StatusRunning) {
		t.Errorf("final DaedalusStatus = %q, want the live-state %q", final.Status, StatusRunning)
	}
	if !final.HasLast || final.LastAt.IsZero() {
		t.Errorf("LastActivityAt = %v (present %v), want a stamped round time", final.LastAt, final.HasLast)
	}
	env.AssertExpectations(t)
}

// TestQuotaHeartbeatStampsStarved pins the liveness story the TIME column
// tells: the run enters its hourly sleep stamped starved — the
// provider-starved state `daedalus report` distinguishes from a wedge — a
// wakeup resumes it stamped running again, and the resumed round's
// completion refreshes LastActivityAt past the pre-sleep stamp. Fresh
// executions record the starved-run-status marker, so the starved branch
// is the one that runs; the pre-marker waiting stamp is replay-only
// history (GetVersion hands back the default only on a canned history) and
// not observable through a fresh execution here.
func TestQuotaHeartbeatStampsStarved(t *testing.T) {
	env := newTestEnv(t)
	stubWorktree(t, env)

	var calls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Return(func(ctx context.Context, in activities.AgentRunInput) (activities.AgentRunResult, error) {
			calls++
			if calls == 1 {
				return activities.AgentRunResult{}, errQuotaStub
			}
			return activities.AgentRunResult{Text: "done"}, nil
		})
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()
	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()

	// The first agent call exhausts the API and the run enters its hourly
	// sleep; read the attributes mid-sleep, then wake it 45 minutes in.
	var mid visSnapshot
	env.RegisterDelayedCallback(func() {
		val, err := env.QueryWorkflow("vis")
		if err != nil {
			t.Errorf("mid-heartbeat vis query: %v", err)
		} else if err := val.Get(&mid); err != nil {
			t.Errorf("decode mid-heartbeat vis snapshot: %v", err)
		}
	}, 30*time.Minute)
	env.RegisterDelayedCallback(func() { env.SignalWorkflow("wakeup", "") }, 45*time.Minute)

	final := runVisProbe(t, env, baseInput(), FeatureDevWorkflow)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if mid.Status != string(StatusStarved) {
		t.Errorf("mid-heartbeat DaedalusStatus = %q, want %q", mid.Status, StatusStarved)
	}
	if !mid.HasLast {
		t.Error("mid-heartbeat LastActivityAt absent, want the run-start stamp")
	}
	if final.Status != string(StatusRunning) {
		t.Errorf("final DaedalusStatus = %q, want %q after the wakeup", final.Status, StatusRunning)
	}
	if !final.LastAt.After(mid.LastAt) {
		t.Errorf("final LastActivityAt %v not after the mid-heartbeat stamp %v — the resumed round must refresh it", final.LastAt, mid.LastAt)
	}
	env.AssertExpectations(t)
}

// TestCotProgressSignalName pins the wire name: the worker's jailed rounds
// and the run workflow are separate deployables, and the signal name is
// their contract — the same way searchattrs_test pins the attribute names.
func TestCotProgressSignalName(t *testing.T) {
	if activities.CotProgressSignal != "cot-progress" {
		t.Errorf("CotProgressSignal = %q, want %q", activities.CotProgressSignal, "cot-progress")
	}
}

// TestCotProgressSignalAdvancesLastActivity pins the mid-round half of the
// LastActivityAt story: while the run sleeps in its quota heartbeat, a
// cot-progress signal advances the attribute to the signaled stamp — the
// payload's time, not workflow.Now — a payload that is not an RFC3339
// stamp still advances (the workflow.Now fallback, never a dropped
// signal), the advance touches LastActivityAt alone (DaedalusStatus keeps
// the sleeping run's starved stamp), and the completed run's boundary
// touch still stamps past the last mid-round advance.
func TestCotProgressSignalAdvancesLastActivity(t *testing.T) {
	env := newTestEnv(t)
	stubWorktree(t, env)
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()
	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()

	// The first agent round exhausts the API and the run enters its hourly
	// sleep — the window where a real round's transcript writes would
	// signal. The second succeeds, so the run completes through its
	// boundary touch. (No agentRecorder here: its default stub would take
	// the dispatch before this closure.)
	var calls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Return(func(ctx context.Context, in activities.AgentRunInput) (activities.AgentRunResult, error) {
			calls++
			if calls == 1 {
				return activities.AgentRunResult{}, errQuotaStub
			}
			return activities.AgentRunResult{Text: "done"}, nil
		})

	// Mid-sleep choreography: a well-formed stamp at 20 minutes, read back
	// at 25; garbage at 30, read back at 35; the wakeup resumes the run.
	stamp := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	var midStamp, midGarbage visSnapshot
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(activities.CotProgressSignal, stamp.Format(time.RFC3339))
	}, 20*time.Minute)
	env.RegisterDelayedCallback(func() {
		val, err := env.QueryWorkflow("vis")
		if err != nil {
			t.Errorf("mid-sleep vis query: %v", err)
		} else if err := val.Get(&midStamp); err != nil {
			t.Errorf("decode mid-sleep vis snapshot: %v", err)
		}
	}, 25*time.Minute)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(activities.CotProgressSignal, "not-a-timestamp")
	}, 30*time.Minute)
	env.RegisterDelayedCallback(func() {
		val, err := env.QueryWorkflow("vis")
		if err != nil {
			t.Errorf("post-garbage vis query: %v", err)
		} else if err := val.Get(&midGarbage); err != nil {
			t.Errorf("decode post-garbage vis snapshot: %v", err)
		}
	}, 35*time.Minute)
	env.RegisterDelayedCallback(func() { env.SignalWorkflow("wakeup", "") }, 45*time.Minute)

	final := runVisProbe(t, env, baseInput(), FeatureDevWorkflow)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if midStamp.Status != string(StatusStarved) {
		t.Errorf("mid-sleep DaedalusStatus = %q, want %q — the advance must touch LastActivityAt alone", midStamp.Status, StatusStarved)
	}
	if !midStamp.LastAt.Equal(stamp) {
		t.Errorf("mid-sleep LastActivityAt = %v, want the signaled %v — the payload's time, not workflow.Now", midStamp.LastAt, stamp)
	}
	if !midGarbage.LastAt.After(stamp) {
		t.Errorf("post-garbage LastActivityAt = %v, want something after %v — an unparseable payload must still advance (the workflow.Now fallback)", midGarbage.LastAt, stamp)
	}
	if !final.LastAt.After(midGarbage.LastAt) {
		t.Errorf("final LastActivityAt %v not after the mid-round advance %v — the boundary touch must refresh past it", final.LastAt, midGarbage.LastAt)
	}
	env.AssertExpectations(t)
}

// TestStartRunStampsRunIdentityAttributes pins the run-identity pair the
// -task/--task surface feeds (the absorbed -0657 work): startRun stamps
// DaedalusRepo with the input's RepoPath verbatim on every visible run,
// and DaedalusTaskFile with the input's TaskFile verbatim — stamped only
// when set, never an empty keyword — so an operator can query which task
// doc a run came from across the namespace. Both stamps ride the same
// visibilityChangeID gate as every upsert, behind the same static-value
// replay contract as DaedalusDependsOn's.
func TestStartRunStampsRunIdentityAttributes(t *testing.T) {
	t.Run("a -task run stamps the task file and repo verbatim", func(t *testing.T) {
		env := newTestEnv(t)
		stubWorktree(t, env)
		rec := &agentRecorder{env: env}
		rec.record()
		rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
		rev.record()
		stubTestPhase(env)
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("daedalus/issue-42-1", nil).Once()

		in := baseInput()
		in.RepoPath = "/repos/daedalus"
		in.TaskFile = "/tasks/20261218-0944-pipeline-seed-landing.md"
		final := runVisProbe(t, env, in, FeatureDevWorkflow)

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if !final.HasRepo || final.Repo != "/repos/daedalus" {
			t.Errorf("DaedalusRepo = %q (present %v), want the input's RepoPath verbatim", final.Repo, final.HasRepo)
		}
		if !final.HasTask || final.TaskFile != "/tasks/20261218-0944-pipeline-seed-landing.md" {
			t.Errorf("DaedalusTaskFile = %q (present %v), want the -task value verbatim", final.TaskFile, final.HasTask)
		}
		env.AssertExpectations(t)
	})

	t.Run("an unset -task records no task-file attribute", func(t *testing.T) {
		env := newTestEnv(t)
		stubWorktree(t, env)
		rec := &agentRecorder{env: env}
		rec.record()
		rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
		rev.record()
		stubTestPhase(env)
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("daedalus/issue-42-1", nil).Once()

		in := baseInput()
		in.RepoPath = "/repos/daedalus"
		final := runVisProbe(t, env, in, FeatureDevWorkflow)

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if final.HasTask {
			t.Errorf("DaedalusTaskFile = %q, want absent — an unset -task never stamps an empty keyword", final.TaskFile)
		}
		if !final.HasRepo || final.Repo != "/repos/daedalus" {
			t.Errorf("DaedalusRepo = %q (present %v), want the input's RepoPath verbatim — the repo stamp rides every visible run", final.Repo, final.HasRepo)
		}
		env.AssertExpectations(t)
	})
}
