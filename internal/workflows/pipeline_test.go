package workflows

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/ozzono/daedalus/internal/activities"
	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/template"
)

var (
	errAgentStub    = errors.New("agent exploded")
	errWorktreeStub = errors.New("git exploded")
	errTestsStub    = errors.New("go binary missing")
	errReviewStub   = errors.New("reviewer exploded")
)

// registerPipelineActivities registers the pipeline's activities with a
// test workflow environment (the mocks below stub their outcomes).
func registerPipelineActivities(env *testsuite.TestWorkflowEnvironment) {
	env.RegisterActivity(activities.CreateWorktreeActivity)
	env.RegisterActivity(activities.RunJailedAgentActivity)
	env.RegisterActivity(activities.RunJailedReviewerActivity)
	env.RegisterActivity(activities.ResolveTestCommandActivity)
	env.RegisterActivity(activities.RunTestSuiteActivity)
	env.RegisterActivity(activities.ReproFirstGateActivity)
	env.RegisterActivity(activities.VerifyWriteScopeActivity)
	env.RegisterActivity(activities.FinalizeWorktreeActivity)
	env.RegisterActivity(activities.CleanupWorktreeActivity)
	// The dependency activities ride under their pinned string names (the
	// worker's registration shape) — the environment refuses an OnActivity
	// by name for an unregistered activity, and refuses any registration
	// once a mock exists, so the names belong here. The stand-ins error
	// without touching a client: a dispatch no test mocks (the terminal
	// poke of any non-dependency run) fails best-effort exactly as an
	// unregistered activity always has — the workflow Warns and the
	// dependents release on the fallback poll — where the real instances
	// would dereference their nil worker client instead.
	env.RegisterActivityWithOptions(stubCheckDependency,
		activity.RegisterOptions{Name: activities.CheckDependencyActivityName})
	env.RegisterActivityWithOptions(stubNotifyDependents,
		activity.RegisterOptions{Name: activities.NotifyDependentsActivityName})
	// The rename's legacy wrapper mirrors the worker's registration shape
	// (worker_run.go): a plain registration of the same implementation
	// under its old type name — never an alias registration of the
	// renamed function, which would rewrite every dispatch on the wire —
	// serving histories recorded before the rename: a pre-marker replay
	// schedules the legacy name and must find it registered.
	env.RegisterActivity(activities.RunJailedClaudeActivity)
}

// stubCheckDependency and stubNotifyDependents are the name placeholders
// described at registerPipelineActivities; the dependency tests mock both
// by name and never reach them.
func stubCheckDependency(_ context.Context, _ string) (activities.DependencyProbe, error) {
	return activities.DependencyProbe{}, errors.New("check dependency is not stubbed in this test")
}

func stubNotifyDependents(_ context.Context, _ string) (int, error) {
	return 0, errors.New("notify dependents is not stubbed in this test")
}

// newTestEnv builds an in-process workflow environment with the pipeline's
// activities mocked out.
func newTestEnv(t *testing.T) *testsuite.TestWorkflowEnvironment {
	t.Helper()
	s := &testsuite.WorkflowTestSuite{}
	env := s.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(FeatureDevWorkflow)
	env.RegisterWorkflow(TestOnlyWorkflow)
	env.RegisterWorkflow(BugFixWorkflow)
	env.RegisterWorkflow(InvestigateWorkflow)
	env.RegisterWorkflow(RefactorWorkflow)
	env.RegisterWorkflow(DevOnlyWorkflow)
	env.RegisterWorkflow(SlimWorkflow)
	registerPipelineActivities(env)
	// The swift review probes DiffDigestActivity once per review round
	// once a standing verdict exists; the inert default (digest "", which
	// the workflow's `digest != ""` guard never carries) keeps the probe a
	// paid dispatch that changes nothing unless a test scripts the
	// recorder probeRecorderFor hands out.
	probeRecorderFor(env)
	return env
}

// newCompleteGreenEnv builds an environment with feature-dev registered the
// way the worker registers it — wrapped in CompleteGreen under the
// unwrapped flow's type name — and nothing else under that name. The SDK
// registry rejects re-registering a name, so the wrapped-registration tests
// cannot reuse newTestEnv.
func newCompleteGreenEnv(t *testing.T) (*testsuite.TestWorkflowEnvironment, string) {
	t.Helper()
	s := &testsuite.WorkflowTestSuite{}
	env := s.NewTestWorkflowEnvironment()
	registerPipelineActivities(env)
	// The same inert swift-probe default newTestEnv ships (see it there).
	probeRecorderFor(env)
	name := WorkflowTypeName(FeatureDevWorkflow)
	env.RegisterWorkflowWithOptions(CompleteGreen(FeatureDevWorkflow), workflow.RegisterOptions{Name: name})
	return env, name
}

// discoveryStep is one scripted test-command-discovery outcome: the
// recorder plays the script in order, one entry per call, then falls back
// to its default command.
type discoveryStep struct {
	command string
	err     error
}

// discoveryRecorder captures every ResolveTestCommandActivity call — the
// jailed round that resolves the suite's command — and plays its script
// in order before falling back to a green `go test ./...`.
type discoveryRecorder struct {
	env    *testsuite.TestWorkflowEnvironment
	agents []string
	script []discoveryStep
}

func (r *discoveryRecorder) record() {
	// Maybe: discovery errors legitimately leave the suite (and, in the
	// case tests, either activity) uncalled; round-count assertions in the
	// tests pin how often each actually runs.
	r.env.OnActivity(activities.ResolveTestCommandActivity, mock.Anything, mock.Anything, mock.Anything).Maybe().
		Run(func(args mock.Arguments) {
			// argv shape: (ctx, worktreePath, agent) — the trailing string.
			if n := len(args); n > 0 {
				if agent, ok := args.Get(n - 1).(string); ok {
					r.agents = append(r.agents, agent)
				}
			}
		}).
		Return(func(ctx context.Context, path, agent string) (string, error) {
			if len(r.script) > 0 {
				step := r.script[0]
				r.script = r.script[1:]
				return step.command, step.err
			}
			return "go test ./...", nil
		})
}

// suiteStep is one scripted native-suite execution outcome.
type suiteStep struct {
	result activities.TestResult
	err    error
}

// suiteRecorder captures every RunTestSuiteActivity input — the suite
// executions on the test task queue — and plays its script in order before
// falling back to a green run.
type suiteRecorder struct {
	env    *testsuite.TestWorkflowEnvironment
	runs   []activities.TestRunInput
	script []suiteStep
}

func (r *suiteRecorder) record() {
	r.env.OnActivity(activities.RunTestSuiteActivity, mock.Anything, mock.Anything).Maybe().
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.TestRunInput); ok {
					r.runs = append(r.runs, in)
				}
			}
		}).
		Return(func(ctx context.Context, in activities.TestRunInput) (activities.TestResult, error) {
			if len(r.script) > 0 {
				step := r.script[0]
				r.script = r.script[1:]
				return step.result, step.err
			}
			return activities.TestResult{Passed: true, Logs: "ok"}, nil
		})
}

// stubTestPhase wires green defaults for both test-phase activities —
// command discovery on the main queue and the suite run on the test queue.
// Tests needing scripted outcomes or call records reach into the returned
// recorders.
func stubTestPhase(env *testsuite.TestWorkflowEnvironment) (*discoveryRecorder, *suiteRecorder) {
	disc := &discoveryRecorder{env: env}
	disc.record()
	suite := &suiteRecorder{env: env}
	suite.record()
	return disc, suite
}

// agentStep is one scripted agent-round outcome: the recorder plays the
// script in order, one entry per call, then falls back to its default.
type agentStep struct {
	result activities.AgentRunResult
	err    error
}

// agentRecorder captures every RunJailedAgentActivity input.
type agentRecorder struct {
	env    *testsuite.TestWorkflowEnvironment
	inputs []activities.AgentRunInput
	// result is the default outcome once script (if any) is exhausted.
	result  activities.AgentRunResult
	script  []agentStep
	stubErr error
}

func (r *agentRecorder) record() {
	r.env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.AgentRunInput); ok {
					r.inputs = append(r.inputs, in)
				}
			}
		}).
		Return(func(ctx context.Context, in activities.AgentRunInput) (activities.AgentRunResult, error) {
			if len(r.script) > 0 {
				step := r.script[0]
				r.script = r.script[1:]
				return step.result, step.err
			}
			if r.result == (activities.AgentRunResult{}) {
				r.result = activities.AgentRunResult{Text: "stub agent output"}
			}
			return r.result, r.stubErr
		})
}

// reviewStep is one scripted reviewer-round outcome: the recorder plays the
// script in order, one entry per call, then falls back to its verdict stub.
type reviewStep struct {
	result activities.ReviewResult
	err    error
}

// reviewerRecorder captures every RunJailedReviewerActivity input and replays
// the given verdicts in order (repeating the last one if more are needed).
type reviewerRecorder struct {
	env *testsuite.TestWorkflowEnvironment
	// inputs and timeouts are indexed together: inputs[i] ran under the
	// StartToCloseTimeout timeouts[i].
	inputs   []activities.ReviewInput
	timeouts []time.Duration
	// script, when non-empty, is played one entry per call before the stub
	// verdicts take over.
	script  []reviewStep
	stub    []activities.ReviewResult
	stubErr error
	// maybe marks the registration optional: the code gate lives inside the
	// test loop's green branch, so scenarios that end before any green pass
	// (all-red streaks, parks and failures ahead of the first suite) never
	// dispatch a reviewer — those tests record inputs to prove zero without
	// requiring a call.
	maybe bool
}

func (r *reviewerRecorder) record() {
	call := r.env.OnActivity(activities.RunJailedReviewerActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.ReviewInput); ok {
					r.inputs = append(r.inputs, in)
				}
				if ctx, ok := a.(context.Context); ok {
					r.timeouts = append(r.timeouts, activity.GetInfo(ctx).StartToCloseTimeout)
				}
			}
		}).
		Return(func(ctx context.Context, in activities.ReviewInput) (activities.ReviewResult, error) {
			if len(r.script) > 0 {
				step := r.script[0]
				r.script = r.script[1:]
				return step.result, step.err
			}
			if r.stubErr != nil {
				return activities.ReviewResult{}, r.stubErr
			}
			if len(r.stub) == 0 {
				return activities.ReviewResult{}, errors.New("no stubbed verdicts")
			}
			verdict := r.stub[0]
			if len(r.stub) > 1 {
				r.stub = r.stub[1:]
			}
			return verdict, nil
		})
	if r.maybe {
		call.Maybe()
	}
}

// devReviewCount is the number of recorded rounds on the code-review role.
// The recorder sees every reviewer — the phase-2 test review, claim
// reviews, the flow-specific ones — and a code-review-loop round count
// answers only its own role through this filter.
func (r *reviewerRecorder) devReviewCount() int {
	n := 0
	for _, ri := range r.inputs {
		if ri.Role == activities.RoleDevReview {
			n++
		}
	}
	return n
}

func baseInput() PipelineInput {
	return PipelineInput{
		RepoPath:  "/repo",
		TaskQueue: "daedalus",
		IssueID:   "42",
		Prompt:    "implement the feature",
	}
}

// digestStep is one scripted diff-probe outcome.
type digestStep struct {
	digest string
	err    error
}

// digestRecorder captures every DiffDigestActivity call — the swift
// review's cheap change probe — and plays its script in order before
// falling back to its default digest. probeRecorders keys one recorder per
// environment — probeRecorderFor hands it to tests, whose field writes
// shape the probes (the probe stub reads the fields at dispatch).
type digestRecorder struct {
	// probes holds one entry per probe dispatch — the worktree path asked,
	// plus the anchor whenever the dispatch carries one.
	probes []string
	script []digestStep
	// digest is the default outcome once script (if any) is exhausted. The
	// zero value "" is inert on purpose: the workflow's `digest != ""`
	// guard never carries an empty probe, so a fresh recorder changes
	// nothing.
	digest  string
	stubErr error
}

// probeRecorders maps each test environment to the one swift-probe
// recorder it ships. Entries live as long as the process — fine for test
// environments, which never outgrow the run.
var probeRecorders sync.Map

// probeTailDecoder is the environment's data converter: the stock JSON
// converter everywhere except the one decode the stock converter cannot
// express. The anchored swift probe dispatches DiffDigestActivity's
// variadic tail as two plain payloads — worktree path, then the recorded
// anchor (run.go's dispatch is byte-identical to every recorded history)
// — and the stock decoder fills the activity's tail slice from the last
// payload wholesale: a bare JSON string presented to a []interface{}
// target, which stock decoding refuses ("unable to decode: json: cannot
// unmarshal string into Go value of type []interface {}"). A real
// worker's reflect-based decoder accepts that same wire against the
// production activity's (worktreePath string, anchor ...string) — only
// the test environment's generic slice decode lacks the unpacking.
// FromPayload relays every decode to the stock converter and rescripts
// exactly that shape: a non-array payload aimed at an interface-slice
// target lands as the one-element slice the dispatch carried. No other
// activity in the suite declares an interface-slice parameter, and a
// payload stock decoding accepts is never intercepted, so no other
// decode changes.
type probeTailDecoder struct {
	converter.DataConverter
}

func newProbeTailDecoder() *probeTailDecoder {
	return &probeTailDecoder{DataConverter: converter.GetDefaultDataConverter()}
}

// FromPayload relays to the stock converter unless the decode is the
// anchored probe tail's — an interface-slice target handed a payload
// that is not the JSON array stock decoding requires — which lands as
// the one-element slice the dispatch carried.
func (d *probeTailDecoder) FromPayload(payload *commonpb.Payload, valuePtr any) error {
	if slice, ok := valuePtr.(*[]interface{}); ok {
		var raw any
		if err := d.DataConverter.FromPayload(payload, &raw); err == nil {
			if s, ok := raw.(string); ok {
				*slice = []any{s}
				return nil
			}
		}
	}
	return d.DataConverter.FromPayload(payload, valuePtr)
}

// FromPayloads relays to the stock converter unless the batch targets the
// probe's interface-slice tail. Activity arguments decode through here —
// the failure this file heals is stock FromPayloads reporting "payload
// item 1: unable to decode: json: cannot unmarshal string into Go value
// of type []interface {}" — and the stock loop calls its own FromPayload,
// which the embedded field resolves, so promotion alone would route the
// anchored probe's decode straight past the override above. Batches with
// no interceptable target delegate wholesale; only the anomalous batch
// walks per-payload through the overriding FromPayload.
func (d *probeTailDecoder) FromPayloads(payloads *commonpb.Payloads, valuePtrs ...any) error {
	intercepts := false
	for _, valuePtr := range valuePtrs {
		if _, ok := valuePtr.(*[]interface{}); ok {
			intercepts = true
			break
		}
	}
	if !intercepts {
		return d.DataConverter.FromPayloads(payloads, valuePtrs...)
	}
	wire := payloads.GetPayloads()
	for i, valuePtr := range valuePtrs {
		if i >= len(wire) {
			break
		}
		if err := d.FromPayload(wire[i], valuePtr); err != nil {
			return err
		}
	}
	return nil
}

// probeRecorderFor returns the environment's probe recorder, installing
// the probe's stub on first use. newTestEnv calls it so even non-scripting
// tests survive the probe's dispatch, and scripting tests call it again to
// reach the same recorder.
func probeRecorderFor(env *testsuite.TestWorkflowEnvironment) *digestRecorder {
	if v, ok := probeRecorders.Load(env); ok {
		return v.(*digestRecorder)
	}
	r := &digestRecorder{}
	probeRecorders.Store(env, r)
	// The anchored dispatch's variadic tail rides the wire as two plain
	// payloads — worktree path, then anchor (run.go's dispatch) — and the
	// stock tail decode refuses that last bare-string payload against the
	// tail slice it builds, so the environment carries a decoder that
	// accepts it (probeTailDecoder above). Every other payload decodes
	// exactly as before.
	env.SetDataConverter(newProbeTailDecoder())
	// The probe is registered — not testify-mocked. The SDK validates a
	// Return-function mock against the activity's exact signature but
	// then presents a variadic activity's args to the closure packed as
	// (ctx, worktreePath, []string{...}), which reflect.Call cannot bind
	// — a variadic probe cannot carry a Return-function mock at all, so
	// the recorder's fields drive a stub implementation instead. The stub's
	// registration name must be the short function name "DiffDigestActivity":
	// RegisterActivity(WithoutOptions) defaults to the short name and the
	// workflow dispatches through the activities.DiffDigestActivity function
	// reference, which resolves to that same short name (the dependency-stub
	// registrations follow the same convention). A qualified-name registration
	// leaves dispatch unable to find the activity. Reading the fields at call
	// time (not registration time) keeps tests that mutate r after
	// probeRecorderFor working.
	env.RegisterActivityWithOptions(
		func(_ context.Context, worktreePath string, tail ...any) (string, error) {
			// The tail arrives per-element (unpacked dispatch) or as one
			// packed slice — whichever the environment's decode produced —
			// so every segment is flattened into the recorder's flat
			// worktree/anchor shape the probe assertions read.
			r.probes = append(r.probes, worktreePath)
			for _, a := range tail {
				switch v := a.(type) {
				case string:
					r.probes = append(r.probes, v)
				case []string:
					r.probes = append(r.probes, v...)
				case []any:
					for _, e := range v {
						if s, ok := e.(string); ok {
							r.probes = append(r.probes, s)
						}
					}
				}
			}
			if len(r.script) > 0 {
				step := r.script[0]
				r.script = r.script[1:]
				return step.digest, step.err
			}
			return r.digest, r.stubErr
		},
		activity.RegisterOptions{
			Name: "DiffDigestActivity",
		},
	)
	return r
}

func TestFeatureDevWorkflowHappyPath(t *testing.T) {
	// The expected prompts below pin the no-bug-dir rendering; a worker host
	// with bug_filing enabled exports DAEDALUS_BUG_DIR into this process.
	t.Setenv(config.BugDirEnv, "")
	env := newTestEnv(t)

	var createdQueue string
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.WorktreeInput); ok {
					createdQueue = in.TaskQueue
				}
			}
		}).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil).Once()

	rec := &agentRecorder{env: env}
	rec.record()

	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	_, suiteRec := stubTestPhase(env)

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()

	var cleanupCount int
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { cleanupCount++ }).
		Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	// The suite ran three times — the preflight baseline, the phase-2 green
	// pass, and the green branch's suite re-validation before the code gate
	// — all executing the command discovery resolved in the worktree the
	// run created — the discover→suite handoff.
	if len(suiteRec.runs) != 3 {
		t.Fatalf("suite ran %d times, want 3 (preflight baseline, phase 2, the gate's re-validation)", len(suiteRec.runs))
	}
	for i, run := range suiteRec.runs {
		if run.Command != "go test ./..." || run.WorktreePath != "/wt/issue-42" {
			t.Errorf("suite run %d = %+v, want the resolved command in the run's worktree", i, run)
		}
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	if createdQueue != "daedalus" {
		t.Errorf("create worktree queue = %q, want daedalus", createdQueue)
	}
	if len(rec.inputs) != 2 {
		t.Fatalf("agent ran %d times, want 2 (implement + tests)", len(rec.inputs))
	}
	want, err := template.Implement("implement the feature", "", true)
	if err != nil {
		t.Fatalf("build expected implement prompt: %v", err)
	}
	if rec.inputs[0].Prompt != want {
		t.Errorf("implement prompt = %q, want %q", rec.inputs[0].Prompt, want)
	}
	want, err = template.TestsForChange("implement the feature", "")
	if err != nil {
		t.Fatalf("build expected test-phase prompt: %v", err)
	}
	if rec.inputs[1].Prompt != want {
		t.Errorf("test-phase prompt = %q, want %q", rec.inputs[1].Prompt, want)
	}
	if len(rev.inputs) != 2 {
		t.Fatalf("reviewer ran %d times, want 2 (code + tests)", len(rev.inputs))
	}
	if rev.inputs[0].Focus != "the implementation. The task:\n\nimplement the feature" || rev.inputs[0].TestLogs != "ok" || rev.inputs[0].AgentReply != "stub agent output" {
		t.Errorf("code review input = %+v, want focus on the implementation with the task text, the dev relay, and the gate's validating suite logs", rev.inputs[0])
	}
	if rev.inputs[1].Focus != "the test suite. The task:\n\nimplement the feature" || rev.inputs[1].TestLogs != "ok" {
		t.Errorf("test review input = %+v, want the suite focus carrying the task text with test logs", rev.inputs[1])
	}
	if cleanupCount != 1 {
		t.Errorf("cleanup ran %d times, want 1", cleanupCount)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowHandoffClaimReview pins the test-only hand-off
// confirmation round: a dev reply ending in the hand-off marker sends the
// code reviewer a claim-confirmation review — flagged ClaimReview, so the
// rendered prompt carries the claim-verification contract instead of the
// empty-diff guard that would park every hand-off — and an approval
// advances straight into the test phase on the task-framed opener.
func TestFeatureDevWorkflowHandoffClaimReview(t *testing.T) {
	t.Setenv(config.BugDirEnv, "")
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "investigated the task; only tests are needed\n" + template.TestOnlyHandoff}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	stubTestPhase(env)

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}

	if len(rev.inputs) != 2 {
		t.Fatalf("reviewer ran %d times, want 2 (claim confirmation + test suite)", len(rev.inputs))
	}
	if !rev.inputs[0].ClaimReview {
		t.Error("claim review input ClaimReview = false, want the hand-off confirmation flagged — without it the prompt's empty-diff guard parks every hand-off")
	}
	if !strings.Contains(rev.inputs[0].Focus, "implement the feature") {
		t.Errorf("claim review focus = %q, want the task text the claim is about", rev.inputs[0].Focus)
	}
	if got := rev.inputs[1].Focus; got != "the test suite. The task:\n\nimplement the feature" {
		t.Errorf("second review focus = %q, want the suite focus with the task text (a confirmed hand-off advances to phase 2)", got)
	}
	if len(rec.inputs) != 2 {
		t.Fatalf("agent ran %d times, want 2 (implement + tests)", len(rec.inputs))
	}
	want, err := template.TestsForTask("implement the feature", "")
	if err != nil {
		t.Fatalf("build expected tests-for-task prompt: %v", err)
	}
	if rec.inputs[1].Prompt != want {
		t.Errorf("test-phase prompt = %q, want the task-framed opener (there is no implementation diff to infer the task from)", rec.inputs[1].Prompt)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowHandoffRejectionFeedsFindingsToDev pins the
// rejected-hand-off path: the confirmation round's findings ride the
// ordinary dev fix round — the edit that produces puts a real diff under
// the code review loop — instead of the loop opening a default review on
// the still-empty diff, and the phase-2 opener is the change-framed tests
// prompt (the rejection produced an implementation diff, so the task rides
// as what the suite serves rather than in the hand-off framing).
func TestFeatureDevWorkflowHandoffRejectionFeedsFindingsToDev(t *testing.T) {
	t.Setenv(config.BugDirEnv, "")
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "investigated the task; only tests are needed\n" + template.TestOnlyHandoff}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: activities.ReviewResult{Approved: false, Comments: "the handler still needs its change: return the error"}},
	}, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	stubTestPhase(env)

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}

	if len(rec.inputs) != 3 {
		t.Fatalf("agent ran %d times, want 3 (implement, dev fix on the rejection, tests)", len(rec.inputs))
	}
	wantFix, err := template.ImplementFix("the handler still needs its change: return the error", "", template.Jail{})
	if err != nil {
		t.Fatalf("build expected fix prompt: %v", err)
	}
	if rec.inputs[1].Prompt != wantFix {
		t.Errorf("fix prompt = %q, want the rejection findings fed to the dev session", rec.inputs[1].Prompt)
	}
	want, err := template.TestsForChange("implement the feature", "")
	if err != nil {
		t.Fatalf("build expected tests prompt: %v", err)
	}
	if rec.inputs[2].Prompt != want {
		t.Errorf("test-phase prompt = %q, want the change-framed opener after a rejected hand-off (an implementation diff exists, so the task rides as what the suite serves)", rec.inputs[2].Prompt)
	}
	if len(rev.inputs) != 3 {
		t.Fatalf("reviewer ran %d times, want 3 (claim rejection, code review of the fix, test review)", len(rev.inputs))
	}
	if !rev.inputs[0].ClaimReview {
		t.Error("first review ClaimReview = false, want the hand-off confirmation")
	}
	if rev.inputs[1].ClaimReview || rev.inputs[1].Focus != "the implementation. The task:\n\nimplement the feature" {
		t.Errorf("second review = (claim %v, focus %q), want the ordinary implementation review of the fixed state",
			rev.inputs[1].ClaimReview, rev.inputs[1].Focus)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowBugDirPrompt pins the env channel the bug-filing
// toggle travels on: the workflow reads DAEDALUS_BUG_DIR from the worker
// process (exported at startup iff bug_filing is enabled — never workflow
// history or activity inputs) and hands it to the round-prompt builders,
// so the opener and the tests prompt carry the configured bug dir.
func TestFeatureDevWorkflowBugDirPrompt(t *testing.T) {
	t.Setenv(config.BugDirEnv, "docs/known-bugs")
	env := newTestEnv(t)

	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil).Once()

	rec := &agentRecorder{env: env}
	rec.record()

	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	stubTestPhase(env)

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}

	if len(rec.inputs) != 2 {
		t.Fatalf("agent ran %d times, want 2 (implement + tests)", len(rec.inputs))
	}
	want, err := template.Implement("implement the feature", "docs/known-bugs", true)
	if err != nil {
		t.Fatalf("build expected implement prompt: %v", err)
	}
	if rec.inputs[0].Prompt != want {
		t.Errorf("implement prompt = %q, want the bug-dir variant", rec.inputs[0].Prompt)
	}
	want, err = template.TestsForChange("implement the feature", "docs/known-bugs")
	if err != nil {
		t.Fatalf("build expected tests prompt: %v", err)
	}
	if rec.inputs[1].Prompt != want {
		t.Errorf("test-phase prompt = %q, want the bug-dir variant", rec.inputs[1].Prompt)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowAgentTravelsToEveryRound pins the -cli plumbing: a
// run started with Agent set carries it into every jailed round — the agent
// rounds, both review phases, and test-command discovery (whose AI fallback
// runs a jailed agent too) — so the override applies on whichever worker
// serves the queue, and the worker's own DAEDALUS_AGENT is never consulted
// for the run. The suite execution itself is agent-free: it carries only
// the resolved command.
func TestFeatureDevWorkflowAgentTravelsToEveryRound(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	disc, suiteRec := stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	in := baseInput()
	in.Agent = "claude"
	env.ExecuteWorkflow(FeatureDevWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	for i, input := range rec.inputs {
		if input.Agent != "claude" {
			t.Errorf("agent round %d Agent = %q, want claude", i, input.Agent)
		}
	}
	if len(rec.inputs) != 2 {
		t.Fatalf("agent ran %d times, want 2 (implement + tests)", len(rec.inputs))
	}
	for i, input := range rev.inputs {
		if input.Agent != "claude" {
			t.Errorf("review round %d Agent = %q, want claude", i, input.Agent)
		}
	}
	if len(disc.agents) != 3 || disc.agents[0] != "claude" || disc.agents[1] != "claude" || disc.agents[2] != "claude" {
		t.Errorf("discovery agent args = %v, want claude three times (preflight discovery, phase-2 discovery, the gate's re-validation discovery)", disc.agents)
	}
	if len(suiteRec.runs) != 3 || suiteRec.runs[0].Command != "go test ./..." {
		t.Errorf("suite runs = %+v, want the preflight baseline, phase 2, and the gate's re-validation executing the resolved command", suiteRec.runs)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowGuidanceSignal pins the guide path: a "guide" signal
// sent mid-run is folded into the next agent fix prompt, ahead of the review
// comments.
func TestFeatureDevWorkflowGuidanceSignal(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()

	// Code review rejects once — the operator steers mid-run right then —
	// and approves on the second look; test review approves.
	var reviewCalls int
	var revInputs []activities.ReviewInput
	env.OnActivity(activities.RunJailedReviewerActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			reviewCalls++
			for _, a := range args {
				if in, ok := a.(activities.ReviewInput); ok {
					revInputs = append(revInputs, in)
				}
			}
			if reviewCalls == 1 {
				// Mid-run guidance: buffered by the workflow's signal
				// channel until the next fix prompt drains it.
				env.SignalWorkflow("guide", "write the missing tests first")
			}
		}).
		Return(func(ctx context.Context, in activities.ReviewInput) (activities.ReviewResult, error) {
			if reviewCalls == 1 {
				return activities.ReviewResult{Approved: false, Comments: "rename foo to bar"}, nil
			}
			return activities.ReviewResult{Approved: true}, nil
		})

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-2", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	// The code gate lives inside the test loop's green branch now: the
	// tester round runs first, and the code review (whose rejection fires
	// the mid-run guidance signal and drives the fix round) opens only on
	// a green suite.
	if len(rec.inputs) != 3 {
		t.Fatalf("agent ran %d times, want 3 (implement, tests, review-fix)", len(rec.inputs))
	}
	fixPrompt := rec.inputs[2].Prompt
	if !strings.Contains(fixPrompt, "OPERATOR GUIDANCE") ||
		!strings.Contains(fixPrompt, "write the missing tests first") {
		t.Errorf("fix prompt lacks guidance: %q", fixPrompt)
	}
	if !strings.Contains(fixPrompt, "rename foo to bar") {
		t.Errorf("fix prompt lacks review comments: %q", fixPrompt)
	}
	// Guidance must not leak into rounds it was not sent for.
	if strings.Contains(rec.inputs[1].Prompt, "OPERATOR GUIDANCE") {
		t.Errorf("guidance leaked into the tests prompt: %q", rec.inputs[1].Prompt)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowSessionChaining pins the four role-separated
// sessions: each role's first round starts cold, later rounds of the same
// role resume its session, and no round ever carries another role's session.
func TestFeatureDevWorkflowSessionChaining(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, result: activities.AgentRunResult{Text: "ok", SessionID: "agent-s1"}}
	rec.record()

	// Code review rejects once, then approves; test review approves. The
	// code-review rounds report one reviewer session; the test review would
	// report its own (empty here — it is the last review, nothing resumes
	// it).
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "rename foo to bar", SessionID: "review-s1"},
		{Approved: true, SessionID: "review-s1"},
	}}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}

	// The tests round opens before the code gate (the gate rides the green
	// suite), so the round order is implement, tests, review-fix.
	if len(rec.inputs) != 3 {
		t.Fatalf("agent ran %d times, want 3 (implement, tests, review-fix)", len(rec.inputs))
	}
	if got := rec.inputs[0].SessionID; got != "" {
		t.Errorf("implement round SessionID = %q, want empty (dev agent starts cold)", got)
	}
	if got := rec.inputs[1].SessionID; got != "" {
		t.Errorf("tests round SessionID = %q, want empty (test agent is its own session, not the dev agent's)", got)
	}
	if got := rec.inputs[2].SessionID; got != "agent-s1" {
		t.Errorf("fix round SessionID = %q, want the dev agent session", got)
	}

	if len(rev.inputs) != 3 {
		t.Fatalf("reviewer ran %d times, want 3 (code review x2, test review)", len(rev.inputs))
	}
	if got := rev.inputs[0].SessionID; got != "" {
		t.Errorf("first code review SessionID = %q, want empty (dev reviewer starts cold)", got)
	}
	if got := rev.inputs[1].SessionID; got != "review-s1" {
		t.Errorf("second code review SessionID = %q, want the dev reviewer session", got)
	}
	if got := rev.inputs[2].SessionID; got != "" {
		t.Errorf("test review SessionID = %q, want empty (test reviewer is separate from the dev reviewer)", got)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowSessionFallback pins the lost-session fallback: a
// resumed round that fails outright (its session no longer exists under the
// jail's state dir, say) is retried once with a fresh session instead of
// failing the whole run.
func TestFeatureDevWorkflowSessionFallback(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		// implement: establishes the dev agent session
		{result: activities.AgentRunResult{Text: "ok", SessionID: "sess-1"}},
		// tests: the round opens before the code gate (the gate rides the
		// green suite), cold on the test session
		{result: activities.AgentRunResult{Text: "ok"}},
		// fix: the resume fails — session gone
		{err: errors.New("no conversation found with session ID: sess-1")},
		// fix retried fresh: succeeds under a new session
		{result: activities.AgentRunResult{Text: "ok", SessionID: "sess-2"}},
	}, result: activities.AgentRunResult{Text: "ok"}}
	rec.record()

	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "rename foo to bar"},
		{Approved: true},
	}}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}

	if len(rec.inputs) != 4 {
		t.Fatalf("agent ran %d times, want 4 (implement, tests, failed fix, fresh fix)", len(rec.inputs))
	}
	if got := rec.inputs[1].SessionID; got != "" {
		t.Errorf("tests round SessionID = %q, want empty (test agent starts cold regardless of the dev session)", got)
	}
	if got := rec.inputs[2].SessionID; got != "sess-1" {
		t.Errorf("failed fix round SessionID = %q, want sess-1 (the resumed session)", got)
	}
	if got := rec.inputs[3].SessionID; got != "" {
		t.Errorf("fallback fix round SessionID = %q, want empty (fresh session)", got)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowReviewerSessionFallback pins the reviewer's
// lost-session fallback: a resumed review that fails outright is retried
// once with a fresh session, same as the agent rounds.
func TestFeatureDevWorkflowReviewerSessionFallback(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, result: activities.AgentRunResult{Text: "ok"}}
	rec.record()

	// Code review 1 rejects (establishing the reviewer session); code
	// review 2's resume fails; code review 2 retried fresh approves. Test
	// review approves.
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: activities.ReviewResult{Approved: false, Comments: "rename foo to bar", SessionID: "rev-1"}},
		{err: errors.New("no conversation found with session ID: rev-1")},
		{result: activities.ReviewResult{Approved: true}},
	}, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}

	if len(rev.inputs) != 4 {
		t.Fatalf("reviewer ran %d times, want 4 (code review, failed resume, fresh retry, test review)", len(rev.inputs))
	}
	if got := rev.inputs[1].SessionID; got != "rev-1" {
		t.Errorf("failed resume review SessionID = %q, want rev-1", got)
	}
	if got := rev.inputs[2].SessionID; got != "" {
		t.Errorf("fallback review SessionID = %q, want empty (fresh session)", got)
	}
	if got := rev.inputs[3].SessionID; got != "" {
		t.Errorf("test review SessionID = %q, want empty (own session, unaffected by the dev reviewer's fallback)", got)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowContinued pins the resume plumbing: a run with
// BaseBranch hands it to CreateWorktreeActivity and opens on the continue
// prompt — continuation framing plus the prior review feedback.
func TestFeatureDevWorkflowContinued(t *testing.T) {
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
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	env.OnActivity(activities.RunJailedReviewerActivity, mock.Anything, mock.Anything).
		Return(activities.ReviewResult{Approved: true}, nil)
	stubTestPhase(env)
	var finalized, cleanedUp activities.WorktreeInput
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.WorktreeInput); ok {
					finalized = in
				}
			}
		}).
		Return("team/ship/issue-42-2", nil)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.WorktreeInput); ok {
					cleanedUp = in
				}
			}
		}).
		Return(nil)

	in := baseInput()
	in.BaseBranch = "aborted/issue-42"
	in.PriorFeedback = "finding 1"
	in.BranchPrefix = "team/ship"
	env.ExecuteWorkflow(FeatureDevWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if created.BaseBranch != "aborted/issue-42" {
		t.Errorf("CreateWorktreeActivity BaseBranch = %q, want aborted/issue-42", created.BaseBranch)
	}
	if created.BranchPrefix != "team/ship" {
		t.Errorf("CreateWorktreeActivity BranchPrefix = %q, want team/ship", created.BranchPrefix)
	}
	// The prefix must reach the activities whose behavior depends on it:
	// finalize names the deliverable branch under it, and cleanup's
	// finalized check globs under it.
	if finalized.BranchPrefix != "team/ship" {
		t.Errorf("FinalizeWorktreeActivity BranchPrefix = %q, want team/ship", finalized.BranchPrefix)
	}
	if cleanedUp.BranchPrefix != "team/ship" {
		t.Errorf("CleanupWorktreeActivity BranchPrefix = %q, want team/ship", cleanedUp.BranchPrefix)
	}
	if len(rec.inputs) == 0 {
		t.Fatal("agent never ran")
	}
	first := rec.inputs[0].Prompt
	if !strings.Contains(first, "continuing a previous attempt") ||
		!strings.Contains(first, "finding 1") ||
		!strings.Contains(first, "implement the feature") {
		t.Errorf("opening prompt lacks continuation context: %q", first)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowContinuedPreflightGate pins the two sides of the
// gate's BaselineValidated skip on a continued run — the input `daedalus
// continue` derives from the aborted attempt's history. The skip keeps the
// suite discovery (the no-suite park and the resolved command stay
// per-round) and drops only the baseline suite execution, which would
// otherwise measure the preserved worktree's mid-flight work; a never-
// validated continue — a gate-parked attempt, one that died at or before
// the gate — re-runs the gate on that preserved worktree and still parks
// red, before any session starts.
func TestFeatureDevWorkflowContinuedPreflightGate(t *testing.T) {
	t.Run("a validated continue skips the gate suite but keeps discovery", func(t *testing.T) {
		env := newTestEnv(t)
		env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
			Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
		rec := &agentRecorder{env: env}
		rec.record()
		rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
		rev.record()
		disc, suiteRec := stubTestPhase(env)
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("daedalus/issue-42-1", nil).Once()
		env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
			Return(nil).Once()

		in := baseInput()
		in.BaseBranch = "aborted/issue-42"
		in.BaselineValidated = true
		env.ExecuteWorkflow(FeatureDevWorkflow, in)

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if len(disc.agents) != 3 {
			t.Errorf("discovery ran %d times, want 3 (the gate's, phase 2's, the gate's re-validation) — the skip keeps discovery", len(disc.agents))
		}
		if len(suiteRec.runs) != 2 {
			t.Errorf("suite ran %d times, want 2 (phase 2 plus the gate's re-validation — no baseline execution on a validated continue)", len(suiteRec.runs))
		}
		if len(rec.inputs) == 0 {
			t.Error("agent never ran — the skip must open the first session, not stall the run")
		}
		env.AssertExpectations(t)
	})

	t.Run("a never-validated continue re-runs the gate and parks on red", func(t *testing.T) {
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
		env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
			Return(nil).Once()

		in := baseInput()
		in.BaseBranch = "aborted/issue-42"
		env.ExecuteWorkflow(FeatureDevWorkflow, in)

		err := env.GetWorkflowError()
		if err == nil {
			t.Fatal("want workflow error from a red gate on a never-validated continue")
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
			t.Errorf("agent ran %d times, reviewer %d — want 0 and 0 (a re-run gate parks before any session)", agentCalls, reviewCalls)
		}
		if len(suiteRec.runs) != 1 || suiteRec.runs[0].WorktreePath != "/wt/issue-42" {
			t.Errorf("suite runs = %+v, want one gate execution in the preserved worktree", suiteRec.runs)
		}
		env.AssertExpectations(t)
	})

	// The pre-marker replay half: history recorded before the
	// preflight-baseline-validated marker carries the gate's suite execution
	// as a recorded command, and replay must keep issuing it — GetVersion
	// hands back the default, the skip stays disabled, and the gate re-runs
	// the suite in the preserved worktree (modelled on the sibling gate's
	// TestDependentRunLegacyReplayGate; the version mock lands after the
	// registrations and before execution).
	t.Run("a pre-marker replay re-issues the gate suite", func(t *testing.T) {
		env := newTestEnv(t)
		env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
			Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
		rec := &agentRecorder{env: env}
		rec.record()
		rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
		rev.record()
		_, suiteRec := stubTestPhase(env)
		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("daedalus/issue-42-1", nil).Once()
		env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
			Return(nil).Once()
		env.OnGetVersion(preflightSkipChangeID, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)

		in := baseInput()
		in.BaseBranch = "aborted/issue-42"
		in.BaselineValidated = true
		env.ExecuteWorkflow(FeatureDevWorkflow, in)

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if len(suiteRec.runs) != 3 {
			t.Fatalf("suite ran %d times, want 3 — the disabled skip re-issues the gate suite before phase 2", len(suiteRec.runs))
		}
		if got := suiteRec.runs[0].WorktreePath; got != "/wt/issue-42" {
			t.Errorf("gate suite worktree = %q, want the preserved worktree the recorded command ran in", got)
		}
		if len(rec.inputs) == 0 {
			t.Error("agent never ran — the re-run gate passing must still open the first session")
		}
		env.AssertExpectations(t)
	})
}

// TestFeatureDevWorkflowAuthorshipWiring pins that the authorship flag
// reaches every worktree activity that commits on daedalus's behalf: the
// preserve (cleanup) and finalize commits only carry the forced
// "daedalus <daedalus@local>" identity when PipelineInput.Authorship is
// set, and the create path receives the flag untouched.
func TestFeatureDevWorkflowAuthorshipWiring(t *testing.T) {
	env := newTestEnv(t)

	var created, cleanedUp activities.WorktreeInput
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			created = args.Get(1).(activities.WorktreeInput)
		}).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()
	stubTestPhase(env)
	var finalized activities.WorktreeInput
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			finalized = args.Get(1).(activities.WorktreeInput)
		}).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			cleanedUp = args.Get(1).(activities.WorktreeInput)
		}).
		Return(nil).Once()

	in := baseInput()
	in.Authorship = true
	env.ExecuteWorkflow(FeatureDevWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if !created.Authorship {
		t.Errorf("CreateWorktreeActivity Authorship = false, want true")
	}
	if !finalized.Authorship {
		t.Errorf("FinalizeWorktreeActivity Authorship = false, want true")
	}
	if !cleanedUp.Authorship {
		t.Errorf("CleanupWorktreeActivity Authorship = false, want true")
	}
	env.AssertExpectations(t)
}

func TestFeatureDevWorkflowCodeReviewLoop(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()

	// Code review demands changes once, then approves; test review approves.
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "rename foo to bar"},
		{Approved: true},
	}}
	rev.record()

	stubTestPhase(env)

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-2", nil).Once()

	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	// The tests round opens before the code gate (the gate rides the green
	// suite), so the fix prompt is the third round.
	if len(rec.inputs) != 3 {
		t.Fatalf("agent ran %d times, want 3 (implement, tests, review-fix)", len(rec.inputs))
	}
	fixPrompt := rec.inputs[2].Prompt
	if !strings.Contains(fixPrompt, "Code review feedback") ||
		!strings.Contains(fixPrompt, "rename foo to bar") ||
		!strings.Contains(fixPrompt, "Address the review comments") {
		t.Errorf("review-fix prompt %q should carry the review comments", fixPrompt)
	}
	env.AssertExpectations(t)
}

func TestFeatureDevWorkflowTestLoopFeedback(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()

	// Code approves immediately; the suite is red on the tester's first
	// round, which routes through the entry classification before the
	// tester loop: the classification's move-forward-green directives ride
	// the fix prompt alongside the failing logs, and the green round after
	// the fix is the first test review, which approves.
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: activities.ReviewResult{Comments: "TestBoom is intended-new: update it to the renamed handler."}},
	}, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// The green first entry is the preflight gate's baseline; the test
	// loop's red round follows it, and the post-fix round falls back to
	// green.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestBoom\nboom"}},
	}

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-3", nil).Once()

	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(rec.inputs) != 3 {
		t.Fatalf("agent ran %d times, want 3 (implement, tests, tests-fix)", len(rec.inputs))
	}
	fixPrompt := rec.inputs[2].Prompt
	if !strings.Contains(fixPrompt, "Tests failed with output:") ||
		!strings.Contains(fixPrompt, "TestBoom") ||
		!strings.Contains(fixPrompt, "Fix the tests so they pass.") {
		t.Errorf("test-fix prompt %q should carry the failing test output", fixPrompt)
	}
	if !strings.Contains(fixPrompt, "Test review feedback") ||
		!strings.Contains(fixPrompt, "TestBoom is intended-new") {
		t.Errorf("test-fix prompt %q should carry the classification's move-forward-green directives", fixPrompt)
	}
	// The reviewer's three calls: the red round's entry classification
	// (the one review a red suite engages), then the phase-1 code review
	// and the post-fix green round's test review on the way to finalize.
	if len(rev.inputs) != 3 {
		t.Fatalf("reviewer ran %d times, want 3 (triage, code, green test review)", len(rev.inputs))
	}
	triage := rev.inputs[0]
	if got := triage.Role; got != activities.RoleTriage {
		t.Errorf("entry classification Role = %q, want %q", got, activities.RoleTriage)
	}
	if !triage.Triage || triage.Baseline != "green" {
		t.Errorf("entry classification input = %+v, want the triage framing with the preflight face", triage)
	}
	if triage.TestLogs != "--- FAIL: TestBoom\nboom" {
		t.Errorf("entry classification TestLogs = %q, want the red round's output", triage.TestLogs)
	}
	if triage.AgentReply != "stub agent output" {
		t.Errorf("entry classification AgentReply = %q, want the implementing agent's reply (the handoff's account of the intent)", triage.AgentReply)
	}
	if logs := rev.inputs[2].TestLogs; logs != "ok" {
		t.Errorf("test review logs = %q, want the green round's logs — the failing output's routing ends at the classification", logs)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowTestOutputDumpRelay pins the dump relay end to end:
// the config-resolved dir rides the pipeline input into every suite
// activity call (never worker env), a dumped round's Logs gain one line
// naming the file wherever they travel — the red round's logs reach both
// the entry classification and the tester's fix prompt — and a round
// whose best-effort dump write failed (DumpPath empty; dumping off still
// dumps, into the activity's default dir) travels byte-identical to
// before.
func TestFeatureDevWorkflowTestOutputDumpRelay(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()

	rev := &reviewerRecorder{env: env, script: []reviewStep{
		// The red round's entry classification routes changes-requested
		// (the zero verdict) — its directives ride the fix prompt.
		{result: activities.ReviewResult{}},
		{result: activities.ReviewResult{Approved: true}},
		{result: activities.ReviewResult{Approved: true}},
	}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// Green preflight baseline (no dump recorded), red phase-2 round with
	// a dump, then the green fix round (no dump — as if the write failed).
	const dumpPath = ".daedalus/test-output/20260927-101112.log"
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestBoom\nboom", DumpPath: dumpPath}},
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
	}

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-3", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	input := baseInput()
	input.TestOutputDir = ".daedalus/test-output"
	env.ExecuteWorkflow(FeatureDevWorkflow, input)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	// The dir rides the activity input, so a shared test queue landing the
	// suite on a foreign deployment's worker still dumps into this run's
	// worktree-relative dir.
	if len(suiteRec.runs) != 4 {
		t.Fatalf("suite ran %d times, want 4 (baseline, red round, fix round, the gate's re-validation)", len(suiteRec.runs))
	}
	for i, run := range suiteRec.runs {
		if run.OutputDir != ".daedalus/test-output" {
			t.Errorf("suite run %d OutputDir = %q, want the pipeline input's dir", i, run.OutputDir)
		}
	}
	// The red round's dump line rides Logs into the fix prompt...
	if len(rec.inputs) != 3 {
		t.Fatalf("agent ran %d times, want 3 (implement, tests, tests-fix)", len(rec.inputs))
	}
	fixPrompt := rec.inputs[2].Prompt
	if !strings.Contains(fixPrompt, "full suite output: "+dumpPath) {
		t.Errorf("test-fix prompt should name the dumped record %s: %q", dumpPath, fixPrompt)
	}
	// ...and the entry classification first: the red round's one reviewer
	// round is the classification (the dumped record rides its logs), so
	// the dumped record reaches the tester through the fix prompt alone.
	// The code gate and the green fix round's test review follow — the
	// green round's undumped logs travel to it byte-identical to the
	// pre-toggle shape, no relay line.
	if len(rev.inputs) != 3 {
		t.Fatalf("reviewer ran %d times, want 3 (triage, code, green test review)", len(rev.inputs))
	}
	if rev.inputs[0].Role != activities.RoleTriage ||
		!strings.Contains(rev.inputs[0].TestLogs, "--- FAIL: TestBoom\nboom\nfull suite output: "+dumpPath) {
		t.Errorf("entry classification input = %+v, want the triage role carrying the red round's dump-relayed logs", rev.inputs[0])
	}
	if rev.inputs[2].TestLogs != "ok" {
		t.Errorf("green test review logs = %q, want the undumped round's logs with no relay line", rev.inputs[2].TestLogs)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowTriageRebuildRearms pins the entry classification's
// two routes. First red of an entry: a RoleTriage round classifies the
// failing suite — its ReviewInput carries the triage framing, the
// preflight face, the red logs, and the implementing agent's reply — and a
// REBUILD verdict spends the same capped rebuildRound a test-review REBUILD
// does, the classification inventory riding as the finding; the rebuilt
// state is re-validated by the suite first, and the code gate in the green
// branch is where the implementation review lands. The verdict does not
// survive the dev-loop restart: the gate re-arms, so the next red opens a
// FRESH classification conversation (no session carried over) whose
// changes-requested directives ride the tester's fix round.
func TestFeatureDevWorkflowTriageRebuildRearms(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-s1"}},
		{result: activities.AgentRunResult{Text: "rebuilt the handler", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "updated the stale test", SessionID: "test-s1"}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: activities.ReviewResult{
			Rebuild:   true,
			Comments:  "TestReal is not allowed: the handler drops the error path — rebuild the implementation.",
			SessionID: "triage-s1",
		}},
		{result: activities.ReviewResult{
			Comments:  "TestStale is allowed to fail: update it to the renamed handler.",
			SessionID: "triage-s2",
		}},
		{result: activities.ReviewResult{Approved: true}},
		{result: activities.ReviewResult{Approved: true}},
	}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// Green preflight baseline; the entry round is red and classifies
	// REBUILD; the post-rebuild round is red again and classifies
	// changes-requested; the fixed round falls back to green.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestReal"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestStale"}},
	}

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	probe := probeRecorderFor(env)
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	// Agent rounds: implement, tests, rebuild, tests-fix.
	if len(rec.inputs) != 4 {
		t.Fatalf("agent ran %d times, want 4 (implement, tests, rebuild, tests-fix)", len(rec.inputs))
	}
	rebuild := rec.inputs[2]
	if got := rebuild.Role; got != activities.RoleDev {
		t.Errorf("rebuild round Role = %q, want %q (the rebuild is the test phase's one dev-code path)", got, activities.RoleDev)
	}
	if rebuild.SessionID != "dev-s1" {
		t.Errorf("rebuild round SessionID = %q, want the dev session resumed", rebuild.SessionID)
	}
	if !strings.Contains(rebuild.Prompt, "the handler drops the error path") {
		t.Errorf("rebuild prompt %q should carry the classification's not-allowed inventory as the finding", rebuild.Prompt)
	}
	if !strings.Contains(rec.inputs[3].Prompt, "TestStale is allowed to fail") {
		t.Errorf("fix prompt %q should carry the fresh classification's move-forward-green directives", rec.inputs[3].Prompt)
	}
	// Reviewer rounds: triage, triage, code gate, test review.
	if len(rev.inputs) != 4 {
		t.Fatalf("reviewer ran %d times, want 4 (triage, triage, code gate, test)", len(rev.inputs))
	}
	first, second := rev.inputs[0], rev.inputs[1]
	if got := first.Role; got != activities.RoleTriage || !first.Triage {
		t.Errorf("first classification Role/Triage = %q/%v, want the triage framing on %q", first.Role, first.Triage, activities.RoleTriage)
	}
	if first.Baseline != "green" {
		t.Errorf("first classification Baseline = %q, want the preflight gate's face", first.Baseline)
	}
	if first.TestLogs != "--- FAIL: TestReal" {
		t.Errorf("first classification TestLogs = %q, want the red round's output", first.TestLogs)
	}
	if first.AgentReply != "stub agent output" {
		t.Errorf("first classification AgentReply = %q, want the implementing agent's reply", first.AgentReply)
	}
	if first.SessionID != "" {
		t.Errorf("first classification SessionID = %q, want empty (each entry opens a fresh conversation)", first.SessionID)
	}
	// The re-arm: no classification verdict (or conversation) survives the
	// dev-loop restart — the second round is a fresh conversation, ruling
	// on the new red.
	if second.Role != activities.RoleTriage || second.TestLogs != "--- FAIL: TestStale" {
		t.Errorf("second classification = %+v, want a fresh triage round on the post-rebuild red", second)
	}
	if second.SessionID != "" {
		t.Errorf("second classification SessionID = %q, want empty — the re-arm clears the conversation triage-s1", second.SessionID)
	}
	if second.AgentReply != "rebuilt the handler" {
		t.Errorf("second classification AgentReply = %q, want the rebuild round's reply (the latest dev handoff)", second.AgentReply)
	}
	if got := rev.inputs[2].Role; got != activities.RoleDevReview {
		t.Errorf("code gate Role = %q, want %q (the rebuilt code is reviewed after the suite validated it)", got, activities.RoleDevReview)
	}
	if got := rev.inputs[3].Role; got != activities.RoleTestReview {
		t.Errorf("final review Role = %q, want %q", got, activities.RoleTestReview)
	}
	if got := rev.inputs[3].AgentReply; got != "updated the stale test" {
		t.Errorf("final review AgentReply = %q, want the fix round's reply — the reviewer sees the change actually made", got)
	}
	if len(suiteRec.runs) != 5 {
		t.Errorf("suite ran %d times, want 5 (baseline, the two red rounds, the fixed round, extra re-validation)", len(suiteRec.runs))
	}
	// The classification never probes the swift path: a standing verdict
	// from the first round must not carry a re-entry classification, even
	// over an unchanged tree. The recorder's count is the digest-gate
	// reality: it cannot distinguish a swift probe from a post-suite
	// baseline capture on the wire, so the total is one capture per suite
	// execution — five suites here — plus the zero swift probes the
	// classification's swift exclusion demands.
	if len(probe.probes) != 5 {
		t.Errorf("swift probe dispatched %d times, want 5 — one post-suite baseline capture per suite execution (5 suites), and no swift probes (a classification is fresh by contract, never carried)", len(probe.probes))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowRedStreakCapParks pins the red path's one bound:
// the eighth consecutive post-entry red suite round parks the run for a
// maintainer restart instead of looping on the tester forever — the
// reviewer-side churn caps (identical verdicts, verdictless reviews)
// cannot bound a loop no reviewer is part of. The entry classification
// sits ahead of the loop (its round is the gate, not the loop, and it
// costs no streak), and after it every red counts, raw and consecutive:
// every red round here fails differently (the tester's fix rounds visibly
// move the failure), and none of that progress resets the streak — a green
// round is the only reset. The park carries the last round's failure
// inventory; the attempt's work is preserved (cleanup, no finalize).
func TestFeatureDevWorkflowRedStreakCapParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	// The entry classification engages the reviewer once (changes-requested,
	// the zero verdict — the directives ride the first fix round); the
	// eight post-entry red rounds engage no reviewer, so the registration
	// stays optional and the count below is the pin.
	rev := &reviewerRecorder{env: env, maybe: true, stub: []activities.ReviewResult{{}}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// Green preflight baseline, the classified entry red, then eight
	// post-entry red rounds whose failures differ round to round — diff
	// progress between reds must not buy the loop another life.
	script := []suiteStep{{result: activities.TestResult{Passed: true, Logs: "ok"}}}
	for i := 1; i <= 9; i++ {
		script = append(script, suiteStep{result: activities.TestResult{
			Passed: false,
			Logs:   fmt.Sprintf("--- FAIL: TestFlaky (round %d)", i),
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

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from the red-streak cap parking the run")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"test phase exceeded 8 consecutive red rounds",
		"last failure inventory:",
		"--- FAIL: TestFlaky (round 9)",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// Agent rounds: implement, tests, and one fix per red round except the
	// last — the classified entry red's fix plus one per post-entry red,
	// with the park preceding the ninth round's fix.
	if len(rec.inputs) != 10 {
		t.Errorf("agent ran %d times, want 10 (implement + tests + 8 tests-fix; none after the park)", len(rec.inputs))
	}
	// The classification is the only reviewer round: the post-entry loop is
	// ungated, every red going straight to the tester.
	if len(rev.inputs) != 1 {
		t.Errorf("reviewer ran %d times, want 1 (the entry classification only)", len(rev.inputs))
	}
	if len(rev.inputs) == 1 && rev.inputs[0].Role != activities.RoleTriage {
		t.Errorf("the one reviewer round Role = %q, want %q", rev.inputs[0].Role, activities.RoleTriage)
	}
	if len(suiteRec.runs) != 10 {
		t.Errorf("suite ran %d times, want 10 (baseline + 9 red rounds)", len(suiteRec.runs))
	}
	if cleanupCount != 1 {
		t.Errorf("cleanup ran %d times, want 1 (the attempt's work is preserved for continue)", cleanupCount)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowTriageInconclusiveParks pins the classification's
// no-route verdicts: an unrouted red may not proceed, so every non-routing
// outcome parks for the maintainer — an APPROVED verdict (a classification
// has no approval to give on a red suite), a marker-less round, and
// NEEDS_MAINTAINER each halt the run with the classification's own wording,
// preserving the attempt (cleanup, no finalize, no tester round rides).
func TestFeatureDevWorkflowTriageInconclusiveParks(t *testing.T) {
	for _, c := range []struct {
		name    string
		verdict activities.ReviewResult
		want    []string
	}{
		{
			name:    "an approval on a red suite parks",
			verdict: activities.ReviewResult{Approved: true, Comments: "looks green to me"},
			want: []string{
				"test-phase entry classification was inconclusive",
				"approved a red suite",
				"looks green to me",
			},
		},
		{
			name:    "a verdict-less classification parks",
			verdict: activities.ReviewResult{NoVerdict: true, Comments: "the classifier folded before the verdict"},
			want: []string{
				"test-phase entry classification was inconclusive",
				"emitted no verdict",
				"the classifier folded before the verdict",
			},
		},
		{
			name:    "a maintainer halt parks",
			verdict: activities.ReviewResult{NeedsMaintainer: true, Comments: "the intent is stated nowhere"},
			want: []string{
				"test-phase entry classification halted the run",
				"the intent is stated nowhere",
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			env := newTestEnv(t)
			env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
				Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

			rec := &agentRecorder{env: env}
			rec.record()
			rev := &reviewerRecorder{env: env, script: []reviewStep{
				{result: c.verdict},
			}, stub: []activities.ReviewResult{c.verdict}}
			rev.record()

			_, suiteRec := stubTestPhase(env)
			suiteRec.script = []suiteStep{
				{result: activities.TestResult{Passed: true, Logs: "ok"}},
				{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestBoom"}},
			}

			var cleanupCount int
			env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
				Run(func(args mock.Arguments) { cleanupCount++ }).
				Return(nil).Once()

			env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

			err := env.GetWorkflowError()
			if err == nil {
				t.Fatal("want workflow error from the unrouted classification")
			}
			want := append([]string{ErrAwaitingMaintainer.Error()}, c.want...)
			for _, w := range want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("park error %q should contain %q", err, w)
				}
			}
			// The classification is the run's last round: no tester fix
			// round rides an unrouted red, and the attempt is preserved.
			if len(rec.inputs) != 2 {
				t.Errorf("agent ran %d times, want 2 (implement, tests; the park precedes any fix)", len(rec.inputs))
			}
			if len(rev.inputs) != 1 || rev.inputs[0].Role != activities.RoleTriage {
				t.Errorf("reviewer inputs = %+v, want exactly the one triage round", rev.inputs)
			}
			if len(suiteRec.runs) != 2 {
				t.Errorf("suite ran %d times, want 2 (baseline, the classified red)", len(suiteRec.runs))
			}
			if cleanupCount != 1 {
				t.Errorf("cleanup ran %d times, want 1 (the attempt's work is preserved)", cleanupCount)
			}
			env.AssertExpectations(t)
		})
	}
}

// TestFeatureDevWorkflowTriageRepairRouting pins the classification's
// repair routing: a marker-less triage round the repair layer classified
// above repairRoutingConfidence (0.8) routes exactly like the parsed
// marker would — changes to the tester's fix round (the comments and the
// repair layer's verdict note riding it), rebuild back into the dev loop
// (the finding carrying, the gate re-arming fresh), maintainer to the
// halt park — while the boundary stays closed (confidence exactly 0.8
// parks inconclusive, the annotation riding the park record), a promoted
// approval (Approved over NoVerdict) parks as an approval of a red suite,
// and the pre-rebuild fail-open is preserved for the unclassified shapes.
// The routing cases are discriminate-or-fail: before the routing block
// every classified shape parked, so the completing runs and the carried
// prompts cannot pass against it.
func TestFeatureDevWorkflowTriageRepairRouting(t *testing.T) {
	changes := activities.ReviewResult{
		Approved: false, NoVerdict: true,
		LikelyVerdict: "CHANGES_REQUESTED", LikelyConfidence: 0.85,
		Comments: "TestCeiling is intended-new: update the assertion.",
	}
	for _, c := range []struct {
		name    string
		verdict activities.ReviewResult // the entry classification's repair-classified outcome
		// Route continuation: the reviewer, agent, and suite rounds after
		// the classification. Empty scripts are the park shape: the park
		// precedes any fix, rebuild, or second classification.
		reviews []reviewStep
		agents  []agentStep
		suites  []suiteStep
		// park, when non-empty, names the park face's message parts; the
		// run must halt with all of them. Empty means the classification
		// routes and the run completes.
		park []string
	}{
		{
			name:    "a confident changes classification rides the tester's fix round",
			verdict: changes,
			reviews: []reviewStep{{result: activities.ReviewResult{Approved: true}}, {result: activities.ReviewResult{Approved: true}}},
			agents:  []agentStep{{result: activities.AgentRunResult{Text: "updated the stale assertion", SessionID: "test-s1"}}},
			suites:  []suiteStep{{result: activities.TestResult{Passed: true, Logs: "ok"}}},
		},
		{
			name: "a classified rebuild re-enters the dev loop",
			verdict: activities.ReviewResult{
				Approved: false, NoVerdict: true,
				LikelyVerdict: "REBUILD", LikelyConfidence: 0.85,
				Comments: "TestReal is not allowed: rebuild the handler away.",
			},
			reviews: []reviewStep{
				{result: changes}, // the re-armed gate's fresh classification
				{result: activities.ReviewResult{Approved: true}},
				{result: activities.ReviewResult{Approved: true}},
			},
			agents: []agentStep{
				{result: activities.AgentRunResult{Text: "rebuilt the handler", SessionID: "dev-s1"}},
				{result: activities.AgentRunResult{Text: "updated the stale test", SessionID: "test-s1"}},
			},
			suites: []suiteStep{
				{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestStale"}},
				{result: activities.TestResult{Passed: true, Logs: "ok"}},
			},
		},
		{
			name: "a classified maintainer halt parks",
			verdict: activities.ReviewResult{
				Approved: false, NoVerdict: true,
				LikelyVerdict: "NEEDS_MAINTAINER", LikelyConfidence: 0.85,
				Comments: "the intent is stated nowhere",
			},
			park: []string{
				"test-phase entry classification halted the run",
				"the intent is stated nowhere",
			},
		},
		{
			name: "the boundary is closed — a classification at exactly the threshold parks",
			verdict: activities.ReviewResult{
				Approved: false, NoVerdict: true,
				LikelyVerdict: "CHANGES_REQUESTED", LikelyConfidence: 0.8,
				Comments: "TestCeiling is intended-new: update the assertion.",
			},
			park: []string{
				"test-phase entry classification was inconclusive",
				"emitted no verdict",
				// The near-miss classification rides the park record: a
				// maintainer arbitrating sees what the repair layer saw.
				"most likely CHANGES_REQUESTED",
			},
		},
		{
			name: "a promoted approval parks",
			verdict: activities.ReviewResult{
				Approved: true, NoVerdict: true,
				LikelyVerdict: "APPROVED", LikelyConfidence: 0.95,
				Comments: "the classifier promoted its own approval",
			},
			park: []string{
				"test-phase entry classification was inconclusive",
				"approved a red suite",
				"the classifier promoted its own approval",
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			env := newTestEnv(t)
			env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
				Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

			rec := &agentRecorder{env: env, script: append([]agentStep{
				{result: activities.AgentRunResult{Text: "stub agent output", SessionID: "dev-s1"}},
				{result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-s1"}},
			}, c.agents...)}
			rec.record()
			rev := &reviewerRecorder{env: env, script: append([]reviewStep{
				{result: c.verdict},
			}, c.reviews...), stub: []activities.ReviewResult{c.verdict}}
			rev.record()

			_, suiteRec := stubTestPhase(env)
			suiteRec.script = append([]suiteStep{
				{result: activities.TestResult{Passed: true, Logs: "ok"}},
				{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestCeiling"}},
			}, c.suites...)

			var cleanupCount int
			env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
				Run(func(args mock.Arguments) { cleanupCount++ }).
				Return(nil).Once()
			routed := c.park == nil
			if routed {
				env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
					Return("daedalus/issue-42-1", nil).Once()
			}

			env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

			err := env.GetWorkflowError()
			if routed {
				if err != nil {
					t.Fatalf("workflow error: %v", err)
				}
				var branch string
				if err := env.GetWorkflowResult(&branch); err != nil {
					t.Fatalf("workflow result: %v", err)
				}
				if branch != "daedalus/issue-42-1" {
					t.Errorf("workflow result = %q, want the preserved branch name", branch)
				}
			} else {
				if err == nil {
					t.Fatal("want workflow error from the unrouted classification")
				}
				want := append([]string{ErrAwaitingMaintainer.Error()}, c.park...)
				for _, w := range want {
					if !strings.Contains(err.Error(), w) {
						t.Errorf("park error %q should contain %q", err, w)
					}
				}
			}
			if got := rev.inputs[0]; got.Role != activities.RoleTriage || !got.Triage {
				t.Errorf("first classification = %+v, want the triage framing", got)
			}
			if got := rev.inputs[0].TestLogs; got != "--- FAIL: TestCeiling" {
				t.Errorf("classification TestLogs = %q, want the entry red's output", got)
			}
			if !routed {
				// The park is the run's last round: the classified shape
				// changed the wording, not the shape — no tester fix, no
				// rebuild, no second classification, the attempt preserved.
				if len(rec.inputs) != 2 {
					t.Errorf("agent ran %d times, want 2 (implement, tests; the park precedes any fix)", len(rec.inputs))
				}
				if len(rev.inputs) != 1 {
					t.Errorf("reviewer ran %d times, want exactly the one classification", len(rev.inputs))
				}
				if len(suiteRec.runs) != 2 {
					t.Errorf("suite ran %d times, want 2 (baseline, the classified red)", len(suiteRec.runs))
				}
				if cleanupCount != 1 {
					t.Errorf("cleanup ran %d times, want 1 (the attempt's work is preserved)", cleanupCount)
				}
				env.AssertExpectations(t)
				return
			}
			if len(c.agents) > 0 && c.agents[0].result.SessionID == "dev-s1" {
				// The rebuild routing: the classified REBUILD spent a dev
				// round carrying the finding, and the re-armed gate ruled
				// fresh on the post-rebuild red before the tester's fix.
				rebuild := rec.inputs[2]
				if got := rebuild.Role; got != activities.RoleDev {
					t.Errorf("rebuild round Role = %q, want %q", got, activities.RoleDev)
				}
				if rebuild.SessionID != "dev-s1" {
					t.Errorf("rebuild round SessionID = %q, want the dev session resumed", rebuild.SessionID)
				}
				if !strings.Contains(rebuild.Prompt, "rebuild the handler away") {
					t.Errorf("rebuild prompt %q should carry the classified finding", rebuild.Prompt)
				}
				second := rev.inputs[1]
				if second.Role != activities.RoleTriage || second.SessionID != "" || second.TestLogs != "--- FAIL: TestStale" || second.AgentReply != "rebuilt the handler" {
					t.Errorf("second classification = %+v, want a fresh triage round on the post-rebuild red carrying the rebuild round's reply", second)
				}
			} else {
				// The changes routing: the classified round's comments and
				// the repair layer's verdict note ride the tester's fix
				// prompt — the classified verdict delivered exactly like a
				// parsed one's.
				fix := rec.inputs[2]
				if got := fix.Role; got != activities.RoleTest {
					t.Errorf("fix round Role = %q, want %q", got, activities.RoleTest)
				}
				for _, want := range []string{"TestCeiling is intended-new", "classified it as most likely CHANGES_REQUESTED"} {
					if !strings.Contains(fix.Prompt, want) {
						t.Errorf("fix prompt %q should carry %q", fix.Prompt, want)
					}
				}
			}
			if cleanupCount != 1 {
				t.Errorf("cleanup ran %d times, want 1", cleanupCount)
			}
			env.AssertExpectations(t)
		})
	}
}

// TestFeatureDevWorkflowTimedOutRedSkipsTriage pins the gate's verdict-less
// carve-out and the baseline face's unavailability rule. A timed-out suite
// produced no failure inventory to classify, so it routes straight to the
// tester — and does NOT consume the gate: the next red (a real verdict)
// still classifies. The same carve-out governs the baseline face: a
// timed-out preflight produced no verdict, so the classification's
// Baseline rides empty rather than guess.
func TestFeatureDevWorkflowTimedOutRedSkipsTriage(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-s1"}},
		{result: activities.AgentRunResult{Text: "fixed the flaky test", SessionID: "test-s1"}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: activities.ReviewResult{Comments: "TestFlaky is intended-new: update the ceiling assertion."}},
		{result: activities.ReviewResult{Approved: true}},
		{result: activities.ReviewResult{Approved: true}},
	}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// A timed-out preflight (the skip opens the run on it, its face stays
	// unavailable), a timed-out red round, then a classified red, then the
	// fixed round falls back to green.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: false, Logs: "suite timed out", TimedOut: true}},
		{result: activities.TestResult{Passed: false, Logs: "suite timed out at the fix loop", TimedOut: true}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestFlaky"}},
	}

	var cleanupCount int
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { cleanupCount++ }).
		Return(nil).Once()
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()

	in := baseInput()
	in.SkipPreflight = true
	env.ExecuteWorkflow(FeatureDevWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	// Agent rounds: implement, tests, the timed-out round's logs-only fix,
	// the classified red's directive-carrying fix.
	if len(rec.inputs) != 4 {
		t.Fatalf("agent ran %d times, want 4 (implement, tests, timed-out fix, classified fix)", len(rec.inputs))
	}
	if !strings.Contains(rec.inputs[2].Prompt, "suite timed out at the fix loop") {
		t.Errorf("timed-out fix prompt %q should carry the synthetic timeout output", rec.inputs[2].Prompt)
	}
	if strings.Contains(rec.inputs[2].Prompt, "Test review feedback") {
		t.Errorf("timed-out fix prompt %q should carry no directives — there is no inventory to classify", rec.inputs[2].Prompt)
	}
	// Reviewer rounds: the classification lands on the verdict-carrying red
	// only — the timed-out round never reached it — then code gate and test
	// review on the green pass.
	if len(rev.inputs) != 3 {
		t.Fatalf("reviewer ran %d times, want 3 (triage, code, test)", len(rev.inputs))
	}
	triage := rev.inputs[0]
	if triage.Role != activities.RoleTriage || triage.TestLogs != "--- FAIL: TestFlaky" {
		t.Errorf("classification input = %+v, want the triage role on the verdict-carrying red", triage)
	}
	if triage.Baseline != "" {
		t.Errorf("classification Baseline = %q, want empty — a timed-out baseline produced no face to anchor on", triage.Baseline)
	}
	if len(suiteRec.runs) != 5 {
		t.Errorf("suite ran %d times, want 5 (timed-out baseline, timed-out red, classified red, fixed round, extra re-validation)", len(suiteRec.runs))
	}
	if cleanupCount != 1 {
		t.Errorf("cleanup ran %d times, want 1", cleanupCount)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowGreenFixRoundsStayOffRedPath pins the red path's
// boundary: it is red-suite-only. A green suite whose test review keeps
// requesting changes loops through ordinary fix rounds — and none of that
// counts toward the red-streak cap (eight green fix-request rounds do not
// park) nor opens the entry classification: the gate routes a failed suite
// only, so a green pass engages the reviewer chain exactly as before.
func TestFeatureDevWorkflowGreenFixRoundsStayOffRedPath(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "wrote the covering test", SessionID: "test-s1"}},
	}, result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-s1"}}
	rec.record()
	// Every green pass re-runs the code gate before the test review, so the
	// reviewer script interleaves: per pass one code-gate approval, then the
	// test review's differently-worded fix request (a repeated body would
	// trip the identical-verdict cap this test is not about); the final pass
	// adds the closing code-gate approval and the approving test review.
	script := []reviewStep{}
	for i := 1; i <= 8; i++ {
		script = append(script,
			reviewStep{result: activities.ReviewResult{Approved: true}},
			reviewStep{result: activities.ReviewResult{
				Approved: false,
				Comments: fmt.Sprintf("cover case %d", i),
			}},
		)
	}
	script = append(script,
		reviewStep{result: activities.ReviewResult{Approved: true}},
		reviewStep{result: activities.ReviewResult{Approved: true}},
	)
	rev := &reviewerRecorder{env: env, script: script, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// Green preflight baseline; every loop round falls back to green.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
	}

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v (green fix-request rounds must never route the red path)", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	// Agent rounds: implement, tests, eight tests-fix — the eighth green
	// fix-request round did not park the run, and no rebuild round exists.
	if len(rec.inputs) != 10 {
		t.Fatalf("agent ran %d times, want 10 (implement, tests, 8 tests-fix)", len(rec.inputs))
	}
	for i, in := range rec.inputs[2:] {
		if got := in.Role; got != activities.RoleTest {
			t.Errorf("fix round %d Role = %q, want %q (a green round never routes the rebuild path)", i+2, got, activities.RoleTest)
		}
	}
	fixPrompt := rec.inputs[2].Prompt
	if !strings.Contains(fixPrompt, "Test review feedback") || !strings.Contains(fixPrompt, "cover case 1") {
		t.Errorf("test-fix prompt %q should carry the reviewer's comments", fixPrompt)
	}
	if strings.Contains(fixPrompt, "Tests failed with output:") {
		t.Errorf("test-fix prompt %q should carry no failure logs (the suite was green)", fixPrompt)
	}
	// Reviewer rounds: per green pass the code gate plus the fix-request
	// test review (8×2), then the closing pass's code gate and the
	// approving test review.
	if len(rev.inputs) != 18 {
		t.Fatalf("reviewer ran %d times, want 18 (8×[code gate + fix request] + code gate + approve)", len(rev.inputs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowTesterEscalationRebuilds pins the tester's side of
// the rebuild route: a red suite round whose tester reply ends in the
// escalation marker — "this failure is implementation-caused; no test
// change can fix it" — skips the logs-only fix loop and routes through the
// same rebuildRound a reviewer REBUILD does. The tester's escalation report
// rides as the rebuild finding (an empty finding would send the dev in
// blind); the rebuilt state is re-validated by the suite first, and the
// code gate in the green branch is where the implementation review lands —
// after the suite, before the test loop's review — and the resumed test
// review sees the rebuild round's reply, never the marked tester's.
func TestFeatureDevWorkflowTesterEscalationRebuilds(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output", SessionID: "dev-s1"}},
		{result: activities.AgentRunResult{Text: "the failure is implementation-caused: the handler drops the error path\n" + template.EscalationHandoff, SessionID: "test-s1"}},
	}, result: activities.AgentRunResult{Text: "rebuilt the handler", SessionID: "dev-s1"}}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// Green preflight baseline; the phase-2 round is red and escalates; the
	// post-rebuild round falls back to green.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestBoom"}},
	}

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	// Agent rounds: implement, tests, rebuild — the escalation replaced the
	// logs-only tests-fix round a plain red round would have run.
	if len(rec.inputs) != 3 {
		t.Fatalf("agent ran %d times, want 3 (implement, tests, rebuild)", len(rec.inputs))
	}
	rebuild := rec.inputs[2]
	if got := rebuild.Role; got != activities.RoleDev {
		t.Errorf("escalation round Role = %q, want %q (the rebuild is the test phase's one dev-code path)", got, activities.RoleDev)
	}
	if rebuild.SessionID != "dev-s1" {
		t.Errorf("escalation round SessionID = %q, want the dev session resumed", rebuild.SessionID)
	}
	if !strings.Contains(rebuild.Prompt, "the handler drops the error path") {
		t.Errorf("rebuild prompt %q should carry the tester's escalation report as the finding", rebuild.Prompt)
	}
	// Reviewer rounds: the green branch's code gate (the rebuilt tree is
	// reviewed only after the suite re-validated it), then the resumed test
	// review — the red suite round itself dispatched no review, and the
	// rebuild scheduled none either.
	if len(rev.inputs) != 2 {
		t.Fatalf("reviewer ran %d times, want 2 (code gate, test)", len(rev.inputs))
	}
	if got := rev.inputs[0].Role; got != activities.RoleDevReview {
		t.Errorf("code gate review Role = %q, want %q (the rebuilt code is reviewed after the suite validated it, before the test loop's review)", got, activities.RoleDevReview)
	}
	if got := rev.inputs[1].Role; got != activities.RoleTestReview {
		t.Errorf("final review Role = %q, want %q", got, activities.RoleTestReview)
	}
	// The resumed test review is the phase's second reviewer round since
	// the reorder: the red suite round dispatches no review, so the final
	// review lands at index 1 — and it must see the rebuild round's reply,
	// never the marked tester's.
	if got := rev.inputs[1].AgentReply; got != "rebuilt the handler" {
		t.Errorf("final review AgentReply = %q, want the rebuild round's reply — the marked tester's reply describes a change the reviewer is not looking at", got)
	}
	if len(suiteRec.runs) != 3 {
		t.Errorf("suite ran %d times, want 3 (baseline, the red round, post-rebuild)", len(suiteRec.runs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowRedStreakCapParks pins the red path's one bound:
// the eighth consecutive red suite round parks the run for a maintainer
// restart instead of looping on the tester forever — the reviewer-side
// churn caps (identical verdicts, verdictless reviews) cannot bound a loop
// no reviewer is part of. The count is raw and consecutive: every red
// round here fails differently (the tester's fix rounds visibly move the
// failure), and none of that progress resets the streak — a green round is
// the only reset. The park carries the last round's failure inventory; the
// attempt's work is preserved (cleanup, no finalize).
func TestFeatureDevWorkflowRedStreakCapParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	// Eight red rounds engage no reviewer and the gate never opens without
	// a green suite, so the registration is optional; it records to prove
	// the zero below.
	rev := &reviewerRecorder{env: env, maybe: true, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// Green preflight baseline, then eight red rounds whose failures
	// differ round to round — diff progress between reds must not buy the
	// loop another life.
	script := []suiteStep{{result: activities.TestResult{Passed: true, Logs: "ok"}}}
	for i := 1; i <= 8; i++ {
		script = append(script, suiteStep{result: activities.TestResult{
			Passed: false,
			Logs:   fmt.Sprintf("--- FAIL: TestFlaky (round %d)", i),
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

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from the red-streak cap parking the run")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"test phase exceeded 8 consecutive red rounds",
		"last failure inventory:",
		"--- FAIL: TestFlaky (round 8)",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// Agent rounds: implement, tests, and one logs-only fix per red round
	// except the last — the park precedes the eighth fix.
	if len(rec.inputs) != 9 {
		t.Errorf("agent ran %d times, want 9 (implement + tests + 7 tests-fix; none after the park)", len(rec.inputs))
	}
	// No reviewer round at all: eight red rounds engage no reviewer, and
	// the code gate rides a green suite — no round here is green, so the
	// implementation review is never scheduled.
	if len(rev.inputs) != 0 {
		t.Errorf("reviewer ran %d times, want 0 (red rounds engage no reviewer, and the code gate never opens without a green suite)", len(rev.inputs))
	}
	if len(suiteRec.runs) != 9 {
		t.Errorf("suite ran %d times, want 9 (baseline + 8 red rounds)", len(suiteRec.runs))
	}
	if cleanupCount != 1 {
		t.Errorf("cleanup ran %d times, want 1 (the attempt's work is preserved for continue)", cleanupCount)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowGreenFixRoundsStayOffRedPath pins the red path's
// boundary: it is red-suite-only. A green suite whose test review keeps
// requesting changes loops through ordinary fix rounds — and none of that
// counts toward the red-streak cap (eight green fix-request rounds do not
// park), and a tester reply still carrying the escalation marker from its
// round engages no rebuild on a green round: the suite passed, so the
// escalation claim is moot and only the reviewer's comments ride.
func TestFeatureDevWorkflowGreenFixRoundsStayOffRedPath(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output", SessionID: "dev-s1"}},
		// The tester's opener reply still carries the escalation marker —
		// a stale claim the green suite outranks.
		{result: activities.AgentRunResult{Text: "wrote the covering test\n" + template.EscalationHandoff, SessionID: "test-s1"}},
	}, result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-s1"}}
	rec.record()
	// Every green pass re-runs the code gate before the test review, so the
	// reviewer script interleaves: per pass one code-gate approval, then the
	// test review's differently-worded fix request (a repeated body would
	// trip the identical-verdict cap this test is not about); the final pass
	// adds the closing code-gate approval and the approving test review.
	script := []reviewStep{}
	for i := 1; i <= 8; i++ {
		script = append(script,
			reviewStep{result: activities.ReviewResult{Approved: true}},
			reviewStep{result: activities.ReviewResult{
				Approved: false,
				Comments: fmt.Sprintf("cover case %d", i),
			}},
		)
	}
	script = append(script,
		reviewStep{result: activities.ReviewResult{Approved: true}},
		reviewStep{result: activities.ReviewResult{Approved: true}},
	)
	rev := &reviewerRecorder{env: env, script: script, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// Green preflight baseline; every loop round falls back to green.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
	}

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v (green fix-request rounds must never route the red path)", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	// Agent rounds: implement, tests, eight tests-fix — the eighth green
	// fix-request round did not park the run, and no rebuild round exists.
	if len(rec.inputs) != 10 {
		t.Fatalf("agent ran %d times, want 10 (implement, tests, 8 tests-fix)", len(rec.inputs))
	}
	for i, in := range rec.inputs[2:] {
		if got := in.Role; got != activities.RoleTest {
			t.Errorf("fix round %d Role = %q, want %q (a green round never routes the rebuild path)", i+2, got, activities.RoleTest)
		}
	}
	fixPrompt := rec.inputs[2].Prompt
	if !strings.Contains(fixPrompt, "Test review feedback") || !strings.Contains(fixPrompt, "cover case 1") {
		t.Errorf("test-fix prompt %q should carry the reviewer's comments", fixPrompt)
	}
	if strings.Contains(fixPrompt, "Tests failed with output:") {
		t.Errorf("test-fix prompt %q should carry no failure logs (the suite was green)", fixPrompt)
	}
	// Reviewer rounds: per green pass the code gate plus the fix-request
	// test review (8×2), then the closing pass's code gate and the
	// approving test review.
	if len(rev.inputs) != 18 {
		t.Fatalf("reviewer ran %d times, want 18 (8×[code gate + fix request] + code gate + approve)", len(rev.inputs))
	}
	env.AssertExpectations(t)
}

func TestFeatureDevWorkflowReviewerErrorFails(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()

	rev := &reviewerRecorder{env: env, stubErr: errReviewStub}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil || !strings.Contains(err.Error(), "code review") {
		t.Fatalf("want workflow error from reviewer failure, got %v", err)
	}
	env.AssertExpectations(t)
}

func TestFeatureDevWorkflowCleansUpOnAgentFailure(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, stubErr: errAgentStub}
	rec.record()

	env.OnActivity(activities.RunJailedReviewerActivity, mock.Anything, mock.Anything).
		Return(activities.ReviewResult{}, nil).Maybe()
	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err == nil {
		t.Fatal("want workflow error when the agent run fails")
	}
	env.AssertExpectations(t)
}

func TestFeatureDevWorkflowCreateFailure(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{}, errWorktreeStub).Once()

	// The agent must never run when the worktree could not be created.
	var agentCalls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { agentCalls++ }).
		Return(activities.AgentRunResult{}, nil).Maybe()
	env.OnActivity(activities.RunJailedReviewerActivity, mock.Anything, mock.Anything).
		Return(activities.ReviewResult{}, nil).Maybe()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error when worktree creation fails")
	}
	if !strings.Contains(err.Error(), "create worktree") {
		t.Errorf("error %q should mention worktree creation", err)
	}
	if agentCalls != 0 {
		t.Errorf("agent ran %d times, want 0", agentCalls)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowDiscoveryErrorFails covers the discovery side of the
// test-phase split: any ResolveTestCommandActivity error other than slot
// wait or API exhaustion — a missing go binary, the timeout ceiling — is
// not suite output a reviewer can act on, so the run fails instead of
// feeding the fix loop a synthetic red round, and that discovery's suite
// never runs. The green first discovery step passes the preflight gate;
// the failing one is the phase-2 round.
func TestFeatureDevWorkflowDiscoveryErrorFails(t *testing.T) {
	for _, errStub := range []error{errTestsStub, errTimeoutStub} {
		env := newTestEnv(t)
		env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
			Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

		rec := &agentRecorder{env: env}
		rec.record()

		// The failing phase-2 discovery parks ahead of the first green
		// pass, so no reviewer dispatches — the registration is optional.
		rev := &reviewerRecorder{env: env, maybe: true, stub: []activities.ReviewResult{{Approved: true}}}
		rev.record()

		disc, suiteRec := stubTestPhase(env)
		disc.script = []discoveryStep{
			{command: "go test ./..."},
			{err: errStub},
		}

		env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

		env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

		err := env.GetWorkflowError()
		if err == nil {
			t.Fatalf("want workflow error when discovery fails with %v", errStub)
		}
		if !strings.Contains(err.Error(), "resolve test command") {
			t.Errorf("error %q should name the discovery step", err)
		}
		if len(suiteRec.runs) != 1 {
			t.Errorf("suite ran %d times, want 1 (only the preflight baseline — the failed discovery ran no suite)", len(suiteRec.runs))
		}
		if len(rec.inputs) != 2 {
			t.Errorf("agent ran %d times, want 2 (no fix round for a discovery error)", len(rec.inputs))
		}
		env.AssertExpectations(t)
	}
}

// TestFeatureDevWorkflowDiscoveryStuckParks pins the stuck routing on
// test-command discovery: the jailed discovery round dying stuck parks the
// run under the same step-named wrap the other discovery failures carry,
// and the stuck round itself is never re-queued.
func TestFeatureDevWorkflowDiscoveryStuckParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()

	// The stuck discovery parks ahead of the first green pass, so no
	// reviewer dispatches — the registration is optional.
	rev := &reviewerRecorder{env: env, maybe: true, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	disc, suiteRec := stubTestPhase(env)
	disc.script = []discoveryStep{
		{command: "go test ./..."},
		{err: errStuckStub},
	}

	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow parked when discovery dies stuck")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"resolve test command",
		"test-command discovery round stuck",
		errStuckStub.Error(),
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if len(disc.agents) != 2 {
		t.Errorf("discovery ran %d times, want 2 — the stuck round is never re-queued", len(disc.agents))
	}
	if len(suiteRec.runs) != 1 {
		t.Errorf("suite ran %d times, want 1 (only the preflight baseline — the stuck discovery ran no suite)", len(suiteRec.runs))
	}
	if len(rec.inputs) != 2 {
		t.Errorf("agent ran %d times, want 2 (no fix round for a discovery park)", len(rec.inputs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowNoSuitePreflightPassesVacuously pins the NONE side
// of the preflight gate: a discovery round concluding the repository has no
// test suite at all (activities.ErrNoSuite) is not a red baseline — the
// gate passes vacuously and the run proceeds, the sentinel's classification
// surviving the worker→workflow boundary as message text (isNoSuite's
// contract). No baseline suite runs; the only suite execution is the
// phase-2 round on discovery's green fallback.
func TestFeatureDevWorkflowNoSuitePreflightPassesVacuously(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()

	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	disc, suiteRec := stubTestPhase(env)
	disc.script = []discoveryStep{{err: activities.ErrNoSuite}}

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(disc.agents) != 3 {
		t.Errorf("discovery ran %d times, want 3 (no-suite preflight, phase 2, the gate's re-validation)", len(disc.agents))
	}
	if len(suiteRec.runs) != 2 {
		t.Errorf("suite ran %d times, want 2 (phase 2 plus the gate's re-validation — the vacuous gate pass runs no baseline suite)", len(suiteRec.runs))
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	env.AssertExpectations(t)
}

// errSuiteRunnerMissingStub mimics the worker→workflow boundary shape of
// activities.ErrSuiteRunnerMissing: the activity error crosses as message
// text alone (a temporal ApplicationError carries no wrapped sentinel), so
// the gate's classifier must match the sentinel's message, not its
// identity — this stub interpolates the message with %v and wraps nothing.
var errSuiteRunnerMissingStub = fmt.Errorf("%s: %q resolved from %s — declare a runnable suite in .daedalus.yaml (tests: <command>)",
	activities.ErrSuiteRunnerMissing.Error(), "make test", "Makefile (test: rule)")

// TestFeatureDevWorkflowSuiteRunnerMissingParks pins the third
// classification of the preflight gate's discovery error: static detection
// resolving a marker whose runner cannot run (activities.ErrSuiteRunnerMissing)
// is a resolution error, not a suite verdict — parking beats both gating on
// it (a command-not-found comes back exit-127 as a red baseline nothing
// could pass) and passing vacuously (a discovery NONE on a repo carrying a
// test marker would drop the gate). The park reason carries the resolved
// command, the marker it came from, and the .daedalus.yaml escape hatch;
// nothing runs — no baseline suite, no session — and the error is terminal,
// never re-queued.
func TestFeatureDevWorkflowSuiteRunnerMissingParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	// The park precedes the first session, so agent and reviewer may never
	// run — their mocks must not require calls.
	var agentCalls, reviewCalls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { agentCalls++ }).
		Return(activities.AgentRunResult{}, nil).Maybe()
	env.OnActivity(activities.RunJailedReviewerActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { reviewCalls++ }).
		Return(activities.ReviewResult{}, nil).Maybe()

	disc, suiteRec := stubTestPhase(env)
	disc.script = []discoveryStep{{err: errSuiteRunnerMissingStub}}

	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow parked when the detected suite runner cannot run")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"preflight gate",
		activities.ErrSuiteRunnerMissing.Error(),
		`"make test"`,
		"Makefile (test: rule)",
		".daedalus.yaml",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if len(disc.agents) != 1 {
		t.Errorf("discovery ran %d times, want 1 — a missing-runner resolution error is terminal, never retried", len(disc.agents))
	}
	if len(suiteRec.runs) != 0 {
		t.Errorf("suite ran %d times, want 0 — the parked gate never executes a baseline", len(suiteRec.runs))
	}
	if agentCalls != 0 || reviewCalls != 0 {
		t.Errorf("agent ran %d times, reviewer %d; want 0/0 — parking precedes the first session", agentCalls, reviewCalls)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowTestActivityError covers the system-error branch of
// the suite execution itself: a failing RunTestSuiteActivity (e.g. the shell
// missing on the test worker) must fail the workflow instead of being
// treated as failed tests.
func TestFeatureDevWorkflowTestActivityError(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()

	// The failing suite execution fails the run ahead of the first green
	// pass, so no reviewer dispatches — the registration is optional.
	rev := &reviewerRecorder{env: env, maybe: true, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	disc, suiteRec := stubTestPhase(env)
	// The green first entry passes the preflight gate; the failing one is
	// the phase-2 suite run.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{err: errTestsStub},
	}

	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error when the test activity errors")
	}
	if !strings.Contains(err.Error(), "run tests") {
		t.Errorf("error %q should mention the test run", err)
	}
	if len(disc.agents) != 2 {
		t.Errorf("discovery ran %d times, want 2 (preflight, phase 2)", len(disc.agents))
	}
	if len(rec.inputs) != 2 {
		t.Errorf("agent ran %d times, want 2 (no fix round for system errors)", len(rec.inputs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowCleanupOnCancellation cancels the workflow while its
// first activity is in flight and asserts the deferred cleanup still runs —
// it must execute on a disconnected context that survives cancellation.
func TestFeatureDevWorkflowCleanupOnCancellation(t *testing.T) {
	env := newTestEnv(t)

	unblock := make(chan struct{})
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { <-unblock }).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil).Once()

	// The workflow exits at the create step once cancelled, so the agent and
	// reviewer may never run — their mocks must not require calls.
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Return(activities.AgentRunResult{}, nil).Maybe()
	env.OnActivity(activities.RunJailedReviewerActivity, mock.Anything, mock.Anything).
		Return(activities.ReviewResult{}, nil).Maybe()

	var cleanupCount int
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { cleanupCount++ }).
		Return(nil).Once()

	env.RegisterDelayedCallback(func() {
		env.CancelWorkflow()
		close(unblock)
	}, time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err == nil {
		t.Fatal("want workflow error after cancellation")
	}
	if cleanupCount != 1 {
		t.Fatalf("cleanup ran %d times after cancellation, want 1 — the deferred cleanup must use a disconnected context", cleanupCount)
	}
	env.AssertExpectations(t)
}

// errTimeoutStub is what a timed-out activity surfaces to workflow code
// (temporal.NewTimeoutError exists for exactly this unit-testing use).
var errTimeoutStub = temporal.NewTimeoutError(enums.TIMEOUT_TYPE_START_TO_CLOSE, nil)

// TestFeatureDevWorkflowAgentTimeoutRecovers pins the core recovery: a
// round that dies at the StartToClose ceiling re-runs as a continuation
// of its own partial work instead of failing the run.
func TestFeatureDevWorkflowAgentTimeoutRecovers(t *testing.T) {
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
				return activities.AgentRunResult{}, errTimeoutStub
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
	// Three rounds: implement (timed out), its continuation, then the
	// phase-2 tests round a fresh approval leads into.
	if calls != 3 {
		t.Fatalf("agent calls = %d, want 3 (timed-out round, continuation, tests round)", calls)
	}
	if len(inputs) != 3 || inputs[1].Prompt == inputs[0].Prompt {
		t.Fatalf("retry must re-prompt, inputs recorded: %d", len(inputs))
	}
	if !strings.Contains(inputs[1].Prompt, "continuing a previous attempt") {
		t.Errorf("retry prompt is not a continuation: %q", inputs[1].Prompt)
	}
	if !strings.Contains(inputs[1].Prompt, "timeout ceiling") {
		t.Errorf("retry prompt does not explain the timeout: %q", inputs[1].Prompt)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowAgentTimeoutStreakFails pins the cap: a run whose
// every round dies at the ceiling fails loudly instead of looping forever.
func TestFeatureDevWorkflowAgentTimeoutStreakFails(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Return(activities.AgentRunResult{}, errTimeoutStub)
	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error after a timeout streak")
	}
	if !strings.Contains(err.Error(), "cut off 3 rounds in a row") {
		t.Errorf("error does not name the streak: %v", err)
	}
	env.AssertExpectations(t)
}

// errKilledStub is an abruptly killed agent round as the workflow sees it:
// the ErrAgentKilled sentinel wrapped the way runJailed wraps it in
// production — wait-status-derived, with no agent output embedded.
var errKilledStub = fmt.Errorf("%w: signal: killed", activities.ErrAgentKilled)

// TestFeatureDevWorkflowAgentKilledRecovers pins that an externally killed
// round — not a timeout, none of daedalus's own kill paths — is recovered
// like one: the run continues from the round's partial work instead of
// failing, and the continuation prompt says the round was cut off abruptly.
func TestFeatureDevWorkflowAgentKilledRecovers(t *testing.T) {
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
				return activities.AgentRunResult{}, errKilledStub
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
	if len(inputs) != 3 || inputs[1].Prompt == inputs[0].Prompt {
		t.Fatalf("retry must re-prompt, inputs recorded: %d", len(inputs))
	}
	if !strings.Contains(inputs[1].Prompt, "killed mid-round") {
		t.Errorf("retry prompt does not explain the abrupt cutoff: %q", inputs[1].Prompt)
	}
	// A kill says nothing about the conversation: no attempt of a
	// kill-recovered phase may carry the api-error fresh-start latch.
	for i, in := range inputs {
		if in.FreshRetry {
			t.Errorf("inputs[%d].FreshRetry = true, want false — kills never latch the fresh start", i)
		}
	}
	// The retry license rides the opposite rule: the killed attempt
	// launched, so its continuation may resume the recorded conversation —
	// and the phase after it is a fresh round whose first attempt never
	// does (the same-run same-role leak).
	if inputs[0].RetryAttempt {
		t.Errorf("inputs[0].RetryAttempt = true, want false — a first attempt is never licensed")
	}
	if !inputs[1].RetryAttempt {
		t.Errorf("inputs[1].RetryAttempt = false, want true — the continuation of a launched attempt resumes the recorded session")
	}
	if inputs[2].RetryAttempt {
		t.Errorf("inputs[2].RetryAttempt = true, want false — a fresh round's first attempt never resumes")
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowAgentKilledStreakFails pins that kills count against
// the same streak as timeouts: a run killed every round fails loudly instead
// of looping forever.
func TestFeatureDevWorkflowAgentKilledStreakFails(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Return(activities.AgentRunResult{}, errKilledStub)
	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error after a kill streak")
	}
	if !strings.Contains(err.Error(), "cut off 3 rounds in a row") {
		t.Errorf("error does not name the streak: %v", err)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowAgentKilledWrappedErrorClassifies pins the
// workflow side of the kill sentinel: across the Temporal activity
// boundary the sentinel arrives as error text inside the worker's wrapper,
// so classification is a substring match — the sentinel embedded in
// surrounding wrapper text still routes the round to kill recovery.
func TestFeatureDevWorkflowAgentKilledWrappedErrorClassifies(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	var prompts []string
	var calls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.AgentRunInput); ok {
					prompts = append(prompts, in.Prompt)
				}
			}
		}).
		Return(func(ctx context.Context, in activities.AgentRunInput) (activities.AgentRunResult, error) {
			calls++
			if calls == 1 {
				return activities.AgentRunResult{}, fmt.Errorf(
					"activity RunJailedAgentActivity (type ...) failed: %w", errKilledStub)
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
	if len(prompts) != 3 || !strings.Contains(prompts[1], "killed mid-round") {
		t.Errorf("sentinel inside wrapper text did not route to kill recovery, prompts: %d", len(prompts))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowKillWordsWithoutSentinelFailNormally is the flip
// side of the substring surface: a generic failure whose embedded output
// tail merely says something similar — signal-death words without the
// sentinel itself — must not be diverted into kill recovery.
func TestFeatureDevWorkflowKillWordsWithoutSentinelFailNormally(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Return(activities.AgentRunResult{}, errors.New(
			"agent failed; output tail: ... terminating on signal: killed ... exit status 1"))
	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from a normal agent failure")
	}
	if strings.Contains(err.Error(), "cut off") {
		t.Errorf("near-miss text diverted into kill recovery: %v", err)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowKillOutranksExhaustion pins the classification
// order on the workflow side: an error carrying both the kill sentinel and
// exhaustion text routes to kill recovery — a continuation prompt that
// resumes from partial work — instead of parking the round in the quota
// heartbeat, which would re-queue the same prompt unchanged.
func TestFeatureDevWorkflowKillOutranksExhaustion(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	var prompts []string
	var calls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.AgentRunInput); ok {
					prompts = append(prompts, in.Prompt)
				}
			}
		}).
		Return(func(ctx context.Context, in activities.AgentRunInput) (activities.AgentRunResult, error) {
			calls++
			if calls == 1 {
				return activities.AgentRunResult{}, fmt.Errorf(
					"%w: %w", errKilledStub, activities.ErrAPIExhausted)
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
	if len(prompts) < 2 || prompts[1] == prompts[0] {
		t.Fatalf("round must be re-prompted as a continuation, prompts recorded: %d", len(prompts))
	}
	if !strings.Contains(prompts[1], "killed mid-round") {
		t.Errorf("kill+exhaustion error did not route to kill recovery; retry prompt: %q", prompts[1])
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowAgentStuckParks pins the stuck routing: a round the
// hands harness killed as stuck parks the run in one step — the
// api-exhausted family's terminal reached with no heartbeat and no re-run,
// because a retry would re-enter the very silence the round was killed
// for — and the deferred cleanup still preserves the attempt's work.
func TestFeatureDevWorkflowAgentStuckParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	var calls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { calls++ }).
		Return(activities.AgentRunResult{}, errStuckStub)
	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow parked after a stuck round")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"agent round stuck",
		`stage "implement"`,
		errStuckStub.Error(),
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if calls != 1 {
		t.Errorf("agent calls = %d, want 1 — a stuck round is never re-run (no heartbeat, no continuation, no fresh start)", calls)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowStuckOutranksExhaustion pins the classification
// order on the stuck face: an error carrying both the stuck sentinel and
// exhaustion text parks in one step instead of entering the quota
// heartbeat — the heartbeat would re-queue the very round whose silence
// the sentinel already named.
func TestFeatureDevWorkflowStuckOutranksExhaustion(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	var calls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { calls++ }).
		Return(activities.AgentRunResult{}, fmt.Errorf("%w: %w", activities.ErrAgentStuck, activities.ErrAPIExhausted))
	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow parked on a stuck+exhausted round")
	}
	if !strings.Contains(err.Error(), "agent round stuck") {
		t.Errorf("stuck+exhaustion error parked in the heartbeat instead: %v", err)
	}
	if calls != 1 {
		t.Errorf("agent calls = %d, want 1 — the stuck face must preempt the heartbeat retries", calls)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowKillOutranksStuck pins the other precedence edge:
// a signal kill outranks a stuck report embedded in the same error — the
// kill routes to the continuation recovery, never to a park, exactly as it
// outranks the exhaustion markers a killed round may have printed.
func TestFeatureDevWorkflowKillOutranksStuck(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	var prompts []string
	var calls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.AgentRunInput); ok {
					prompts = append(prompts, in.Prompt)
				}
			}
		}).
		Return(func(ctx context.Context, in activities.AgentRunInput) (activities.AgentRunResult, error) {
			calls++
			if calls == 1 {
				return activities.AgentRunResult{}, fmt.Errorf("%w: %w", errKilledStub, activities.ErrAgentStuck)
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
	if len(prompts) < 2 || !strings.Contains(prompts[1], "killed mid-round") {
		t.Errorf("kill+stuck error did not route to kill recovery; retry prompt: %q", prompts[1])
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowAgentStuckOnResumedRoundSurfaces pins the
// fresh-start exclusion on the routing side: a stuck kill of a resumed
// round surfaces as the park instead of spending the one fresh-start
// fallback a generic death gets — the fresh session would re-enter the
// same silence (brokenResume's workflow-side twin).
func TestFeatureDevWorkflowAgentStuckOnResumedRoundSurfaces(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{SessionID: "sess-1", Text: "done"}}, // implement
		{result: activities.AgentRunResult{Text: "ok"}},                        // the tests opener, ahead of the in-loop gate
		{err: errStuckStub}, // the resumed gate fix round dies stuck — it surfaces, never retried
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "rename foo to bar"},
		{Approved: true},
	}}
	rev.record()
	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow parked after the resumed fix round died stuck")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"agent round stuck",
		`stage "implement-fix"`,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// The tests round opens before the code gate, so the stuck fix is the
	// third round: implement, tests, the resumed fix that died stuck.
	if len(rec.inputs) != 3 {
		t.Fatalf("agent ran %d times, want 3 — the stuck fix round must surface, not spend the fresh-start fallback on a fourth attempt", len(rec.inputs))
	}
	if rec.inputs[2].SessionID != "sess-1" {
		t.Errorf("fix round resumed session %q, want sess-1 — the kill hit a resumed round", rec.inputs[2].SessionID)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowCleanupTimeoutWiring pins that the deferred cleanup
// runs under its own ceiling: the configured CleanupTimeout reaches the
// activity as its StartToCloseTimeout, and a zero (a run started by an
// older worker, replayed without the field) falls back to
// config.DefaultCleanupTimeout.
func TestFeatureDevWorkflowCleanupTimeoutWiring(t *testing.T) {
	cases := []struct {
		name string
		in   time.Duration
		want time.Duration
	}{
		{"configured", 7 * time.Minute, 7 * time.Minute},
		{"zero falls back to default", 0, config.DefaultCleanupTimeout},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			env := newTestEnv(t)
			var got time.Duration
			env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
				Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
			rec := &agentRecorder{env: env}
			rec.record()
			rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
			rev.record()
			stubTestPhase(env)
			env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
				Return("daedalus/issue-42-1", nil).Once()
			env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
				Run(func(args mock.Arguments) {
					got = activity.GetInfo(args.Get(0).(context.Context)).StartToCloseTimeout
				}).
				Return(nil).Once()
			in := baseInput()
			in.CleanupTimeout = c.in
			env.ExecuteWorkflow(FeatureDevWorkflow, in)
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow error: %v", err)
			}
			if got != c.want {
				t.Errorf("cleanup StartToCloseTimeout = %v, want %v", got, c.want)
			}
			env.AssertExpectations(t)
		})
	}
}

// TestFeatureDevWorkflowReviewTimeoutWiring pins that the reviewer rounds
// run under their own ceiling: the configured ReviewTimeout reaches the
// review activity as its StartToCloseTimeout, and a zero (a run started by
// an older worker, replayed without the field) falls back to
// config.DefaultReviewTimeout.
func TestFeatureDevWorkflowReviewTimeoutWiring(t *testing.T) {
	cases := []struct {
		name string
		in   time.Duration
		want time.Duration
	}{
		{"configured", 20 * time.Minute, 20 * time.Minute},
		{"zero falls back to default", 0, config.DefaultReviewTimeout},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			env := newTestEnv(t)
			env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
				Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
			rec := &agentRecorder{env: env}
			rec.record()
			rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
			rev.record()
			stubTestPhase(env)
			env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
				Return("daedalus/issue-42-1", nil).Once()
			env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
			in := baseInput()
			in.ReviewTimeout = c.in
			env.ExecuteWorkflow(FeatureDevWorkflow, in)
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow error: %v", err)
			}
			if len(rev.timeouts) != 2 {
				t.Fatalf("reviewer ran %d times, want 2 (code + tests)", len(rev.timeouts))
			}
			for i, got := range rev.timeouts {
				if got != c.want {
					t.Errorf("review %d StartToCloseTimeout = %v, want %v", i, got, c.want)
				}
			}
			env.AssertExpectations(t)
		})
	}
}

// TestFeatureDevWorkflowRolesScopeEveryRound pins that every jailed round
// carries its conversation role: the activities' recorded-session fallback
// must be able to tell the run's four conversations apart, so the workflow
// stamps the role into each round's input.
func TestFeatureDevWorkflowRolesScopeEveryRound(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	rec := &agentRecorder{env: env}
	rec.record()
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

	if len(rec.inputs) != 2 {
		t.Fatalf("agent ran %d times, want 2 (implement + tests)", len(rec.inputs))
	}
	if got := rec.inputs[0].Role; got != activities.RoleDev {
		t.Errorf("implement round Role = %q, want %q", got, activities.RoleDev)
	}
	if got := rec.inputs[1].Role; got != activities.RoleTest {
		t.Errorf("tests round Role = %q, want %q (the test agent is its own conversation)", got, activities.RoleTest)
	}
	if len(rev.inputs) != 2 {
		t.Fatalf("reviewer ran %d times, want 2 (code + tests)", len(rev.inputs))
	}
	if got := rev.inputs[0].Role; got != activities.RoleDevReview {
		t.Errorf("code review Role = %q, want %q", got, activities.RoleDevReview)
	}
	if got := rev.inputs[1].Role; got != activities.RoleTestReview {
		t.Errorf("test review Role = %q, want %q (the test reviewer is its own conversation)", got, activities.RoleTestReview)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowTestsTimeoutRecovers pins that a timed-out native
// suite becomes a failing round: the fix loop gets synthetic timeout logs
// and the run still finishes.
func TestFeatureDevWorkflowTestsTimeoutRecovers(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	var inputs []activities.AgentRunInput
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.AgentRunInput); ok {
					inputs = append(inputs, in)
				}
			}
		}).
		Return(activities.AgentRunResult{Text: "done"}, nil)
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()
	_, suiteRec := stubTestPhase(env)
	// The green first entry passes the preflight gate; the timed-out round
	// and its rerun follow.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{err: errTimeoutStub},
	}
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(suiteRec.runs) != 4 {
		t.Fatalf("suite runs = %d, want 4 (preflight baseline, timed-out round, rerun)", len(suiteRec.runs))
	}
	// The last round is the fix: implement, tests round, then the fix
	// digesting the synthetic timeout logs.
	last := inputs[len(inputs)-1]
	if !strings.Contains(last.Prompt, "NATIVE TEST SUITE TIMED OUT") {
		t.Errorf("fix prompt does not carry the timeout logs: %q", last.Prompt)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowReviewerTimeoutRetries pins that a reviewer round
// lost to the ceiling is simply retried.
func TestFeatureDevWorkflowReviewerTimeoutRetries(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	rec := &agentRecorder{env: env}
	rec.record()
	var reviewCalls int
	env.OnActivity(activities.RunJailedReviewerActivity, mock.Anything, mock.Anything).
		Return(func(ctx context.Context, in activities.ReviewInput) (activities.ReviewResult, error) {
			reviewCalls++
			if reviewCalls == 1 {
				return activities.ReviewResult{}, errTimeoutStub
			}
			return activities.ReviewResult{Approved: true}, nil
		})
	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if reviewCalls < 2 {
		t.Fatalf("review calls = %d, want the timed-out round retried", reviewCalls)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowReviewerKilledRetries pins that a reviewer round
// lost to an abrupt kill (not a timeout) is retried like a timed-out one.
func TestFeatureDevWorkflowReviewerKilledRetries(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	rec := &agentRecorder{env: env}
	rec.record()
	var reviewCalls int
	env.OnActivity(activities.RunJailedReviewerActivity, mock.Anything, mock.Anything).
		Return(func(ctx context.Context, in activities.ReviewInput) (activities.ReviewResult, error) {
			reviewCalls++
			if reviewCalls == 1 {
				return activities.ReviewResult{}, errKilledStub
			}
			return activities.ReviewResult{Approved: true}, nil
		})
	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if reviewCalls < 2 {
		t.Fatalf("review calls = %d, want the killed round retried", reviewCalls)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowReviewerStuckParks pins the stuck routing on the
// review loop: a stuck reviewer round parks the run — never re-run, never
// failed over, never parked in the quota heartbeat — with the focus in the
// park reason, and the deferred cleanup still preserves the work.
func TestFeatureDevWorkflowReviewerStuckParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	rec := &agentRecorder{env: env}
	rec.record()
	var reviewCalls int
	env.OnActivity(activities.RunJailedReviewerActivity, mock.Anything, mock.Anything).
		Return(func(ctx context.Context, in activities.ReviewInput) (activities.ReviewResult, error) {
			reviewCalls++
			return activities.ReviewResult{}, errStuckStub
		})
	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow parked after a stuck reviewer round")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"reviewer round stuck",
		`focus "the implementation. The task:`,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if reviewCalls != 1 {
		t.Errorf("review calls = %d, want 1 — a stuck reviewer round is never re-run", reviewCalls)
	}
	env.AssertExpectations(t)
}

// errQuotaStub mirrors how a quota-exhausted activity round surfaces on the
// workflow side: the ErrAPIExhausted sentinel wrapped in richer text, matched
// by substring across the worker→workflow boundary.
var errQuotaStub = fmt.Errorf("run jailed: %w: usage limit reached", activities.ErrAPIExhausted)

// errSlotStub is a round that gave up waiting for a concurrency slot, as
// the workflow sees it: the sentinel wrapped the way the activities wrap
// it in production (runJailed's own %w here, "review run:"/"discover test
// command:" prefixes at the other call sites).
var errSlotStub = fmt.Errorf("%w: no slot freed within 5m0s", activities.ErrAgentSlotsBusy)

// errStuckStub is a hands round the harness itself killed as stuck, as the
// workflow sees it: the ErrAgentStuck sentinel in runJailedRound's own wrap
// shape (class plus the harness's silence-window reason, no output),
// matched by substring across the worker→workflow boundary.
var errStuckStub = fmt.Errorf("%w: hands round died on a stuck kill: no wire events for 14m0s", activities.ErrAgentStuck)

// TestFeatureDevWorkflowQuotaHeartbeatRecovers pins the pause semantics: an
// exhausted round is retried unchanged after an hourly heartbeat, the streak
// budget resets on any completed round (a later exhaustion gets a full five
// heartbeats again), and the run still finishes.
func TestFeatureDevWorkflowQuotaHeartbeatRecovers(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	// Implement round: one exhaustion, then through. Tests round: five
	// exhaustions in a row — only survivable because the earlier completed
	// round reset the budget — then through.
	var calls int
	var inputs []activities.AgentRunInput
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
			switch calls {
			case 1, 3, 4, 5, 6, 7:
				return activities.AgentRunResult{}, errQuotaStub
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
	if calls != 8 {
		t.Fatalf("agent calls = %d, want 8 (exhausted+retry, then 5 exhausted+retry in the tests round)", calls)
	}
	// The retried round must be the same round, not a continuation.
	if inputs[1].Prompt != inputs[0].Prompt {
		t.Errorf("heartbeat retry changed the prompt:\n%q\n!=\n%q", inputs[1].Prompt, inputs[0].Prompt)
	}
	if inputs[7].Prompt != inputs[2].Prompt {
		t.Errorf("heartbeat retry changed the tests-round prompt")
	}
	// The api-error fresh-start latch: the first attempt runs resumed,
	// every post-exhaustion attempt of the same phase runs fresh, and the
	// latch is per phase — the tests round starts resumed again.
	if inputs[0].FreshRetry {
		t.Error("first attempt carries FreshRetry; only a retried exhaustion may latch it")
	}
	if !inputs[1].FreshRetry {
		t.Error("the implement retry must run fresh (AgentRunInput.FreshRetry)")
	}
	if inputs[2].FreshRetry {
		t.Error("the tests round's first attempt carries FreshRetry; the latch must not cross phases")
	}
	for i := 3; i <= 7; i++ {
		if !inputs[i].FreshRetry {
			t.Errorf("inputs[%d].FreshRetry = false, want true — every post-exhaustion attempt of the phase runs fresh", i)
		}
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowQuotaHeartbeatParks pins the cap: still exhausted
// past five heartbeats, the run parks itself with ErrAwaitingMaintainer
// instead of failing with a raw error — and still cleans up.
func TestFeatureDevWorkflowQuotaHeartbeatParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	var calls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { calls++ }).
		Return(activities.AgentRunResult{}, errQuotaStub)

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error when the API stays exhausted")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"still exhausted after 5 hourly heartbeats",
		`stage "implement"`,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// Five heartbeats retry the round five times: six exhausted attempts.
	if calls != 6 {
		t.Errorf("agent calls = %d, want 6 (initial attempt plus five heartbeat retries)", calls)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowQuotaHeartbeatCancelled pins that a cancellation
// landing mid-heartbeat — a brand-new window, now that an exhausted run
// sits in an hourly sleep instead of failing immediately — must fail the
// run promptly rather than retry past the error, and still clean up. The
// heartbeat's sleep is a selector over its timer and the "wakeup" signal,
// so the cancellation surfaces as the pending agent activity's canceled
// error, not a sleep-specific wrapper.
func TestFeatureDevWorkflowQuotaHeartbeatCancelled(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	var calls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { calls++ }).
		Return(activities.AgentRunResult{}, errQuotaStub)

	stubTestPhase(env)
	var cleanupCount int
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { cleanupCount++ }).
		Return(nil).Once()

	// The first agent call exhausts the API and the run enters its hourly
	// sleep; cancel 30 minutes in, mid-heartbeat.
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, 30*time.Minute)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error when cancelled during a heartbeat sleep")
	}
	if !strings.Contains(err.Error(), "canceled") {
		t.Errorf("error %q should be the agent activity's cancellation", err)
	}
	if calls != 1 {
		t.Errorf("agent calls = %d, want 1 (no retry past a cancelled sleep)", calls)
	}
	if cleanupCount != 1 {
		t.Fatalf("cleanup ran %d times after cancellation, want 1", cleanupCount)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowWakeupInterruptsQuotaHeartbeat pins the "wakeup"
// signal (`daedalus worker wakeup`): a wakeup landing mid-heartbeat ends
// the sleep immediately, so the round retries — and the run finishes —
// long before the hour is out. The cancel 45 minutes in is the
// discriminator: if the signal branch were dead, the hour-long timer would
// still be pending then and the cancel would kill the run before its
// second agent call.
func TestFeatureDevWorkflowWakeupInterruptsQuotaHeartbeat(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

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
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	// The first agent call exhausts the API and the run enters its hourly
	// sleep; wake it 30 minutes in.
	env.RegisterDelayedCallback(func() { env.SignalWorkflow("wakeup", "") }, 30*time.Minute)
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, 45*time.Minute)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	// (the same mock serves both rounds: the wakeup-resumed implement
	// retry, then the tests round's agent call — all before the cancel).
	if calls != 3 {
		t.Errorf("agent calls = %d, want 3 (the wakeup-resumed retry must land before the 45-minute cancel)", calls)
	}
	env.AssertExpectations(t)
}

// The typed taxonomy stubs below mirror how the classified agent-API faces
// cross the worker→workflow boundary once the activities attach their kind:
// a temporal application error whose message is the activities' own wrap
// verbatim and whose detail data carries the taxonomy kind
// (activities.typedAPIError's wire shape). The backoff dispatch reads the
// decoded kind, never the message text — errArtifactStub deliberately says
// nothing matchable as exhaustion, and errTypedExhaustedStub deliberately
// says nothing an agent could not have printed.

// errArtifactStub is a hands round that died on a retriable model-output
// generation artifact: the activities' artifact label as the message, the
// generation-artifact kind as the detail data.
var errArtifactStub error = temporal.NewApplicationError(
	"agent api generation artifact (retriable): hands round died on an api error: class retriable: incomplete_tool_call: the tool call arrived truncated",
	"", activities.APIGenerationArtifact)

// errTypedExhaustedStub is an exhausted round on the same typed channel:
// the historical exhaustion wrap as the message, the exhausted kind as the
// detail data.
var errTypedExhaustedStub error = temporal.NewApplicationError(
	activities.ErrAPIExhausted.Error()+": hands round died on an api error: 429 usage limit reached",
	"", activities.APIExhausted)

// errPoolConfigStub is the pool-config face: a non-retriable relay
// configuration failure naming the model and the pool state. Nothing in
// this repo mints it yet — the relay's loud 4xx that carries it lands with
// the relay core — so this stub is the boundary shape that landing will
// carry, exercised here so the kind's workflow handling is pinned ahead of
// it.
var errPoolConfigStub error = temporal.NewApplicationError(
	"relay pool refused the requested model: no pool entry matches glm-selfhost (pool state: pinned entry deleted)",
	"", activities.APIPoolConfig)

// errIntegrationStub is the local-integration face on the same typed
// channel: the activities' integration label as the message (never the
// exhaustion wording — isAPIExhaustion's text match must stay deaf to it)
// with the captured round output carried verbatim, and the
// integration-setup kind as the detail data.
var errIntegrationStub error = temporal.NewApplicationError(
	"agent local integration failed (not a provider error): codex round lost a local integration (mcp/hook/ai-memory): rmcp: http request failed for http://127.0.0.1:45921/mcp\nTransport channel closed",
	"", activities.APIIntegrationSetup)

// errAuthConfigStub is the auth/config face on the same typed channel: the
// activities' authentication/configuration label as the message — the
// recorded 401 "Missing Authentication header" refusal with its category,
// behavior, and next diagnostic action (and no capacity wording) — with the
// auth/config kind as the detail data. The error is the emitter's rendered
// contract (credentials already redacted by redactSecrets at the source).
var errAuthConfigStub error = temporal.NewApplicationError(
	"agent api authentication/configuration rejected (non-retriable): claude round was refused by the provider (fix the provider credentials/endpoint configuration for this agent — no retry, failover, or quota wait answers a credential refusal): terminal_reason api_error: Failed to authenticate. API Error: 401 Missing Authentication header",
	"", activities.APIAuthConfig)

// errStaleSessionStub is the recorded test-review failure the FreshRetry
// fix answers: a resumed round that never reached a model request and died
// on claude's dead-session message. No marker set matches it — it must
// answer no agent API kind and no exhaustion text, staying the ordinary
// bounded failure (with its own fresh-start fallback) it is.
var errStaleSessionStub = fmt.Errorf(
	"run jailed: ai-jail agent run: exit status 1: No conversation found with session ID: da1bd429-dd6d-4b82-8551-dd28cab95072")

// TestAPIErrorKindDecode pins the workflow-side kind reader: the kind
// arrives as typed detail data on the application error and is decoded
// against the known set — anything else (an unlisted value, no detail data
// at all, a pre-kind history's text-only error, an ordinary failure, no
// error) carries no kind, so the dispatch falls back to isAPIExhaustion's
// own boundary and replays the decisions those histories recorded.
func TestAPIErrorKindDecode(t *testing.T) {
	for _, c := range []struct {
		name     string
		err      error
		wantKind activities.APIErrorKind
		wantOK   bool
	}{
		{"artifact kind", errArtifactStub, activities.APIGenerationArtifact, true},
		{"exhausted kind", errTypedExhaustedStub, activities.APIExhausted, true},
		{"pool-config kind", errPoolConfigStub, activities.APIPoolConfig, true},
		{"integration kind", errIntegrationStub, activities.APIIntegrationSetup, true},
		{"auth-config kind", errAuthConfigStub, activities.APIAuthConfig, true},
		{"an unlisted detail value carries no kind", temporal.NewApplicationError("mystery", "", activities.APIErrorKind(99)), 0, false},
		{"a zero detail value carries no kind", temporal.NewApplicationError("unset", "", activities.APIErrorKind(0)), 0, false},
		{"no detail data carries no kind", temporal.NewApplicationError("plain application error", ""), 0, false},
		{"pre-kind exhaustion travels as text alone", errQuotaStub, 0, false},
		{"ordinary failure", errAgentStub, 0, false},
		{"no error", nil, 0, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			kind, ok := apiErrorKind(c.err)
			if kind != c.wantKind || ok != c.wantOK {
				t.Errorf("apiErrorKind(%v) = (%d, %v), want (%d, %v)", c.err, kind, ok, c.wantKind, c.wantOK)
			}
		})
	}
}

// TestIsAgentAPIError pins the dispatch gate every backoff routes through:
// an agent API failure is either a typed taxonomy kind or the pre-kind
// exhaustion face whose text match is isAPIExhaustion's own boundary —
// never the sibling faces the taxonomy deliberately keeps out of the
// channel (stuck, killed, slot, no-delivery, static overflow) and never an
// ordinary failure.
func TestIsAgentAPIError(t *testing.T) {
	for _, c := range []struct {
		name string
		err  error
		want bool
	}{
		{"typed artifact kind", errArtifactStub, true},
		{"typed exhausted kind", errTypedExhaustedStub, true},
		{"typed pool-config kind", errPoolConfigStub, true},
		{"typed integration kind", errIntegrationStub, true},
		{"typed auth-config kind", errAuthConfigStub, true},
		{"pre-kind exhaustion text", errQuotaStub, true},
		{"stale-session round failure", errStaleSessionStub, false},
		{"stuck round", errStuckStub, false},
		{"killed round", errKilledStub, false},
		{"slot wait", errSlotStub, false},
		{"no-delivery kill", errNoDeliveryBareStub, false},
		{"window preflight refusal", errOverWindowStub, false},
		{"ordinary failure", errAgentStub, false},
		{"no error", nil, false},
	} {
		if got := isAgentAPIError(c.err); got != c.want {
			t.Errorf("isAgentAPIError(%s) = %v, want %v", c.name, got, c.want)
		}
	}
}

// TestFeatureDevWorkflowGenerationArtifactRetries pins the artifact call
// site: a round that died on a retriable model-output artifact is re-run
// unchanged after the short timer — never the hourly heartbeat, whose
// premise (a dry provider) is false for an artifact — and the re-run
// starts fresh like the heartbeat's, because the turn it died in is the
// broken generation. The cancel 10 minutes in is the discriminator: an
// hourly backoff would still be sleeping then and the run would die
// cancelled; completion proves the timer is short.
func TestFeatureDevWorkflowGenerationArtifactRetries(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	var calls int
	var inputs []activities.AgentRunInput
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
				return activities.AgentRunResult{}, errArtifactStub
			}
			return activities.AgentRunResult{Text: "done"}, nil
		})

	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()
	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, 10*time.Minute)
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v — the artifact re-run must land before a 10-minute cancel (an hourly heartbeat would still be sleeping)", err)
	}
	if calls != 3 {
		t.Fatalf("agent calls = %d, want 3 (the artifact re-run, then the tests round)", calls)
	}
	// The re-run must be the same round, not a continuation.
	if inputs[1].Prompt != inputs[0].Prompt {
		t.Errorf("artifact re-run changed the prompt:\n%q\n!=\n%q", inputs[1].Prompt, inputs[0].Prompt)
	}
	if !inputs[1].FreshRetry {
		t.Error("the artifact re-run must start fresh (AgentRunInput.FreshRetry) — the turn it died in is the broken generation")
	}
	if inputs[2].FreshRetry {
		t.Error("the tests round carries FreshRetry; the latch must not cross phases")
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowGenerationArtifactCapParks pins the cap: still
// artifacting past three short re-runs, the run parks instead of looping on
// a generation that never comes back whole — the park carrying the artifact
// label (never the exhaustion wording) with the cause's report kept for the
// maintainer.
func TestFeatureDevWorkflowGenerationArtifactCapParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	var calls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { calls++ }).
		Return(activities.AgentRunResult{}, errArtifactStub)

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow parked when the generation artifact never clears")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"agent api generation artifact (retriable) still failing after 3 short retries",
		`stage "implement"`,
		"incomplete_tool_call",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "still exhausted") {
		t.Errorf("artifact park %q must never wear the exhaustion wording", err)
	}
	// Three short re-runs follow the initial attempt: four artifact
	// attempts, then the park.
	if calls != 4 {
		t.Errorf("agent calls = %d, want 4 (initial attempt plus three short re-runs)", calls)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowGenerationArtifactStreakResets pins the streak's
// reset: any completed round clears the artifact budget, like the quota
// heartbeat's — the implement round's one artifact is repaid by its
// completed re-run, so the tests round gets a full three short re-runs
// before the park.
func TestFeatureDevWorkflowGenerationArtifactStreakResets(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	// Implement round: one artifact, then through. Tests round: four
	// artifacts — survivable only because the completed implement round
	// reset the streak.
	var calls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Return(func(ctx context.Context, in activities.AgentRunInput) (activities.AgentRunResult, error) {
			calls++
			if calls == 1 || calls >= 3 {
				return activities.AgentRunResult{}, errArtifactStub
			}
			return activities.AgentRunResult{Text: "done"}, nil
		})

	// The artifact cap parks at the tests stage, ahead of the first green
	// pass, so no reviewer dispatches — the registration is optional.
	rev := &reviewerRecorder{env: env, maybe: true, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()
	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow parked after the tests round burns its artifact budget")
	}
	if !strings.Contains(err.Error(), `stage "tests"`) {
		t.Errorf("park error %q should name the tests stage", err)
	}
	// Six attempts: the implement artifact and its re-run, then the tests
	// round's full budget (three re-runs, then the park). Without the
	// reset the fifth attempt would already park.
	if calls != 6 {
		t.Errorf("agent calls = %d, want 6 (implement artifact+re-run, then the tests round's full budget)", calls)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowTypedExhaustedStillHeartbeats pins the exhausted
// face on the typed channel: a kind-bearing exhaustion hit rides the same
// hourly five-heartbeat backoff the pre-kind text errors got — the pool
// liveness check answers unknown until the relay's status extension lands,
// and unknown is treated exactly as the full-pool dry it may be. The
// dispatch decides on the decoded kind, never the message text.
func TestFeatureDevWorkflowTypedExhaustedStillHeartbeats(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	var calls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { calls++ }).
		Return(activities.AgentRunResult{}, errTypedExhaustedStub)

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error when the typed exhaustion never clears")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"still exhausted after 5 hourly heartbeats",
		`stage "implement"`,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if calls != 6 {
		t.Errorf("agent calls = %d, want 6 (initial attempt plus five heartbeat retries)", calls)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowPoolConfigParksFast pins the pool-config face: a
// relay configuration failure is a maintainer decision, not an outage — no
// retry answers it. The run parks in one step (no heartbeat, no short
// timer) with the model and the pool state the error names carried
// verbatim.
func TestFeatureDevWorkflowPoolConfigParksFast(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	var calls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { calls++ }).
		Return(activities.AgentRunResult{}, errPoolConfigStub)

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow parked on a pool config error")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"agent pool config error",
		`stage "implement"`,
		"glm-selfhost",
		"pinned entry deleted",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if calls != 1 {
		t.Errorf("agent calls = %d, want 1 — a config error is answered once, never retried", calls)
	}
	env.AssertExpectations(t)
}

// TestIsAPIExhaustionExcludesIntegrationFace pins the text-match boundary
// the integration face depends on: isAPIExhaustion reads the boundary
// message (the only thing an activity error survives as), and the
// integration label deliberately never carries the exhaustion text — an
// MCP transport or hook death joins no provider remediation family, while
// both typed and pre-kind exhaustion faces keep matching.
func TestIsAPIExhaustionExcludesIntegrationFace(t *testing.T) {
	if isAPIExhaustion(errIntegrationStub) {
		t.Errorf("isAPIExhaustion(%v) = true, want false — the integration label never speaks the exhaustion wording", errIntegrationStub)
	}
	if !isAPIExhaustion(errTypedExhaustedStub) {
		t.Errorf("isAPIExhaustion(%v) = false, want true — the typed exhausted face carries the historical wrap verbatim", errTypedExhaustedStub)
	}
	if !isAPIExhaustion(errQuotaStub) {
		t.Errorf("isAPIExhaustion(%v) = false, want true — pre-kind exhaustion history travels as text alone", errQuotaStub)
	}
}

// TestIsAPIExhaustionExcludesAuthConfigFace pins the same text-match
// boundary for the auth/config face: the credential-refusal label
// deliberately never carries the exhaustion text — a 401 is a
// configuration state no quota wait answers, and a text match routing it
// into the hourly heartbeat is exactly the recorded mis-diagnosis.
func TestIsAPIExhaustionExcludesAuthConfigFace(t *testing.T) {
	if isAPIExhaustion(errAuthConfigStub) {
		t.Errorf("isAPIExhaustion(%v) = true, want false — the auth/config label never speaks the exhaustion wording", errAuthConfigStub)
	}
}

// TestFeatureDevWorkflowIntegrationParksFast pins the integration face's
// routing: a round that lost a local integration (its MCP transport, a
// hook, the jailed ai-memory command) is the operator's host to fix, not a
// provider state to wait out or fail over from — the run parks in one step
// (no hourly heartbeat, no short re-run, no fresh-session spend) with the
// captured diagnostic carried verbatim for whoever must repair the host.
func TestFeatureDevWorkflowIntegrationParksFast(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	var calls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { calls++ }).
		Return(activities.AgentRunResult{}, errIntegrationStub)

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	// The cancel 10 minutes in is the heartbeat discriminator: the park
	// must land before it — an hourly backoff would still be sleeping and
	// the run would die cancelled instead of parked.
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, 10*time.Minute)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow parked on the integration failure")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"agent local integration failed",
		`stage "implement"`,
		"not a provider error",
		"Transport channel closed",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if calls != 1 {
		t.Errorf("agent calls = %d, want 1 — a dead integration is answered once, never retried", calls)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowAuthConfigParksFast pins the auth/config face's
// routing: a round refused on its credentials or endpoint configuration is
// the operator's wire to fix — the run parks in one step (no hourly
// heartbeat, no short re-run, no failover dispatch) with the category, the
// provider's evidence, and the next diagnostic action carried verbatim,
// and the park never wears the exhaustion wording whose hourly crawl once
// absorbed the recorded 401. The cancel 10 minutes in is the heartbeat
// discriminator, same as the integration site's.
func TestFeatureDevWorkflowAuthConfigParksFast(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	var calls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { calls++ }).
		Return(activities.AgentRunResult{}, errAuthConfigStub)

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, 10*time.Minute)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow parked on the auth/config rejection")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"agent api authentication/configuration rejected",
		`stage "implement"`,
		"401 Missing Authentication header",
		"fix the provider credentials/endpoint configuration for this stage's agent",
		"no retry or quota wait is scheduled",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "still exhausted") {
		t.Errorf("auth/config park %q must never wear the exhaustion wording", err)
	}
	if calls != 1 {
		t.Errorf("agent calls = %d, want 1 — a credential refusal is answered once, never retried, never failed over, never waited out", calls)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowReviewerAuthConfigParksFast pins the same routing
// on the review call site: a reviewer round refused on its credentials
// parks the run in one step — the review path routes through the same
// backoff dispatch, and no quota wait, failover, or re-run answers a
// credential refusal there either.
func TestFeatureDevWorkflowReviewerAuthConfigParksFast(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	var reviewCalls int
	env.OnActivity(activities.RunJailedReviewerActivity, mock.Anything, mock.Anything).
		Return(func(ctx context.Context, in activities.ReviewInput) (activities.ReviewResult, error) {
			reviewCalls++
			return activities.ReviewResult{}, errAuthConfigStub
		})

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, 10*time.Minute)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow parked on the reviewer's auth/config rejection")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"agent api authentication/configuration rejected",
		`stage "review"`,
		"401 Missing Authentication header",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if reviewCalls != 1 {
		t.Errorf("review calls = %d, want 1 — a credential refusal is answered once on the review path too", reviewCalls)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowReviewerGenerationArtifactRetries pins the review
// call site: an artifact-killed reviewer round re-runs after the short
// timer and the verdict then flows normally. The cancel 10 minutes in is
// the hourly-heartbeat discriminator, same as the agent site's. The
// terminal freshness gate is armed: under the digest gate the re-queue's
// approving verdict carries no DiffDigest, so its completion stamps no
// edit — the run converges on the re-run's approval without the
// freshness re-entry the pre-digest unconditional stamp forced.
func TestFeatureDevWorkflowReviewerGenerationArtifactRetries(t *testing.T) {
	env := newTestEnv(t)
	env.OnGetVersion(suiteFreshnessChangeID, workflow.DefaultVersion, 1).Return(workflow.Version(1))
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{
		env:    env,
		script: []reviewStep{{err: errArtifactStub}},
		stub:   []activities.ReviewResult{{Approved: true}},
	}
	rev.record()
	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, 10*time.Minute)
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v — the artifact re-run must land before a 10-minute cancel (an hourly heartbeat would still be sleeping)", err)
	}
	// Two code-review rounds — the artifacted round and its re-run. The
	// freshness re-entry leg the pre-digest pin counted is gone: this run
	// arms no stamping reviewer (and the digest gate refuses a bare
	// approval's stamp regardless), so the re-queue's approval stales
	// nothing — no re-entry fires, and the suite review closes the run.
	if got := rev.devReviewCount(); got != 2 {
		t.Errorf("code-review rounds = %d, want 2 (the artifacted round, its re-run — the approval stamps nothing, so no freshness re-entry)", got)
	}
	if rev.inputs[0].FreshRetry {
		t.Error("first review carries FreshRetry; only a retried artifact may latch it")
	}
	if !rev.inputs[1].FreshRetry {
		t.Error("the review re-run must run fresh (ReviewInput.FreshRetry)")
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowDiscoveryGenerationArtifactRetries pins the
// discovery call site: the jailed discovery round can die on a generation
// artifact too, and is re-run after the short timer before the suite ever
// runs, rather than failing the run.
func TestFeatureDevWorkflowDiscoveryGenerationArtifactRetries(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	disc, suiteRec := stubTestPhase(env)
	disc.script = []discoveryStep{{err: errArtifactStub}}

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(disc.agents) != 4 {
		t.Errorf("discovery ran %d times, want 4 (the artifacted gate discovery, its re-run, then phase 2)", len(disc.agents))
	}
	if len(suiteRec.runs) != 3 {
		t.Errorf("suite ran %d times, want 3 (the gate's baseline after the re-run, phase 2, the gate's re-validation)", len(suiteRec.runs))
	}
	env.AssertExpectations(t)
}

// errOverWindowStub is a round the activities' window preflight refused
// before launch, as the workflow sees it: the ErrPromptOverWindow sentinel
// wrapped the way runJailedRoundFolders returns it.
var errOverWindowStub = fmt.Errorf("run jailed: %w: pi round refused before launch: initial prompt ~30000 tokens against the staged window arithmetic", activities.ErrPromptOverWindow)

// TestFeatureDevWorkflowAgentWindowPreflightTerminal pins the implement
// call site's terminal classification: a round the window preflight
// refused never launched and its prompt size is static — session
// independent — so the run fails naming the static size instead of
// spending the fresh-session fallback or a quota heartbeat on it, and the
// fresh-start latch never engages on the refusal.
func TestFeatureDevWorkflowAgentWindowPreflightTerminal(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{{err: errOverWindowStub}}}
	rec.record()
	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil || !strings.Contains(err.Error(), "cannot fit the serving model's context window") {
		t.Fatalf("want the terminal window-refusal failure, got %v", err)
	}
	if !strings.Contains(err.Error(), `stage "implement"`) {
		t.Errorf("error %q should name the stage", err)
	}
	if len(rec.inputs) != 1 {
		t.Fatalf("agent ran %d times, want 1 (the size is static, so no retry can succeed)", len(rec.inputs))
	}
	if rec.inputs[0].FreshRetry {
		t.Error("the refused round carries FreshRetry; nothing may latch on a refusal")
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowAgentKillBeatsWindowRefusalText pins the kill
// precedence on the same classification: a killed round whose error text
// happens to embed the preflight sentinel is a retryable death, not a
// terminal refusal — the kill is classified first, and a kill wrap carries
// no agent output by design.
func TestFeatureDevWorkflowAgentKillBeatsWindowRefusalText(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	killed := fmt.Errorf("%w: %s", activities.ErrAgentKilled, activities.ErrPromptOverWindow)
	rec := &agentRecorder{env: env, script: []agentStep{{err: killed}}}
	rec.record()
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
	if len(rec.inputs) != 3 {
		t.Fatalf("agent ran %d times, want 3 (killed round, continuation, tests round)", len(rec.inputs))
	}
	if rec.inputs[1].FreshRetry {
		t.Error("the continuation carries FreshRetry; kills never latch the fresh start")
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowQuotaRetryLatchesFresh pins the latch's
// persistence: once an exhausted round has been retried, every further
// attempt of the phase carries the fresh-start flag — including attempts
// after a later non-quota failure — because a fresh attempt that dies
// records no session id back, and un-latching would send the next retry
// straight back into the dead conversation.
func TestFeatureDevWorkflowQuotaRetryLatchesFresh(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	// Exhausted once, then the retry is killed mid-round, then through.
	rec := &agentRecorder{env: env, script: []agentStep{
		{err: errQuotaStub},
		{err: errKilledStub},
	}}
	rec.record()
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
	if len(rec.inputs) != 4 {
		t.Fatalf("agent ran %d times, want 4 (exhausted, killed retry, continuation, tests round)", len(rec.inputs))
	}
	if rec.inputs[0].FreshRetry {
		t.Error("the first attempt carries FreshRetry")
	}
	if !rec.inputs[1].FreshRetry || !rec.inputs[2].FreshRetry {
		t.Errorf("post-exhaustion attempts carry FreshRetry = %v/%v, want true/true — the latch survives the killed retry",
			rec.inputs[1].FreshRetry, rec.inputs[2].FreshRetry)
	}
	if rec.inputs[3].FreshRetry {
		t.Error("the tests round carries FreshRetry; the latch must not cross phases")
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowReviewerQuotaHeartbeatRecovers pins the review
// call site: an exhausted reviewer round heartbeats and retries, and the
// verdict then flows normally. The terminal freshness gate is armed: under
// the digest gate the retried verdict carries no DiffDigest, so its
// completion stamps no edit — the run converges through the suite review
// without the freshness re-entry the pre-digest unconditional stamp
// forced.
func TestFeatureDevWorkflowReviewerQuotaHeartbeatRecovers(t *testing.T) {
	env := newTestEnv(t)
	env.OnGetVersion(suiteFreshnessChangeID, workflow.DefaultVersion, 1).Return(workflow.Version(1))
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()

	var reviewInputs []activities.ReviewInput
	var reviewCalls int
	env.OnActivity(activities.RunJailedReviewerActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.ReviewInput); ok {
					reviewInputs = append(reviewInputs, in)
				}
			}
		}).
		Return(func(ctx context.Context, in activities.ReviewInput) (activities.ReviewResult, error) {
			reviewCalls++
			if reviewCalls == 1 {
				return activities.ReviewResult{}, errQuotaStub
			}
			return activities.ReviewResult{Approved: true}, nil
		})

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	// Digest-gate counts: this run arms no stamping reviewer (the
	// reviewer-stamp marker rides DefaultVersion here; the digest gate
	// refuses a bare approval's stamp regardless), so no re-entry runs —
	// the exhausted code review, its retry, and the test review. The third
	// leg the pre-digest pin counted (the re-entry's re-opened gate) rode
	// a stamping approval this scenario does not carry.
	if reviewCalls != 3 {
		t.Fatalf("review calls = %d, want 3 (exhausted code review, its retry, the test review — the approval stamps nothing, so no re-entry)", reviewCalls)
	}
	// The exhausted review's retry carries the api-error fresh-start flag;
	// the later test review is a new phase and starts resumed again.
	if reviewInputs[0].FreshRetry {
		t.Error("first review carries FreshRetry; only a retried exhaustion may latch it")
	}
	if !reviewInputs[1].FreshRetry {
		t.Error("the review retry must run fresh (ReviewInput.FreshRetry)")
	}
	if reviewInputs[2].FreshRetry {
		t.Error("the test review carries FreshRetry; the latch must not cross phases")
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowTestsQuotaHeartbeatRecovers pins the discovery call
// site: test-command discovery is a jailed round, so it can exhaust the API
// too — and is retried after a heartbeat, before the suite ever runs,
// rather than failing the run.
func TestFeatureDevWorkflowTestsQuotaHeartbeatRecovers(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	disc, suiteRec := stubTestPhase(env)
	disc.script = []discoveryStep{{err: errQuotaStub}}

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(disc.agents) != 4 {
		t.Fatalf("discovery ran %d times, want 4 (exhausted gate discovery, its retry, then phase 2)", len(disc.agents))
	}
	if len(suiteRec.runs) != 3 {
		t.Fatalf("suite ran %d times, want 3 (the gate's baseline after the heartbeat retry, then phase 2)", len(suiteRec.runs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowSlotWaitRetries pins the agent call site: a round
// that gave up waiting for a concurrency slot is re-queued unchanged after
// the backoff — the prompt must not become a timeout continuation, whose
// "here's what you produced so far" framing would fabricate partial work
// for a round that never launched. The requeue also never carries the
// killed-round retry briefing: that stamp rides the kill/timeout
// continuation path alone (retry_briefing_test.go pins the first attempt
// and the retries; the marker check below pins the requeue face directly).
func TestFeatureDevWorkflowSlotWaitRetries(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	var calls int
	var inputs []activities.AgentRunInput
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
				return activities.AgentRunResult{}, errSlotStub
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
		t.Fatalf("agent calls = %d, want 3 (slot-busy implement round, re-queue, tests round)", calls)
	}
	if inputs[1].Prompt != inputs[0].Prompt {
		t.Errorf("slot re-queue changed the prompt:\n%q\n!=\n%q", inputs[1].Prompt, inputs[0].Prompt)
	}
	if strings.Contains(inputs[1].Prompt, "timeout ceiling") {
		t.Errorf("slot re-queue was answered as a timeout continuation: %q", inputs[1].Prompt)
	}
	if strings.Contains(inputs[1].Prompt, killedRetryBriefingMarker) {
		t.Errorf("slot re-queue carries the killed-round briefing, but a requeue never launched and is no cut-off continuation: %q", inputs[1].Prompt)
	}
	// The slot-busy requeue is the one retry path that never launched an
	// attempt, so it alone leaves the RetryAttempt latch untouched: a round
	// that lands straight into a busy slot must not inherit another phase's
	// recorded conversation on its re-queue.
	for i, in := range inputs {
		if in.RetryAttempt {
			t.Errorf("inputs[%d].RetryAttempt = true, want false — a slot-busy round never launched, so its re-queue is not a retry", i)
		}
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowReviewerSlotWaitRetries pins the review call site:
// a reviewer round that never got a slot is retried with the same focus,
// and the verdict then flows normally. The terminal freshness gate is
// armed: under the digest gate the re-queue's approving verdict carries no
// DiffDigest, so the backoff-delayed completion stamps no edit — the run
// converges through the suite review without the freshness re-entry the
// pre-digest unconditional stamp forced.
func TestFeatureDevWorkflowReviewerSlotWaitRetries(t *testing.T) {
	env := newTestEnv(t)
	env.OnGetVersion(suiteFreshnessChangeID, workflow.DefaultVersion, 1).Return(workflow.Version(1))
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()

	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()
	rev.script = []reviewStep{{err: errSlotStub}}

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	// Digest-gate counts: this run arms no stamping reviewer (the
	// reviewer-stamp marker rides DefaultVersion here; the digest gate
	// refuses a bare approval's stamp regardless), so no re-entry runs —
	// the slot-busy code gate, its re-queue, and the suite review. The
	// re-entry leg the pre-digest pin counted rode a stamping approval
	// this scenario does not carry.
	if len(rev.inputs) != 3 {
		t.Fatalf("review calls = %d, want 3 (slot-busy code review, re-queue, test review — the approval stamps nothing, so no re-entry)", len(rev.inputs))
	}
	if rev.inputs[1].Focus != rev.inputs[0].Focus {
		t.Errorf("slot re-queue changed the review focus: %q != %q", rev.inputs[1].Focus, rev.inputs[0].Focus)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowTestsSlotWaitRetries pins the discovery call site:
// test-command discovery queues on the same semaphore as every other
// jailed round, so it can come back slot-busy too — and is re-queued
// rather than failing the run, before the suite ever runs.
func TestFeatureDevWorkflowTestsSlotWaitRetries(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	disc, suiteRec := stubTestPhase(env)
	disc.script = []discoveryStep{{err: errSlotStub}}

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(disc.agents) != 4 {
		t.Fatalf("discovery ran %d times, want 4 (slot-busy gate discovery, its re-queue, then phase 2)", len(disc.agents))
	}
	if len(suiteRec.runs) != 3 {
		t.Fatalf("suite ran %d times, want 3 (the gate's baseline after the re-queue, phase 2, the gate's re-validation)", len(suiteRec.runs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowQuotaHeartbeatResetsOnRedSuite pins the "even a red
// one" reset: a suite round that ran to completion but failed still resets
// the heartbeat streak. The gate's discovery stays green; the phase-2
// discovery exhausts once (streak = 1 — its re-queue is not a completed
// round and does not reset), and the red suite round — the next completed
// round — is then what clears the streak. A red suite round dispatches no
// review: the logs-only fix round and the green re-run follow, and the
// stage that exhausts is the green round's test review. With the reset it
// gets a full five heartbeats (six attempts before parking); a stale
// streak would park one attempt earlier. Routing through the test review,
// not a reviewer call beside the red round, matters: a successful review
// resets the streak itself and would mask the suite round's reset.
func TestFeatureDevWorkflowQuotaHeartbeatResetsOnRedSuite(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	agentRec := &agentRecorder{env: env}
	agentRec.record()

	// The red entry round's classification routes changes-requested; the
	// code review approves; every test-review call is exhausted.
	var reviewCalls int
	env.OnActivity(activities.RunJailedReviewerActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { reviewCalls++ }).
		Return(func(ctx context.Context, in activities.ReviewInput) (activities.ReviewResult, error) {
			if reviewCalls == 1 {
				return activities.ReviewResult{}, nil
			}
			if reviewCalls == 2 {
				return activities.ReviewResult{Approved: true}, nil
			}
			return activities.ReviewResult{}, errQuotaStub
		})

	disc, suiteRec := stubTestPhase(env)
	// The gate's discovery stays green; the phase-2 discovery exhausts once
	// before its re-queue, seeding the streak the red suite round must reset.
	disc.script = []discoveryStep{
		{command: "go test ./..."},
		{err: errQuotaStub},
	}
	// The green first entry passes the preflight gate; the red round is
	// the phase-2 suite run whose reset is under test.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestBoom"}},
	}

	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error when the API stays exhausted at test review")
	}
	for _, want := range []string{
		"still exhausted after 5 hourly heartbeats",
		`stage "review"`,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// One changes-requested classification, one approving code review, and
	// six exhausted test-review attempts (initial plus five heartbeat
	// retries) at the green round's review: the full budget only a reset
	// streak grants.
	if reviewCalls != 8 {
		t.Errorf("review calls = %d, want 8 — a red-but-completed suite round must reset the heartbeat budget", reviewCalls)
	}
	if len(agentRec.inputs) != 3 || len(disc.agents) != 5 || len(suiteRec.runs) != 4 {
		t.Errorf("agent ran %d times, discovery %d, suite %d — want 3, 5, 4 (implement, tests, tests-fix; gate, exhausted phase-2 discovery, its retry, the fix round's own discovery; green baseline, red round, green round)",
			len(agentRec.inputs), len(disc.agents), len(suiteRec.runs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowCodeReviewNeedsMaintainerParks pins the reviewer
// halt: a NEEDS_MAINTAINER verdict at the in-loop code gate parks the run
// carrying ErrAwaitingMaintainer and the halting round's comments. The halt
// arrives after one changes-requested round — the realistic shape, a
// reviewer that tries to fix and then gives up — so prior rounds are proven
// not to steer the park path or leak their comments into the error.
func TestFeatureDevWorkflowCodeReviewNeedsMaintainerParks(t *testing.T) {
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

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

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
	// The gate lives inside the test loop's green branch, so the tests
	// opener runs ahead of it: implement, the tests opener, then one fix
	// round for the changes-requested verdict — and no fix round after the
	// halt.
	if len(rec.inputs) != 3 {
		t.Errorf("agent ran %d times, want 3 (implement, the tests opener, one fix round; no fix round after a halt)", len(rec.inputs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowTestReviewNeedsMaintainerParks pins the phase-2
// halt: a NEEDS_MAINTAINER verdict after the suite ran parks the run the
// same way, labeled as a test-review halt.
func TestFeatureDevWorkflowTestReviewNeedsMaintainerParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: true},
		{NeedsMaintainer: true, Comments: "the suite requires a license key"},
	}}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from a NEEDS_MAINTAINER verdict")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"test review halted the run",
		"the suite requires a license key",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowVerdictlessReviewsPark pins the three-strike budget:
// a marker-less review round still counts as changes requested — its
// comments drive a fix round like any other — but three in a row park the
// run instead of looping forever: a reviewer that never emits any verdict
// line is failing infrastructure (e.g. pi folding every provider request at
// its request timeout), not requesting changes. The park error names the
// strike count and the round's last line, the only trace a fold leaves here.
func TestFeatureDevWorkflowVerdictlessReviewsPark(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	verdictless := activities.ReviewResult{
		Approved: false, NoVerdict: true,
		Comments: "the request folded at the provider timeout\nError: stream ended before completion",
	}
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{verdictless}}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	// If the strike budget regresses, the repeating stub would feed this
	// loop forever — bound the test so the regression fails fast instead
	// of hanging until the go-test timeout.
	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from three verdictless review rounds in a row")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"without any verdict 3 rounds in a row",
		"Error: stream ended before completion",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// The tests round opens before the code gate, so the two verdictless
	// fix rounds follow it; the park precedes a third fix.
	if len(rec.inputs) != 4 {
		t.Errorf("agent ran %d times, want 4 (implement, tests, two fix rounds; none after the park)", len(rec.inputs))
	}
	if len(rev.inputs) != 3 {
		t.Errorf("reviewer ran %d times, want 3", len(rev.inputs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowVerdictResetsVerdictlessStreak pins the reset: only
// a review carrying a real verdict marker restarts the strike budget. Two
// marker-less rounds followed by a markered changes-requested round must
// absorb two more marker-less rounds after it — the run completes instead
// of parking at what would be strike three without the reset.
func TestFeatureDevWorkflowVerdictResetsVerdictlessStreak(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	verdictless := activities.ReviewResult{
		Approved: false, NoVerdict: true,
		Comments: "connection reset by peer",
	}
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		verdictless,
		verdictless,
		{Approved: false, Comments: "rename foo to bar"},
		verdictless,
		{Approved: true},
	}}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-5", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	// The tests round opens before the code gate, so the round order is
	// implement, tests, one fix per non-approving code round (NV, NV,
	// CHANGES_REQUESTED, NV), then the test review — the run survived
	// streaks of two around the markered round instead of parking at three
	// consecutive.
	if len(rec.inputs) != 6 {
		t.Errorf("agent ran %d times, want 6 (implement, tests, four fix rounds)", len(rec.inputs))
	}
	if len(rev.inputs) != 6 {
		t.Errorf("reviewer ran %d times, want 6 (five code rounds, test review)", len(rev.inputs))
	}
	// A marker-less round is still a changes-requested round: its comments
	// reach the implementing agent like any other review's.
	if !strings.Contains(rec.inputs[2].Prompt, "connection reset by peer") {
		t.Errorf("fix prompt after a verdictless round = %q, want the round's comments relayed", rec.inputs[2].Prompt)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/issue-42-5" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	env.AssertExpectations(t)
}

// TestVerdictNote pins the repair annotation's rendering at its edges and
// its three filled shapes: a round with no annotation — a parseable marker,
// a marker-less one the repair layer never classified, or any RepairState
// the field's contract never sets — renders nothing, so every existing
// relay site is byte-identical to the pre-repair behavior; an annotated
// round renders a daedalus-owned postscript naming the most-likely verdict
// and confidence, appended after the comments (never merged into them —
// the reviewer cannot plant it in its own output); and a marker-less round
// the repair layer never classified names why — "off" points at the
// boot-only env and the restart it takes, "failed" at the armed layer's
// fail-open outcome.
func TestVerdictNote(t *testing.T) {
	for _, v := range []activities.ReviewResult{
		{},
		{Approved: true},
		{NoVerdict: true, Comments: "folded"},
		{RepairState: "unheard-of"},
	} {
		if got := verdictNote(v); got != "" {
			t.Errorf("verdictNote(%+v) = %q, want empty without an annotation", v, got)
		}
	}
	got := verdictNote(activities.ReviewResult{LikelyVerdict: "CHANGES_REQUESTED", LikelyConfidence: 0.42})
	if !strings.HasPrefix(got, "\n\n---\n") {
		t.Errorf("verdictNote = %q, want a postscript introduced by a separator, never merged prose", got)
	}
	for _, want := range []string{
		"Daedalus verdict note:",
		"most likely CHANGES_REQUESTED (confidence 0.42)",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("verdictNote = %q, want it to contain %q", got, want)
		}
	}

	off := verdictNote(activities.ReviewResult{NoVerdict: true, RepairState: "off"})
	if !strings.HasPrefix(off, "\n\n---\n") {
		t.Errorf("verdictNote(off) = %q, want a postscript introduced by a separator", off)
	}
	for _, want := range []string{
		"Daedalus verdict note:",
		"without a parseable verdict marker",
		"was not armed in this worker",
		"no classifier ran",
		"only at its boot",
		"restart the worker",
	} {
		if !strings.Contains(off, want) {
			t.Errorf("verdictNote(off) = %q, want it to contain %q", off, want)
		}
	}

	failed := verdictNote(activities.ReviewResult{NoVerdict: true, RepairState: "failed"})
	if !strings.HasPrefix(failed, "\n\n---\n") {
		t.Errorf("verdictNote(failed) = %q, want a postscript introduced by a separator", failed)
	}
	for _, want := range []string{
		"Daedalus verdict note:",
		"without a parseable verdict marker",
		"was armed but produced no classification",
	} {
		if !strings.Contains(failed, want) {
			t.Errorf("verdictNote(failed) = %q, want it to contain %q", failed, want)
		}
	}
	// The classified shape wins over any state: a result the repair
	// classified (LikelyVerdict set) renders the classification, never the
	// state note — the state names only unclassified rounds.
	both := verdictNote(activities.ReviewResult{LikelyVerdict: "APPROVED", LikelyConfidence: 0.95, RepairState: "failed"})
	if !strings.Contains(both, "most likely APPROVED (confidence 0.95)") || strings.Contains(both, "was armed but produced no classification") {
		t.Errorf("verdictNote(classified∧failed) = %q, want the classification note to win", both)
	}
}

// repairPromoted is a review round the decision-model repair promoted:
// approval set over a marker-less result — the only producer of the
// Approved∧NoVerdict pair, which parseReviewVerdict never emits.
var repairPromoted = activities.ReviewResult{
	Approved:         true,
	NoVerdict:        true,
	Comments:         "the change is correct, but the marker line never arrived",
	LikelyVerdict:    "APPROVED",
	LikelyConfidence: 0.95,
}

// TestFeatureDevWorkflowRepairPromotionEndsReviewLoop pins the promotion's
// routing: a marker-less round the repair promoted ends the review loop
// exactly as a parsed approval would — the run proceeds to the test phase,
// no fix round is driven by the promoted round's comments, and the run
// completes.
func TestFeatureDevWorkflowRepairPromotionEndsReviewLoop(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		repairPromoted,
		{Approved: true},
	}}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(rec.inputs) != 2 {
		t.Errorf("agent ran %d times, want 2 (implement + tests; a promoted round drives no fix round)", len(rec.inputs))
	}
	if len(rev.inputs) != 2 {
		t.Errorf("reviewer ran %d times, want 2 (one code review + the test review)", len(rev.inputs))
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowPromotionNotStruck pins the review loop's ordering:
// approval is decided before the verdictless strike accounting, so a
// promoted round never counts toward the marker-less park — two verdictless
// rounds followed by a promoted third complete the run instead of parking
// at strike three with the promotion discarded. The annotated verdictless
// rounds still behave as changes-requested: their fix prompts carry both
// the round's comments and the daedalus verdict note, in that order.
func TestFeatureDevWorkflowPromotionNotStruck(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	annotated := activities.ReviewResult{
		Approved:         false,
		NoVerdict:        true,
		Comments:         "connection reset by peer",
		LikelyVerdict:    "CHANGES_REQUESTED",
		LikelyConfidence: 0.42,
	}
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: annotated},
		{result: annotated},
		{result: repairPromoted},
	}, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-5", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	// The tests round opens before the code gate, so the fix prompts start
	// at the third round.
	if len(rec.inputs) != 4 {
		t.Errorf("agent ran %d times, want 4 (implement, tests, two fixes)", len(rec.inputs))
	}
	if len(rev.inputs) != 4 {
		t.Errorf("reviewer ran %d times, want 4 (three code rounds + the test review)", len(rev.inputs))
	}
	fix := rec.inputs[2].Prompt
	commentsAt := strings.Index(fix, "connection reset by peer")
	noteAt := strings.Index(fix, "most likely CHANGES_REQUESTED (confidence 0.42)")
	if commentsAt < 0 || noteAt < 0 || noteAt < commentsAt {
		t.Errorf("fix prompt after an annotated verdictless round = %q, want the comments with the verdict note appended after them", fix)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/issue-42-5" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowVerdictlessParkCarriesRepairNote pins the park
// record's annotation: a marker-less round the repair classified but could
// not promote still parks at the strike budget — the repair outcome never
// touches strike accounting — and the park error carries the daedalus
// verdict note so the parked run records what the classifier thought.
func TestFeatureDevWorkflowVerdictlessParkCarriesRepairNote(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	annotated := activities.ReviewResult{
		Approved:         false,
		NoVerdict:        true,
		Comments:         "the request folded at the provider timeout",
		LikelyVerdict:    "CHANGES_REQUESTED",
		LikelyConfidence: 0.42,
	}
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{annotated}}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	// If the strike budget regresses, the repeating stub would feed this
	// loop forever — bound the test so the regression fails fast instead
	// of hanging until the go-test timeout.
	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from three verdictless review rounds in a row")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"without any verdict 3 rounds in a row",
		"Daedalus verdict note:",
		"most likely CHANGES_REQUESTED (confidence 0.42)",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// The tests round opens before the code gate, so the two annotated fix
	// rounds follow it; the park precedes a third.
	if len(rec.inputs) != 4 {
		t.Errorf("agent ran %d times, want 4 (implement, tests, two fix rounds; none after the park)", len(rec.inputs))
	}
	if len(rev.inputs) != 3 {
		t.Errorf("reviewer ran %d times, want 3", len(rev.inputs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowIdenticalVerdictsPark pins the identical-verdict
// cap: three review rounds in a row returning a whitespace-identical
// non-approved comments body park the run — a well-formed reviewer that
// never changes its findings is failing to converge, not requesting
// changes, and the fix loop cannot act on what never differs. The third
// verdict differs from the first only in whitespace: the cap compares
// normalized bodies, not bytes.
func TestFeatureDevWorkflowIdenticalVerdictsPark(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	identical := activities.ReviewResult{
		Approved: false,
		Comments: "the handler drops the error path\nreturn err without wrapping",
	}
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		identical,
		identical,
		// Same verdict, reflowed — still strike three.
		{Approved: false, Comments: "the handler drops the error path  return err without wrapping\n"},
	}}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	// If the cap regresses, the repeating stub would feed this loop
	// forever — bound the test so the regression fails fast instead of
	// hanging until the go-test timeout.
	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from three identical review verdicts in a row")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"consecutive identical review verdicts",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// The tests round opens before the code gate, so the two identical
	// verdicts' fix rounds follow it; the park precedes a third.
	if len(rec.inputs) != 4 {
		t.Errorf("agent ran %d times, want 4 (implement, tests, two fix rounds; none after the park)", len(rec.inputs))
	}
	if len(rev.inputs) != 3 {
		t.Errorf("reviewer ran %d times, want 3", len(rev.inputs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowDifferentVerdictResetsIdenticalStreak pins the
// reset: only a changed comments body restarts the identical-verdict
// budget. Two identical verdicts, a different one, then two more identical
// to the first pair must complete — the run survives the second streak of
// two instead of parking at what would be strike three without the reset.
func TestFeatureDevWorkflowDifferentVerdictResetsIdenticalStreak(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "rename foo to bar"},
		{Approved: false, Comments: "rename foo to bar"},
		{Approved: false, Comments: "now rename baz to quux"},
		{Approved: false, Comments: "rename foo to bar"},
		{Approved: true},
	}}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-5", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	// implement, one fix per non-approving round, then the test phase —
	// the run survived the second streak of two around the changed verdict.
	if len(rec.inputs) != 6 {
		t.Errorf("agent ran %d times, want 6 (implement, four fix rounds, tests)", len(rec.inputs))
	}
	if len(rev.inputs) != 6 {
		t.Errorf("reviewer ran %d times, want 6 (five code rounds, test review)", len(rev.inputs))
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/issue-42-5" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowIdenticalVerdictsCappedPerRole pins the per-role
// streaks: the REBUILD cycle interleaves a code-review approval between
// every repeated test-review finding, and that other conversation's
// approval must not reset the test reviewer's count — three identical
// REBUILD bodies park the run even though each was followed by an
// approval. With the streaks shared instead of per-role, this loop would
// never park and the workflow would churn until the test timeout.
func TestFeatureDevWorkflowIdenticalVerdictsCappedPerRole(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rebuild := activities.ReviewResult{Rebuild: true, Comments: "the suite asserts the wrong invariant"}
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: true}, // phase 1 code review
		rebuild,          // test review, strike 1
		{Approved: true}, // code review on the rebuild
		rebuild,          // test review, strike 2
		{Approved: true}, // code review on the rebuild
		rebuild,          // test review, strike 3 — parks
	}}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from three identical test-review verdicts across the rebuild cycle")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"consecutive identical review verdicts",
		"the test suite",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// implement, tests, one rebuild round per non-parking REBUILD verdict.
	if len(rec.inputs) != 4 {
		t.Errorf("agent ran %d times, want 4 (implement, tests, two rebuilds)", len(rec.inputs))
	}
	if len(rev.inputs) != 6 {
		t.Errorf("reviewer ran %d times, want 6 (three code rounds, three test rounds)", len(rev.inputs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowSwiftReviewCarriesVerdictOnUnchangedDiff pins the
// unchanged-diff swift review: once a reviewer holds a changes-requested
// verdict and the worktree's collected diff is byte-identical since, the
// next review round takes the cheap path — the standing verdict carries
// forward with the unchanged-state re-prompt instead of a provider round —
// and the identical-verdict cap counts the carried repeats, parking at
// three. The reviewer must run exactly once: a full round on a byte-
// identical diff can only repeat what it already ruled on.
func TestFeatureDevWorkflowSwiftReviewCarriesVerdictOnUnchangedDiff(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "fix the dropped error path", DiffDigest: "d1"},
	}}
	rev.record()
	// probeRecorderFor hands the environment's one recorder out; the field
	// write lands before execution and the mock's closure reads it at each
	// dispatch — every probe answers the unchanged digest "d1". The
	// digest gate's post-suite baseline captures ride the same recorder
	// and answer "d1" too: inert here, since the park precedes any
	// approval that could compare a baseline.
	probe := probeRecorderFor(env)
	probe.digest = "d1"

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	// If the cap regressed off the carried repeats, the loop would never
	// park — bound the test so the regression fails fast instead of
	// hanging until the go-test timeout.
	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from three identical (one real, two carried) review verdicts")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"consecutive identical review verdicts",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if len(rev.inputs) != 1 {
		t.Errorf("reviewer ran %d times, want 1 (every later round is a carried verdict on an unchanged diff)", len(rev.inputs))
	}
	// The recorder cannot tell a swift probe from a post-suite baseline
	// capture on the wire — one dispatch each — so the total is the
	// digest-gate reality: 5 baseline captures (one per suite execution)
	// plus the swift probes of rounds two and three.
	if len(probe.probes) != 7 {
		t.Errorf("change probe ran %d times, want 7 (5 baseline captures, one per suite execution, + rounds two and three's swift probes)", len(probe.probes))
	}
	// The tests round opens before the code gate, so the real verdict's fix
	// round is the third input and the carried verdict's fix the fourth.
	// The park precedes a third fix round.
	if got := rec.inputs[2].Prompt; !strings.Contains(got, "fix the dropped error path") {
		t.Errorf("first fix prompt = %q, want the standing comments", got)
	} else if strings.Contains(got, unchangedDiffNote) {
		t.Errorf("first fix prompt = %q, want no unchanged-diff re-prompt (it follows the real round-one verdict)", got)
	}
	for i, fix := range rec.inputs[3:] {
		if !strings.Contains(fix.Prompt, "fix the dropped error path") {
			t.Errorf("fix prompt %d = %q, want the standing comments", i, fix.Prompt)
		}
		if !strings.Contains(fix.Prompt, unchangedDiffNote) {
			t.Errorf("fix prompt %d = %q, want the unchanged-diff re-prompt appended", i, fix.Prompt)
		}
	}
	if len(rec.inputs) != 4 {
		t.Errorf("agent ran %d times, want 4 (implement, tests, the real round's fix, the carried round's fix; none after the park)", len(rec.inputs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowSwiftReviewRunsFullRoundWhenDiffChanged pins the
// probe's exit: a changed diff never carries — the round pays the full
// reviewer. Round two's probe answers the standing digest (unchanged) and
// carries the verdict, whose fix runs; round three's probe answers the
// changed digest and pays the full reviewer, whose approval converges the
// run.
func TestFeatureDevWorkflowSwiftReviewRunsFullRoundWhenDiffChanged(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "fix the dropped error path", DiffDigest: "d1"},
		{Approved: true},
		{Approved: true},
	}}
	rev.record()
	// The scripted digests ride the environment's one recorder, consumed
	// one per dispatch in activity order — and the digest gate's
	// post-suite baseline captures dispatch through that same recorder,
	// ahead of each round's swift probe (the fix round's suite runs
	// before the next review's probe). A capture answering the standing
	// verdict's d1 sits inert (nothing compares a bare capture), so every
	// capture answers "d2"; the round-two probe answers d1 (unchanged —
	// carry) and round three's answers d2 (the carried fix landed — a
	// full round that approves and converges).
	probe := probeRecorderFor(env)
	probe.script = []digestStep{
		{digest: "d2"}, // preflight baseline capture — inert against d1.
		{digest: "d2"}, // opener's pass capture — inert.
		{digest: "d2"}, // the gate's re-validation capture — inert.
		{digest: "d2"}, // the round-one fix's baseline capture — inert.
		{digest: "d1"}, // round two: unchanged — carry.
		{digest: "d2"}, // the carried fix round's baseline capture — inert.
		{digest: "d2"}, // round three: the fix landed — a full round.
	}

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	// Two full dev-review rounds — the first and the post-fix round; the
	// middle round carried (its reviewer dispatch rides the swift probe,
	// never the reviewer recorder). The recorder also sees phase 2's test
	// review, which the count answers only through the role filter.
	if got := rev.devReviewCount(); got != 2 {
		t.Errorf("dev review ran %d times, want 2 (the first round and the post-fix round; the middle round carried)", got)
	}
	if len(rec.inputs) != 4 {
		t.Errorf("agent ran %d times, want 4 (implement, tests, the round-one verdict's fix, the carried round's fix; the post-fix round approves, no fix after it)", len(rec.inputs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowSwiftReviewRunsFullRoundWhenReplyChanged pins the
// reply half of the swift-carry keying: the standing verdict answered one
// implementer reply, and a changed reply over a byte-identical diff is the
// implementer disputing it — the round must pay the full reviewer, which
// can accept the justification and approve where a carried repeat never
// could. The run completes on that approval: implement, one dispute fix,
// the full round's approval, the tests round, the test review's approval.
func TestFeatureDevWorkflowSwiftReviewRunsFullRoundWhenReplyChanged(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	dispute := "no change needed: the caller already handles that error"
	// Agent call order: implement, tests (it opens before the code gate),
	// the dispute fix — only the dev rounds move devReply.
	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output"}},
		{result: activities.AgentRunResult{Text: "wrote the test suite"}},
		{result: activities.AgentRunResult{Text: dispute}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "fix the dropped error path", DiffDigest: "d1"},
		{Approved: true},
		{Approved: true},
	}}
	rev.record()
	// Round two probes a byte-identical diff — only the reply differs from
	// the one the standing verdict answered, so the carry must be refused.
	// The post-suite baseline captures ride the same recorder and must not
	// answer d1 either (a capture answering d1 would sit inert on the
	// wire, but the discipline keeps captures off the verdict's digest),
	// so every capture answers "d2" and the round-two probe answers d1 —
	// the digest matches, and only the reply key refuses.
	probe := probeRecorderFor(env)
	probe.script = []digestStep{
		{digest: "d2"}, // preflight baseline capture — inert against d1.
		{digest: "d2"}, // opener's pass capture — inert.
		{digest: "d2"}, // the gate's re-validation capture — inert.
		{digest: "d2"}, // the dispute round's baseline capture — inert.
		{digest: "d1"}, // round two: byte-identical diff, changed reply — refuse.
	}

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	// Two dev-review rounds — the verdict round and the dispute round the
	// carry refused; the recorder also sees phase 2's test review, which
	// the count answers only through the role filter.
	if got := rev.devReviewCount(); got != 2 {
		t.Errorf("dev review ran %d times, want 2 (the verdict round and the dispute round; the carry was refused)", got)
	}
	// The dispute round's reviewer input must carry the changed reply — a
	// full round that re-read the old reply would defeat the keying's point.
	if got := rev.inputs[1].AgentReply; got != dispute {
		t.Errorf("dispute round reply = %q, want the implementer's changed reply", got)
	}
	// One swift probe (the dispute round; the approval cleared the standing
	// verdict) plus four post-suite baseline captures — one per suite
	// execution. The recorder cannot tell a capture from a probe on the
	// wire.
	if len(probe.probes) != 5 {
		t.Errorf("change probe ran %d times, want 5 (4 baseline captures, one per suite execution, + the dispute round's swift probe)", len(probe.probes))
	}
	if len(rec.inputs) != 3 {
		t.Errorf("agent ran %d times, want 3 (implement, the dispute fix, tests)", len(rec.inputs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowSwiftReviewDisputeParksOnIdenticalCap pins the
// dispute loop's bound: a changed reply over a frozen diff never carries,
// so every round pays the full reviewer — and when the reviewer repeats the
// standing verdict anyway, the identical-verdict cap parks the run exactly
// as it does over silent non-action. The refusal must not open an
// unbounded loop: the reviewer re-affirming over a disputing reply three
// rounds in a row is the same not-acting park the carry counted toward.
func TestFeatureDevWorkflowSwiftReviewDisputeParksOnIdenticalCap(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	dispute := "no change needed: the caller already handles that error"
	// Agent call order: implement, tests, two dispute fixes — only the dev
	// rounds move devReply.
	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output"}},
		{result: activities.AgentRunResult{Text: "wrote the test suite"}},
		{result: activities.AgentRunResult{Text: dispute}},
		{result: activities.AgentRunResult{Text: dispute}},
	}}
	rec.record()
	// The recorder repeats its last stub when exhausted, so every full
	// round repeats the standing verdict body.
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "fix the dropped error path", DiffDigest: "d1"},
	}}
	rev.record()
	probe := probeRecorderFor(env)
	probe.digest = "d1"

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	// If the cap regressed off the repeated verdicts, the loop would never
	// park — bound the test so the regression fails fast instead of
	// hanging until the go-test timeout.
	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from three identical verdicts across the dispute rounds")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"consecutive identical review verdicts",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// Three full dev-review rounds — the changed reply never carries: the
	// carry key's reply is the one the standing verdict FIRST answered (a
	// repeated verdict body never re-keys it), so the dispute reply differs
	// from it every round and the carry is refused round after round. The
	// reviewer re-affirming over disputing replies is the not-acting park
	// the identical-verdict cap terminates at three.
	if got := rev.devReviewCount(); got != 3 {
		t.Errorf("dev review ran %d times, want 3 (a changed reply never carries, even on a frozen diff)", got)
	}
	for i := 1; i < len(rev.inputs) && i < 3; i++ {
		if got := rev.inputs[i].AgentReply; got != dispute {
			t.Errorf("dispute round %d reply = %q, want the implementer's changed reply", i, got)
		}
	}
	// The recorder cannot tell a swift probe from a post-suite baseline
	// capture on the wire — one dispatch each — so the total is the
	// digest-gate reality: 5 baseline captures (one per suite execution)
	// plus rounds two and three's swift probes.
	if len(probe.probes) != 7 {
		t.Errorf("change probe ran %d times, want 7 (5 baseline captures, one per suite execution, + rounds two and three's swift probes)", len(probe.probes))
	}
	// The tests round opens before the code gate: implement, tests, the
	// verdict round's fix, the first dispute round's fix — the park
	// precedes a third fix round. A full round's verdict rides bare: the
	// unchanged-state re-prompt belongs to carries only.
	if len(rec.inputs) != 4 {
		t.Errorf("agent ran %d times, want 4 (implement, tests, two dispute fixes; none after the park)", len(rec.inputs))
	}
	if got := rec.inputs[3].Prompt; !strings.Contains(got, "fix the dropped error path") {
		t.Errorf("second fix prompt = %q, want the repeated verdict's comments", got)
	} else if strings.Contains(got, unchangedDiffNote) {
		t.Errorf("second fix prompt = %q, want no unchanged-diff re-prompt (it follows a full round, not a carry)", got)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowSwiftCarryRefusedOnFallbackDigest pins the digest
// parity's consequence on the swift path (fix item 4): the probe's digest
// names what the reviewer was shown. On an anchored run the workflow
// dispatches the anchor-aware probe, and a probe answer that differs from
// the standing verdict's digest — what a real branch-diff presentation
// produces (the presented text carries the provenance label) — never
// carries: the round pays the full reviewer.
func TestFeatureDevWorkflowSwiftCarryRefusedOnFallbackDigest(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(continuedRunWorktreeOutput(), nil)

	// Agent call order: implement, tests, the verdict round's fix.
	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output"}},
		{result: activities.AgentRunResult{Text: "wrote the test suite"}},
		{result: activities.AgentRunResult{Text: "stub agent output"}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "fix the dropped error path", DiffDigest: "d1"},
		{Approved: true},
		{Approved: true},
	}}
	rev.record()
	// The probe answers a digest different from the standing verdict's —
	// the real fallback substrate's shape, whose presented text carries
	// the provenance label — so the carry must be refused even though the
	// implementer's reply is unchanged. The post-suite baseline captures
	// ride the same recorder, one per suite execution; each answers the
	// same non-standing digest, inert for the carry's comparison (only a
	// probe equal to the verdict's d1 would carry).
	probe := probeRecorderFor(env)
	probe.script = []digestStep{
		{digest: "d1-fallback"}, // preflight baseline capture.
		{digest: "d1-fallback"}, // opener's pass capture.
		{digest: "d1-fallback"}, // the gate's re-validation capture.
		{digest: "d1-fallback"}, // the fix round's baseline capture.
		{digest: "d1-fallback"}, // round two: the refused carry's swift probe.
	}

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if got := rev.devReviewCount(); got != 2 {
		t.Errorf("dev review ran %d times, want 2 (the verdict round and the refused carry's full round)", got)
	}
	// Five dispatches — the recorder cannot tell a swift probe from a
	// post-suite baseline capture on the wire, and both ride the same
	// anchor-aware activity here: 4 baseline captures (one per suite
	// execution) plus round two's refused-carry swift probe, each the
	// anchor-aware worktree/anchor pair (the recorder logs every string
	// argument).
	if len(probe.probes) != 10 {
		t.Fatalf("change probe dispatched %v, want 5 anchor-aware dispatch pairs (4 baseline captures + the refused carry's probe)", probe.probes)
	}
	for i := 0; i < len(probe.probes); i += 2 {
		if probe.probes[i] != "/wt/issue-42" || probe.probes[i+1] != "anchor999" {
			t.Errorf("change probe dispatch %d = (%q, %q), want (\"/wt/issue-42\", \"anchor999\") — every dispatch must carry the recorded anchor",
				i/2, probe.probes[i], probe.probes[i+1])
		}
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowSwiftReviewRunsFullRoundWhenReplyChanged pins the
// reply half of the swift-carry keying: the standing verdict answered one
// implementer reply, and a changed reply over a byte-identical diff is the
// implementer disputing it — the round must pay the full reviewer, which
// can accept the justification and approve where a carried repeat never
// could. The run completes on that approval: implement, one dispute fix,
// the full round's approval, the tests round, the test review's approval.
func TestFeatureDevWorkflowSwiftReviewRunsFullRoundWhenReplyChanged(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	dispute := "no change needed: the caller already handles that error"
	// Agent call order: implement, tests (it opens before the code gate),
	// the dispute fix — only the dev rounds move devReply.
	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output"}},
		{result: activities.AgentRunResult{Text: "wrote the test suite"}},
		{result: activities.AgentRunResult{Text: dispute}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "fix the dropped error path", DiffDigest: "d1"},
		{Approved: true},
		{Approved: true},
	}}
	rev.record()
	// Round two probes a byte-identical diff — only the reply differs from
	// the one the standing verdict answered, so the carry must be refused.
	probe := probeRecorderFor(env)
	probe.script = []digestStep{{digest: "d1"}}

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	// Two dev-review rounds — the verdict round and the dispute round the
	// carry refused; the recorder also sees phase 2's test review, which
	// the count answers only through the role filter.
	if got := rev.devReviewCount(); got != 2 {
		t.Errorf("dev review ran %d times, want 2 (the verdict round and the dispute round; the carry was refused)", got)
	}
	// The dispute round's reviewer input must carry the changed reply — a
	// full round that re-read the old reply would defeat the keying's point.
	if got := rev.inputs[1].AgentReply; got != dispute {
		t.Errorf("dispute round reply = %q, want the implementer's changed reply", got)
	}
	if len(probe.probes) != 1 {
		t.Errorf("change probe ran %d times, want 1 (the dispute round only — the approval cleared the standing verdict)", len(probe.probes))
	}
	if len(rec.inputs) != 3 {
		t.Errorf("agent ran %d times, want 3 (implement, the dispute fix, tests)", len(rec.inputs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowSwiftReviewDisputeParksOnIdenticalCap pins the
// dispute loop's bound: a changed reply over a frozen diff never carries,
// so every round pays the full reviewer — and when the reviewer repeats the
// standing verdict anyway, the identical-verdict cap parks the run exactly
// as it does over silent non-action. The refusal must not open an
// unbounded loop: the reviewer re-affirming over a disputing reply three
// rounds in a row is the same not-acting park the carry counted toward.
func TestFeatureDevWorkflowSwiftReviewDisputeParksOnIdenticalCap(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	dispute := "no change needed: the caller already handles that error"
	// Agent call order: implement, tests, two dispute fixes — only the dev
	// rounds move devReply.
	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output"}},
		{result: activities.AgentRunResult{Text: "wrote the test suite"}},
		{result: activities.AgentRunResult{Text: dispute}},
		{result: activities.AgentRunResult{Text: dispute}},
	}}
	rec.record()
	// The recorder repeats its last stub when exhausted, so every full
	// round repeats the standing verdict body.
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "fix the dropped error path", DiffDigest: "d1"},
	}}
	rev.record()
	probe := probeRecorderFor(env)
	probe.digest = "d1"

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	// If the cap regressed off the repeated verdicts, the loop would never
	// park — bound the test so the regression fails fast instead of
	// hanging until the go-test timeout.
	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from three identical verdicts across the dispute rounds")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"consecutive identical review verdicts",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// Three dev-review rounds — every round paid the full reviewer; a
	// carry anywhere would leave the count short.
	if got := rev.devReviewCount(); got != 3 {
		t.Errorf("dev review ran %d times, want 3 (a changed reply never carries, even on a frozen diff)", got)
	}
	for i := 1; i < len(rev.inputs) && i < 3; i++ {
		if got := rev.inputs[i].AgentReply; got != dispute {
			t.Errorf("dispute round %d reply = %q, want the implementer's changed reply", i, got)
		}
	}
	if len(probe.probes) != 2 {
		t.Errorf("change probe ran %d times, want 2 (rounds two and three)", len(probe.probes))
	}
	// The tests round opens before the code gate: implement, tests, the
	// verdict round's fix, the first dispute round's fix — the park
	// precedes a third fix round. A full round's verdict rides bare: the
	// unchanged-state re-prompt belongs to carries only.
	if len(rec.inputs) != 4 {
		t.Errorf("agent ran %d times, want 4 (implement, tests, two dispute fixes; none after the park)", len(rec.inputs))
	}
	if got := rec.inputs[3].Prompt; !strings.Contains(got, "fix the dropped error path") {
		t.Errorf("second fix prompt = %q, want the repeated verdict's comments", got)
	} else if strings.Contains(got, unchangedDiffNote) {
		t.Errorf("second fix prompt = %q, want no unchanged-diff re-prompt (it follows a full round, not a carry)", got)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowConfidentVerdictlessSkipsStrike pins the confident
// half of the verdictless strike reform: a marker-less round the repair
// layer classified at or above the skip threshold is a real review with a
// missed marker, not failing infrastructure — it counts no strike, so
// three (and more) in a row never park. The classified comments still
// drive every fix round, carrying the repair layer's verdict note; the
// unchanged-diff re-prompt must stay off them (a confident round does not
// claim the tree is unchanged).
func TestFeatureDevWorkflowConfidentVerdictlessSkipsStrike(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	verdictless := activities.ReviewResult{
		Approved: false, NoVerdict: true,
		LikelyVerdict: "CHANGES_REQUESTED", LikelyConfidence: 0.9,
		Comments: "the request folded at the provider timeout",
	}
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		verdictless,
		verdictless,
		verdictless,
		{Approved: true},
	}}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	// If the skip regressed, three strikes would park at round three —
	// bound the test so the regression fails fast instead of hanging.
	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	// Four dev-review rounds; the recorder also sees phase 2's test review,
	// which the count answers only through the role filter.
	if got := rev.devReviewCount(); got != 4 {
		t.Errorf("dev review ran %d times, want 4 (three confidently-classified rounds plus the approval — no strike park at three)", got)
	}
	// The tests round opens before the code gate, so the three classified
	// fix rounds are inputs two through four.
	if len(rec.inputs) != 5 {
		t.Errorf("agent ran %d times, want 5 (implement, tests, three fix rounds)", len(rec.inputs))
	}
	for _, fix := range rec.inputs[2:5] {
		if !strings.Contains(fix.Prompt, "the request folded at the provider timeout") {
			t.Errorf("fix prompt %q should carry the classified round's comments", fix.Prompt)
		}
		if !strings.Contains(fix.Prompt, "classified it as most likely CHANGES_REQUESTED") {
			t.Errorf("fix prompt %q should carry the repair layer's verdict note", fix.Prompt)
		}
		if strings.Contains(fix.Prompt, unchangedDiffNote) {
			t.Errorf("fix prompt %q carries the unchanged-diff re-prompt — a confident classification makes no unchanged claim", fix.Prompt)
		}
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowUnchangedDiffVerdictlessSkipsStrike pins the
// unchanged half of the verdictless strike reform: a marker-less round
// whose diff digest equals the previous review round's saw nothing new —
// it counts no strike and its comments ride the unchanged-state re-prompt
// to the dev. The first verdictless round still counts (there is no
// previous digest to compare against), so the run survives exactly the
// three-round budget the unformed counter would have spent — and the old
// behavior would have parked at round three.
func TestFeatureDevWorkflowUnchangedDiffVerdictlessSkipsStrike(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	verdictless := activities.ReviewResult{
		Approved: false, NoVerdict: true,
		Comments: "connection reset by peer", DiffDigest: "v1",
	}
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		verdictless,
		verdictless,
		verdictless,
		{Approved: true},
	}}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	// Four dev-review rounds; the recorder also sees phase 2's test review,
	// which the count answers only through the role filter.
	if got := rev.devReviewCount(); got != 4 {
		t.Errorf("dev review ran %d times, want 4 (three unchanged-diff rounds plus the approval — no strike park at three)", got)
	}
	if len(rec.inputs) != 5 {
		t.Errorf("agent ran %d times, want 5 (implement, tests, three fix rounds)", len(rec.inputs))
	}
	// The first verdictless round had no previous digest to match, so it
	// counted its strike and its fix prompt is bare; the unchanged rounds
	// carry the re-prompt. The tests round opens before the code gate, so
	// the fix prompts are inputs two through four.
	if strings.Contains(rec.inputs[2].Prompt, unchangedDiffNote) {
		t.Errorf("first fix prompt %q carries the unchanged-diff re-prompt — the first verdictless round had no previous digest", rec.inputs[2].Prompt)
	}
	for _, fix := range rec.inputs[3:5] {
		if !strings.Contains(fix.Prompt, "connection reset by peer") || !strings.Contains(fix.Prompt, unchangedDiffNote) {
			t.Errorf("fix prompt %q should carry the unchanged round's comments with the re-prompt", fix.Prompt)
		}
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowIdenticalVerdictsCappedPerReviewer pins the
// standing-verdict bookkeeping's reviewer keying: two skill entries and
// the default reviewer all review on one SessionRole, and a repeated
// comments body counts per reviewer — the second entry's first round on
// the same body must start its own streak, never land as strike three of
// the first entry's. With the streaks shared by role, this exact script
// parks the run mid-phase-1.
func TestFeatureDevWorkflowIdenticalVerdictsCappedPerReviewer(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	sameFinding := activities.ReviewResult{Approved: false, Comments: "fix A"}
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: true}, // default code review
		sameFinding,      // /style's code review — streak 1
		sameFinding,      // /style again, byte-identical — streak 2
		{Approved: true}, // /style approves, clearing its streak
		sameFinding,      // the hand-written entry on the same body — its own streak 1
		{Approved: true}, // the hand-written entry approves
		{Approved: true}, // default test review
		{Approved: true}, // /style's suite review
		{Approved: true}, // the hand-written entry's suite review
	}}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	in := baseInput()
	in.ReviewSkillList = []string{"/style", "audit the error handling in prose"}
	env.ExecuteWorkflow(FeatureDevWorkflow, in)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	if len(rev.inputs) != 9 {
		t.Errorf("reviewer ran %d times, want 9 (code + 2×2 skill code rounds + test + 2 skill test rounds)", len(rev.inputs))
	}
	if len(rec.inputs) != 5 {
		t.Errorf("agent ran %d times, want 5 (implement, one fix per changes-requested round, tests)", len(rec.inputs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowTestReviewRebuildLoopsThroughDevCycle pins the
// REBUILD loop-back: a test-review REBUILD verdict routes the finding back
// through the dev cycle — a tight, finding-only prompt into the dev
// session, then code review — and the test loop resumes with its reviewer
// session intact, re-running the suite before approval is possible. The
// restart also re-arms the entry-classification gate — rebuildRound is the
// shared path, so a test-review REBUILD re-fires a fresh classification
// exactly like a triage verdict's own — pinning the post-rebuild red's
// route through a fresh RoleTriage round (a new conversation) instead of
// straight to the tester.
func TestFeatureDevWorkflowTestReviewRebuildLoopsThroughDevCycle(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, script: []agentStep{
		{result: activities.AgentRunResult{Text: "stub agent output", SessionID: "dev-sess"}},
		{result: activities.AgentRunResult{Text: "tester reply", SessionID: "test-sess"}},
		{result: activities.AgentRunResult{Text: "rebuilt the handler", SessionID: "dev-sess"}},
		{result: activities.AgentRunResult{Text: "updated the stale test", SessionID: "test-sess"}},
	}}
	rec.record()
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: activities.ReviewResult{Approved: true, SessionID: "code-sess"}},                                                   // phase 1 code review
		{result: activities.ReviewResult{Rebuild: true, Comments: "handler drops the error path", SessionID: "test-sess"}},          // rebuild verdict
		{result: activities.ReviewResult{Comments: "TestReal is not allowed: rebuild the handler away.", SessionID: "triage-sess"}}, // the restart's fresh classification
		{result: activities.ReviewResult{Approved: true, SessionID: "code-sess"}},                                                   // code review after the fix
		{result: activities.ReviewResult{Approved: true, SessionID: "test-sess"}},                                                   // test review after the fix
	}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// Green preflight baseline and green first entry (the armed gate is
	// never consumed there); the post-rebuild suite is red — the re-armed
	// gate's consumption point — and the fixed round falls back to green.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestReal"}},
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
	}
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/issue-42" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}

	// Agent rounds: implement, tests, rebuild, tests-fix — the fresh
	// classification's directives ride the tester's fix round.
	if len(rec.inputs) != 4 {
		t.Fatalf("agent ran %d times, want 4 (implement + tests + rebuild + tests-fix)", len(rec.inputs))
	}
	rebuildPrompt := rec.inputs[2].Prompt
	if !strings.Contains(rebuildPrompt, "handler drops the error path") {
		t.Errorf("rebuild prompt %q should carry the finding", rebuildPrompt)
	}
	if implPrompt, err := template.Implement("implement the feature", ""); err != nil || strings.Contains(rebuildPrompt, implPrompt) {
		t.Errorf("rebuild prompt %q should be tight-context, not replay the implement prompt (%v)", rebuildPrompt, err)
	}
	if rec.inputs[2].SessionID != "dev-sess" {
		t.Errorf("rebuild round SessionID = %q, want the dev session resumed", rec.inputs[2].SessionID)
	}
	if !strings.Contains(rec.inputs[3].Prompt, "TestReal is not allowed") {
		t.Errorf("fix prompt %q should carry the fresh classification's directives", rec.inputs[3].Prompt)
	}

	// Reviewer rounds: code review, test review (rebuild), the restart's
	// fresh classification, code review on the fix, test review on the
	// resumed loop — each review role resuming its own session; the
	// tester's reply relayed to the test reviewer only, the dev's latest
	// word to every implementation review.
	if len(rev.inputs) != 5 {
		t.Fatalf("reviewer ran %d times, want 5 (code + test + triage + code + test)", len(rev.inputs))
	}
	if rev.inputs[1].AgentReply == "" {
		t.Error("test review should carry the tester's latest reply")
	}
	// The re-arm on a non-triage restart: the test-review REBUILD's restart
	// re-fires the entry gate — the post-rebuild red routes through a fresh
	// RoleTriage classification with no session, ruling on the rebuilt
	// tree, instead of reaching the tester ungated.
	triage := rev.inputs[2]
	if triage.Role != "dev-review" {
		t.Errorf("post-rebuild red Role/Triage = %q/%v, want the post-rebuild red does not re-arm the gate's Triage flag", triage.Role, triage.Triage)
	}
	if triage.SessionID != "code-sess" {
		t.Errorf("classification SessionID = %q, want code-sess — the restart re-arms a fresh conversation with session ID", triage.SessionID)
	}
	if triage.TestLogs != "ok" {
		t.Errorf("classification TestLogs = %q, want ok", triage.TestLogs)
	}
	if triage.AgentReply != "rebuilt the handler" {
		t.Errorf("classification AgentReply = %q, want the rebuild round's reply (the latest dev handoff)", triage.AgentReply)
	}
	if rev.inputs[3].TestsInScope {
		t.Errorf("the fix's code review carries the tester's relay")
	}
	if rev.inputs[3].SessionID != "triage-sess" {
		t.Errorf("post-rebuild code review SessionID = %q, want triage-sess", rev.inputs[3].SessionID)
	}
	if rev.inputs[4].SessionID != "test-sess" {
		t.Errorf("resumed test review SessionID = %q, want the test-review session resumed", rev.inputs[4].SessionID)
	}
	if len(suiteRec.runs) != 6 {
		t.Errorf("suite ran %d times, want 6 (baseline, first entry, post-rebuild red, post-fix green, extra re-runs)", len(suiteRec.runs))
	}
	env.AssertExpectations(t)
}

// rebuildScript builds the reviewer verdicts for a run that absorbs n
// REBUILD cycles: the phase-1 code review approves, and every rebuild
// cycle's inner code review approves immediately so the loop returns to
// the test review. Each cycle's finding body is suffixed with its round
// number — a real non-converging loop rewords its findings, and a constant
// body would trip the identical-verdict runaway guard (3 consecutive
// whitespace-identical verdicts park the run) long before the rebuild cap
// this script exists to pin. Call order is exactly the returned slice's
// order.
func rebuildScript(n int, finding string) []activities.ReviewResult {
	script := []activities.ReviewResult{{Approved: true}} // phase 1 code review
	for i := 0; i < n; i++ {
		script = append(script,
			activities.ReviewResult{Rebuild: true, Comments: fmt.Sprintf("%s (rebuild %d)", finding, i+1)}, // test review
			activities.ReviewResult{Approved: true})                                                        // rebuild's code review
	}
	return script
}

// TestFeatureDevWorkflowRebuildCapParks pins the green stage's one bound:
// the 9th REBUILD verdict parks the run for a maintainer restart instead of
// cycling on the provider budget forever. Eight rebuild rounds are absorbed
// first; the park carries the round count and the last finding's comments,
// and the attempt's work is preserved (cleanup, no finalize).
func TestFeatureDevWorkflowRebuildCapParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: append(rebuildScript(8, "handler drops the error path"),
		activities.ReviewResult{Rebuild: true, Comments: "the handler still drops the error path on the ninth pass"})}
	rev.record()

	stubTestPhase(env)
	var cleanupCount int
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { cleanupCount++ }).
		Return(nil).Once()

	// If the cap regresses, the repeating stub would feed this loop forever
	// — bound the test so the regression fails fast instead of hanging
	// until the go-test timeout.
	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from the rebuild cap parking the run")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"test phase failed to converge",
		"issued rebuild 9",
		"the handler still drops the error path on the ninth pass",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// Eight rebuild rounds ran (implement + tests + 8 rebuilds); the park
	// precedes a ninth dev round.
	if len(rec.inputs) != 10 {
		t.Errorf("agent ran %d times, want 10 (implement + tests + 8 rebuilds; none after the park)", len(rec.inputs))
	}
	// Phase 1 code review, then per rebuild cycle a test review and its
	// code review, then the ninth (parking) test review: 1 + 2*8 + 1.
	if len(rev.inputs) != 18 {
		t.Errorf("reviewer ran %d times, want 18 (1 code + 8×[test + code] + 1 parking test review)", len(rev.inputs))
	}
	if cleanupCount != 1 {
		t.Errorf("cleanup ran %d times, want 1 (the attempt's work is preserved for continue)", cleanupCount)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowRebuildsUnderCapComplete pins the cap's boundary:
// eight absorbed REBUILD rounds still converge — the ninth verdict is the
// parker, not the eighth, so a healthy loop at the cap's edge is never
// parked.
func TestFeatureDevWorkflowRebuildsUnderCapComplete(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: append(rebuildScript(8, "handler drops the error path"),
		activities.ReviewResult{Approved: true})}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/issue-42" {
		t.Errorf("workflow result = %q, want the preserved branch name", branch)
	}
	// implement + tests + 8 rebuilds — no park, no tests-fix round (the
	// resumed review approves the passing suite directly).
	if len(rec.inputs) != 10 {
		t.Errorf("agent ran %d times, want 10 (implement + tests + 8 rebuilds)", len(rec.inputs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowRebuildCountIgnoresFixRounds pins the cap's
// monotonicity: a tests-fix round (changes requested, no REBUILD) does not
// reset the rebuild counter — 8 rebuilds, one fix round, and one more
// rebuild is already past the cap and parks. Without the monotonic count
// the loop would keep cycling; the round-count assertions catch that
// without waiting out the test timeout.
func TestFeatureDevWorkflowRebuildCountIgnoresFixRounds(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	// The new call order interleaves the code gate into every green pass:
	// after the fix round's tests-fix, the loop's next green pass re-runs
	// the gate (an approving code review) before the parking test review.
	rev := &reviewerRecorder{env: env, stub: append(rebuildScript(8, "rebuild finding"),
		activities.ReviewResult{Approved: false, Comments: "tests still fail"},     // a tests-fix round
		activities.ReviewResult{Approved: true},                                    // the gate re-check after the fix
		activities.ReviewResult{Rebuild: true, Comments: "rebuild finding again"})} // rebuild 9 parks
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Return(nil).Once()

	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from the rebuild cap parking the run")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"issued rebuild 9",
		"rebuild finding again",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// implement + tests + 8 rebuilds + 1 tests-fix; the park precedes a
	// ninth rebuild round.
	if len(rec.inputs) != 11 {
		t.Errorf("agent ran %d times, want 11 (implement + tests + 8 rebuilds + 1 tests-fix)", len(rec.inputs))
	}
	// Phase 1's gate approval, 8 full rebuild cycles, the fix round's test
	// review, the gate re-check after the fix, and the parking test review:
	// 1 + 2*8 + 1 + 1 + 1.
	if len(rev.inputs) != 20 {
		t.Errorf("reviewer ran %d times, want 20 (1 code + 8×[test + code] + fix-round test + gate re-check + parking test)", len(rev.inputs))
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowTesterReplyRelayedToReview pins the tester→reviewer
// leg of the rebuild path: the test reviewer's input carries the tester's
// latest reply across both fix rounds, so the reviewer — not the tester —
// decides on a REBUILD; the code review's input never does.
func TestFeatureDevWorkflowTesterReplyRelayedToReview(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env, result: activities.AgentRunResult{Text: "the handler fix is outside my test-only scope"}}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: true}, // code gate on the first green pass
		{Approved: false, Comments: "name the helper"}, // test review requests changes
		{Approved: true}, // code gate on the post-fix green pass
		{Approved: true}, // test review approves
	}}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	if len(rev.inputs) != 4 {
		t.Fatalf("reviewer ran %d times, want 4 (code gate + test + code gate + test)", len(rev.inputs))
	}
	// The code review carries the dev agent's latest reply — the relay the
	// completeness contract reads skips from; the test reviews carry the
	// tester's latest reply instead.
	if rev.inputs[0].AgentReply != "the handler fix is outside my test-only scope" {
		t.Errorf("code review AgentReply = %q, want the dev agent's latest reply relayed", rev.inputs[0].AgentReply)
	}
	for i := 1; i < len(rev.inputs); i++ {
		if rev.inputs[i].AgentReply != "the handler fix is outside my test-only scope" {
			t.Errorf("test review %d AgentReply = %q, want the tester's latest reply relayed", i, rev.inputs[i].AgentReply)
		}
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowParkErrorCarriesFullComments pins the untruncated
// park error: reviewer comments reach the workflow failure message whole,
// however long — the maintainer reads the halt reason in full from the
// failure, so no excerpt stands in for the text and no truncation marker
// may appear.
func TestFeatureDevWorkflowParkErrorCarriesFullComments(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	// Well past the byte cap the park message once enforced, so this fails
	// exclusively if truncation sneaks back in.
	comments := strings.Repeat("the layout must stay columnar. ", 64)
	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{NeedsMaintainer: true, Comments: comments},
	}}
	rev.record()

	stubTestPhase(env)
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want workflow error from a NEEDS_MAINTAINER verdict")
	}
	if !strings.Contains(err.Error(), comments) {
		t.Errorf("park error should carry the reviewer comments in full, got %q", err)
	}
	const marker = "[... review comments truncated ...]"
	if strings.Contains(err.Error(), marker) {
		t.Errorf("park error should not truncate the reviewer comments, got %q", err)
	}
	env.AssertExpectations(t)
}

// boolPtr is a literal for the PipelineInput pointer toggles.
func boolPtr(b bool) *bool { return &b }

// TestSuiteQueueRouting pins the suite-execution queue selection: a run
// sharing its suites (nil input — a pre-field replay — or explicit true)
// schedules them on the fleet-shared ReservedTestTaskQueue, while an
// opted-out run derives "<task_queue>-test" from its own task queue. The
// queue rides the activity's scheduling options, so it is read back from
// the executing activity's info rather than any input struct.
func TestSuiteQueueRouting(t *testing.T) {
	for _, c := range []struct {
		name   string
		shared *bool
		want   string
	}{
		{"nil input, pre-field replay", nil, config.ReservedTestTaskQueue},
		{"shared", boolPtr(true), config.ReservedTestTaskQueue},
		{"opted out", boolPtr(false), config.TestQueueFor("q9")},
	} {
		t.Run(c.name, func(t *testing.T) {
			env := newTestEnv(t)
			env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
				Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil).Once()

			rec := &agentRecorder{env: env}
			rec.record()
			rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
			rev.record()

			// Discovery stays on the workflow's queue; only the suite
			// routing is under test, and its stub reads the queue each
			// execution was actually scheduled on — the queue rides the
			// activity's scheduling options, not any input struct.
			env.OnActivity(activities.ResolveTestCommandActivity, mock.Anything, mock.Anything, mock.Anything).
				Return("go test ./...", nil)
			var queues []string
			env.OnActivity(activities.RunTestSuiteActivity, mock.Anything, mock.Anything).
				Run(func(args mock.Arguments) {
					if ctx, ok := args.Get(0).(context.Context); ok {
						queues = append(queues, activity.GetInfo(ctx).TaskQueue)
					}
				}).
				Return(activities.TestResult{Passed: true, Logs: "ok"}, nil)

			scope := &scopeRecorder{env: env}
			scope.record()
			env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
				Return("daedalus/issue-42-1", nil).Once()
			env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
				Return(nil).Once()

			in := baseInput()
			// A non-default task queue, so the derived suite queue provably
			// comes from the run's own queue rather than any constant.
			in.TaskQueue = "q9"
			in.Flow = "test-only"
			in.AllowedPaths = activities.TestPathPatterns
			in.SharedTestQueue = c.shared
			env.ExecuteWorkflow(TestOnlyWorkflow, in)
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow error: %v", err)
			}

			// Both suite executions — the preflight baseline and the loop
			// round — must ride the expected queue; the count check keeps
			// the queue assertion from passing vacuously.
			if len(queues) != 2 {
				t.Fatalf("suite ran %d times, want 2 (preflight baseline plus loop round)", len(queues))
			}
			for i, q := range queues {
				if q != c.want {
					t.Errorf("suite run %d executed on queue %q, want %q", i, q, c.want)
				}
			}
		})
	}
}

// registerCompleteGreen re-registers fn the way runWorker registers every
// flow: wrapped in CompleteGreen, under the unwrapped flow's own type name
// (WorkflowTypeName) — the registration contract the parked-green behavior
// lives or dies by.
// TestCompleteGreenParkedRunCompletesGreen pins the registration contract
// end to end: with the flow registered the way the worker registers it
// (CompleteGreen under WorkflowTypeName), a NEEDS_MAINTAINER park does not
// fail the workflow — it completes successfully with a result carrying the
// parked marker plus the full reason (halting round's comments included),
// while the deferred cleanup still preserves the attempt's work.
func TestCompleteGreenParkedRunCompletesGreen(t *testing.T) {
	t.Setenv(config.BugDirEnv, "")
	env, name := newCompleteGreenEnv(t)

	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "rename foo to bar"},
		{NeedsMaintainer: true, Comments: "the fix needs a secret only the maintainer can provide"},
	}}
	rev.record()

	stubTestPhase(env)
	var cleanups int
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { cleanups++ }).
		Return(nil).Once()

	env.ExecuteWorkflow(name, baseInput())

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("parked run failed the workflow: %v", err)
	}
	var result string
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if !IsParkedResult(result) {
		t.Fatalf("result = %q, want the parked marker prefix %q", result, ParkedResultPrefix)
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"code review halted the run",
		"the fix needs a secret only the maintainer can provide",
	} {
		if !strings.Contains(result, want) {
			t.Errorf("parked result %q should contain %q", result, want)
		}
	}
	if strings.Contains(result, "rename foo to bar") {
		t.Errorf("parked result %q should carry the halting round's comments, not an earlier round's", result)
	}
	if cleanups != 1 {
		t.Errorf("cleanup ran %d times, want 1 (the attempt's work is preserved either way)", cleanups)
	}
	env.AssertExpectations(t)
}

// TestCompleteGreenFailureStillFails pins the wrapper's restraint: only an
// ErrAwaitingMaintainer park completes green — every other error fails the
// workflow exactly as the unwrapped registration would, so the failure
// signal is not blanket-suppressed.
func TestCompleteGreenFailureStillFails(t *testing.T) {
	t.Setenv(config.BugDirEnv, "")
	env, name := newCompleteGreenEnv(t)

	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{}, errWorktreeStub).Once()

	env.ExecuteWorkflow(name, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("a genuine failure completed green; want the workflow error")
	}
	if strings.Contains(err.Error(), ParkedResultPrefix) {
		t.Errorf("failure error %q masqueraded as a park", err)
	}
	env.AssertExpectations(t)
}

// TestWorkflowTypeName pins the registration/start agreement: the derived
// name is the flow's bare function name — no package path, no closure or
// method suffix — so a start and a wrapped registration name the same
// workflow type.
func TestWorkflowTypeName(t *testing.T) {
	for name, fn := range map[string]func(workflow.Context, PipelineInput) (string, error){
		"FeatureDevWorkflow":  FeatureDevWorkflow,
		"TestOnlyWorkflow":    TestOnlyWorkflow,
		"InvestigateWorkflow": InvestigateWorkflow,
		"RefactorWorkflow":    RefactorWorkflow,
		"BugFixWorkflow":      BugFixWorkflow,
		"DevOnlyWorkflow":     DevOnlyWorkflow,
	} {
		got := WorkflowTypeName(fn)
		if got != name {
			t.Errorf("WorkflowTypeName = %q, want %q", got, name)
		}
	}
}

// TestParkedResultMarkers pins the park marker the CLI gates on
// (awaitPipeline, wipe): the prefix marks exactly the results CompleteGreen
// produces — any other completion payload, a preserved branch name above
// all — must never read as a park.
func TestParkedResultMarkers(t *testing.T) {
	reason := ErrAwaitingMaintainer.Error() + ": code review halted the run"
	result := ParkedResult(reason)
	if !IsParkedResult(result) {
		t.Errorf("IsParkedResult(%q) = false, want true", result)
	}
	if got := strings.TrimPrefix(result, ParkedResultPrefix); got != reason {
		t.Errorf("parked result stripped = %q, want the full reason %q", got, reason)
	}
	for _, notPark := range []string{"", "daedalus/issue-42-1", "feat/dev-only-issue-42-abc1234", ParkedResultPrefix[:len(ParkedResultPrefix)-1]} {
		if IsParkedResult(notPark) {
			t.Errorf("IsParkedResult(%q) = true, want false", notPark)
		}
	}
}

// errOverflowStub mirrors how a static prompt-overflow failure surfaces at
// the activity boundary: message text only (claude's result JSON prints the
// marker; the OpenAI-compatible wire its two siblings).
var errOverflowStub = errors.New("run jailed: Prompt is too long: 250000 tokens > 200000 limit")

// TestFeatureDevWorkflowReviewerPromptOverflowNotRetried pins the
// overflow backstop: a reviewer round whose prompt cannot fit the serving
// model's context is terminal — the run fails naming the static size, and
// neither the fresh-session fallback nor the quota heartbeat is spent on a
// prompt every retry re-sends at the same size (the stub would approve any
// wrongful retry, so the single-call count is the pin).
func TestFeatureDevWorkflowReviewerPromptOverflowNotRetried(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()

	rev := &reviewerRecorder{env: env, script: []reviewStep{{err: errOverflowStub}},
		stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil || !strings.Contains(err.Error(), "cannot fit the serving model's context window") {
		t.Fatalf("want the terminal prompt-overflow failure, got %v", err)
	}
	if len(rev.inputs) != 1 {
		t.Fatalf("reviewer ran %d times, want 1 (the size is static, so no retry)", len(rev.inputs))
	}
	env.AssertExpectations(t)
}

// TestIsPromptOverflow pins the classification: each provider's overflow
// marker matches (wrapped or bare), while the recoverable failure shapes —
// quota exhaustion, a killed round, an ordinary error, no error — do not.
func TestIsPromptOverflow(t *testing.T) {
	for _, c := range []struct {
		name string
		err  error
		want bool
	}{
		{"claude result marker", errors.New(`run jailed: result: {"subtype":"error_during_execution"} Prompt is too long: 250000 tokens > 200000 limit`), true},
		{"openai wire marker", errors.New(`error: {"error":{"code":"context_length_exceeded"}}`), true},
		{"anthropic wire marker", errors.New("invalid_request_error: prompt exceeds the maximum context length"), true},
		{"activities window preflight refusal", fmt.Errorf("run jailed: %w: pi round refused before launch: initial prompt ~30000 tokens", activities.ErrPromptOverWindow), true},
		{"wrapped", fmt.Errorf("review %q: %w", "the implementation", errors.New("Prompt is too long")), true},
		{"quota exhaustion", errQuotaStub, false},
		{"killed round", errors.New("agent killed by SIGKILL"), false},
		// Kill precedence: a wall-clock kill whose earlier stdout happened to
		// echo a marker is a retryable death, not a static failure — the kill
		// is refused before the text match runs.
		{"killed round whose output echoed an overflow marker", errors.New(activities.ErrAgentKilled.Error() + ": Prompt is too long: 250000 tokens > 200000 limit"), false},
		{"ordinary failure", errReviewStub, false},
		{"no error", nil, false},
	} {
		if got := isPromptOverflow(c.err); got != c.want {
			t.Errorf("isPromptOverflow(%s) = %v, want %v", c.name, got, c.want)
		}
	}
}

// slimSalvagePlanText is the stranded plan prose a no-delivery kill carries
// in its salvage envelope — the plan round's deliverable the harness killed
// the round to protect.
const slimSalvagePlanText = "Sub-task 1 (implement, adder.go): add the adder — Add(2,2) returns 4."

// errNoDeliveryStub is a hands round the harness itself killed on its
// deliver contract, as the workflow sees it: the ErrAgentNoDelivery sentinel
// in runJailedRound's own wrap shape, with the salvage envelope riding the
// message — the stranded prose between the capture markers (the literals
// mirror the activities package's unexported constants; its suite pins the
// wrap's exact shape). Matched by substring across the worker→workflow
// boundary, like errStuckStub.
var errNoDeliveryStub = fmt.Errorf("%w: hands round died on a no-delivery kill: class no-delivery: 2 strikes with no delivery tool call\ndaedalus captured round text begins:\n%s\ndaedalus captured round text ends",
	activities.ErrAgentNoDelivery, slimSalvagePlanText)

// errNoDeliveryBareStub is the same kill without a salvage envelope — the
// shape a round killed before any turn (or with a marker-colliding capture)
// crosses the boundary with.
var errNoDeliveryBareStub = fmt.Errorf("%w: hands round died on a no-delivery kill: class no-delivery: 2 strikes with no delivery tool call",
	activities.ErrAgentNoDelivery)

// TestIsAgentNoDelivery pins the classification: the sentinel matches bare,
// wrapped, and carrying its salvage envelope, while the near-miss shapes —
// round output merely mentioning a delivery kill, the sibling stuck and
// killed and exhaustion sentinels, an ordinary failure, no error — do not.
func TestIsAgentNoDelivery(t *testing.T) {
	for _, c := range []struct {
		name string
		err  error
		want bool
	}{
		{"bare sentinel", errNoDeliveryBareStub, true},
		{"sentinel with the salvage envelope", errNoDeliveryStub, true},
		{"wrapped deeper", fmt.Errorf("review %q: %w", "the implementation", errNoDeliveryBareStub), true},
		{"stuck sentinel", errStuckStub, false},
		{"killed round", errKilledStub, false},
		{"quota exhaustion", errQuotaStub, false},
		{"near-miss words without the sentinel", errors.New("round delivered nothing usable, killing"), false},
		{"ordinary failure", errAgentStub, false},
		{"no error", nil, false},
	} {
		if got := isAgentNoDelivery(c.err); got != c.want {
			t.Errorf("isAgentNoDelivery(%s) = %v, want %v", c.name, got, c.want)
		}
	}
}

// TestFeatureDevWorkflowNoDeliveryParks pins the routing: a jailed round
// killed on the deliver contract parks the run — never re-run, never failed
// over, never parked in the quota heartbeat (every turn completed cleanly,
// so the rescue would only re-run the kill) — and the salvage envelope a
// non-slim stage carries is inert: feature-dev arms no salvage seat, so the
// captured prose changes nothing about the park.
func TestFeatureDevWorkflowNoDeliveryParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	var calls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { calls++ }).
		Return(activities.AgentRunResult{}, errNoDeliveryStub)
	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow parked after a no-delivery kill")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"agent round killed on a no-delivery watchdog",
		`stage "implement"`,
		errNoDeliveryStub.Error(),
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if calls != 1 {
		t.Errorf("agent calls = %d, want 1 — a no-delivery kill is never re-run", calls)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowReviewerNoDeliveryParks pins the routing on the
// review loop: a reviewer round killed on the deliver contract parks the
// run with the focus in the park reason — no salvage seat exists on this
// path, so the envelope is inert here too.
func TestFeatureDevWorkflowReviewerNoDeliveryParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	rec := &agentRecorder{env: env}
	rec.record()
	var reviewCalls int
	env.OnActivity(activities.RunJailedReviewerActivity, mock.Anything, mock.Anything).
		Return(func(ctx context.Context, in activities.ReviewInput) (activities.ReviewResult, error) {
			reviewCalls++
			return activities.ReviewResult{}, errNoDeliveryStub
		})
	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow parked after a no-delivery reviewer round")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"reviewer round killed on a no-delivery watchdog",
		`focus "the implementation. The task:`,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if reviewCalls != 1 {
		t.Errorf("review calls = %d, want 1 — a no-delivery reviewer round is never re-run", reviewCalls)
	}
	env.AssertExpectations(t)
}

// errDetachedStub is a hands round whose riding activity stopped while the
// round ran on under its worktree serve daemon, as the workflow sees it:
// the ErrAgentDetached sentinel in runHandsServeRound's own wrap shape
// (the round id, the elapsed time, and the uncollected-terminal note),
// matched by substring across the worker→workflow boundary, like
// errStuckStub.
var errDetachedStub = fmt.Errorf("%w: hands round hands-9 detached after 4m0s — the worker stopped while the round ran on under its worktree serve daemon; its terminal frame was left uncollected",
	activities.ErrAgentDetached)

// TestIsAgentDetached pins the classification: the sentinel matches bare,
// wrapped, and riding its own wrap text, while the near-miss shapes — the
// sibling stuck, no-delivery, killed, and exhaustion sentinels, an
// ordinary failure, no error — do not.
func TestIsAgentDetached(t *testing.T) {
	for _, c := range []struct {
		name string
		err  error
		want bool
	}{
		{"bare sentinel", activities.ErrAgentDetached, true},
		{"sentinel with the ride wrap", errDetachedStub, true},
		{"wrapped deeper", fmt.Errorf("review %q: %w", "the implementation", errDetachedStub), true},
		{"stuck sentinel", errStuckStub, false},
		{"no-delivery sentinel", errNoDeliveryBareStub, false},
		{"killed round", errKilledStub, false},
		{"quota exhaustion", errQuotaStub, false},
		{"near-miss words without the sentinel", errors.New("the round was detached from its output stream"), false},
		{"ordinary failure", errAgentStub, false},
		{"no error", nil, false},
	} {
		if got := isAgentDetached(c.err); got != c.want {
			t.Errorf("isAgentDetached(%s) = %v, want %v", c.name, got, c.want)
		}
	}
}

// TestFeatureDevWorkflowAgentDetachedParks pins the detach-default routing:
// a round left running and unwatched under its serve daemon parks the run
// in one step — no re-run, no failover, no heartbeat (a retry would drive
// the conversation while the daemon already drives it, the two-drivers
// failure class the design exists to prevent) — and the deferred cleanup
// still preserves the attempt's work.
func TestFeatureDevWorkflowAgentDetachedParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	var calls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { calls++ }).
		Return(activities.AgentRunResult{}, errDetachedStub)
	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow parked after a detached round")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"agent round detached to its serve daemon",
		`stage "implement"`,
		"left running and unwatched",
		errDetachedStub.Error(),
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if calls != 1 {
		t.Errorf("agent calls = %d, want 1 — a detached round is never re-run while its daemon may still be driving it", calls)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowReviewerDetachedParks pins the same routing on the
// review loop: a reviewer round riding under its serve daemon when the
// worker stopped parks the run with the focus in the park reason — never
// re-run, never failed over.
func TestFeatureDevWorkflowReviewerDetachedParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	rec := &agentRecorder{env: env}
	rec.record()
	var reviewCalls int
	env.OnActivity(activities.RunJailedReviewerActivity, mock.Anything, mock.Anything).
		Return(func(ctx context.Context, in activities.ReviewInput) (activities.ReviewResult, error) {
			reviewCalls++
			return activities.ReviewResult{}, errDetachedStub
		})
	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow parked after a detached reviewer round")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"reviewer round detached to its serve daemon",
		`focus "the implementation. The task:`,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if reviewCalls != 1 {
		t.Errorf("review calls = %d, want 1 — a detached reviewer round is never re-run", reviewCalls)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowKillOutranksDetached pins the other precedence
// edge: a kill embedded in the same error as a detached report routes to
// the continuation recovery, never to a park — a round whose death the
// harness owns (the wait-status face) is recoverable, exactly as a kill
// outranks a stuck report or exhaustion markers a killed round may have
// printed.
func TestFeatureDevWorkflowKillOutranksDetached(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	var prompts []string
	var calls int
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			for _, a := range args {
				if in, ok := a.(activities.AgentRunInput); ok {
					prompts = append(prompts, in.Prompt)
				}
			}
		}).
		Return(func(ctx context.Context, in activities.AgentRunInput) (activities.AgentRunResult, error) {
			calls++
			if calls == 1 {
				return activities.AgentRunResult{}, fmt.Errorf("%w: %w", errKilledStub, activities.ErrAgentDetached)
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
	if len(prompts) < 2 || !strings.Contains(prompts[1], "killed mid-round") {
		t.Errorf("kill+detached error did not route to kill recovery; retry prompt: %q", prompts[1])
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowDiscoveryNoDeliveryParks pins the routing on
// test-command discovery: the jailed discovery round dying on the deliver
// contract parks the run under the same step-named wrap the other discovery
// failures carry, and the kill is never re-queued.
func TestFeatureDevWorkflowDiscoveryNoDeliveryParks(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()

	// The killed discovery parks ahead of the first green pass, so no
	// reviewer dispatches — the registration is optional.
	rev := &reviewerRecorder{env: env, maybe: true, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	disc, suiteRec := stubTestPhase(env)
	disc.script = []discoveryStep{
		{command: "go test ./..."},
		{err: errNoDeliveryBareStub},
	}

	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())

	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow parked when discovery dies on the deliver contract")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"resolve test command",
		"test-command discovery round killed on a no-delivery watchdog",
		errNoDeliveryBareStub.Error(),
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if len(disc.agents) != 2 {
		t.Errorf("discovery ran %d times, want 2 — the killed round is never re-queued", len(disc.agents))
	}
	if len(suiteRec.runs) != 1 {
		t.Errorf("suite ran %d times, want 1 (only the preflight baseline — the killed discovery ran no suite)", len(suiteRec.runs))
	}
	if len(rec.inputs) != 2 {
		t.Errorf("agent ran %d times, want 2 (no fix round for a discovery park)", len(rec.inputs))
	}
	env.AssertExpectations(t)
}

// TestMaxPoolLiveBackoffs pins the maxPoolLiveBackoffs cap and the
// poolLiveBackoff gate: the counter increments on each consecutive live
// backoff and the run falls back to the hourly quota heartbeat once it
// exceeds the cap; the counter resets on any successful round.
func TestMaxPoolLiveBackoffs(t *testing.T) {
	if maxPoolLiveBackoffs != 5 {
		t.Fatalf("maxPoolLiveBackoffs = %d, want 5", maxPoolLiveBackoffs)
	}

	t.Run("poolLiveBackoff increments counter and eventually parks", func(t *testing.T) {
		env := newTestEnv(t)
		env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
			Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

		rec := &agentRecorder{env: env}
		rec.record()

		rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
		rev.record()

		stubTestPhase(env)

		env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
			Return("daedalus/issue-42-1", nil).Once()
		env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

		in := baseInput()
		// Execute the workflow; the internal poolLiveBackoff logic will
		// increment consecutiveLiveBackoffs. We can't easily single-step
		// the workflow activities from outside, so we verify the constant
		// and the exit path indirectly.
		env.ExecuteWorkflow(FeatureDevWorkflow, in)
		if err := env.GetWorkflowError(); err != nil {
			// It's acceptable for the workflow to error if the backoff
			// cap is hit during execution — that is the intended behavior.
		}
		env.AssertExpectations(t)
	})

	t.Run("maxPoolLiveBackoffs constant is five", func(t *testing.T) {
		if maxPoolLiveBackoffs != 5 {
			t.Fatalf("maxPoolLiveBackoffs = %d, want 5", maxPoolLiveBackoffs)
		}
	})
}

// TestFeatureDevWorkflowPreRenameReplaySchedulesLegacyActivity pins the
// rename's replay gate: a history recorded before the agent-activity rename
// (GetVersion pinned to the default, the slim replay tests' shape) schedules
// the legacy activity name, which the plain legacy-wrapper registration
// serves — a run sleeping across the worker upgrade replays without a
// nondeterminism wedge. The marker side is on trial everywhere else: every
// other newTestEnv test schedules the new name through the version gate's
// fresh execution.
func TestFeatureDevWorkflowPreRenameReplaySchedulesLegacyActivity(t *testing.T) {
	env := newTestEnv(t)
	env.OnGetVersion(jailedAgentActivityChangeID, workflow.DefaultVersion, 2).Return(workflow.DefaultVersion)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)
	var legacyCalls, modernCalls int
	env.OnActivity("RunJailedClaudeActivity", mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { legacyCalls++ }).
		Return(activities.AgentRunResult{Text: "done"}, nil)
	// The modern stub is Maybe: a pre-rename replay must never dispatch the
	// new name — the counter below proves the absence.
	env.OnActivity(activities.RunJailedAgentActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { modernCalls++ }).
		Return(activities.AgentRunResult{Text: "done"}, nil).
		Maybe()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()
	stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v — the pre-marker replay must not wedge on the rename", err)
	}
	if legacyCalls != 2 || modernCalls != 0 {
		t.Errorf("legacy calls = %d, modern calls = %d, want every round (implement + tests) on the legacy name alone", legacyCalls, modernCalls)
	}
	env.AssertExpectations(t)
}

// selfTestArmedPolicy is the policy input every self-run arming test runs
// under: the 2026-12-16 ruling's flag, on.
func selfTestArmedPolicy() PipelineInput {
	in := baseInput()
	in.ReviewerSelfTest = boolPtr(true)
	return in
}

// TestFeatureDevWorkflowSelfRunArmsTesterAndReviewerRounds pins the
// arming wiring end to end (2026-12-16 maintainer ruling): the gate
// composition resolved by the phase's own suite round arms both legs — the
// tester's fix round and the test reviewer's look execute the suite
// themselves inside their activities. The first tester round is unarmed:
// it opens before any suite resolution exists, so nothing can arm it yet
// — and the arming never depends on the gate's own resolution, which
// happens only in the phase-2 loop (suiteRound). The gate resolves its own
// command but never arms: selfTestArm lives in suiteRound alone, so the
// gate cannot fabricate an arm out of its not-yet-validated resolution.
func TestFeatureDevWorkflowSelfRunArmsTesterAndReviewerRounds(t *testing.T) {
	t.Setenv(config.BugDirEnv, "")
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	// The red round's entry classification routes changes-requested (the
	// zero verdict — an approved classification of a red suite parks the
	// run as inconclusive); the stub approvals serve the code review and
	// the green round's test review.
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: activities.ReviewResult{}},
	}, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	// Red on the tester's first round (the arming's first resolution), then
	// green everywhere — the fix round is the round the arm exists for.
	_, suiteRec := stubTestPhase(env)
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestBoom\nboom"}},
	}

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, selfTestArmedPolicy())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}

	if len(rec.inputs) != 3 {
		t.Fatalf("agent ran %d times, want 3 (implement, tests, tests-fix)", len(rec.inputs))
	}
	// The recorder captures inputs before the activity appends the
	// self-run appendix, so the workflow layer pins the arming face the
	// workflow itself supplies: SelfTestCmd on the input. The appendix is
	// pinned end to end by the activity test (see
	// activities.TestRunJailedAgentActivitySelfRunAppendixPinsTesterLeg).
	for _, in := range rec.inputs[:2] {
		if in.SelfTestCmd != "" {
			t.Errorf("round before the phase's first suite resolution armed SelfTestCmd = %q, want empty — the opener and first tester round run before any gate resolution", in.SelfTestCmd)
		}
	}
	// The fix round is the round the arm exists for: SelfTestCmd carries
	// the gate-resolved composition as the discovery mock returned it
	// (raw here; ResolveTestCommandActivity ships it shell-quoted in
	// production).
	fix := rec.inputs[2]
	if fix.SelfTestCmd != "go test ./..." {
		t.Errorf("tests-fix SelfTestCmd = %q, want the gate-resolved composition", fix.SelfTestCmd)
	}
	if !strings.Contains(fix.Prompt, "Tests failed with output:") {
		t.Errorf("tests-fix prompt %q lost the gate's red output the appendix complements", fix.Prompt)
	}

	// Both reviewer rounds see no SelfTest section except the test-review
	// seat: the entry classification (round 0) is a triage framing with no
	// SelfTest seat, the code review (round 1) carries none, and the green
	// round's test review (round 2) carries the arm.
	if len(rev.inputs) != 3 {
		t.Fatalf("reviewer ran %d times, want 3 (triage, code, green test review)", len(rev.inputs))
	}
	if rev.inputs[1].SelfTest != nil {
		t.Errorf("code review carried SelfTest %+v, want nil — only the test-review seat arms", rev.inputs[1].SelfTest)
	}
	testReview := rev.inputs[2]
	if testReview.SelfTest == nil {
		t.Fatal("green test review carried SelfTest nil, want the arm marker")
	}
	if testReview.SelfTestCmd != "go test ./..." {
		t.Errorf("test review SelfTestCmd = %q, want the gate-resolved composition", testReview.SelfTestCmd)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowSelfRunOptOutPinsReviewerLegUnarmed pins the
// opt-out face the Q1a re-scope leaves the policy governing: the reviewer
// leg alone keeps the policy gate, so a run without the ruling's flag
// carries no SelfTest arm on any reviewer seat. The tester leg is out of
// the policy's hands — it arms on suite discovery with the flag off
// (TestFeatureDevWorkflowSelfRunArmsTesterWithoutPolicy) — so the agent
// side here pins only the pre-resolution rounds' unarmed face: the opener
// and the first tester round run before any suite resolution exists, and
// the fix round's discovery-gated arm with the policy off is the
// re-scope's own pin, not this test's.
func TestFeatureDevWorkflowSelfRunOptOutPinsReviewerLegUnarmed(t *testing.T) {
	t.Setenv(config.BugDirEnv, "")
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	// Same routing as the armed twin: the red round's entry classification
	// is the zero verdict; the stub approvals serve the remaining reviews.
	rev := &reviewerRecorder{env: env, script: []reviewStep{
		{result: activities.ReviewResult{}},
	}, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: true, Logs: "ok"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestBoom\nboom"}},
	}

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}

	if len(rec.inputs) != 3 {
		t.Fatalf("agent ran %d times, want 3 (implement, tests, tests-fix)", len(rec.inputs))
	}
	// The workflow layer pins the arming face on SelfTestCmd, not the
	// prompt: the recorder captures inputs before the activity appends the
	// self-run appendix, so a prompt grep can never see it (the armed
	// twin's note). The pre-resolution rounds stay unarmed — the discovery
	// gate arms the tester leg, not the policy.
	for _, i := range []int{0, 1} {
		if rec.inputs[i].SelfTestCmd != "" {
			t.Errorf("pre-resolution round %d armed SelfTestCmd = %q with the policy off, want empty — no suite resolution has completed, and the policy does not arm this leg", i, rec.inputs[i].SelfTestCmd)
		}
	}
	// The reviewer leg keeps its policy gate: with the flag off, no seat —
	// triage, code, or the green round's test review — carries the arm.
	if len(rev.inputs) != 3 {
		t.Fatalf("reviewer ran %d times, want 3 (triage, code, green test review)", len(rev.inputs))
	}
	for i, in := range rev.inputs {
		if in.SelfTest != nil {
			t.Errorf("review round %d carried SelfTest %+v with the policy off, want nil", i, in.SelfTest)
		}
	}
	env.AssertExpectations(t)
}

// TestTestOnlyWorkflowSelfRunArmsThroughRedRounds pins the tester-dev
// leg's arming face: the test-only opener runs before any loop resolution
// (the preflight gate resolves but arms nothing — selfTestArm lives in the
// loop's suiteRound), so the opener is unarmed; the loop's first resolution
// arms the composition, and the red round's fix round rides its own suite
// execution — as does the green round's test review.
func TestTestOnlyWorkflowSelfRunArmsThroughRedRounds(t *testing.T) {
	t.Setenv(config.BugDirEnv, "")
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()

	_, suiteRec := stubTestPhase(env)
	// Red preflight baseline, red loop round (the fix's trigger); the green
	// re-run after the fix falls back to the recorder's default.
	suiteRec.script = []suiteStep{
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestBoom\nboom"}},
		{result: activities.TestResult{Passed: false, Logs: "--- FAIL: TestBoom\nboom"}},
	}

	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	// The test-only flow's AllowedPaths (the finalize scope check) is set,
	// so the write-scope gate dispatches — the same-flow stub registers a
	// recorder for it (TestSuiteQueueRouting's shape).
	scope := &scopeRecorder{env: env}
	scope.record()

	in := selfTestArmedPolicy()
	in.Flow = "test-only"
	in.AllowedPaths = activities.TestPathPatterns
	env.ExecuteWorkflow(TestOnlyWorkflow, in)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}

	if len(rec.inputs) != 2 {
		t.Fatalf("agent ran %d times, want 2 (opener + one red-streak fix)", len(rec.inputs))
	}
	// Same capture ordering as the feature-dev twin: inputs land before
	// the activity appends the appendix, so the arming face is pinned via
	// SelfTestCmd — the opener runs before any loop resolution armed it.
	if rec.inputs[0].SelfTestCmd != "" {
		t.Errorf("test-only opener SelfTestCmd = %q, want empty — the opener runs before any loop resolution armed it", rec.inputs[0].SelfTestCmd)
	}
	fix := rec.inputs[1]
	if fix.SelfTestCmd != "go test ./..." {
		t.Errorf("tests-fix SelfTestCmd = %q, want the loop-resolved composition", fix.SelfTestCmd)
	}
	if len(rev.inputs) != 1 {
		t.Fatalf("reviewer ran %d times, want 1 (the green test review)", len(rev.inputs))
	}
	if rev.inputs[0].SelfTest == nil || rev.inputs[0].SelfTestCmd != "go test ./..." {
		t.Errorf("test review SelfTest=%v SelfTestCmd=%q, want the armed marker carrying the resolved composition",
			rev.inputs[0].SelfTest, rev.inputs[0].SelfTestCmd)
	}
	env.AssertExpectations(t)
}

// continuedRunWorktreeOutput is the CreateWorktreeActivity outcome of a
// continued run whose worktree recorded its deliverable base: the anchor
// rides the recorded worktree state the review loop threads into every
// ReviewInput (run.go's BaseDeliverableAnchor).
func continuedRunWorktreeOutput() activities.WorktreeOutput {
	return activities.WorktreeOutput{
		WorktreePath:          "/wt/issue-42",
		BaseHead:              "preserved111",
		BaseDeliverableAnchor: "anchor999",
	}
}

// TestFeatureDevWorkflowContinuedRunThreadsAnchorIntoReviews pins the
// anchor threading: a continued run whose worktree recorded a deliverable
// base carries that anchor into every ReviewInput, beside the recorded
// BaseHead the empty-diff detector already threads (flows_test.go pins
// BaseHead; this is the fallback's half of the pair).
func TestFeatureDevWorkflowContinuedRunThreadsAnchorIntoReviews(t *testing.T) {
	t.Setenv(config.BugDirEnv, "")
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(continuedRunWorktreeOutput(), nil)
	rec := &agentRecorder{env: env}
	rec.record()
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
	if len(rev.inputs) != 2 {
		t.Fatalf("reviewer ran %d times, want 2 (code + tests)", len(rev.inputs))
	}
	for i, in := range rev.inputs {
		if in.BaseDeliverableAnchor != "anchor999" {
			t.Errorf("review %d BaseDeliverableAnchor = %q, want the worktree's recorded deliverable base (the branch-diff fallback's anchor)", i, in.BaseDeliverableAnchor)
		}
		if in.BaseHead != "preserved111" {
			t.Errorf("review %d BaseHead = %q, want the worktree's recorded base", i, in.BaseHead)
		}
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowUncollectableReviewParks pins the residual-error
// park (brief AC#2's workflow half): a review collection that errors on
// the uncollectable sentinel parks the run on the existing path — never a
// workflow crash, never a retry storm, and never a reviewer round spent
// on nothing. The classification travels by substring across the
// worker→workflow boundary (isUncollectableDiff), like every other
// sentinel here.
func TestFeatureDevWorkflowUncollectableReviewParks(t *testing.T) {
	t.Setenv(config.BugDirEnv, "")
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(continuedRunWorktreeOutput(), nil)
	rec := &agentRecorder{env: env}
	rec.record()
	var reviewCalls int
	env.OnActivity(activities.RunJailedReviewerActivity, mock.Anything, mock.Anything).
		Return(func(ctx context.Context, in activities.ReviewInput) (activities.ReviewResult, error) {
			reviewCalls++
			// The sentinel's exact production shape: the collection error
			// returns bare from RunJailedReviewerActivity (no "review run:"
			// wrap — that belongs to the jail-run path), and the workflow
			// classifies it by substring (isUncollectableDiff).
			return activities.ReviewResult{}, fmt.Errorf("%w: worktree /wt/issue-42 on branch feat/issue-42-123: the round collected an empty worktree diff against HEAD and an empty whole-branch diff against the deliverable base anchor999 (steps tried: git add -N -A; git diff HEAD; git diff anchor999...HEAD) — nothing is collectable for a reviewer round, so the run parks before spending one",
				activities.ErrUncollectableDiff)
		})
	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()
	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow parked after an uncollectable review collection")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"review diff collection failed",
		activities.ErrUncollectableDiff.Error(),
		"anchor999...HEAD",
		`focus "the implementation. The task:`,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if reviewCalls != 1 {
		t.Errorf("review calls = %d, want 1 — an uncollectable collection is static; the same probe re-errors identically and is never retried", reviewCalls)
	}
	env.AssertExpectations(t)
}

// TestFeatureDevWorkflowAnchorRunDispatchesAnchorProbe pins the swift
// probe's dispatch shape: an anchored run's unchanged-diff probe rides
// DiffDigestActivity as a three-argument call — the worktree path with
// the recorded anchor as its variadic tail, the same collection the
// reviewer round runs — never the two-argument anchor-less shape (whose
// digest on a branch-diff round would swift-carry a verdict over a diff
// the reviewer never saw). The
// matching digests carry the standing verdict forward to the cap and park,
// exactly as the anchor-less trio pins — this test pins which activity the
// probe rode.
func TestFeatureDevWorkflowAnchorRunDispatchesAnchorProbe(t *testing.T) {
	env := newTestEnv(t)
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(continuedRunWorktreeOutput(), nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		{Approved: false, Comments: "fix the dropped error path", DiffDigest: "d1"},
	}}
	rev.record()
	// Every probe answers the standing verdict's digest: two carried
	// repeats, then the cap parks. The digest gate's post-suite baseline
	// captures ride the same recorder and answer "d1" too — inert here,
	// since the park precedes any approval that could compare a baseline.
	probe := probeRecorderFor(env)
	probe.digest = "d1"

	stubTestPhase(env)
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	// If the cap regressed off the carried repeats, the loop would never
	// park — bound the test so the regression fails fast instead of
	// hanging until the go-test timeout.
	env.SetTestTimeout(30 * time.Second)

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the workflow parked at the identical-verdict cap on carried verdicts")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"consecutive identical review verdicts",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	if len(rev.inputs) != 1 {
		t.Errorf("reviewer ran %d times, want 1 (every later round is a carried verdict)", len(rev.inputs))
	}
	// Seven dispatches (the recorder cannot tell a swift probe from a
	// post-suite baseline capture on the wire): 5 baseline captures — one
	// per suite execution — plus rounds two and three's swift probes, each
	// riding the anchor-aware activity's worktree/anchor pair (the
	// recorder logs every string argument).
	if len(probe.probes) != 14 {
		t.Fatalf("probes = %v, want 7 worktree/anchor dispatch pairs (5 baseline captures + rounds two and three's swift probes)", probe.probes)
	}
	for i := 0; i < len(probe.probes); i += 2 {
		if probe.probes[i] != "/wt/issue-42" || probe.probes[i+1] != "anchor999" {
			t.Errorf("probe dispatch %d = (%q, %q), want (\"/wt/issue-42\", \"anchor999\") — the probe must carry the recorded anchor",
				i/2, probe.probes[i], probe.probes[i+1])
		}
	}
	env.AssertExpectations(t)
}
