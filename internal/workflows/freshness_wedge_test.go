package workflows

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/ozzono/daedalus/internal/activities"
)

// The pins in this file are the suite-freshness approval wedge's
// discriminative core (suite-freshness-approval-loop-fix): an approving
// code review used to stamp lastEdit unconditionally, the terminal
// freshness gate read that stamp as staleness against the suite that had
// just validated the tree, and the uncapped re-entry carried the run into
// a green green approve re-enter loop that never finalized. The fix gates
// the approval stamp on digest evidence of a real edit, caps the
// re-entries, and watches for approvals that never converge. These tests
// run the whole topology end to end with the version markers armed —
// green suite, approving code review, finalize — and pin the three
// behaviors by their observable dispatch counts, the craft the gateorder
// corpus established.
//
// The mock environment's clock sits still across back-to-back activity
// completions (freshness_test documents the collapse), so every test here
// that needs an approval to strictly postdate its suite execution seeds
// the corpus's errSlotStub on the gate's first attempt: the busy-slot
// backoff advances the mock clock one minute, exactly the idiom
// TestReviewerCompletionStampsSuiteGate uses. Without that advance the
// collapsed stamps read fresh under both the old and the new stamp rules,
// and the pin would hold on a pre-fix tree too — the stub is what makes
// these pins fail where the wedge lived.

// armWedgeFix arms the three markers the wedge fix's behavior rides: the
// terminal freshness gate (suiteFreshnessChangeID), the reviewer-completion
// stamp (reviewerStampChangeID) whose approval branch the gate digests, and
// the fix itself (suiteFreshnessApprovalLoopFixChangeID). Every test here
// needs all three — the gate supplies the re-entry path, the stamp marker
// arms the completion stamp the digest contract narrows, and the fix marker
// supplies the behavior under test. Unmocked markers keep answering
// DefaultVersion: every other feature stays on its pre-marker branch.
func armWedgeFix(t *testing.T, env *testsuite.TestWorkflowEnvironment) {
	t.Helper()
	env.OnGetVersion(suiteFreshnessChangeID, workflow.DefaultVersion, 1).Return(workflow.Version(1))
	env.OnGetVersion(reviewerStampChangeID, workflow.DefaultVersion, 1).Return(workflow.Version(1))
	env.OnGetVersion(suiteFreshnessApprovalLoopFixChangeID, workflow.DefaultVersion, 1).Return(workflow.Version(1))
}

// approveWithDigest is a verdict stub entry approving with the round's
// collected diff digest — the field the digest-gated stamp and the
// approval watchdog read.
func approveWithDigest(digest string) activities.ReviewResult {
	return activities.ReviewResult{Approved: true, DiffDigest: digest}
}

// TestApprovingReviewConvergesToFinalize is the convergence pin — the
// test class the filing found missing: the full topology with the
// markers armed, an approving code review over a diff the suite just
// validated, and the run finalizing inside a bounded activity count
// instead of re-entering the test phase. The suite count is the bound:
// three executions (preflight baseline, the opener's green pass, the
// code gate's own re-validation) and two reviewer verdicts, one
// finalize.
//
// On a tree where the approval stamp fires unconditionally this exact
// scenario runs five suites and four reviewer rounds: the slot-busy
// backoff moves the gate approval's stamp strictly past its suite, the
// unconditional stamp stales the gate, and the approval re-enters the
// phase (a fresh pass plus the re-opened gate's validation, and two more
// reviewer rounds) — with the recorded history that stamps again on the
// re-entry's approval, the shape the live run looped on forever. Three
// suites fails there; that is the pin's revert-check.
func TestApprovingReviewConvergesToFinalize(t *testing.T) {
	env := newTestEnv(t)
	armWedgeFix(t, env)
	env.SetTestTimeout(30 * time.Second)
	// The worktree create is the run's first activity and the environment
	// registered the real one (registerPipelineActivities) — the stub is
	// what keeps the run off the filesystem, the corpus idiom every other
	// pipeline test carries.
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{{Approved: true}}}
	rev.record()
	// The gate's first attempt queues behind a busy slot: the backoff is
	// what would make an unconditional approval stamp strictly postdate
	// the gate's suite — the wedge's trigger, digested away by the fix.
	rev.script = []reviewStep{{err: errSlotStub}}

	disc, suiteRec := stubTestPhase(env)
	var finalizeCalls int
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { finalizeCalls++ }).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v — an approving review over a validated tree must finalize, not park or fail", err)
	}
	// Three suites: preflight, the green pass, the gate's re-validation.
	// A re-entry adds two more (the fresh pass and the reopened gate's
	// validation) — five is the unconditional-stamp tree's count.
	if len(suiteRec.runs) != 3 {
		t.Fatalf("suite ran %d times, want 3 (preflight, green pass, the gate's validation) — more means the approval re-entered the test phase", len(suiteRec.runs))
	}
	if len(disc.agents) != 3 {
		t.Errorf("discovery ran %d times, want 3 (one per suite round)", len(disc.agents))
	}
	// Three reviewer dispatches: the slot-busy attempt, its re-queue (the
	// approval), and the suite review. A re-entry would add the reopened
	// gate's own round.
	if len(rev.inputs) != 3 {
		t.Errorf("reviewer rounds = %d, want 3 (the slot-busy attempt, its approval re-queue, the suite review)", len(rev.inputs))
	}
	if got := rev.devReviewCount(); got != 2 {
		t.Errorf("code-review rounds = %d, want 2 (the attempt and its re-queue) — more means the gate re-opened on a re-entry", got)
	}
	if finalizeCalls != 1 {
		t.Errorf("finalize ran %d times, want 1", finalizeCalls)
	}
	var branch string
	if err := env.GetWorkflowResult(&branch); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if branch != "daedalus/issue-42-1" {
		t.Errorf("workflow result = %q, want the preserved branch", branch)
	}
	env.AssertExpectations(t)
}

// TestApprovalDigestGateStampsOnlyOnEditEvidence pins the digest gate's
// edit face — the 2026-12-15 reviewer-edit guarantee, preserved: an
// approving reviewer whose collected digest differs from the post-suite
// baseline DID edit the tree, so the approval stamps lastEdit, the
// terminal gate stales, and the phase re-enters once for a fresh
// validation — after which the re-opened gate's approval carries the
// fresh baseline's own digest, stamps nothing, and the run finalizes on
// the re-validated tree. The re-entry here is the gate working as
// designed; the pin forbids only the evidence-free stamp.
func TestApprovalDigestGateStampsOnlyOnEditEvidence(t *testing.T) {
	env := newTestEnv(t)
	armWedgeFix(t, env)
	env.SetTestTimeout(30 * time.Second)
	// The worktree create stub keeps the run's first activity off the
	// filesystem — the real activity would run git against /repo.
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	// The gate's first approval collected digest d2 against a baseline of
	// d1 — evidence of an edit. The re-opened gate approves over the
	// fresh baseline (d1) — no evidence, no stamp (the stub repeats d1
	// for the suite review, whose matching digest stamps nothing too).
	rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{
		approveWithDigest("d2"),
		approveWithDigest("d1"),
	}}
	rev.record()
	rev.script = []reviewStep{{err: errSlotStub}}

	// Every suite execution probes its digest baseline: d1 throughout.
	pr := probeRecorderFor(env)
	pr.digest = "d1"

	disc, suiteRec := stubTestPhase(env)
	var finalizeCalls int
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { finalizeCalls++ }).
		Return("daedalus/issue-42-1", nil).Once()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v — a reviewer edit must revalidate and finalize, not park", err)
	}
	// Five suites: preflight, green pass, the gate's validation, then the
	// re-entry's fresh pass and the reopened gate's validation. Three
	// would mean the edit evidence was ignored (the stamp never fired);
	// seven would mean the re-entry's own approval re-staled the gate —
	// the evidence-free stamp's shape.
	if len(suiteRec.runs) != 5 {
		t.Fatalf("suite ran %d times, want 5 (the reviewer edit stales the gate into exactly one revalidation)", len(suiteRec.runs))
	}
	if len(disc.agents) != 5 {
		t.Errorf("discovery ran %d times, want 5 (one per suite round)", len(disc.agents))
	}
	// Four dispatches: the slot-busy attempt, its approving re-queue (the
	// edit), the reopened gate's approval, and the suite review. A second
	// re-entry would add a fifth code-gate round before any finalize.
	if len(rev.inputs) != 4 {
		t.Errorf("reviewer rounds = %d, want 4 (the attempt, the edit approval, the reopened gate's, the suite review)", len(rev.inputs))
	}
	if got := rev.devReviewCount(); got != 3 {
		t.Errorf("code-review rounds = %d, want 3 (the attempt and the two approvals)", got)
	}
	if finalizeCalls != 1 {
		t.Errorf("finalize ran %d times, want 1 (the re-entry converges on one validated finalize)", finalizeCalls)
	}
	env.AssertExpectations(t)
}

// TestApprovalWithoutEditEvidenceFinalizesDirectly pins the digest gate's
// no-evidence faces: an approving review whose digest matches the
// post-suite baseline, one whose digest never arrived, and one whose
// baseline capture failed — none of them is evidence of an edit, so none
// stamps lastEdit, none stales the gate, and each finalizes directly on
// the just-validated tree (three suites, no re-entry). The failed
// collector is the ruling's sharp edge: a probe that errors must not
// re-create the loop through a guaranteed-stale stamp.
func TestApprovalWithoutEditEvidenceFinalizesDirectly(t *testing.T) {
	for _, c := range []struct {
		name          string
		verdictDigest string
		baselineProbe func(pr *digestRecorder)
	}{
		{
			name:          "a matching digest is no edit",
			verdictDigest: "d1",
			baselineProbe: func(pr *digestRecorder) { pr.digest = "d1" },
		},
		{
			name:          "an empty verdict digest is no evidence",
			verdictDigest: "",
			baselineProbe: func(pr *digestRecorder) { pr.digest = "d1" },
		},
		{
			name:          "a failed baseline capture is no evidence",
			verdictDigest: "d2",
			baselineProbe: func(pr *digestRecorder) { pr.stubErr = errors.New("probe down") },
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			env := newTestEnv(t)
			armWedgeFix(t, env)
			env.SetTestTimeout(30 * time.Second)
			// The worktree create stub keeps the run's first activity off
			// the filesystem — the real activity would run git against
			// /repo.
			env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
				Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

			rec := &agentRecorder{env: env}
			rec.record()
			rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{approveWithDigest(c.verdictDigest)}}
			rev.record()
			// The busy-slot backoff gives a wrongly-taken stamp the
			// strictly-later completion it needs to stale the gate: with
			// the stamp correctly withheld the run converges in three
			// suites; with the pre-fix unconditional stamp this same
			// scenario runs five.
			rev.script = []reviewStep{{err: errSlotStub}}

			c.baselineProbe(probeRecorderFor(env))

			_, suiteRec := stubTestPhase(env)
			var finalizeCalls int
			env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
				Run(func(args mock.Arguments) { finalizeCalls++ }).
				Return("daedalus/issue-42-1", nil).Once()
			env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

			env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow error: %v — no edit evidence must finalize, not park", err)
			}
			if len(suiteRec.runs) != 3 {
				t.Fatalf("suite ran %d times, want 3 (no re-entry without edit evidence)", len(suiteRec.runs))
			}
			if finalizeCalls != 1 {
				t.Errorf("finalize ran %d times, want 1", finalizeCalls)
			}
			env.AssertExpectations(t)
		})
	}
}

// TestSuiteFreshnessReentriesParkAtCap pins the backstop cap
// (maxSuiteRevalidations): a reviewer that edits and approves on every
// round — each approval carrying fresh edit evidence against the
// baseline — re-enters the phase again and again, and the fourth
// re-entry parks the run for a maintainer instead of cycling the
// provider budget forever. The park names the loop; park, not fail, is
// the house style for structural non-convergence. The approvals'
// digests alternate, so the watchdog's identical-diff streak stays at
// one throughout — this park is the cap's alone, never the watchdog's.
//
// Arithmetic the counts pin: each busy-slot advance makes that round's
// approval strictly postdate its suite, so every gate approval re-stales
// the gate. Three re-entries complete (each: fresh pass, reopened gate's
// suite, its approving round); the fourth approval stamps, the cap
// refuses the re-entry, and the park's own freshness gate forces one
// more suite execution (the approval's stamp strictly postdates the
// last suite) — ten suites, eight reviewer dispatches (four busy-slot
// attempts plus their approving re-queues), two agent rounds.
func TestSuiteFreshnessReentriesParkAtCap(t *testing.T) {
	env := newTestEnv(t)
	armWedgeFix(t, env)
	env.SetTestTimeout(30 * time.Second)
	// The worktree create stub keeps the run's first activity off the
	// filesystem — the real activity would run git against /repo.
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env}
	rev.record()
	// Four gate rounds, every approval an edit: each pair is the busy-slot
	// attempt (the clock advance) and its approving re-queue. The digests
	// alternate so no consecutive pair is byte-identical — the watchdog
	// streak resets every round, leaving the cap as the park's only arm.
	rev.script = []reviewStep{
		{err: errSlotStub}, {result: approveWithDigest("d2")},
		{err: errSlotStub}, {result: approveWithDigest("d3")},
		{err: errSlotStub}, {result: approveWithDigest("d2")},
		{err: errSlotStub}, {result: approveWithDigest("d3")},
	}

	// Every suite execution re-baselines at d1; the approvals' digests
	// always read as a fresh edit.
	pr := probeRecorderFor(env)
	pr.digest = "d1"

	_, suiteRec := stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Never()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the cap park")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"suite-freshness re-entry loop",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// Ten suites: preflight, the green pass, the four gate rounds' own
	// suites, the three completed re-entries' fresh passes, and the
	// park's own forced freshness run (the last approval stamped the
	// tree past the last suite).
	if len(suiteRec.runs) != 10 {
		t.Fatalf("suite ran %d times, want 10 (preflight, green pass, 4 gate suites, 3 re-entries' passes, the park's freshness run)", len(suiteRec.runs))
	}
	// Eight dispatches: the four busy-slot attempts and their approvals.
	if len(rev.inputs) != 8 {
		t.Errorf("reviewer rounds = %d, want 8 (four attempts plus their approvals)", len(rev.inputs))
	}
	// The cap parked the run; the dev session never grew a fix round —
	// the oscillating reviewer approved every round.
	if len(rec.inputs) != 2 {
		t.Errorf("agent ran %d times, want 2 (implement, the tests opener)", len(rec.inputs))
	}
	env.AssertExpectations(t)
}

// TestIdenticalDiffApprovalsParkAtWatchdog pins the non-convergence
// watchdog (maxIdenticalApprovals): three consecutive approvals over a
// byte-identical diff with no finalize park the run naming the
// convergence — the runtime net that would have parked the wedged live
// run at its third approval instead of cycling until a maintainer killed
// it. The identical digest is no edit evidence (no stamp), but the
// pipeline's gate re-opens on each round's changed-baseline pairing, so
// the watchdog — not the cap — is what must stop this shape: it parks
// inside review() on the third identical approval, before the third
// re-entry.
func TestIdenticalDiffApprovalsParkAtWatchdog(t *testing.T) {
	env := newTestEnv(t)
	armWedgeFix(t, env)
	env.SetTestTimeout(30 * time.Second)
	// The worktree create stub keeps the run's first activity off the
	// filesystem — the real activity would run git against /repo.
	env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
		Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

	rec := &agentRecorder{env: env}
	rec.record()
	rev := &reviewerRecorder{env: env}
	rev.record()
	// Three gate rounds approving over the same d2 diff. (d2 against the
	// d1 baseline reads as edit evidence per round, so each of the first
	// two approvals re-enters the phase — the watchdog's counter is what
	// carries across the re-entries and parks on the third approval.)
	rev.script = []reviewStep{
		{err: errSlotStub}, {result: approveWithDigest("d2")},
		{err: errSlotStub}, {result: approveWithDigest("d2")},
		{err: errSlotStub}, {result: approveWithDigest("d2")},
	}

	pr := probeRecorderFor(env)
	pr.digest = "d1"

	_, suiteRec := stubTestPhase(env)
	env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
		Return("daedalus/issue-42-1", nil).Never()
	env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

	env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("want the watchdog park")
	}
	for _, want := range []string{
		ErrAwaitingMaintainer.Error(),
		"run converged but cannot terminate",
		"3 consecutive approvals over a byte-identical diff",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("park error %q should contain %q", err, want)
		}
	}
	// Eight suites: preflight, the green pass, the two completed
	// re-entries' passes and gates, and the third gate's validation — the
	// park fires inside the third approving review, before its re-entry.
	// The stamp precedes the park inside review() (the d2 approval still
	// reads as edit evidence against the d1 baseline), so the stamp
	// postdates the last suite and the park's own freshness gate forces
	// one more execution.
	if len(suiteRec.runs) != 8 {
		t.Fatalf("suite ran %d times, want 8 (the watchdog parks on the third identical approval, before its re-entry; the park's freshness run follows the approval's stamp)", len(suiteRec.runs))
	}
	if len(rev.inputs) != 6 {
		t.Errorf("reviewer rounds = %d, want 6 (three attempts plus their approvals)", len(rev.inputs))
	}
	if len(rec.inputs) != 2 {
		t.Errorf("agent ran %d times, want 2 (implement, the tests opener)", len(rec.inputs))
	}
	env.AssertExpectations(t)
}

// TestWatchdogResetsOnChangedDigestOrNonApproval pins the watchdog's
// reset faces — the counter is consecutive, like every other streak: a
// changed digest and a non-approval verdict each break it, so neither
// shape parks. Both cases end the run converged: the final approval
// matches the fresh baseline (no stamp, the gate falls through to the
// suite review) and the workflow finalizes.
func TestWatchdogResetsOnChangedDigestOrNonApproval(t *testing.T) {
	for _, c := range []struct {
		name    string
		verdict []activities.ReviewResult
		// stub is the recorder's verdict once the script exhausts — the
		// closing suite review's approval.
		stub        activities.ReviewResult
		wantSuites  int
		wantAgents  int
		wantReviews int
	}{
		{
			// Approvals over d2, then d3, then the baseline d1: the streak
			// never reaches two, the third approval is no edit, and the
			// run converges — preflight, green pass, three gate suites,
			// two re-entries' passes. The stub arms the closing suite
			// review (played after the script, the recorder's repeat).
			name:        "a changed digest breaks the streak",
			verdict:     []activities.ReviewResult{approveWithDigest("d2"), approveWithDigest("d3"), approveWithDigest("d1")},
			stub:        approveWithDigest("d1"),
			wantSuites:  7,
			wantAgents:  2,
			wantReviews: 7, // three attempts + approvals, then the suite review
		},
		{
			// An approval, a changes-requested round (fix round rides the
			// dev session), the approval again, then the baseline match:
			// the non-approval reset the streak, so the repeated d2 never
			// accumulates — the rejections' unconditional stamps re-enter
			// the phase twice, the closing d1 approval matches the fresh
			// baseline (no stamp, no re-entry), and the run converges
			// through the suite review.
			name: "a non-approval breaks the streak",
			verdict: []activities.ReviewResult{
				approveWithDigest("d2"),
				{Approved: false, Comments: "tighten the assertion"},
				approveWithDigest("d2"),
				approveWithDigest("d1"),
			},
			stub:        approveWithDigest("d1"),
			wantSuites:  8,
			wantAgents:  3, // implement, the tests opener, the fix round
			wantReviews: 9, // four gate rounds (8 dispatches: slot+approve pairs), then the suite review — the closing approval pays its own gate round because no re-entry followed it
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			env := newTestEnv(t)
			armWedgeFix(t, env)
			env.SetTestTimeout(30 * time.Second)
			// The worktree create stub keeps the run's first activity off
			// the filesystem — the real activity would run git against
			// /repo.
			env.OnActivity(activities.CreateWorktreeActivity, mock.Anything, mock.Anything).
				Return(activities.WorktreeOutput{WorktreePath: "/wt/issue-42"}, nil)

			rec := &agentRecorder{env: env}
			rec.record()
			rev := &reviewerRecorder{env: env, stub: []activities.ReviewResult{c.stub}}
			rev.record()
			script := make([]reviewStep, 0, 2*len(c.verdict))
			for _, v := range c.verdict {
				script = append(script, reviewStep{err: errSlotStub}, reviewStep{result: v})
			}
			rev.script = script

			pr := probeRecorderFor(env)
			pr.digest = "d1"

			_, suiteRec := stubTestPhase(env)
			var finalizeCalls int
			env.OnActivity(activities.FinalizeWorktreeActivity, mock.Anything, mock.Anything).
				Run(func(args mock.Arguments) { finalizeCalls++ }).
				Return("daedalus/issue-42-1", nil).Once()
			env.OnActivity(activities.CleanupWorktreeActivity, mock.Anything, mock.Anything).Return(nil).Once()

			env.ExecuteWorkflow(FeatureDevWorkflow, baseInput())
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow error: %v — a reset streak must converge, not park", err)
			}
			if len(suiteRec.runs) != c.wantSuites {
				t.Fatalf("suite ran %d times, want %d", len(suiteRec.runs), c.wantSuites)
			}
			if len(rec.inputs) != c.wantAgents {
				t.Errorf("agent ran %d times, want %d", len(rec.inputs), c.wantAgents)
			}
			if len(rev.inputs) != c.wantReviews {
				t.Errorf("reviewer rounds = %d, want %d", len(rev.inputs), c.wantReviews)
			}
			if finalizeCalls != 1 {
				t.Errorf("finalize ran %d times, want 1", finalizeCalls)
			}
			env.AssertExpectations(t)
		})
	}
}
