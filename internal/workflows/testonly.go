package workflows

import (
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/ozzono/daedalus/internal/activities"
	"github.com/ozzono/daedalus/internal/template"
)

// TestOnlyWorkflow drives a test-improvement run: the agent modifies test
// files only, the native suite gates every round, and a test reviewer
// approves the suite. The phase opens with an entry classification — a
// read-only RoleTriage round the first failed suite routes through before
// the tester loop begins (rebuild back to dev, or the tester's
// move-forward-green directives); after entry the loop is ungated. A
// reviewer REBUILD — a finding the test-only agent
// cannot apply because the fix is an implementation change — spends a
// capped rebuild round: a dev-role agent run on the finding, the flow's
// one dev-code path, its result gated by the code reviewer before the
// test loop resumes. AllowedPaths is solely the finalize scope check's
// policy — nothing reads it mid-round, so the tester's fencing is
// prompt-level — and one rebuild lifts the check for the rest of the
// run: the approved implementation change rides the working tree, and
// that wholesale lift is the price of the rebuild path. Only a spent
// cap parks the run for the maintainer. Suite executions
// record Go statement coverage, and the reviewer sees the delta across
// rounds.
func TestOnlyWorkflow(ctx workflow.Context, input PipelineInput) (string, error) {
	run, cleanup, err := startRun(ctx, input)
	if err != nil {
		return "", err
	}
	defer cleanup()
	run.cover = true
	if err := run.createWorktree(); err != nil {
		return "", err
	}
	if _, err := run.preFlightGate(); err != nil {
		return "", err
	}

	// The run starts directly in the test loop — the same
	// tests ↔ test-review cycle as feature-dev phase 2, lifted out as a
	// whole workflow. A continued run opens on the aborted attempt's
	// preserved work.
	var initialPrompt string
	if input.BaseBranch != "" {
		initialPrompt, err = template.Continue(input.Prompt, input.PriorFeedback)
	} else {
		initialPrompt, err = template.TestsForTask(input.Prompt, bugDir())
	}
	if err != nil {
		return "", fmt.Errorf("build tests prompt: %w", err)
	}
	testerReply, err := run.runAgent(initialPrompt, "tests", activities.RoleTest, &run.testSession)
	if err != nil {
		return "", fmt.Errorf("initial agent run: %w", err)
	}

	// lastCoverage is the previous round's recorded coverage, so the
	// reviewer sees the delta, not just the level.
	lastCoverage := ""
	// The entry classification arms here: the first failed suite routes
	// through the classification round before the tester loop begins, and
	// every rebuild restart re-arms it — a fresh classification
	// conversation per entry, no verdict surviving a dev-loop restart.
	// After entry the loop is ungated.
	run.triageArmed = true
	run.triageSession = ""
	for {
		command, err := run.resolveTestCommand()
		if err != nil {
			return "", err
		}
		result, err := run.runSuite(command)
		if err != nil {
			return "", err
		}
		logs := coverageLogs(result.Coverage, lastCoverage) + result.Logs
		if result.Coverage != "" {
			lastCoverage = result.Coverage
		}
		if result.Passed {
			run.consecutiveRedRounds = 0
			// A rebuild writes application code: its implementation review
			// gates on the suite-validated tree — after the green suite
			// above, never before it. The gate's fix rounds move the tree,
			// so a stale suite re-enters the loop: green revalidation
			// before the suite reviewer is consulted.
			if run.testRebuilds > 0 {
				if err := run.codeReviewLoop(false); err != nil {
					return "", err
				}
				if run.suiteGate && run.suiteStale() {
					continue
				}
			}
			// Green suite: existing review path verbatim.
			// coverageLogs accumulate on every suite run, red included.
			verdict, err := run.review(reviewOpts{focus: "the test suite", testLogs: logs, testsInScope: true, agentReply: testerReply.Text, role: activities.RoleTestReview, session: &run.testReviewSession})
			if err != nil {
				return "", fmt.Errorf("test review: %w", err)
			}
			if verdict.NeedsMaintainer {
				run.logger.Info("Test review halted the run for maintainer input")
				return "", run.park(fmt.Sprintf("test review halted the run — the task cannot be completed as stated: %s",
					verdict.Comments))
			}
			if verdict.Rebuild {
				reply, restart, rerr := run.rebuildRound(verdict.Comments)
				if !restart {
					return "", rerr
				}
				testerReply = reply
				continue
			}
			if result.Passed && verdict.Approved {
				run.logger.Info("Tests pass and test review approved")
				if run.testRebuilds > 0 {
					run.input.AllowedPaths = nil
				}
				if err := run.checkWriteScope(); err != nil {
					return "", err
				}
				return run.finalize()
			}
			testFix := testFixPrompt(result, verdict)
			if g := run.drainGuidance(); g != "" {
				run.logger.Info("Operator guidance received, folding into fix prompt")
				testFix = g + "\n\n" + testFix
			}
			fixResult, err := run.runAgent(testFix, "tests-fix", activities.RoleTest, &run.testSession)
			if err != nil {
				return "", fmt.Errorf("test-fix agent run: %w", err)
			}
			testerReply = fixResult
		} else {
			// Red suite. The entry gate first: the first failed suite of an
			// armed entry routes through the classification round
			// (RoleTriage) before the tester loop runs — REBUILD restarts
			// the dev loop and re-arms the gate, CHANGES_REQUESTED rides
			// the tester's next fix round as its directives (the
			// allowed-to-fail / move-forward-green set), and anything else
			// parks for the maintainer rather than guess. A timed-out
			// suite produced no failure inventory to classify. After
			// entry: skip reviewer, logs-only fix round — the loop is
			// ungated, every subsequent red goes straight to the tester.
			if run.triageArmed && !result.TimedOut {
				run.triageArmed = false
				verdict, err := run.review(reviewOpts{
					focus:      run.taskFocus("the test-phase entry classification"),
					testLogs:   logs,
					agentReply: testerReply.Text,
					role:       activities.RoleTriage,
					session:    &run.triageSession,
					baseline:   run.baselineFace,
					triage:     true,
				})
				if err != nil {
					return "", fmt.Errorf("test-phase entry classification: %w", err)
				}
				if verdict.NeedsMaintainer {
					run.logger.Info("Test-phase entry classification halted the run for maintainer input")
					return "", run.park(fmt.Sprintf("test-phase entry classification halted the run — the task cannot be completed as stated: %s",
						verdict.Comments))
				}
				if verdict.Approved || verdict.NoVerdict {
					what := "emitted no verdict"
					if verdict.Approved {
						what = "approved a red suite"
					}
					run.logger.Info("Test-phase entry classification was inconclusive; parking the run")
					return "", run.park(fmt.Sprintf("test-phase entry classification was inconclusive — the classifier %s on a red suite, and an unrouted red may not proceed; a maintainer must arbitrate: %s%s",
						what, verdict.Comments, verdictNote(verdict)))
				}
				if verdict.Rebuild {
					reply, restart, rerr := run.rebuildRound(verdict.Comments)
					if !restart {
						return "", rerr
					}
					testerReply = reply
					continue
				}
				// Changes-requested: the classification's move-forward-green
				// directives ride the tester's fix round; the gate stays
				// disarmed.
				testFix := testFixPrompt(result, verdict)
				if g := run.drainGuidance(); g != "" {
					run.logger.Info("Operator guidance received, folding into fix prompt")
					testFix = g + "\n\n" + testFix
				}
				fixResult, err := run.runAgent(testFix, "tests-fix", activities.RoleTest, &run.testSession)
				if err != nil {
					return "", fmt.Errorf("test-fix agent run: %w", err)
				}
				testerReply = fixResult
				continue
			}

			run.consecutiveRedRounds++
			if run.consecutiveRedRounds >= maxConsecutiveRedRounds {
				return "", run.park(fmt.Sprintf("test phase exceeded %d consecutive red rounds; last failure inventory: %s",
					maxConsecutiveRedRounds, result.Logs))
			}

			testFix := testFixPrompt(result, activities.ReviewResult{})
			if g := run.drainGuidance(); g != "" {
				run.logger.Info("Operator guidance received, folding into fix prompt")
				testFix = g + "\n\n" + testFix
			}
			fixResult, err := run.runAgent(testFix, "tests-fix", activities.RoleTest, &run.testSession)
			if err != nil {
				return "", fmt.Errorf("test-fix agent run: %w", err)
			}
			testerReply = fixResult
		}
	}
}

// coverageLogs prefixes the suite logs with this round's recorded coverage
// and the delta against the previous round; empty when no coverage was
// computable.
func coverageLogs(coverage, lastCoverage string) string {
	if coverage == "" {
		return ""
	}
	note := "GO STATEMENT COVERAGE THIS ROUND: " + coverage + "%"
	if lastCoverage != "" {
		note += " (previous round: " + lastCoverage + "%)"
	}
	return note + "\n\n"
}
