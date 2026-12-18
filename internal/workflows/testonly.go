package workflows

import (
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/ozzono/daedalus/internal/activities"
	"github.com/ozzono/daedalus/internal/template"
)

// TestOnlyWorkflow drives a test-improvement run: the agent modifies test
// files only, the native suite gates every round, and a test reviewer
// approves the suite. There is no entry classification — triage is a
// post-dev review, and this flow has no dev phase of its own — so every
// red suite goes straight to the tester fix round, bounded by
// maxConsecutiveRedRounds. A reviewer REBUILD — a finding the test-only agent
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
		initialPrompt, err = template.Continue(input.Prompt, input.PriorFeedback, bugDir())
	} else {
		initialPrompt, err = template.TestsForTask(input.Prompt, bugDir())
	}
	if err != nil {
		return "", fmt.Errorf("build tests prompt: %w", err)
	}
	testerReply, err := run.runAgent(initialPrompt, "tests", activities.RoleTest, &run.testSession, run.runAgentSelfTest())
	if err != nil {
		return "", fmt.Errorf("initial agent run: %w", err)
	}

	// lastCoverage is the previous round's recorded coverage, so the
	// reviewer sees the delta, not just the level.
	lastCoverage := ""
	for {
		command, err := run.resolveTestCommand()
		// The self-run arm (2026-12-16 ruling): the resolved composition
		// feeds the tester's next round and the test reviewer's next look
		// (both execute the suite themselves inside their activities); a
		// resolution error leaves the previous arm standing, so the arm
		// never regresses to no-suite from a discovery failure.
		if err == nil {
			run.selfTestArm(true, command)
		}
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
					if err := run.suiteRevalidate(); err != nil {
						return "", err
					}
					continue
				}
			}
			// Green suite: existing review path verbatim.
			// coverageLogs accumulate on every suite run, red included.
			verdict, err := run.review(reviewOpts{focus: run.taskFocus("the test suite"), testLogs: logs, testsInScope: true, agentReply: testerReply.Text, role: activities.RoleTestReview, session: &run.testReviewSession})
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
			fixResult, err := run.runAgent(testFix, "tests-fix", activities.RoleTest, &run.testSession, run.runAgentSelfTest())
			if err != nil {
				return "", fmt.Errorf("test-fix agent run: %w", err)
			}
			testerReply = fixResult
		} else {
			// Red suite — no entry-classification round. Falls straight
			// to the consecutive-red cap and the plain tester fix round.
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
			fixResult, err := run.runAgent(testFix, "tests-fix", activities.RoleTest, &run.testSession, run.runAgentSelfTest())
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
