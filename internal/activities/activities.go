// Package activities implements the Temporal activities that make up a
// Daedalus pipeline: worktree lifecycle, jailed agent and reviewer runs, and
// tests. The domain logic behind the adapters lives in its own files:
// worktree.go (worktree lifecycle), jailed.go (jailed-agent process
// execution), agentstream.go (agent-stream parsing), and tests.go (native
// test suites).
package activities

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/template"
)

// Provider settings (API keys, base URLs, models) reach the jailed agent
// through the worker's environment, exported from config.yaml at startup
// when set there — never through workflow history or activity inputs (both
// would persist them in Temporal events). Nothing here requires them: an
// unset setting simply falls back to whatever the worker inherited.

// AgentRunInput describes a single jailed agent invocation.
type AgentRunInput struct {
	WorktreePath string
	Prompt       string
	// Agent, set by `run -cli/--cli`, overrides the worker's agent for this
	// run; empty falls back to DAEDALUS_AGENT (see jailedAgentCLI).
	Agent string
	// SessionID, when set, resumes the agent's previous conversation for
	// this worktree (claude -p --resume, pi --session, opencode run -s,
	// codex exec resume) instead of starting
	// cold — the round inherits the prior context and its warm provider
	// prompt cache. Empty starts a fresh session; agents without an
	// id-addressable session (aider) ignores it.
	SessionID string
	// Role scopes the recorded-session fallback to one of the run's
	// chained conversations (RoleDev, RolePlanner, RoleTest,
	// RoleDevReview, RoleTestReview, RoleFinalReview, RoleTriage): when
	// SessionID is empty on a genuine retry
	// (RetryAttempt) — the continuation of a round whose earlier attempt
	// was killed at its ceiling — the round resumes the conversation the
	// session watcher recorded for this role, if any. Empty role (one-shot
	// callers) skips the fallback.
	Role SessionRole
	// Folders are the run's granted host folders (PipelineInput.Folders,
	// resolved to absolute paths at submit): each is mounted read-write into
	// this round's jail under <worktree>/.daedalus-folders/<basename>
	// (FolderMounts), and a fresh conversation's prompt is told where each
	// landed. In-repo grants were split out at submit (they extend the
	// flow's write scope instead of mounting), so everything arriving here
	// is mounted. Empty — no grants, or a run whose input predates the field —
	// mounts nothing, replay-safe like every other input field. Reviewer
	// rounds carry no grants by design: grants serve the working agent's
	// task (bookkeeping), not the review.
	Folders []string
	// FreshRetry marks the retry after a round died on a provider api error
	// (the workflow's quota-heartbeat retry): the attempt being retried ran
	// inside this role's conversation, whose accumulated projection is the
	// overload the retry must not re-enter. A pi round answers it by
	// starting a NEW session — no resume, and the recorded-session fallback
	// below is skipped too, since the conversation it would resolve is the
	// dead one — seeded by the round prompt plus piFreshSessionHandoff.
	// Every other agent ignores the flag and keeps today's resume behavior,
	// and a round that did not die exhausted never sets it, so healthy
	// phase continues keep resuming as before.
	FreshRetry bool
	// RetryAttempt marks this execution as the workflow's retry of an
	// earlier attempt of the same round — the continuation after a ceiling
	// kill, the fresh-session fallback, an exhaustion heartbeat retry —
	// set only once an attempt actually launched (a slot-busy requeue
	// never launched anything and keeps it false). It licenses the
	// recorded-session fallback: the retry whose SessionID is empty resumes
	// the conversation the killed attempt recorded, continuing its progress
	// instead of restarting from zero. A first attempt never sets it, so a
	// fresh round can never inherit another phase's conversation — the
	// same-run same-role leak where the slim parse round (RoleDev like
	// every coding round) opened on an earlier phase's recorded
	// conversation. recordedSession's
	// doc has always scoped the fallback to retries; this flag is the
	// workflow-side license that makes the code match (the activity-level
	// Attempt counter cannot: every agent-round schedule carries a
	// single-attempt retry policy, so the counter never leaves 1).
	RetryAttempt bool
	// ExtraArgs are per-round argv flags appended behind the headless set
	// of the resolved CLI when that CLI is hands (runJailedRoundFolders —
	// the resolved agent is known there, DAEDALUS_AGENT included). Any
	// other CLI drops them: the flags are hands's own (`--skip-tool-check`),
	// and an unknown flag would fail the round at launch. Resumed rounds
	// never carry them — the precomposed `hands resume` argv is a different
	// flag surface, so a resume keeps its existing composition byte for
	// byte. ExtraArgs are per-activity and set by the flow that needs them;
	// the default zero value means no extra flags.
	ExtraArgs []string
	// SelfTestCmd, when set, arms the round's own scoped suite self-run
	// (runSelfTest, executed inside this activity before the agent
	// launches): the run rides the prompt verbatim so the round sees its
	// own suite execution and can report it — the tester-dev's half of the
	// 2026-12-16 self-run ruling (the reviewer's half rides ReviewInput).
	// The workflow passes the gate-resolved composition; a command it
	// cannot verify degrades inside the activity to the declared skip
	// (tests-present face named in the appendix), never to a fabricated
	// run. Empty keeps the round prompt appendix out entirely — the
	// replay-safe zero value.
	SelfTestCmd string
}

// AgentRunResult carries the agent's visible text and chain of thought into
// Temporal history, complete — no truncation anywhere in the app; the UI and
// `temporal workflow show` expose both per round without reading worker logs.
type AgentRunResult struct {
	Text     string
	Thinking string
	// SessionID identifies the agent conversation the round ran in, so the
	// next round can resume it (see AgentRunInput.SessionID). Empty when the
	// agent does not report one.
	SessionID string
	// Usage is the round's raw provider metrics (see Usage).
	Usage Usage
}

// ReviewInput describes a review request for the current state of the
// worktree. Focus says what is being reviewed (e.g. "the implementation",
// "the test suite"); TestLogs optionally carries the latest test output for
// the reviewer to consider.
type ReviewInput struct {
	WorktreePath string
	Focus        string
	TestLogs     string
	// TestsInScope tells the reviewer prompt whether tests are part of
	// this review: false in phase 1 (code review — coverage is a later
	// phase's concern), true in phase 2 (the test-suite review, the only
	// phase carrying the REBUILD verdict).
	TestsInScope bool
	// ReproInScope marks the bug-fix framing: the diff's own tests are
	// part of the deliverable, and the reviewer must judge whether the
	// repro actually captures the reported bug — something the
	// repro-first gate cannot. Takes precedence over TestsInScope; no
	// REBUILD verdict exists in this framing.
	ReproInScope bool
	// AgentReply, when set, quotes an agent's latest reply for its
	// reviewer. The test agent's reply reaches the test reviewer: the
	// agent may report that the fix the work needs is an implementation
	// change its test-only scope forbids — the claim the reviewer weighs
	// (and may act on with a Rebuild verdict) or rejects. The
	// implementing agent's reply reaches every implementation review: a
	// skip the round declared travels with it, so the reviewer weighs the
	// declaration instead of discovering the skip — or, worse, never
	// seeing it in a diff that carries no lines of it.
	AgentReply string
	// Agent, set by `run -cli/--cli`, overrides the worker's agent for
	// this run; empty falls back to DAEDALUS_AGENT (see jailedAgentCLI).
	Agent string
	// SessionID, when set, resumes the reviewer's previous conversation
	// (claude -p --resume, pi --session, opencode run -s, codex exec
	// resume) so a re-review verifies its
	// earlier findings with the prior context and warm prompt cache
	// instead of starting cold. Each reviewer role (code review, test
	// review) chains its own session; empty starts a fresh one. Agents
	// without an id-addressable session (aider) ignores it.
	SessionID string
	// Role scopes the recorded-session fallback to one of the run's chained
	// conversations (RoleDev, RoleTest, RoleDevReview, RoleTestReview,
	// RoleFinalReview, RoleTriage), exactly like AgentRunInput.Role: when
	// SessionID is empty, the round resumes the conversation the session
	// watcher recorded for this role, if any — triage rounds excepted,
	// which always start fresh (their prompt is self-contained, and no
	// classification conversation survives the dev-loop restart that
	// re-armed their gate). The role also selects the round's
	// provider staging (reviewerEnv: the reviewer chain, with the
	// final_reviewer fields winning on RoleFinalReview) and the wire-level
	// thinking knob (wireThinkingEnv). Empty role skips the fallback.
	Role SessionRole
	// TaskTouchesJail marks a task whose own text names .ai-jail
	// (submit-time derivation — template.TaskTouchesJail on the run's
	// prompt, never the diff). Only the phase-1 implementation code
	// review passes it true: the reviewer prompt then audits .ai-jail
	// (with the spec content relayed) instead of blanket-ignoring it.
	TaskTouchesJail bool
	// AcceptanceCriteria, when set, marks the slim flow's atomic
	// sub-task review: the reviewer prompt frames the diff as one
	// sub-task of a larger plan and judges it against exactly these
	// criteria instead of the whole-task lens. Empty keeps the ordinary
	// whole-change review prompt.
	AcceptanceCriteria []string
	// SkillEntry is one review_skill_list entry for a skill-review round:
	// "/name" resolves to a skill file at round time (the worktree's
	// .claude/skills first — the project wins — then the worker's
	// ~/.claude/skills), any other entry is hand-written prompt text
	// passed through verbatim. The resolved instructions render into the
	// reviewer prompt under a fixed preamble restating the verdict
	// protocol (template.Skill); empty keeps the round an ordinary
	// default review.
	SkillEntry string
	// FreshReview marks the slim flow's context isolation: the reviewer
	// starts a brand-new conversation every round — no session resume and
	// no recorded-session fallback, ever. Everything else about the role
	// is unchanged: the reviewer endpoint (reviewerEnv), the pi
	// edit-guardrail exclusion, and session tracking all key on Role and
	// behave exactly like a flagship review's.
	FreshReview bool
	// ClaimReview marks the test-only hand-off confirmation: the diff is
	// empty by design (the implementing session reports no implementation
	// change is needed) and the review verifies that claim against the
	// repository. The reviewer prompt swaps the NO-DIFF paragraph — which
	// reads emptiness as a collection failure — for the claim-verification
	// contract (template.Claim); without it every hand-off confirmation
	// would park the run as a failed collection.
	ClaimReview bool
	// PlanReview marks the slim flow's plan-review round: the review
	// target is the plan carried in Focus (task plus plan text), written
	// before any implementation exists, so the diff is empty by the
	// pipeline's phase order. The reviewer prompt swaps the NO-DIFF
	// paragraph — which would route every plan round to NEEDS_MAINTAINER —
	// for the plan-verification contract (template.Plan), stating the
	// phase's own rule: judge the plan, write no code. Without it the
	// stock contract reads the empty diff as a failed collection.
	PlanReview bool
	// BaseHead is the sha the worktree's branch started from, recorded at
	// creation (WorktreeOutput.BaseHead). It is the empty-diff detector's
	// anchor: a review whose collected diff is empty is blind — never
	// merely idle — when HEAD has moved past this base, because the work
	// then lives in commits `git diff HEAD` cannot see (agent-committed
	// work despite the ban, or a preservation commit the worktree was
	// created on top of; record: bugs/bug-index.md's
	// stagediff-committed-work-empty-review-diff trail). Empty — a run
	// whose worktree predates the field, an unborn HEAD, or a replay on an
	// old worker — disables the detector: degrade to the ordinary review,
	// never a false halt.
	BaseHead string
	// BaseDeliverableAnchor is the deliverable base recorded at worktree
	// creation (WorktreeOutput.BaseDeliverableAnchor): the merge-base of
	// the run's branch against the repository's base branch tip — the
	// point a continued run's branch diverged from, carrying the aborted
	// attempt's preserved commits. When the round's collected diff
	// against HEAD is empty, collection falls back to the whole-branch
	// diff `anchor...HEAD` (with the provenance label), so a deliverable
	// held wholly in commits reaches the reviewer prompt instead of a
	// NEEDS_MAINTAINER over an empty diff; when that branch diff is also
	// empty the collection errors (ErrUncollectableDiff) and the workflow
	// parks before spending a reviewer round. Empty — unrecorded, the
	// fresh-run shape (the branch starts at repo HEAD, so the base IS
	// BaseHead and the fallback would only ever re-read the empty diff)
	// and legacy/pre-field worktrees alike — disables the fallback: the
	// ordinary collection and the blind detector keep their pre-field
	// behavior. Claim and plan reviews never receive it: their empty diff
	// is the design.
	BaseDeliverableAnchor string
	// FreshRetry marks the retry after a review round died on a provider
	// api error (the workflow's quota-heartbeat retry). Claude and pi
	// reviewer rounds start a NEW session — the review prompt is
	// self-contained (focus, diff, and logs ride in it), so no hand-off
	// seed is needed; the fresh session re-derives the review from the
	// prompt. Other agents ignore the flag.
	FreshRetry bool
	// Triage marks the test-phase entry classification: instead of the
	// review prompt, the round renders the triage prompt (template.Triage)
	// — the failing suite output, the change's diff, and the handoff in,
	// one routing verdict out (REBUILD / CHANGES_REQUESTED /
	// NEEDS_MAINTAINER; APPROVED does not exist in this framing). The
	// round is read-only by contract and runs as RoleTriage: the same
	// reviewer machinery (session tracking, verdict parsing, provider
	// chain staging) with its own conversation and role — a conversation
	// that is never resumed (see Role): every classification starts
	// fresh.
	Triage bool
	// Baseline is the preflight gate's suite face ("green" or "red"),
	// threaded to the triage prompt as the regressive/additive anchor's
	// baseline evidence. Empty — never run, a validated-baseline skip, or
	// a timed-out baseline — means unavailable, and the prompt's baseline
	// section drops out.
	Baseline string
	// SelfTest arms the test-review round's scoped suite self-run: the
	// activity executes the worktree's tests itself (SelfTestCmd, the
	// gate-resolved composition, first; the native tooling when the gate
	// resolver found nothing) and renders the result into the prompt as
	// the evidence the verdict cites. Nil — a non test-review round, a
	// self-run that errored, or a run predating the field — drops the
	// section entirely.
	SelfTest    *SelfTestResult
	SelfTestCmd string
}

// ReviewResult is a reviewer verdict. Comments holds everything the reviewer
// wrote above its verdict line, to be fed back to the implementing agent.
// NeedsMaintainer marks the third verdict, NEEDS_MAINTAINER: the task as
// stated cannot be completed by editing files in this worktree, so the
// workflow parks the run for a maintainer restart instead of requesting
// changes the agent can never satisfy.
type ReviewResult struct {
	Approved        bool
	NeedsMaintainer bool
	// Rebuild marks the fourth verdict, REBUILD (test review only): the
	// change the work needs is an implementation change rather than a test
	// change — outside the test phase's edit scope. The workflow routes the
	// finding back through the implementation ↔ code-review cycle and
	// resumes the test phase once it approves again.
	Rebuild bool
	// Comments holds everything the reviewer wrote above its verdict line,
	// to be fed back to the implementing agent.
	Comments string
	// Thinking carries the reviewer's native chain of thought (the same
	// structured capture the implementing rounds get: claude result
	// JSON, pi's json stream) — weak-model review failures (marker
	// misses, hallucinated locations) become explicable in
	// `daedalus log -cot` only if the thinking reaches history, so it is
	// captured always, never flag-gated. Empty for plain-text reviewers
	// and rounds predating the field (those fall back to the inline
	// fenced CoT at render time).
	Thinking string
	// NoVerdict marks a marker-less exit: the reviewer's output carried no
	// verdict line at all. The pipeline still treats such a round as
	// CHANGES_REQUESTED (the standing contract for a malformed-but-real
	// review), but the workflow also counts it against a strike budget —
	// three in a row park the run, because a reviewer that never emits any
	// verdict is failing infrastructure (e.g. pi folding every provider
	// request at its request timeout), not requesting changes, and the
	// equivalence otherwise converts the failure into an unbounded loop.
	NoVerdict bool
	// LikelyVerdict and LikelyConfidence carry the decision-model repair
	// layer's annotation for a marker-less round: the classify-only pass
	// (repairReviewVerdict) reads the review and names the verdict the
	// reviewer most likely intended, with its confidence. Zero when the
	// round carried a parseable marker or the repair did not produce a
	// classification (unconfigured endpoint, or any fail-open outcome) —
	// the annotation exists only when the classifier answered. It never
	// routes: only a high-confidence APPROVED promotes the round (Approved,
	// set by the repair itself, since approval is the terminal no-action
	// outcome); a most-likely NEEDS_MAINTAINER or REBUILD is rendered into
	// fix prompts and park records and triggers no lifecycle action.
	LikelyVerdict string
	// See LikelyVerdict.
	LikelyConfidence float64
	// RepairState names why a marker-less round carries no classification:
	// "off" — the repair layer was not armed at this worker's boot
	// (verdict_repair absent from the config, or overridden unset by the
	// dash's Decision API entry), so no classifier ran; "failed" — armed,
	// but the classify produced no classification (unreachable, timed out,
	// malformed, or budget-starved). Empty when the round parsed a marker
	// before the repair call, and when the repair classified (LikelyVerdict
	// carries the outcome). Observability only — it never routes; the
	// repair's per-outcome logging is unchanged.
	RepairState string
	// DiffDigest is the sha256 of the review diff this round collected,
	// gathered exactly as stagedDiff gathers it (intent-to-add staging,
	// `git diff HEAD`, index restored) so the workflow can compare one
	// review round's diff against another's. It feeds the unchanged-diff
	// swift-review path and the strike reforms (an unchanged worktree
	// counts no verdictless strike): identical digests mean the reviewer
	// would be re-reading byte-identical input. Empty on rounds that
	// predate the field.
	DiffDigest string
	// SessionID identifies the reviewer conversation the round ran in, so
	// the next round of the same review role can resume it (see
	// ReviewInput.SessionID). Empty when the agent reports none.
	SessionID string
	// Usage is the round's raw provider metrics (see Usage).
	Usage Usage
}

// selfTestPromptAppendix renders a self-run result into the tester round's
// prompt: the run's face (command, exit verdict, bounded output, task-log
// path) or the skip's exact cause — including the dead-testing finding the
// round must carry into its reply. The gated tester acts on what this text
// says, so the faces are spelled out, not just recorded.
func selfTestPromptAppendix(st SelfTestResult) string {
	if st == (SelfTestResult{}) {
		// The zero result — no command, no skip face, nothing ran — has no
		// face to report; the appendix stays out entirely (the change's own
		// pin: a zero SelfTestResult renders an empty appendix).
		return ""
	}
	var b strings.Builder
	b.WriteString("\n\n---\nDaedalus test self-run (this round's own suite execution, completed before you launched):\n")
	if st.Skipped {
		b.WriteString("Nothing ran: " + st.SkippedReason + "\n")
		if st.TestsPresent {
			b.WriteString("This is a finding you must carry into your reply: tests exist in this tree and your round executed none of them — name the files and the reason nothing ran, so the reviewer can raise the dead-testing verdict.\n")
		} else {
			b.WriteString("The tree genuinely carries no tests — say so explicitly in your reply; never report an unrun suite as if it had run.\n")
		}
		return b.String()
	}
	verdict := "FAIL"
	if st.Passed {
		verdict = "PASS"
	}
	fmt.Fprintf(&b, "Command: %s (resolved from %s) — exit verdict: %s\n", st.Command, st.Discovery, verdict)
	if st.DumpPath != "" {
		fmt.Fprintf(&b, "Complete output: %s\n", st.DumpPath)
	} else if st.LogPath != "" {
		fmt.Fprintf(&b, "Complete output: %s\n", st.LogPath)
	}
	b.WriteString("Output:\n" + st.Output + "\n")
	return b.String()
}

// postTurnSuiteSteer renders the post-turn suite gate's failure face into
// the relaunch prompt: the suite ran after the agent's turn — its own
// edits included — and went red. The face names the command, the verdict,
// and the complete-output path, and restates the delivery contract: fix
// the failures and deliver again under the original task's delivery
// contract. This is the round's one steered re-turn; a second red
// delivers with the output attached, the external gate and ceiling
// governing as before.
func postTurnSuiteSteer(st SelfTestResult) string {
	var b strings.Builder
	b.WriteString("\n\n---\nDaedalus post-turn suite gate: your turn completed, but the worktree's test suite failed when re-run afterward (the round's own edits included). Fix the failures and deliver again under the original task's delivery contract — this is the round's one steered re-turn; a second red delivery carries the failure as-is.\n")
	fmt.Fprintf(&b, "Command: %s (resolved from %s) — exit verdict: FAIL\n", st.Command, st.Discovery)
	if st.DumpPath != "" {
		fmt.Fprintf(&b, "Complete output: %s\n", st.DumpPath)
	} else if st.LogPath != "" {
		fmt.Fprintf(&b, "Complete output: %s\n", st.LogPath)
	}
	b.WriteString("Output:\n" + st.Output + "\n")
	return b.String()
}

// RunJailedClaudeActivity is the jailed agent round under its pre-rename
// type name — a distinct wrapper function, never an alias registration of
// the renamed one. The SDK rewrites dispatch names through a map keyed on
// the registered function's own name, and by-name schedules ride the same
// rewrite: aliasing RunJailedAgentActivity would put the legacy spelling
// on the wire whatever the rename gate schedules. Keying the rewrite on
// this wrapper's own name leaves the gate's decision verbatim, and the
// histories that permanently hold the legacy spelling — pre-rename, and
// the rename-era marker histories recorded while the dispatch rewrite was
// live — replay through this wrapper: the same implementation, the legacy
// wire spelling their recorded schedules carry.
func RunJailedClaudeActivity(ctx context.Context, input AgentRunInput) (AgentRunResult, error) {
	return RunJailedAgentActivity(ctx, input)
}

// RunJailedAgentActivity runs the jailed agent (claude, opencode, pi,
// codex, hands, or aider, per config) inside an ai-jail sandbox rooted at
// the worktree. claude runs with json output so its visible text comes
// back structured and lands complete in the activity result (serialized
// into Temporal history, visible in the UI per round); pi's --mode json emits pi's own event schema, read by
// its own parser branch (thinking, session id, and usage all captured);
// hands's --format json emits hands's own typed event protocol (same
// parser family); opencode's, codex's, and aider's plain output is taken
// as-is (no thinking, session, or usage). stream-json (which also carries
// the chain of thought via --verbose) is blocked for claude for now:
// ai-jail's flag guard rejects --verbose after the command by prefix
// match, even behind --.
func RunJailedAgentActivity(ctx context.Context, input AgentRunInput) (AgentRunResult, error) {
	// Post-round bug mirror (bug_filing.mirror): on every exit path — a
	// round cut off at its ceiling may already have filed files, and its
	// worktree dies with the run's cleanup all the same. With the mirror
	// bind-mounted into the round's jail this is a no-op (the writes
	// already landed host-side; see mirrorToHost's SameFile guard); it
	// stays for the unmounted fallback shape.
	defer mirrorToHost(ctx, input.WorktreePath,
		os.Getenv(config.BugDirEnv), os.Getenv(config.BugMirrorEnv))
	agent, _, agentArgs, err := jailedAgentCLI(input.Agent)
	if err != nil {
		return AgentRunResult{}, err
	}
	// A session id from a previous round resumes that conversation instead
	// of starting cold — the round inherits the prior context and the
	// provider's warm prompt cache for it. claude (--resume), pi
	// (--session), opencode (-s), and codex (exec resume) support resume;
	// aider has no id-addressable session and ignores the field.
	//
	// With no workflow-provided id on a genuine retry — the continuation
	// after a round cut off at its ceiling, which never produced a result
	// carrying one (RetryAttempt) — the round resumes the conversation
	// recorded from the killed attempt's transcript, so the retry continues
	// its progress instead of restarting from zero. A first attempt never
	// resumes: the record it would resolve is another phase's conversation
	// whenever the run already ran this role — the live leak where the slim
	// parse round (RoleDev like the planner, in the same worktree) opened
	// on the planner's whole exploration, growing the parse prompt attempt
	// over attempt. recordedSession's doc has always scoped the fallback to
	// retries; the flag is what makes the code match.
	_, canResume := agentResumeFlag(agent)
	resume := input.SessionID
	fresh := false
	// An api-error retry of a pi round starts a NEW session: the attempt
	// being retried died on a provider api error inside this role's
	// conversation, whose phase-stacked projection is the very overload the
	// retry must escape (prompt grown past the window's safe band — clamped
	// one-token replies, re-delivered tool calls, host memory pressure).
	// The recorded-session fallback below would resolve exactly that dead
	// conversation, so the fresh branch takes precedence over it. Non-pi
	// agents and non-retry rounds keep today's resume behavior untouched.
	if input.FreshRetry && agent == "pi" {
		resume = ""
		fresh = true
		activityLogger(ctx).Info("api-error retry: starting a fresh pi session instead of resuming",
			"Role", string(input.Role))
	} else if resume == "" && canResume && input.RetryAttempt {
		logger := activityLogger(ctx)
		id, stale := recordedAgentSession(ctx, agent, input.WorktreePath, input.Role)
		if stale {
			logger.Warn("Recorded agent session transcript is gone; starting a fresh session",
				"Worktree", input.WorktreePath)
		}
		if id != "" {
			resume = id
			logger.Info("Resuming the previous attempt's recorded agent session", "SessionID", id)
		}
	}
	// The tester round's own suite self-run (2026-12-16 ruling, tester-dev
	// leg): the run happens inside the activity, before the agent
	// launches, and rides the prompt verbatim — the round reads its own
	// suite's face (command, exit verdict, output, the skip faces) and
	// reports it. Non-fatal on self-run failure: the round proceeds
	// without the appendix, never failing over its own evidence
	// gathering.
	if input.SelfTestCmd != "" {
		st, err := runSelfTest(ctx, input.WorktreePath, input.SelfTestCmd)
		if err != nil {
			activityLogger(ctx).Warn("Tester test self-run failed; proceeding without it",
				"Error", err)
		} else {
			input.Prompt += selfTestPromptAppendix(st)
		}
	}
	// pi session hygiene, gated to pi so every other agent's resume path is
	// byte-identical: a transcript that already embeds tool-call JSON is
	// the self-reinforcing degenerate pattern a small model imitates, so
	// the session is not resumed at all; a transcript ending in a
	// failed-edit loop keeps its session but gets the next round steered
	// (piEditSteer rides the round's prompt as the newest user message).
	steer := false
	if agent == "pi" && resume != "" {
		health := scanPiSession(input.WorktreePath, resume)
		if health.embeddedToolJSON {
			activityLogger(ctx).Warn("pi session transcript embeds tool-call JSON; starting a fresh session",
				"SessionID", resume)
			resume = ""
		} else if health.editLoop {
			activityLogger(ctx).Warn("pi session ends in a failed-edit loop; steering the next round",
				"SessionID", resume)
			steer = true
		}
	}
	runArgs := agentArgs
	if resume != "" && canResume {
		runArgs = agentResumeArgs(agent, resume, agentArgs)
	}
	prompt := input.Prompt
	// Granted host folders: a fresh conversation — any round that will not
	// resume one — is told where the mounts landed; a resumed round skips
	// it, the note already lives in that conversation. Rendered from the
	// same FolderMounts call the argv builder (runJailedRound) makes, so
	// the relayed paths can never drift from the mounted ones. The
	// broken-resume fresh retry below starts a new conversation too (it
	// drops the resume flag), so it appends the note before its second
	// launch.
	foldersNote := ""
	if len(input.Folders) > 0 {
		mounts, err := FolderMounts(input.WorktreePath, input.Folders)
		if err != nil {
			return AgentRunResult{}, err
		}
		foldersNote = folderMountNote(mounts)
		if resume == "" || !canResume {
			prompt += foldersNote
		}
	}
	// The fresh session's seed is the phase prompt plus the hand-off that
	// replaces the conversation the prompt assumed (AgentRunInput.FreshRetry
	// for the why). Reviewer rounds take no seed: their prompt is
	// self-contained.
	if fresh {
		prompt += piFreshSessionHandoff
	}
	if steer {
		prompt = piEditSteer + "\n\n" + prompt
	}
	// Ownership claim, seeded before launch with the session id this round
	// already knows it will run in: a resumed round attributes its
	// transcript from the first write (the staging claim inside the round
	// runner keeps the seed and refreshes the window per launch attempt; a
	// fresh round correlates later — see RoundAttribution).
	claimRound(ctx, input.WorktreePath, agent, input.Role, resume)
	// Per-round argv extras ride fresh launches only: a resumed round's
	// precomposed argv is a different flag surface (agentResumeArgs), and
	// the extras' pinned contract was verified on the fresh shape — the
	// broken-resume retry below launches fresh, so it restores them.
	extras := input.ExtraArgs
	if resume != "" && canResume {
		extras = nil
	}
	start := time.Now()
	res, err := runJailedKindFolders(ctx, input.Role, input.Agent, input.WorktreePath, prompt, input.Folders, extras, resume, runArgs...)
	if err != nil && resume != "" && canResume && brokenResume(err) {
		// The resumed session died anyway — a missing, pruned, or corrupt
		// transcript the pre-flight check missed, or a conversation claude
		// itself rejected. Give the round one fresh start instead of
		// failing it. The record is deliberately left alone: if the fresh
		// round runs at all, its own transcript overwrites the dead id; if
		// it never gets that far, a stale record only costs another
		// classification pass, never a wrong resume of a live session.
		activityLogger(ctx).Warn("Resumed agent session is broken; retrying the round with a fresh session", "SessionID", resume, "Error", err)
		// The retry launches fresh (no resume flag), so it needs the mounts
		// note the resumed first launch skipped.
		res, err = runJailedKindFolders(ctx, input.Role, input.Agent, input.WorktreePath, prompt+foldersNote, input.Folders, input.ExtraArgs, "", agentArgs...)
	}
	if err != nil {
		// The taxonomy kind rides as typed detail data (see typedAPIError):
		// the workflow's backoff dispatches on it, message text unchanged.
		return AgentRunResult{}, typedAPIError(err)
	}
	// Raw figures per the maintainer decision: the CLI's own duration
	// figure when it reported one, the measured wall time otherwise (a CLI
	// whose structured events never arrived, or never reported one), and
	// the worker's name for per-worker aggregation.
	thinking, text, session, usage := parseRoundOutput(agent, res.Stdout)
	// The post-turn suite gate (Q1's assurance re-scope): the existing
	// self-run is pre-launch only — it cannot see the round's own edits.
	// With the self-run armed, the worker re-executes the suite here,
	// after the agent's turn and before delivery: PASS delivers as
	// today; FAIL relaunches the same conversation exactly once with the
	// suite face as the newest prompt and the same delivery contract,
	// then delivers whichever face results — a second FAIL delivers
	// honestly with the suite output (the external gate and ceiling
	// govern as today, unchanged). Bounded: worst case one tester round
	// spans two agent turns and two suite executions inside this
	// activity. Agent-agnostic relaunch channels — the existing
	// machinery: hands resumes by session id on the serve wire's start
	// frame, pi's steer rides the resume prompt, the other agents resume
	// via the recorded-session machinery, and a dead session falls back
	// fresh through the same broken-resume shape the round itself uses
	// below-launch.
	if input.SelfTestCmd != "" {
		st, gerr := runSelfTest(ctx, input.WorktreePath, input.SelfTestCmd)
		if gerr != nil {
			activityLogger(ctx).Warn("Post-turn suite gate failed to run; delivering the round's result as-is",
				"Error", gerr)
		} else if !st.Passed {
			gate := postTurnSuiteSteer(st)
			// Resumed relaunch: the conversation already carries the task
			// and its delivery contract, so the suite face arrives as the
			// newest message (precomposed resume argv, no per-round
			// extras — the same shapes the first launch used). A
			// resume-less round (aider, or a session the turn never
			// reported) relaunches fresh on the original prompt with the
			// face appended.
			gateResume := session
			if gateResume == "" {
				gateResume = resume
			}
			gatePrompt := prompt + gate
			gateExtras := input.ExtraArgs
			gateArgs := agentArgs
			if gateResume != "" && canResume {
				gatePrompt = gate
				gateExtras = nil
				gateArgs = agentResumeArgs(agent, gateResume, agentArgs)
			}
			activityLogger(ctx).Info("Post-turn suite gate: suite red after the agent's turn; relaunching once with the suite face",
				"Role", string(input.Role), "SessionID", gateResume)
			res, err = runJailedKindFolders(ctx, input.Role, input.Agent, input.WorktreePath, gatePrompt, input.Folders, gateExtras, gateResume, gateArgs...)
			if err != nil && gateResume != "" && canResume && brokenResume(err) {
				// The resumed session died anyway — the fresh fallback,
				// mirroring the below-launch shape: original prompt, the
				// face appended, the mounts note a fresh conversation
				// needs, no resume flag.
				res, err = runJailedKindFolders(ctx, input.Role, input.Agent, input.WorktreePath, prompt+gate+foldersNote, input.Folders, input.ExtraArgs, "", agentArgs...)
			}
			if err != nil {
				return AgentRunResult{}, typedAPIError(err)
			}
			thinking, text, session, usage = parseRoundOutput(agent, res.Stdout)
		}
	}
	if usage.Duration == 0 {
		usage.Duration = time.Since(start).Round(time.Millisecond)
	}
	usage.Worker = os.Getenv("DAEDALUS_WORKER_NAME")
	if text == "" {
		// Not json/stream-json (a CLI without the flag, or a parse miss):
		// keep whatever the agent did print rather than an empty result.
		text = res.Stdout
	}
	logger := activityLogger(ctx)
	logger.Info("Agent run completed", "Stdout", res.Stdout, "Duration", time.Since(start).Round(time.Second))
	if res.Stderr != "" {
		logger.Info("Agent run stderr", "Stderr", res.Stderr)
	}
	return AgentRunResult{
		Text:      text,
		Thinking:  thinking,
		SessionID: session,
		Usage:     usage,
	}, nil
}

// RunJailedReviewerActivity has a jailed reviewer agent review the current
// state of the worktree and return a machine-readable verdict. The diff (and,
// when provided, the latest test output) is collected inside the activity, so
// large payloads stay out of workflow history; only the verdict travels on.
// The reviewer runs with the same structured output mode as the implementing
// agent, so its conversation id comes back for later rounds to resume; the
// verdict is parsed from the agent's visible text, falling back to raw stdout
// for a CLI that printed plain text.
func RunJailedReviewerActivity(ctx context.Context, input ReviewInput) (ReviewResult, error) {
	// Post-round bug mirror: same shape and reasoning as the implementing
	// rounds — the reviewer's prompt carries the bug policy too. A no-op
	// under the jail mount (see mirrorToHost's SameFile guard).
	defer mirrorToHost(ctx, input.WorktreePath,
		os.Getenv(config.BugDirEnv), os.Getenv(config.BugMirrorEnv))
	// The round's diff, collected in-activity: the worktree diff against
	// HEAD, with the deliverable-base fallback when the worktree creation
	// recorded an anchor and this round may legitimately have edited
	// nothing (claim and plan reviews are exempt — their emptiness is the
	// design, R4's carry-over). An uncollectable round — both diffs empty
	// under a recorded anchor — errors out here, before any reviewer
	// round is spent on nothing; the workflow parks on the sentinel.
	anchor := ""
	if !input.ClaimReview && !input.PlanReview {
		anchor = input.BaseDeliverableAnchor
	}
	diff, handoff, err := collectReviewDiff(ctx, input.WorktreePath, anchor)
	if err != nil {
		return ReviewResult{}, err
	}
	// A residual blind state with no fallback available: the branch's
	// HEAD has moved past the recorded base while the collection is still
	// empty — only reachable when no anchor is recorded (a worktree
	// predating the anchor field; an anchored worktree's empty collection
	// either surfaced the branch diff or already errored). The
	// NEEDS_MAINTAINER verdict routes the state to the maintainer without
	// a reviewer round on nothing (record: bugs/bug-index.md's
	// stagediff-committed-work-empty-review-diff trail); the hand-off
	// confirmation and plan reviews are exempt, their empty diff being the
	// claim/plan under review, and an unrecorded base (a worktree
	// predating the field, an unborn HEAD) disables the check rather than
	// guess.
	if diff == "" && handoff == nil && !input.ClaimReview && !input.PlanReview && input.BaseHead != "" {
		blind, head, err := branchPastBase(ctx, input.WorktreePath, input.BaseHead)
		if err != nil {
			return ReviewResult{}, err
		}
		if blind {
			activityLogger(ctx).Warn("Review collection came back empty with HEAD past the round's base; halting instead of a blind review",
				"Worktree", input.WorktreePath, "Base", input.BaseHead, "Head", head)
			return ReviewResult{
				NeedsMaintainer: true,
				Comments: fmt.Sprintf("the review was halted before any reviewer round: the worktree's collected diff is empty while its branch carries commits past the round's base (%s..%s) — the work lives in commits this collection cannot see, and a review run on nothing would judge an empty diff. That state violates the pipeline's own invariants (rounds are barred from committing; preservation commits belong to closed runs), so it is a maintainer decision: resolve the branch state — rebase the committed work onto a fresh base for this run, or restart from one — and continue.",
					input.BaseHead, head),
			}, nil
		}
	}
	// The round's diff digest, collected before the reviewer runs so it
	// names the diff under judgment (the verdict's provenance). Rides the
	// result for the workflow's unchanged-diff swift path and strike
	// reforms. The same anchor-aware collection the prompt's diff used
	// runs here, so a fallback round's digest hashes the presented branch
	// diff — never a swift-carry over an invisible change.
	digest, err := diffDigest(ctx, input.WorktreePath, anchor)
	if err != nil {
		return ReviewResult{}, err
	}
	// The test reviewer's self-run (maintainer ruling, 2026-12-16): before
	// the round renders, this activity executes the worktree's own suite —
	// the gate-resolved composition first (SelfTestCmd, deterministic, no
	// second discovery round), the native tooling when the resolver found
	// nothing, and a declared skip (with the dead-testing finding face)
	// when the tree carries nothing runnable. The triage seat renders
	// template.Triage, which carries no SelfTest seat — its prompt would
	// silently drop the result and its minutes of suite time, so the triage
	// seat never runs the self-run at all. The result rides the prompt as
	// the evidence the verdict cites; a failure of the self-run itself is
	// non-fatal — the review proceeds without the section rather than
	// failing a round over its own evidence gathering.
	var selfTest *SelfTestResult
	if input.SelfTest != nil && !input.Triage {
		st, err := runSelfTest(ctx, input.WorktreePath, input.SelfTestCmd)
		if err != nil {
			activityLogger(ctx).Warn("Reviewer test self-run failed; proceeding without it",
				"Error", err)
		} else {
			selfTest = &st
		}
	}
	prompt, err := func() (string, error) {
		// The triage framing swaps the whole review prompt for the entry
		// classification's: the verdict vocabulary is the same (the same
		// parser consumes it), but the contract is classification, not
		// review — no jail audit, no skill layer. It still carries the
		// bug policy (scoped to the read-only round): the seat reads the
		// repo and test logs, so out-of-scope bugs it notices need the
		// same outlet as every other armed seat. The oversized-diff
		// handoff rides exactly as a review's.
		if input.Triage {
			return template.Triage(input.Focus, input.AgentReply, input.Baseline, input.TestLogs, diff,
				os.Getenv(config.BugDirEnv), handoff)
		}
		// The configured out-of-scope-bug filing folder, exported at worker
		// startup iff bug_filing is enabled; empty drops the file-filing
		// instruction from the reviewer's bug policy.
		bugDir := os.Getenv(config.BugDirEnv)
		// A jail-touching task's audit target never appears in the git
		// diff — the repo ignores .ai-jail and the jail drops it untracked
		// — so relay the worktree's spec content as its own labeled
		// section. An emptied spec is a deliverable shape too ("clear the
		// permissions"): relay the emptiness explicitly instead of
		// omitting the section and leaving the audit blind.
		jailSpec := ""
		if input.TaskTouchesJail {
			if b, rerr := os.ReadFile(filepath.Join(input.WorktreePath, ".ai-jail")); rerr == nil {
				jailSpec = string(b)
				if jailSpec == "" {
					jailSpec = "(the spec file is empty)"
				}
			}
		}
		// The jail carve-out always rides along; the diff file handoff
		// joins it only when the diff was too large to embed, and a
		// skill-review round's resolved instructions join both. The
		// entry resolves here — the only place that has both the
		// worktree (whose project skills win) and the worker's home
		// (the global skills dir).
		extras := []template.ReviewExtra{
			template.Jail{Touches: input.TaskTouchesJail, Spec: jailSpec},
		}
		if input.ClaimReview {
			extras = append(extras, template.Claim{})
		}
		if input.PlanReview {
			extras = append(extras, template.Plan{})
		}
		if handoff != nil {
			extras = append(extras, handoff)
		}
		if input.SkillEntry != "" {
			skill, serr := resolveSkillInstructions(input.WorktreePath, input.SkillEntry)
			if serr != nil {
				return "", serr
			}
			extras = append(extras, template.Skill{Instructions: skill})
		}
		if selfTest != nil {
			extras = append(extras, template.SelfTest{
				Command:       selfTest.Command,
				Discovery:     selfTest.Discovery,
				Passed:        selfTest.Passed,
				Skipped:       selfTest.Skipped,
				TestsPresent:  selfTest.TestsPresent,
				SkippedReason: selfTest.SkippedReason,
				Output:        boundedSelfTestOutput(selfTest.Output, selfTest.DumpPath, selfTest.LogPath),
			})
		}
		if input.ReproInScope {
			return template.ReviewRepro(input.Focus, diff, input.TestLogs, input.AgentReply, bugDir, extras...)
		}
		if len(input.AcceptanceCriteria) > 0 {
			return template.SlimReview(input.Focus, diff, input.TestLogs, input.AgentReply, bugDir, input.AcceptanceCriteria, extras...)
		}
		return template.Review(input.Focus, diff, input.TestLogs, input.TestsInScope, input.AgentReply, bugDir, extras...)
	}()
	if err != nil {
		return ReviewResult{}, err
	}
	agent, _, agentArgs, err := jailedAgentCLI(input.Agent)
	if err != nil {
		return ReviewResult{}, err
	}
	// A session id from a previous round of the same review role resumes
	// that conversation — the re-review verifies its earlier findings with
	// the prior context instead of re-deriving them cold. claude
	// (--resume), pi (--session), opencode (-s), and codex (exec resume)
	// support resume; aider starts fresh. As with the agent rounds,
	// a retry with no workflow-provided id resumes the conversation
	// recorded from a cut-off attempt's transcript — the exact incident
	// this replaces: a long review killed at its ceiling used to restart
	// from zero and never deliver a verdict. Triage rounds skip the
	// fallback: the classification prompt is self-contained, and no
	// classification conversation survives the dev-loop restart that
	// re-arms its gate (ReviewInput.Triage).
	_, canResume := agentResumeFlag(agent)
	resume := input.SessionID
	// A retried Claude or pi review must not re-enter the conversation the
	// exhausted attempt died in. The review prompt is self-contained, so
	// the fresh session needs no hand-off seed.
	if input.FreshRetry && (agent == "claude" || agent == "pi") {
		resume = ""
		activityLogger(ctx).Info("api-error retry: starting a fresh reviewer session instead of resuming",
			"Role", string(input.Role))
	} else if resume == "" && canResume && !input.FreshReview && !input.Triage {
		logger := activityLogger(ctx)
		id, stale := recordedAgentSession(ctx, agent, input.WorktreePath, input.Role)
		if stale {
			logger.Warn("Recorded reviewer session transcript is gone; starting a fresh session",
				"Worktree", input.WorktreePath)
		}
		if id != "" {
			resume = id
			logger.Info("Resuming the previous attempt's recorded reviewer session", "SessionID", id)
		}
	}
	// pi session hygiene for reviewer rounds, same gating and reasoning as
	// the agent rounds above: a transcript that embeds tool-call JSON is
	// not resumed. The failed-edit steering does not apply — reviewers do
	// not edit.
	if agent == "pi" && resume != "" &&
		scanPiSession(input.WorktreePath, resume).embeddedToolJSON {
		activityLogger(ctx).Warn("pi session transcript embeds tool-call JSON; starting a fresh session",
			"SessionID", resume)
		resume = ""
	}
	runArgs := agentArgs
	if resume != "" && canResume {
		runArgs = agentResumeArgs(agent, resume, agentArgs)
	}
	// Ownership claim, seeded with the resumed session id — same shape and
	// reasoning as the implementing agent's rounds (see RoundAttribution).
	claimRound(ctx, input.WorktreePath, agent, input.Role, resume)
	start := time.Now()
	res, err := runJailedKind(ctx, input.Role, input.Agent, input.WorktreePath, prompt, resume, runArgs...)
	if err != nil && resume != "" && canResume && brokenResume(err) {
		// Same broken-resume fallback as the agent rounds: one fresh start
		// instead of failing the review; the record is left for the fresh
		// round's own transcript to overwrite.
		activityLogger(ctx).Warn("Resumed reviewer session is broken; retrying the review with a fresh session", "SessionID", resume, "Error", err)
		res, err = runJailedKind(ctx, input.Role, input.Agent, input.WorktreePath, prompt, "", agentArgs...)
	}
	if err != nil {
		// A no-delivery kill with a salvageable capture is judged, not
		// discarded: the stranded prose the kill wrapped (the salvage
		// envelope, NoDeliveryCapturedText) is a complete review the
		// deliver contract merely refused to route, so it rides the exact
		// pipeline a completed marker-less round gets — parseReviewVerdict
		// first (a capture whose last non-empty line is a marker parses
		// with no endpoint call), then repairReviewVerdict on a NoVerdict
		// parse (same classify-only call, same promotion rule, same
		// annotation fields). The synthetic result keeps SessionID, Usage,
		// Thinking, and DiffDigest zero: no round ran to completion, slim
		// plan review never resumes reviewer sessions, and no-delivery
		// rounds are already excluded from resume (brokenResume). The
		// NoVerdict flag rides into the workflow untouched, so a
		// repair-classified salvage counts against the verdictless strike
		// budget exactly like a completed marker-less round — the bound
		// that keeps a prose-never-parses reviewer from looping forever.
		// Fail-open preserved verbatim: an empty or marker-colliding
		// capture, an unconfigured or failing classify endpoint, or a
		// budget-starved one all fall through to the wrap below — the
		// park keeps the envelope, and with it the stranded prose, for
		// the maintainer.
		if errors.Is(err, ErrAgentNoDelivery) {
			if text := NoDeliveryCapturedText(err); text != "" {
				verdict := parseReviewVerdict(text)
				if verdict.NoVerdict {
					verdict = repairReviewVerdict(ctx, verdict)
				}
				if !verdict.NoVerdict || verdict.LikelyVerdict != "" {
					activityLogger(ctx).Warn("Reviewer round killed on the deliver contract; salvaging the captured review prose",
						"Chars", len(text), "NoVerdict", verdict.NoVerdict,
						"Approved", verdict.Approved, "LikelyVerdict", verdict.LikelyVerdict)
					return verdict, nil
				}
			}
		}
		// Same typed-kind ride as the agent rounds (see typedAPIError);
		// the message text keeps its "review run: " prefix verbatim.
		return ReviewResult{}, typedAPIError(fmt.Errorf("review run: %w", err))
	}
	logger := activityLogger(ctx)
	logger.Info("Reviewer run completed", "Duration", time.Since(start).Round(time.Second))
	if res.Stderr != "" {
		logger.Info("Reviewer stderr", "Stderr", res.Stderr)
	}
	thinking, text, session, usage := parseRoundOutput(agent, res.Stdout)
	if usage.Duration == 0 {
		usage.Duration = time.Since(start).Round(time.Millisecond)
	}
	usage.Worker = os.Getenv("DAEDALUS_WORKER_NAME")
	if text == "" {
		// Plain-text CLI (opencode, codex, aider) or a parse miss: the whole
		// stdout is the review.
		text = res.Stdout
	}
	verdict := parseReviewVerdict(text)
	if verdict.NoVerdict {
		// The NoVerdict repair: one classify-only decision-model pass over
		// the marker-less output (see repairReviewVerdict). Fail-open — an
		// unconfigured or failing endpoint hands back the round exactly as
		// parsed, the pre-repair behavior.
		verdict = repairReviewVerdict(ctx, verdict)
	}
	verdict.SessionID = session
	verdict.Usage = usage
	verdict.Thinking = thinking
	verdict.DiffDigest = digest
	return verdict, nil
}

// resolveSkillInstructions resolves one review_skill_list entry into the
// instruction text a skill-review round renders. A leading "/" names a
// skill file — <name>/SKILL.md under the worktree's .claude/skills (the
// project, tried first) or the worker's ~/.claude/skills — read whole with
// its frontmatter header (the --- fenced name/description block the skill
// registries read) stripped, since only the body is instructions; any
// other entry is hand-written prompt text, passed through verbatim. A
// named skill that resolves nowhere — or to nothing but frontmatter —
// fails the round loudly: a skill review that silently degrades to the
// default one would report approvals the configured discipline never
// gave.
func resolveSkillInstructions(worktreePath, entry string) (string, error) {
	if name, ok := strings.CutPrefix(entry, "/"); ok {
		name = strings.TrimSpace(name)
		if name == "" {
			return "", fmt.Errorf("review skill entry %q: empty skill name", entry)
		}
		home, herr := os.UserHomeDir()
		if herr != nil {
			return "", fmt.Errorf("review skill %q: resolve home directory: %w", entry, herr)
		}
		var tried []string
		for _, root := range []string{
			filepath.Join(worktreePath, ".claude", "skills"),
			filepath.Join(home, ".claude", "skills"),
		} {
			path := filepath.Join(root, name, "SKILL.md")
			// The worktree leg is the agent-writable one: the jailed agent
			// can plant a symlink under .claude/skills mid-run, and this
			// worker-side read would follow it out of the sandbox — host
			// file content rendered into the reviewer prompt and shipped to
			// the provider. A symlinked component anywhere below the
			// worktree root is rejected loudly rather than skipped: the
			// global lookup would otherwise silently serve a same-named
			// skill over a tampered project copy. The global leg reads the
			// worker's own home, which no round can write.
			if root == filepath.Join(worktreePath, ".claude", "skills") {
				if link, lerr := symlinkedComponent(worktreePath, path); lerr != nil {
					return "", lerr
				} else if link {
					return "", fmt.Errorf("review skill %q: %s is a symlink — the worktree skills lookup refuses symlinked components (a jailed round can plant one to walk this worker-side read outside the sandbox)",
						entry, path)
				}
			}
			if b, rerr := os.ReadFile(path); rerr == nil {
				return stripFrontmatter(string(b))
			}
			tried = append(tried, path)
		}
		return "", fmt.Errorf("review skill %q: no SKILL.md found (tried %s)",
			entry, strings.Join(tried, ", "))
	}
	if strings.TrimSpace(entry) == "" {
		return "", errors.New("review skill entry is empty — every entry is a /name or hand-written prompt text")
	}
	return entry, nil
}

// boundedSelfTestOutput fits the self-run's bounded output inside the
// reviewer prompt's payload budget: under the cap it rides whole; over it,
// head and tail survive around a marker naming the cut and pointing at the
// complete record — the worktree dump the round can read (DumpPath),
// falling back to the durable host-side task log when the dump failed —
// the same both-ends shape boundedOutput keeps for the suite's own
// transport.
func boundedSelfTestOutput(out, dumpPath, logPath string) string {
	const budget = 128 << 10 // 128 KiB of prompt space for the suite output
	if len(out) <= budget {
		return out
	}
	loc := ""
	if dumpPath != "" {
		loc = "; the complete output: " + dumpPath
	} else if logPath != "" {
		loc = "; the complete output: " + logPath
	}
	marker := fmt.Sprintf("\n[daedalus: self-run output exceeds the prompt budget — %d bytes total; the middle is cut, the first and last %d bytes follow%s]\n",
		len(out), budget, loc)
	return out[:budget] + marker + out[len(out)-budget:]
}

// symlinkedComponent reports whether any path component below base — base
// itself excluded, so a symlinked worktree location stays the operator's
// own affair — is a symlink. base is the run worktree, agent-writable
// mid-run: a symlink planted under it would walk a worker-side
// os.ReadFile outside the sandbox on the agent's behalf.
func symlinkedComponent(base, path string) (bool, error) {
	rel, err := filepath.Rel(base, path)
	if err != nil {
		return false, fmt.Errorf("resolve %q under %q: %w", path, base, err)
	}
	cur := base
	for _, part := range strings.Split(rel, string(filepath.Separator)) {
		cur = filepath.Join(cur, part)
		fi, lerr := os.Lstat(cur)
		if lerr != nil {
			// A missing component is an ordinary miss, not a link.
			return false, nil
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return true, nil
		}
	}
	return false, nil
}

// stripFrontmatter removes a skill file's leading frontmatter block — a
// "---" line, the metadata, and the closing "---" line — leaving the body.
// Fence lines are recognized with or without a trailing CR (a CRLF file),
// a closing fence needs no trailing newline, and the body keeps its own
// line endings. A file with no leading fence passes through whole; a
// leading fence that never closes is malformed and fails loudly rather
// than leaking the metadata block into the prompt as instructions. The
// result must not be blank: an instruction-less skill is a config bug,
// not a review.
func stripFrontmatter(s string) (string, error) {
	strip := func(body string) (string, error) {
		if strings.TrimSpace(body) == "" {
			return "", errors.New("skill file carries no instruction content")
		}
		return strings.TrimSpace(body), nil
	}
	lines := strings.Split(s, "\n")
	if strings.TrimRight(lines[0], "\r") != "---" {
		return strip(s)
	}
	for i := 1; i < len(lines); i++ {
		if strings.TrimRight(lines[i], "\r") == "---" {
			return strip(strings.Join(lines[i+1:], "\n"))
		}
	}
	return "", errors.New("skill file opens with an unterminated --- frontmatter fence — no closing --- line")
}

// mirrorToHost copies each file directly under <worktreePath>/<relDir>
// into the host mirror directory (bug_filing.mirror / test_output.mirror,
// exported at worker startup; either side empty means off — a no-op):
// copy-on-first-see preserving the file name, an existing same-name mirror
// file overwritten only when the worktree copy is newer (files are
// written and edited across rounds). Best-effort and logged: a mirror
// failure never fails the round or changes the verdict. The branch copy
// stays the designed flow — the mirror is a host-side reflection that
// survives worktree cleanup, not a relocation. Subdirectories are skipped:
// bug files and dumps are flat files by convention. A missing source dir
// (nothing filed yet) is silent; anything else is a logged warning. When
// the source dir IS the mirror — the bug dir bind-mounted into the round's
// jail (runJailedRound's --rw-map), writes already landed host-side — the
// copy is a silent no-op: SameFile catches the bind mount, whose two host
// paths differ but share dev+inode, where a copy would read and truncate
// the very file it mirrors. This keeps the copy alive as the fallback for
// an environment where the mount is absent.
func mirrorToHost(ctx context.Context, worktreePath, relDir, mirrorDir string) {
	if relDir == "" || mirrorDir == "" {
		return
	}
	logger := activityLogger(ctx)
	srcDir := filepath.Join(worktreePath, relDir)
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			logger.Warn("Mirror source dir unreadable", "Dir", srcDir, "Error", err)
		}
		return
	}
	if srcInfo, err := os.Stat(srcDir); err == nil {
		if dstInfo, err := os.Stat(mirrorDir); err == nil && os.SameFile(srcInfo, dstInfo) {
			return
		}
	}
	if err := os.MkdirAll(mirrorDir, 0o755); err != nil {
		logger.Warn("Mirror dir could not be created", "Dir", mirrorDir, "Error", err)
		return
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		src := filepath.Join(srcDir, entry.Name())
		info, err := entry.Info()
		if err != nil {
			logger.Warn("Mirror source stat failed", "Path", src, "Error", err)
			continue
		}
		if dstInfo, err := os.Stat(filepath.Join(mirrorDir, entry.Name())); err == nil &&
			!info.ModTime().After(dstInfo.ModTime()) {
			continue
		}
		dst := filepath.Join(mirrorDir, entry.Name())
		if err := copyFile(src, dst, info.Mode()); err != nil {
			logger.Warn("Mirror copy failed", "From", src, "To", dst, "Error", err)
		}
	}
}

// copyFile streams src into dst with src's mode, replacing any existing
// file — the newer-wins decision belongs to mirrorToHost.
func copyFile(src, dst string, mode os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

// reviewDiffDir is the reviewer's worktree scratch dir, holding the diff
// handoff file when a review diff is too large to embed (stagedDiff);
// excludeAgentArtifacts keeps it out of git's sight.
const reviewDiffDir = ".daedalus-review"

// diffHandoffPath is the handoff file's worktree-relative path — the path
// both the reviewer prompt and the stale-file removal address (jailed
// rounds run with the worktree as their directory).
const diffHandoffPath = reviewDiffDir + "/diff.patch"

// reviewDiffBudget is the byte ceiling under which a review diff still
// embeds inline in the reviewer prompt: half the serving model's context
// window at a conservative 3 bytes per token, the other half reserved for
// the rest of the prompt, the reviewer's tool traffic, and its verdict.
// The window is the worker's anthropic.context_tokens (exported as
// ContextTokensEnv for the jailed rounds); 200000 is the default window of
// the serving models — the one whose overflow killed the run this handoff
// replaces. An operator on a smaller model sets the knob and the budget
// follows.
func reviewDiffBudget() int {
	tokens := 200000
	if v, err := strconv.Atoi(strings.TrimSpace(os.Getenv(config.ContextTokensEnv))); err == nil && v > 0 {
		tokens = v
	}
	return tokens / 2 * 3
}

// stagedDiff returns the reviewer's view of the worktree's diff against
// HEAD — the no-anchor shape of collectReviewDiff (see there): no
// deliverable-base fallback, no provenance label, the pre-fallback
// collection byte-for-byte.
func stagedDiff(ctx context.Context, worktreePath string) (string, *template.DiffHandoff, error) {
	diff, handoff, err := collectReviewDiff(ctx, worktreePath, "")
	if err != nil {
		return "", nil, err
	}
	if handoff != nil {
		return "", handoff, nil
	}
	return diff, nil, nil
}

// collectReviewDiff returns the reviewer's view of the worktree's change,
// including new files. `add -N -A` (intent-to-add)
// makes new files visible to the diff, and the diff itself is collected
// against HEAD — not the index — so deletions and renames are covered
// too: an intent-to-add entry has no removal form (add -A stages a
// deletion fully), which once let a whole-module deletion drop out of the
// reviewer's diff unheard (record: bugs/bug-index.md's consolidation
// trail). An unborn HEAD — a zero-commit repo's `worktree add -b` infers
// --orphan — has no revision to diff against and would kill `diff HEAD`
// with exit 128; the plain index diff is the whole change there (nothing
// precedes it), the shape this function collected before the HEAD form
// existed. Above the budget the digest is gathered before `git reset -q`
// restores the index to HEAD — the reset drops the intent-to-add entries,
// and a brand-new file is invisible to every plain `git diff` after it,
// so a digest collected post-reset would contradict the diff file it
// summarizes. The reset drops the intent-to-add entries and any staged
// removals, so the
// next agent round sees an unstaged worktree: modifications unstaged, new
// files plain untracked, deletions unstaged. Nothing the work carried is
// touched (a mixed reset moves the index only), and agent git writes are
// forbidden anyway, so the index never held anything but this round's own
// entries. A diff at or under reviewDiffBudget returns inline — the
// prompt shape is byte-identical to the original. Above the budget the
// same complete diff goes to <worktree>/.daedalus-review/diff.patch —
// never cropped — and the return carries the prompt's file handoff
// instead: the digest, the per-file table of contents, and the line
// counts the prompt builds its reading instructions on. The file lives in
// git's blind spot (info/exclude), so no later round's diff or status,
// and no preserved branch, ever sees it.
//
// The deliverable-base fallback: an empty HEAD diff is two different
// states, and only one is a no-op round. On a continued run the worktree
// branch is cut from the aborted attempt's preserved tip (a commit), so
// the deliverable may live wholly in commits `git diff HEAD` cannot see —
// the round edited nothing, HEAD sits at its base, and the collection
// renders empty while real work exists on the branch. When anchor names
// that deliverable base (the merge-base the worktree creation recorded
// against the repository's base branch; empty — unrecorded — disables the
// fallback), an empty HEAD diff is retried as the whole-branch diff
// `anchor...HEAD`: branch commits plus the intent-to-add worktree overlay
// compose into one deliverable, the oversized handoff path applies to it
// identically, and the provenance label is prepended to whatever text is
// presented (inline or handoff file alike), naming the round's own
// contribution as none — the change is the branch's. If the
// branch diff is also empty (HEAD == anchor), nothing is collectable at
// all and the sentinel error names the branch, the anchor, and the steps
// tried, so the workflow can park before a reviewer round runs on
// nothing (the blind detector's conversion — no NEEDS_MAINTAINER verdict
// where a diff could be collected).
func collectReviewDiff(ctx context.Context, worktreePath, anchor string) (string, *template.DiffHandoff, error) {
	if _, err := runGit(ctx, "-C", worktreePath, "add", "-N", "-A"); err != nil {
		return "", nil, fmt.Errorf("stage intent-to-add: %w", err)
	}
	out, err := gitDiffAgainstHead(ctx, worktreePath)
	if err != nil {
		return "", nil, fmt.Errorf("collect diff: %w", err)
	}
	var handoff *template.DiffHandoff
	branchFallback := false
	if out == "" && anchor != "" {
		// No-edit round on a branch whose deliverable may live in commits:
		// retry as the whole-branch diff before calling the collection
		// empty. The provenance label rides the presented text (inline or
		// handoff file alike) so the reviewer knows what it is judging.
		branchOut, ferr := collectBranchDiff(ctx, worktreePath, anchor)
		if ferr != nil {
			// The sentinel error path must not skip the index restore: the
			// worktree outlives this round (a park preserves it), and the
			// collection leaves only its own intent-to-add entries behind
			// — never a staged index for the next round to trip over.
			if _, rerr := runGit(ctx, "-C", worktreePath, "reset", "-q"); rerr != nil {
				return "", nil, fmt.Errorf("%v; restore index: %w", ferr, rerr)
			}
			return "", nil, ferr
		}
		out = branchOut
		branchFallback = true
		out = branchDiffProvenance(anchor) + out
	}
	if len(out) > reviewDiffBudget() {
		// The digest rides with the diff text: both were collected against
		// the same still-intent-to-add index, so the coverage contract the
		// reviewer reads off the stat is the change the file holds. A
		// fallback round's stat reads the same branch range its text read.
		stat, err := diffStat(ctx, worktreePath, anchor, branchFallback)
		if err != nil {
			return "", nil, fmt.Errorf("diff digest: %w", err)
		}
		if handoff, err = writeDiffHandoff(ctx, worktreePath, out, stat); err != nil {
			return "", nil, err
		}
	}
	// Collection done — restore the index before anything else reads it.
	if _, err := runGit(ctx, "-C", worktreePath, "reset", "-q"); err != nil {
		return "", nil, fmt.Errorf("restore index: %w", err)
	}
	if handoff != nil {
		return "", handoff, nil
	}
	// A handoff file left by a previous oversized round is stale the
	// moment this diff embeds inline: remove it (best-effort — the
	// exclusion line keeps git blind either way) so no round reads a
	// superseded diff, and drop the now-empty scratch dir with it
	// (a failure means the dir holds something else — leave it).
	if err := os.Remove(filepath.Join(worktreePath, diffHandoffPath)); err != nil && !os.IsNotExist(err) {
		activityLogger(ctx).Warn("Stale review diff handoff could not be removed",
			"Path", diffHandoffPath, "Error", err)
	}
	_ = os.Remove(filepath.Join(worktreePath, reviewDiffDir))
	return out, nil, nil
}

// collectBranchDiff gathers the whole-branch diff `anchor...HEAD` for a
// no-edit round whose deliverable lives in branch commits, with the same
// intent-to-add overlay the HEAD-diff collection runs — the overlay is
// already staged by the caller, so this reads the composed diff. HEAD
// moved past the anchor with the worktree diff empty is the
// agent-committed-despite-the-ban shape the empty-diff detector used to
// halt over: the same fallback now presents those commits as the change
// under review instead. An empty branch diff means nothing is collectable
// anywhere — the sentinel error surfaces that to the workflow's park path.
func collectBranchDiff(ctx context.Context, worktreePath, anchor string) (string, error) {
	out, err := gitDiffAgainstAnchor(ctx, worktreePath, anchor)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(out) == "" {
		return "", uncollectableDiffError(ctx, worktreePath, anchor)
	}
	return out, nil
}

// branchDiffProvenance is the label prepended to a fallback-collected
// branch diff: the reviewer prompt's diff section then names what the
// change is (the round's own worktree edit was empty — the deliverable
// is the branch's commits) and the exact commit range it covers.
func branchDiffProvenance(anchor string) string {
	return fmt.Sprintf("Note on this diff's provenance: this review round collected no worktree edits (the implementing round changed nothing in the working tree); the change under review is the branch's committed work, presented as the whole-branch diff %s..HEAD against the run's deliverable base. Read and judge it exactly as any diff.\n\n", anchor)
}

// ErrUncollectableDiff marks a review round whose diff cannot be
// collected at all: the worktree diff against HEAD is empty AND the
// whole-branch diff against the recorded deliverable base is empty too,
// while the round's inputs describe work. The sentinel travels as error
// text across the worker→workflow boundary (the boundary keeps only the
// message), so the workflow classifies it by substring
// (isUncollectableDiff) and parks instead of spending a reviewer round
// on nothing. Its wording collides with no other classifier's markers
// (no exhaustion, kill, stuck, detach, slot, no-suite, or prompt-overflow
// phrase appears in it).
var ErrUncollectableDiff = errors.New("review diff uncollectable")

// uncollectableDiffError shapes the sentinel's message: branch name,
// anchor, and the exact steps tried, so the park record carries the whole
// collection story the maintainer would otherwise have to re-derive. When
// the repository's base branch already carries the branch tip — the
// hand-merged-then-continued shape, where every restart against the same
// base parks identically — the message names that satisfaction (the
// branch tip, the base branch and its sha, the restart futility, and the
// hand-resolution path), so the park reads as resolved-by-hand rather
// than transient. The carriage probe is best-effort like its sibling
// deliverableBaseAnchor: any failure leaves the message byte-for-byte as
// it was. The caller restores the index before returning this, so a
// parked run's preserved worktree never carries the collection's own
// staging.
func uncollectableDiffError(ctx context.Context, worktreePath, anchor string) error {
	head := "HEAD"
	if out, err := runGit(ctx, "-C", worktreePath, "rev-parse", "--abbrev-ref", "HEAD"); err == nil && strings.TrimSpace(out) != "" {
		head = strings.TrimSpace(out)
	}
	msg := fmt.Sprintf("worktree %s on branch %s: the round collected an empty worktree diff against HEAD and an empty whole-branch diff against the deliverable base %s (steps tried: git add -N -A; git diff HEAD; git diff %s...HEAD) — nothing is collectable for a reviewer round, so the run parks before spending one",
		worktreePath, head, anchor, anchor)
	if tip, base, baseSha, carried := baseCarriesBranchTip(ctx, worktreePath); carried {
		msg += fmt.Sprintf(": the branch tip %s is already carried by the repository's base branch %s %s — the deliverable is already satisfied by the base; a restart of this issue against this base parks identically; resolve by hand (accept the base as the deliverable, or point the run at a base without the work)",
			tip, base, baseSha)
	}
	return fmt.Errorf("%w: %s", ErrUncollectableDiff, msg)
}

// baseCarriesBranchTip reports, best-effort, whether the repository's
// base branch — the main checkout's current branch, the same ref the
// recorded deliverable anchor was taken against — carries the worktree's
// branch tip. The main checkout's branch is resolvable through the
// worktree's own repo link: the common dir is the shared .git, whose HEAD
// is the main checkout's (the worktree's HEAD is per-worktree), so the
// symbolic-ref runs there and the carriage check
// (`merge-base --is-ancestor HEAD <base>`) runs from the worktree. Any
// failure — a detached main checkout, an unborn branch, a broken
// invocation — reports carried=false: the probe never errors the
// collection, it only decides which message the sentinel carries.
func baseCarriesBranchTip(ctx context.Context, worktreePath string) (tip, base, baseSha string, carried bool) {
	out, err := runGit(ctx, "-C", worktreePath, "rev-parse", "--git-common-dir")
	if err != nil {
		return "", "", "", false
	}
	commonDir := strings.TrimSpace(out)
	if commonDir == "" {
		return "", "", "", false
	}
	if !filepath.IsAbs(commonDir) {
		commonDir = filepath.Join(worktreePath, commonDir)
	}
	out, err = runGit(ctx, "--git-dir", commonDir, "symbolic-ref", "-q", "--short", "HEAD")
	if err != nil {
		return "", "", "", false
	}
	base = strings.TrimSpace(out)
	if base == "" {
		return "", "", "", false
	}
	out, err = runGit(ctx, "-C", worktreePath, "rev-parse", "--verify", "-q", "HEAD")
	if err != nil || strings.TrimSpace(out) == "" {
		return "", "", "", false
	}
	tip = strings.TrimSpace(out)
	if _, err := runGit(ctx, "-C", worktreePath, "merge-base", "--is-ancestor", "HEAD", base); err != nil {
		return "", "", "", false
	}
	out, err = runGit(ctx, "-C", worktreePath, "rev-parse", "--verify", "-q", base)
	if err != nil || strings.TrimSpace(out) == "" {
		return "", "", "", false
	}
	return tip, base, strings.TrimSpace(out), true
}

// diffStat is the compact summary the oversized handoff carries, over the
// same range the diff text was collected against — the HEAD range for an
// ordinary round, the branch range for a fallback round.
func diffStat(ctx context.Context, worktreePath, anchor string, fromBranch bool) (string, error) {
	if fromBranch {
		return gitDiffAgainstAnchor(ctx, worktreePath, anchor, "--compact-summary")
	}
	return gitDiffAgainstHead(ctx, worktreePath, "--compact-summary")
}

// gitDiffAgainstAnchor runs `git diff <anchor>...HEAD` (plus any format
// flags) — the whole-branch diff of a fallback round: the merge-base
// three-dot form, so the deliverable is measured against the point the
// branch diverged from the repository's base branch, never against a
// stale tip. An anchor that no longer resolves (a rebased-away base) is
// a git error the caller surfaces; the fallback never guesses a range.
func gitDiffAgainstAnchor(ctx context.Context, worktreePath, anchor string, format ...string) (string, error) {
	args := append([]string{"-C", worktreePath, "diff", anchor + "...HEAD"}, format...)
	out, err := runGit(ctx, args...)
	if err != nil {
		return "", fmt.Errorf("collect branch diff against deliverable base %s: %w", anchor, err)
	}
	return out, nil
}

// diffDigest collects the worktree's review diff — the same collection
// collectReviewDiff runs (HEAD diff, deliverable-base fallback when the
// anchor is recorded and the HEAD diff is empty, index restored) so the
// two cannot disagree about what a round's diff is — and returns its
// sha256 hex. It is the substrate of the workflow's unchanged-diff
// swift-review path and strike reforms: cheap to run (a git diff, no
// provider), comparable across rounds, and blind to nothing the reviewer
// would see. The digest covers what was presented: the provenance label
// rides the fallback's diff text here too, so a branch-diff round and its
// digest describe the same content (a digest of the bare empty diff would
// let the next round swift-carry a verdict over a diff its reviewer never
// saw). The no-anchor call keeps the pre-fallback behavior byte-for-byte;
// the anchor rides variadically so the historical two-argument callsites
// (and the digest tests) stay exactly as they are.
func diffDigest(ctx context.Context, worktreePath string, anchor ...string) (string, error) {
	base := ""
	for _, a := range anchor {
		if a != "" {
			base = a
		}
	}
	diff, _, err := collectReviewDiff(ctx, worktreePath, base)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(diff))
	return hex.EncodeToString(sum[:]), nil
}

// DiffDigestActivity runs diffDigest for the workflow's review step: the
// cheap change probe that decides, before any reviewer round is paid for,
// whether the worktree changed since the role's previous review round. It
// runs no agent and reads nothing but git. anchors, when given, rides the
// deliverable-base fallback (the same collection the reviewer round runs
// for an anchor-carrying worktree), so the probe hashes exactly what its
// reviewer is shown — a branch-diff round digests the branch diff, never
// the empty-diff hash, and no swift-carry can fire over an invisible
// change. The slice parameter decodes the historical single-payload
// dispatch (nil tail) as well as the anchor-list payload, because the
// Temporal SDK worker cannot dispatch a variadic activity at all: its
// decoder packs the variadic tail as one []string value and executeFunction
// binds it with reflect.Call, which refuses a packed slice at the variadic
// position ("reflect: cannot use []string as type string in Call",
// verified live on daedalus-freshness-wedge 2026-12-18). The registered
// name is unchanged.
func DiffDigestActivity(ctx context.Context, worktreePath string, anchors []string) (string, error) {
	return diffDigest(ctx, worktreePath, anchors...)
}

// gitDiffAgainstHead runs `git diff HEAD` (plus any format flags) — the
// reviewer's diff shape: worktree+index against HEAD, covering deletions
// and renames the index-only diff stages away. On an unborn HEAD — a
// zero-commit repo's `worktree add -b` infers --orphan, and a
// fresh `git init` worktree has nothing to diff against — there is no
// revision to name and git exits 128; `rev-parse --verify` failing too is
// the unborn proof, and the plain index diff is the whole change there.
func gitDiffAgainstHead(ctx context.Context, worktreePath string, format ...string) (string, error) {
	args := append([]string{"-C", worktreePath, "diff", "HEAD"}, format...)
	out, err := runGit(ctx, args...)
	if err == nil {
		return out, nil
	}
	if _, headErr := runGit(ctx, "-C", worktreePath, "rev-parse", "--verify", "-q", "HEAD"); headErr != nil {
		return runGit(ctx, append([]string{"-C", worktreePath, "diff"}, format...)...)
	}
	return "", err
}

// branchPastBase reports whether the worktree's HEAD has moved off base —
// commits exist on the branch beyond the sha recorded when the worktree was
// created — and returns the current HEAD either way. HEAD moves only by
// commit here (the pipeline's own index resets touch the index alone), so
// a sha mismatch is the whole proof. A worktree whose HEAD has gone unborn
// since the base was recorded cannot happen (the base IS a commit on that
// HEAD's branch), so a rev-parse failure is a git error the caller
// surfaces, never a "not moved".
func branchPastBase(ctx context.Context, worktreePath, base string) (moved bool, head string, err error) {
	out, err := runGit(ctx, "-C", worktreePath, "rev-parse", "HEAD")
	if err != nil {
		return false, "", fmt.Errorf("resolve worktree HEAD: %w", err)
	}
	head = strings.TrimSpace(out)
	return head != base, head, nil
}

// writeDiffHandoff routes an oversized review diff to the worktree: the
// complete, uncropped diff is written to .daedalus-review/diff.patch (the
// dir excluded from git via excludeAgentArtifacts) and the prompt's
// handoff is assembled — the stat digested by the caller from the same
// index state the diff text was collected against, and the per-file table
// of contents read off the very text being written.
func writeDiffHandoff(ctx context.Context, worktreePath, diff, stat string) (*template.DiffHandoff, error) {
	if err := excludeAgentArtifacts(worktreePath, reviewDiffDir); err != nil {
		return nil, fmt.Errorf("exclude review diff dir: %w", err)
	}
	if err := os.WriteFile(filepath.Join(worktreePath, diffHandoffPath), []byte(diff), 0o644); err != nil {
		return nil, fmt.Errorf("write review diff handoff: %w", err)
	}
	return &template.DiffHandoff{
		Path:  diffHandoffPath,
		Lines: diffLineCount(diff),
		Stat:  stat,
		Files: diffSections(diff),
	}, nil
}

// diffLineCount counts the diff's lines the way a slice read addresses
// them: one per newline, plus a final unterminated line when the diff
// lacks the trailing newline.
func diffLineCount(diff string) int {
	n := strings.Count(diff, "\n")
	if len(diff) > 0 && !strings.HasSuffix(diff, "\n") {
		n++
	}
	return n
}

// diffSections maps every file's section of the diff text to one table-of-
// contents entry, precomputed in the prompt's final form ("lines a-b:
// path" — the 1-based range a slice read, sed -n 'a,bp', addresses): each
// `diff --git` header opens a section that runs to the next header, or to
// the last line. An entry's path prefers the section's `+++ b/` line — the
// exact path git means even where the header is ambiguous (spaces, quoted
// metachars) — falling back to the header's b-side tail, which still names
// the sections that carry no +++ line (deletions, binary files); git
// appends a tab after a space-carrying path on the +++ line, so it is
// trimmed. The +++ line is honored only inside a section's header block
// (before its first @@ hunk): a hunk body can carry a literal `+++ b/…`
// line — a diff that adds the line `++ b/x` — and that must not retitle
// the section.
// ponytail: a header whose b-path itself embeds " b/", or that git had to
// C-quote, yields a cosmetic path only — the load-bearing half of an entry
// is its line range, which is always exact.
func diffSections(diff string) []string {
	var lines []string
	path := ""
	first := 0
	header := false
	n := 0
	emit := func(last int) {
		lines = append(lines, fmt.Sprintf("lines %d-%d: %s", first, last, path))
	}
	for line := range strings.SplitSeq(diff, "\n") {
		n++
		switch {
		case strings.HasPrefix(line, "diff --git "):
			if first > 0 {
				emit(n - 1)
			}
			first = n
			header = true
			path = diffHeaderPath(line)
		case first > 0 && strings.HasPrefix(line, "@@ "):
			header = false
		case first > 0 && header && strings.HasPrefix(line, "+++ b/"):
			path = strings.TrimRight(strings.TrimPrefix(line, "+++ b/"), "\t")
		}
	}
	if first > 0 {
		emit(diffLineCount(diff))
	}
	return lines
}

// diffHeaderPath extracts the b-side path from a `diff --git a/x b/y`
// header line — the fallback for sections without a `+++ b/` line. A
// header git had to quote, or whose path embeds " b/", yields a
// best-effort string; see diffSections's ponytail note.
func diffHeaderPath(line string) string {
	tail := strings.TrimPrefix(line, "diff --git ")
	if i := strings.LastIndex(tail, " b/"); i >= 0 {
		return tail[i+3:]
	}
	return tail
}
