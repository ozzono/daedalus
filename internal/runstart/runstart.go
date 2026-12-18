// Package runstart is the run-submission seam shared by the CLI's `run`
// command and the htmx dashboard's New Task form (htmx-ui pt2, Q4=C):
// config in, validated input build, one ExecuteWorkflow — (Run, error)
// out. The interactive preflights (the dirty-repo confirm, the worker
// daemon auto-start) print and read the terminal, so they stay with the
// CLI's run path; this package carries everything both callers share —
// the submit gates, the repo and dependency validation, the workflow-id
// derivation, and the dispatch — and refuses (typed errors, nothing
// started) where the CLI would have asked.
package runstart

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"

	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/ozzono/daedalus/internal/activities"
	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/shrink"
	"github.com/ozzono/daedalus/internal/workflows"
)

// Registry maps the workflow names a submission may name to their flows:
// the workflow function plus the per-flow write-scope policy Start carries
// in the run's input (verified structurally before finalize — see
// workflows.Flow). Adding a flow later means adding an entry here (plus
// its workflow function and files) — no CLI or form changes.
var Registry = map[string]workflows.Flow{
	"feature-dev": {Fn: workflows.FeatureDevWorkflow},
	// dev-only is feature-dev's phase 1 alone: implementation ↔ code
	// review, landing without any test-phase execution (and without the
	// preflight suite gate — see DevOnlyWorkflow). Selection is explicit —
	// the CLI's -w or the dashboard's New-Task dropdown; no config key
	// picks a flow.
	"dev-only": {Fn: workflows.DevOnlyWorkflow},
	// slim is the micro-stepped atomic loop for context-limited
	// self-hosted models (target agent: pi): a planner round writes the
	// plan in prose and a parse round transcribes it into an ordered
	// queue of 1–2-file sub-tasks, then each
	// sub-task runs its own implement ↔ review loop — fresh reviewer
	// session per round, native suite as terminal ground truth. Also
	// config-gated: with slim: true, a run without an explicit -w starts
	// this flow (see the run path in main.go).
	"slim": {Fn: workflows.SlimWorkflow},
	"investigate": {Fn: workflows.InvestigateWorkflow,
		AllowedPaths: []string{"*.md", "docs/"}},
	"test-only": {Fn: workflows.TestOnlyWorkflow,
		AllowedPaths: activities.TestPathPatterns},
	"refactor": {Fn: workflows.RefactorWorkflow,
		FrozenPaths: activities.TestPathPatterns},
	"bug-fix": {Fn: workflows.BugFixWorkflow},
}

// DefaultWorkflow is the flow a submission without an explicit choice
// runs: the CLI's unset -w and the form's "default" dropdown option both
// resolve here (the config's slim reroute keys off this name — see the
// run path in main.go). The workflow-ID scoping in Start branches on this
// exact name too, so every "is this the legacy unscoped flow" check reads
// the constant, never a second literal.
const DefaultWorkflow = "feature-dev"

// Request is one run submission: the inputs `daedalus run` takes, as the
// form mirrors them (htmx-ui pt2). WorkflowName is the resolved flow name
// (the caller applies the config's slim default and the slim input gate —
// both are prompt-shaped, CLI/form-side steps). BranchPrefix and Agent
// arrive already resolved/overridden by the caller; empty means the
// config's values. Warn receives best-effort warnings (the shared-folder
// overlap alert); nil discards them.
type Request struct {
	WorkflowName string
	RepoPath     string
	IssueID      string
	Prompt       string
	// TaskFile carries the -f/--file brief path a CLI run started from; the
	// form has no brief input and leaves it empty. The prompt already
	// embeds the brief's text, so nothing re-reads the file here — the
	// field exists because resolveFolderGrants auto-grants the brief's
	// folder, and a brief sitting in the repo root is a repo-root grant
	// the operator never typed: the submit-time refusal names it as such.
	TaskFile string
	// TaskPath carries the -task/--task record a CLI run was submitted
	// with — the task file the run works from, stamped verbatim into the
	// DaedalusTaskFile visibility attribute at start. Optional
	// pass-through, validated nowhere: pure metadata, deliberately
	// distinct from TaskFile (the -f brief, whose folder-grant semantics
	// must not reach a record-only path). The dashboard has no task-record
	// input and leaves it empty.
	TaskPath     string
	BranchPrefix string
	Agent        string
	Folders      []string
	Depends      string
	Warn         io.Writer
	// DirtyOK carries the CLI's affirmed dirty-repo confirm across the
	// seam: Start skips checkCleanRepo when it is set, so an operator who
	// answered "y" is not refused by the gate they just passed. The
	// dashboard leaves it unset — a form submit is refused, not asked.
	DirtyOK bool
	// SkipPreflight carries `run --skip-preflight`: the run's preflight
	// gate opens on a red baseline instead of parking (the suite still
	// runs and the red result stays on record). The dashboard leaves it
	// unset — opting a form submit into an unvalidated baseline is a
	// deliberate act that belongs on the command line.
	SkipPreflight bool
	// DepForce carries `run -dep-force`: the run releases past a
	// dependency that already stopped without approval — parked, failed,
	// timed out, canceled, terminated — whatever the config's skip flags say (the
	// fallback branch is resolved even with the section disabled, since a
	// forced release needs somewhere to land). A vanished dependency id
	// still refuses. The dashboard leaves it unset — moving a chain past
	// a stopped dependency is a deliberate act that belongs on the
	// command line.
	DepForce bool
}

// Run names the execution a Start started.
type Run struct {
	WorkflowID string
	RunID      string
}

// NewClient connects to the Temporal frontend described by cfg.
func NewClient(cfg config.Config) (client.Client, error) {
	c, err := client.Dial(client.Options{
		HostPort: cfg.Temporal.Host,
	})
	if err != nil {
		return nil, fmt.Errorf("connect to temporal at %s: %w", cfg.Temporal.Host, err)
	}
	return c, nil
}

// IssueIDGate rejects ids a workflow id cannot safely carry: the id is
// interpolated verbatim into NotifyDependents' single-quoted Temporal
// visibility filter (internal/activities/depends.go), whose string
// literals have no escape — a character outside the token set (the spirit
// of config.ValidateWorkerID) breaks that filter, so the run's completion
// poke would fail every time and its dependents release only on the
// fallback poll. Fired at the top of Start so bad input fails before any
// submit-path side effect (repo check, daemon dial).
func IssueIDGate(issueID string) error {
	for _, r := range issueID {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '_', r == '-':
		default:
			return fmt.Errorf("issue id %q: character %q is not allowed — use only letters, digits, '.', '_' and '-' (rename the issue and rerun); the id is interpolated into the dependent-wakeup search filter, where other characters break it", issueID, string(r))
		}
	}
	return nil
}

// SharedTestQueue resolves config shared_test_queue into the PipelineInput
// field the workflow routes suite executions by: always a concrete value
// (never nil), so the run records the routing its starting config chose —
// shared or per-deployment — instead of falling back at schedule time.
func SharedTestQueue(cfg config.Config) *bool {
	shared := cfg.SharesTestQueue()
	return &shared
}

// ReviewerSelfTest resolves the reviewer/tester suite self-run policy into
// the PipelineInput field: always a concrete value (never nil), on by
// default — the 2026-12-16 maintainer ruling arms the jailed reviewer's
// (and tester's, via the same seat machinery) own scoped suite run and the
// no-dead-testing guard with it.
func ReviewerSelfTest(cfg config.Config) *bool {
	on := true
	return &on
}

// ResolveRepoPath turns the operator's repo path into an absolute path and
// verifies it is a git repository before the workflow starts. The path
// crosses a process boundary: activities execute on the worker daemon,
// whose working directory is wherever it was started from, so a relative
// path arriving verbatim resolved there — against a directory that may not
// be a repository — and failed every pipeline inside
// CreateWorktreeActivity with an opaque git error. That is the same
// boundary the daemon's config path was made absolute for (workerStart).
func ResolveRepoPath(repoPath string) (string, error) {
	abs, err := filepath.Abs(repoPath)
	if err != nil {
		return "", fmt.Errorf("resolve repo path: %w", err)
	}
	if info, err := os.Stat(abs); err != nil || !info.IsDir() {
		return "", fmt.Errorf("repo path %s is not a directory", repoPath)
	}
	cmd := exec.Command("git", "-C", abs, "rev-parse", "--git-dir")
	cmd.Env = EnvWithoutGitRepoOverrides(os.Environ())
	if out, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("repo path %s is not a git repository: %s", abs, strings.TrimSpace(string(out)))
	}
	return abs, nil
}

// RepoStatus is the dirty-tree probe behind both callers' clean-repo gate:
// dirty is what `git status --porcelain` reports — staged, unstaged, and
// untracked files alike (the repo state the run's worktree and branches
// derive from). err is the git failure (unreadable repo), dirty reports
// whether the porcelain output names anything.
func RepoStatus(repoPath string) (dirty bool, status string, err error) {
	cmd := exec.Command("git", "-C", repoPath, "status", "--porcelain")
	cmd.Env = EnvWithoutGitRepoOverrides(os.Environ())
	out, err := cmd.CombinedOutput()
	if err != nil {
		return false, "", fmt.Errorf("check %s for uncommitted changes: %v: %s", repoPath, err, strings.TrimSpace(string(out)))
	}
	status = strings.TrimRight(string(out), "\n")
	return strings.TrimSpace(status) != "", status, nil
}

// checkCleanRepo is Start's clean-repo gate — the non-interactive face of
// the CLI's confirm: a dirty working tree in the repo sessions branch from
// is refused, not asked about (a form submit has no terminal to confirm
// on). The CLI's own confirm runs before Start and its affirmation rides
// in Request.DirtyOK, so this gate speaks for the dashboard alone. The
// refusal happens before any side effect — no session, branch, or
// worktree exists yet, so nothing is left behind by construction.
func checkCleanRepo(repoPath string) error {
	dirty, status, err := RepoStatus(repoPath)
	if err != nil {
		return err
	}
	if !dirty {
		return nil
	}
	return fmt.Errorf("repo %s has uncommitted changes — commit or stash them first (a dashboard submit is refused; the CLI's run asks):\n%s", repoPath, status)
}

// Validate fires Start's side-effect-free gates: the issue-id charset, the
// agent-vs-wire conflict, and the workflow registry lookup. The CLI's run
// path calls it before its interactive preflights — a bad id must never
// cost a repo prompt or a daemon auto-start — and Start fires it again on
// its own path (the dashboard's), where no preflight precedes it. The
// wire-vs-agent gate: a launch whose effective agent has no channel on
// this config's served wire would dial whatever the agent's own
// ambient/default endpoint is — failed here, before any worktree, worker
// ping, or round exists. Load-time validation deliberately omits this (an
// openai-url-only section under the default agent is a legal load: the
// section's env channel serves tooling and other agents), so the launch is
// where the conflict can be named with both the agent and the wire. The
// caller's override wins when set, mirroring the effective agent
// everywhere else.
func Validate(cfg config.Config, req Request) error {
	if err := IssueIDGate(req.IssueID); err != nil {
		return err
	}
	if err := WindowGate(cfg, req.Prompt); err != nil {
		return err
	}
	effectiveAgent := req.Agent
	if effectiveAgent == "" {
		effectiveAgent = cfg.Agent
	}
	if err := cfg.AgentWireConflict(effectiveAgent); err != nil {
		return err
	}
	if _, ok := Registry[req.WorkflowName]; !ok {
		return fmt.Errorf("unknown workflow %q (available: %s)", req.WorkflowName, workflowNames())
	}
	return nil
}

// windowReserveTokens is the request-shaping reserve every jailed round's
// completion budget is computed against: pi sizes each request's max_tokens
// as the staged context window minus its prompt estimate minus this reserve
// (pi-ai simple-options.js clampMaxTokensToContext), floored at 1 — the
// arithmetic the submit gate mirrors.
const windowReserveTokens = 4096

// WindowGate refuses a submission whose staged context window cannot back
// the task input plus the reserve: `staged context_tokens − prompt size −
// 4096` against the staged max_output_tokens (or, with no output cap
// staged, against the floor — a budget at or below zero is pi's silent
// 1-token-reply wedge). The round-start windowPreflight fails later — after
// the run started, the worktree branched, and possibly rounds burned — so
// the sizing error is named here, at submit, with every number in the
// arithmetic before anything exists to clean up. The sizing pair is the
// provider section's wire-agnostic resolution (ProviderChannels: provider
// context_tokens/max_output_tokens beat the legacy sections'); the prompt
// is measured with shrink.Estimate, the biased-high estimator class pi's
// own prompt sizing uses, so the gate cannot under-count. No staged window
// stays fail-open, like the round-start clamp: unstaged means the serving
// endpoint's own window stands and nothing here can arithmetic against.
func WindowGate(cfg config.Config, prompt string) error {
	anth, _ := cfg.ProviderChannels()
	window, maxOutput := anth.ContextTokens, anth.MaxOutputTokens
	if window == 0 {
		return nil
	}
	size := shrink.Estimate(prompt)
	budget := window - size - windowReserveTokens
	if maxOutput > 0 && budget >= maxOutput {
		return nil
	}
	if maxOutput <= 0 && budget > 0 {
		return nil
	}
	ceiling := "the minimum usable output (one token)"
	outputClause := ""
	if maxOutput > 0 {
		ceiling = fmt.Sprintf("the staged max_output_tokens (%d)", maxOutput)
		outputClause = " + max_output_tokens"
	}
	return fmt.Errorf("staged context_tokens (%d) is too small for this task input: prompt ≈ %d tokens plus the %d-token request reserve leaves a %d-token output budget, below %s — raise provider.context_tokens (or the serving section's) above prompt + reserve%s, or shrink the task input",
		window, size, windowReserveTokens, budget, ceiling, outputClause)
}

// Start validates and dispatches one run: the submit gates (Validate), the
// repo checks, the workflow-id derivation, the dependency chain's
// submit-time half, and the ExecuteWorkflow. It touches no terminal and
// starts no daemon — the CLI wraps it with the interactive preflights; the
// dashboard submits it bare.
func Start(cfg config.Config, req Request) (Run, error) {
	if err := Validate(cfg, req); err != nil {
		return Run{}, err
	}
	spec := Registry[req.WorkflowName]
	repoPath, err := ResolveRepoPath(req.RepoPath)
	if err != nil {
		return Run{}, err
	}
	if !req.DirtyOK {
		if err := checkCleanRepo(repoPath); err != nil {
			return Run{}, err
		}
	}
	// Split the grants against the repo root before anything else touches
	// them: an in-repo grant is a scope grant (the worktree already
	// carries the files), never a mount. A bad grant fails here — nothing
	// started.
	mountFolders, allowedPaths, err := scopeFolderGrants(repoPath, req.TaskFile, req.Folders, spec.AllowedPaths)
	if err != nil {
		return Run{}, err
	}

	c, err := NewClient(cfg)
	if err != nil {
		return Run{}, err
	}
	defer c.Close()

	// Best-effort alert, never an error: a shared grant with another
	// running pipeline means concurrent, uncoordinated writes to that
	// folder.
	warnFolderOverlap(c, cfg, req.Folders, req.Warn)

	// The workflow ID is scoped by task queue so different projects or flows
	// on one Temporal server never collide on issue IDs. Flow-scoped runs
	// carry the flow name too, and everything the run derives — worktree
	// path, in-flight and aborted branches (workflows.FlowScope) — is
	// scoped with it: two concurrent flows on one issue must not share a
	// worktree, since the second create's cleanup would preserve-and-delete
	// the first run's in-flight state. feature-dev keeps its legacy
	// unscoped ID and names so existing history, `daedalus continue`, and
	// recapture stay untouched. The id is opaque to every consumer (list,
	// log, wipe, attach, continue, and the task-log filename all take it
	// verbatim), and branch naming keys off input.IssueID directly — so
	// runs started before the "-issue-" infix was dropped keep working
	// alongside new ids, with no history migration.
	workflowID := fmt.Sprintf("%s-%s", cfg.Temporal.TaskQueue, req.IssueID)
	if req.WorkflowName != DefaultWorkflow {
		workflowID = fmt.Sprintf("%s-%s-%s", cfg.Temporal.TaskQueue, req.WorkflowName, req.IssueID)
	}
	if req.Depends != "" {
		// The section is resolved — fallback branch defaulted or
		// verified — whenever it is enabled (the release-with-fallback
		// default, resolved once at submit: the resolved name travels in
		// the workflow input, so a config edit mid-run cannot retarget an
		// in-flight chain, and replay re-executes the gate against the
		// exact branch the live run saw; cfg is a value copy, so the
		// mutation here never writes back to the caller's config) or the
		// submit forces the release: a forced past-a-stop release needs
		// somewhere to land even with the section disabled. An explicitly
		// set branch is verified to exist here — bad input failing at
		// submit, not after the dependency has been waited out.
		if cfg.Dependency.EnabledOrDefault() || req.DepForce {
			if cfg.Dependency.FallbackBranch == "" {
				b, err := InvocationBranch(repoPath)
				if err != nil {
					return Run{}, err
				}
				cfg.Dependency.FallbackBranch = b
			} else if err := VerifyBranchExists(repoPath, cfg.Dependency.FallbackBranch); err != nil {
				return Run{}, err
			}
		}
		if err := PreflightDependency(c, cfg, workflowID, req.Depends, req.DepForce); err != nil {
			return Run{}, err
		}
	}
	// The workflow starts by its registered type name (WorkflowTypeName) —
	// the same name the worker registers the CompleteGreen-wrapped flow
	// under. The registry's Fn is unwrapped and would reflect to that name
	// by itself, but the string pins both ends to WorkflowTypeName as the
	// single derivation, so a future wrapping of the registry's Fn cannot
	// desynchronize start from registration.
	run, err := c.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{
		ID:        workflowID,
		TaskQueue: cfg.Temporal.TaskQueue,
		// Allow re-running an issue whose previous pipeline succeeded
		// instead of failing with an already-exists error.
		WorkflowIDReusePolicy: enums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
	}, workflows.WorkflowTypeName(spec.Fn), workflows.PipelineInput{
		RepoPath:     repoPath,
		TaskQueue:    cfg.Temporal.TaskQueue,
		IssueID:      req.IssueID,
		Prompt:       req.Prompt,
		Flow:         req.WorkflowName,
		AllowedPaths: allowedPaths,
		FrozenPaths:  spec.FrozenPaths,
		BranchPrefix: req.BranchPrefix,
		Agent:        req.Agent,
		Authorship:   cfg.Authorship,
		// The round timeouts are resolved by Load: nil is gone (defaults
		// applied) and an explicit 0 has become UnlimitedTimeout, so the
		// input carries a concrete ceiling — or the sentinel for unlimited.
		TestTimeout:     *cfg.TestsTimeout,
		AgentRunTimeout: *cfg.AgentRunTimeout,
		ReviewTimeout:   *cfg.ReviewTimeout,
		CleanupTimeout:  *cfg.CleanupTimeout,
		// The slim parse salvage's ceiling, resolved by the same Load
		// pass; rides the workflow input like the round timeouts (the
		// activity's own StartToCloseTimeout and its HTTP deadline both
		// derive from it).
		SlimParseSalvageTimeout: cfg.Slim.SlimParseSalvageTimeoutOrDefault(),
		// The slim plan-review opt-out, resolved at start like the
		// timeouts; nil (key absent) keeps the review.
		DisablePlanReview: cfg.Slim.DisablePlanReview,
		SharedTestQueue:   SharedTestQueue(cfg),
		TestOutputDir:     cfg.TestOutputDir(),
		// The reviewer/tester suite self-run (2026-12-16 maintainer
		// ruling): always-concrete, like SharedTestQueue — the no-dead-
		// testing guard is on unless a future config knob turns it off.
		ReviewerSelfTest: ReviewerSelfTest(cfg),
		Folders:          mountFolders,
		DependsOn:        req.Depends,
		Dependency:       cfg.Dependency,
		ReviewSkillList:  cfg.ReviewSkillList,
		SkipPreflight:    req.SkipPreflight,
		DepForce:         req.DepForce,
		// The -task task-file record, verbatim; empty (unset) stamps no
		// DaedalusTaskFile attribute at start.
		TaskFile: req.TaskPath,
	})
	if err != nil {
		return Run{}, fmt.Errorf("start workflow: %w", err)
	}
	return Run{WorkflowID: run.GetID(), RunID: run.GetRunID()}, nil
}

// scopeFolderGrants splits a run's folder grants against the repo root, at
// submit. A grant inside the repo is a scope grant, never a mount: the
// run's worktree already carries its files at their repo-relative paths,
// and mounting the host copy under .daedalus-folders would let the agent
// edit the main repo directly, bypassing the worktree commit model. When
// the flow has an allowed-path policy, the grant extends it by the grant's
// repo-relative directory prefix ("specs/"), so finalize's write-scope
// gate passes exactly the diff the grant licenses. A policy-free flow
// extends nothing — an empty Allowed set means unrestricted, and seeding
// it would strand every write outside the grant. A grant outside the repo
// keeps the mount. A grant equal to the repo root is refused: its scope
// prefix would match no git path, a mount would expose the host repo (.git
// included) to the jail, and widening the policy to everything would
// silently neutralize the flow's scope. taskFile is the -f brief whose
// folder the CLI auto-grants (resolveFolderGrants): when the refused root
// grant is that brief's folder — a grant the operator never typed — the
// error names the brief and the placements that work (the brief outside
// the repo, its folder then mounting like any other grant; or into a
// subfolder, the folder then extending the run's write scope), while an
// explicit --folder root grant keeps the plain refusal. Redundant prefixes
// (a nested or duplicate grant) are left as-is — unlike mounts they cannot
// shadow anything, they only re-match paths an earlier prefix already
// allows. allowed must never be mutated in place: it aliases the shared
// Registry spec, so the extended list is a fresh copy.
func scopeFolderGrants(repoPath, taskFile string, folders, allowed []string) (mounts, extended []string, err error) {
	extended = allowed
	briefAtRoot := false
	if taskFile != "" {
		if dir, err := filepath.Abs(filepath.Dir(taskFile)); err == nil {
			if rel, err := filepath.Rel(repoPath, dir); err == nil {
				briefAtRoot = rel == "."
			}
		}
	}
	var prefixes []string
	for _, folder := range folders {
		abs, err := filepath.Abs(folder)
		if err != nil {
			return nil, nil, fmt.Errorf("folder grant %s: %w", folder, err)
		}
		rel, err := filepath.Rel(repoPath, abs)
		if err != nil || rel == ".." || strings.HasPrefix(rel, "../") {
			mounts = append(mounts, folder)
			continue
		}
		if rel == "." {
			if briefAtRoot {
				return nil, nil, fmt.Errorf("-f %s: its folder %s is the repo root — the worktree already carries the repo's files; move the brief outside the repo (its folder mounts like any other grant) or into a subfolder of it (the folder extends the run's write scope)", taskFile, abs)
			}
			return nil, nil, fmt.Errorf("folder grant %s is the repo root — the worktree already carries the repo's files; grant a folder inside it instead", abs)
		}
		prefixes = append(prefixes, rel+"/")
	}
	if len(prefixes) > 0 && len(allowed) > 0 {
		extended = append(append(make([]string, 0, len(allowed)+len(prefixes)), allowed...), prefixes...)
	}
	return mounts, extended, nil
}

// workflowNames lists the registered workflow names, comma-separated.
func workflowNames() string {
	names := make([]string, 0, len(Registry))
	for name := range Registry {
		names = append(names, name)
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

// ErrDependencyNotFound marks a dependency id that names no execution on
// the Temporal server — a usage error, not a submit failure: the CLI
// answers it with its usage screen, the dashboard renders it verbatim.
var ErrDependencyNotFound = errors.New("not found")

// PreflightDependency is the submit-time half of the dependency gate: the
// dependency is named by workflow id verbatim (the same convention as
// continue/attach/wipe) and must exist on this config's task queue, so a
// typo or a foreign-queue id fails before dispatch instead of pending
// forever. A dependency already terminal without approval (failed,
// canceled, wiped — or completed with a park marker) means the chain is
// already broken: the run would fail at its first probe anyway, so the
// refusal happens here — unless the config's dependency section is in
// release posture (cfg.Dependency, with the fallback branch already
// resolved by Start), in which case the dispatch goes ahead
// and the workflow gate applies the skip flags with the same resolved
// section, or the submit carries `run -dep-force` (force), which waives
// both already-broken refusals the same way — the workflow gate applies
// the force. A paused dependency passes through unconditionally: it is
// resumable (`temporal workflow unpause`), not broken, and the gate waits
// for it. Terminal-approved passes straight through — the workflow's first
// probe sees the approved completion and skips the wait (idempotent
// re-submits). Anything still in flight dispatches and lets the workflow
// gate block. A vanished id refuses under every posture: it is a broken
// submit, not a state to move past.
func PreflightDependency(c client.Client, cfg config.Config, workflowID, depID string, force bool) error {
	if depID == workflowID {
		return fmt.Errorf("dependency %s is this run's own id — a run cannot depend on itself", depID)
	}
	resp, err := c.DescribeWorkflowExecution(context.Background(), depID, "")
	if err != nil {
		// Only a genuinely absent id is a usage error; an unreachable
		// server or any other failure returns plainly — the "check the id
		// against daedalus list" advice needs the server that just failed.
		var notFound *serviceerror.NotFound
		if errors.As(err, &notFound) {
			return fmt.Errorf("dependency %s: %w — check the id against \"daedalus list\"", depID, ErrDependencyNotFound)
		}
		return fmt.Errorf("describe dependency %s: %w", depID, err)
	}
	info := resp.GetWorkflowExecutionInfo()
	// Same queue-ownership check as wakeup: chaining across queues would
	// couple deployments whose workers cannot even see each other's
	// activities coherently — the id says which queue owns the dependency.
	if q := info.GetTaskQueue(); q != cfg.Temporal.TaskQueue {
		return fmt.Errorf("dependency %s runs on task queue %q, not this config's %q — point -c at the config of the queue that owns it",
			depID, q, cfg.Temporal.TaskQueue)
	}
	switch s := info.GetStatus(); s {
	case enums.WORKFLOW_EXECUTION_STATUS_RUNNING, enums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW,
		enums.WORKFLOW_EXECUTION_STATUS_PAUSED:
		return nil
	case enums.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		var result string
		if err := c.GetWorkflow(context.Background(), depID, "").Get(context.Background(), &result); err != nil {
			return fmt.Errorf("read result of dependency %s: %w", depID, err)
		}
		if workflows.IsParkedResult(result) && !cfg.Dependency.ReleasePosture() && !force {
			return fmt.Errorf("dependency %s completed parked — the chain is already broken; resume it with `daedalus continue %s \"<prompt>\"` first",
				depID, depID)
		}
		return nil
	default:
		if cfg.Dependency.ReleasePosture() || force {
			return nil
		}
		return fmt.Errorf("dependency %s is %s — the chain is already broken; resolve it first (closed sessions resume with: daedalus continue %s \"<prompt>\")",
			depID, s, depID)
	}
}

// InvocationBranch names the branch the run is submitted from — the
// default dependency.fallback_branch: a dependent run released past a dead
// dependency continues from where the operator stood when submitting the
// chain. Same env hygiene as ResolveRepoPath. A detached HEAD names no
// branch and is refused: "--abbrev-ref" prints the literal "HEAD" there,
// and falling back to a raw commit reference the operator did not name
// would start work from a moving target's idea of a branch — setting
// fallback_branch explicitly is the fix the error names.
func InvocationBranch(repoPath string) (string, error) {
	cmd := exec.Command("git", "-C", repoPath, "rev-parse", "--abbrev-ref", "HEAD")
	cmd.Env = EnvWithoutGitRepoOverrides(os.Environ())
	out, err := cmd.CombinedOutput()
	branch := strings.TrimSpace(string(out))
	if err != nil {
		return "", fmt.Errorf("resolve the invocation branch of %s: %v: %s", repoPath, err, branch)
	}
	if branch == "HEAD" || branch == "" {
		return "", fmt.Errorf("resolve the invocation branch of %s: detached HEAD names no branch — set dependency.fallback_branch in the config to release past a stopped dependency", repoPath)
	}
	return branch, nil
}

// VerifyBranchExists refuses a named branch that does not exist as a
// branch in the run's repo — dependency.fallback_branch is verified at
// submit so a typo fails the run before the dependency gate instead of
// after it, with git's raw "invalid reference" at release time. The
// full refname (refs/heads/<branch>) pins the check to branches: a tag or
// a SHA would resolve --verify alone and is not a worktree base this
// feature promises. Same env hygiene as ResolveRepoPath.
func VerifyBranchExists(repoPath, branch string) error {
	cmd := exec.Command("git", "-C", repoPath, "rev-parse", "--verify", "--quiet", "refs/heads/"+branch)
	cmd.Env = EnvWithoutGitRepoOverrides(os.Environ())
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("dependency.fallback_branch %q: no such branch in %s (git: %s) — create it or fix the config before chaining behind a dependency",
			branch, repoPath, strings.TrimSpace(string(out)))
	}
	return nil
}

// warnFolderOverlap writes a best-effort warning when this run's folder
// grants overlap a currently running pipeline's on the same task queue:
// concurrent append-one-row edits to a shared folder (a done-index) are
// hand-fixable, so this is an alert naming the shared folder and the other
// run — not an error, since refusing the run would turn a bookkeeping
// convenience into a scheduling constraint. Any failure enumerating (an
// unreachable visibility store, an unreadable history) degrades to silence,
// never a failure. The workflow has not started yet, so the run's own grants
// cannot match themselves. warn == nil discards.
func warnFolderOverlap(c client.Client, cfg config.Config, folders []string, warn io.Writer) {
	if len(folders) == 0 || warn == nil {
		return
	}
	granted := make(map[string]bool, len(folders))
	for _, f := range folders {
		granted[f] = true
	}
	resp, err := c.ListWorkflow(context.Background(), &workflowservice.ListWorkflowExecutionsRequest{
		Namespace: "default",
		Query:     fmt.Sprintf("TaskQueue = '%s' AND ExecutionStatus = 'Running'", cfg.Temporal.TaskQueue),
	})
	if err != nil {
		return
	}
	dc := converter.GetDefaultDataConverter()
	for _, ex := range resp.GetExecutions() {
		var prev workflows.PipelineInput
		iter := c.GetWorkflowHistory(context.Background(),
			ex.GetExecution().GetWorkflowId(), ex.GetExecution().GetRunId(),
			false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for iter.HasNext() {
			ev, err := iter.Next()
			if err != nil {
				break
			}
			if att := ev.GetWorkflowExecutionStartedEventAttributes(); att != nil {
				// Only the started event carries the input; stop walking as
				// soon as it is seen (or undecodable).
				if ps := att.GetInput().GetPayloads(); len(ps) > 0 {
					if dc.FromPayload(ps[0], &prev) == nil {
						for _, f := range prev.Folders {
							if granted[f] {
								fmt.Fprintf(warn, "warning: folder %s is also granted to running pipeline %s — writes to it are not coordinated across runs\n",
									f, ex.GetExecution().GetWorkflowId())
							}
						}
					}
				}
				break
			}
		}
	}
}

// EnvWithoutGitRepoOverrides strips the environment variables that override
// git's own repository discovery. An exported GIT_DIR would have rev-parse
// validate an unrelated repository and ship a non-repo path to the worker,
// and GIT_CEILING_DIRECTORIES could reject a valid one; the check must
// judge the directory on disk, not the invoking shell's git state.
func EnvWithoutGitRepoOverrides(environ []string) []string {
	scrub := map[string]bool{
		"GIT_DIR":                 true,
		"GIT_WORK_TREE":           true,
		"GIT_INDEX_FILE":          true,
		"GIT_CEILING_DIRECTORIES": true,
	}
	var out []string
	for _, kv := range environ {
		if name, _, _ := strings.Cut(kv, "="); scrub[name] {
			continue
		}
		out = append(out, kv)
	}
	return out
}
