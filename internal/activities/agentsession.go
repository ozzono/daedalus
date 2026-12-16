package activities

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"go.temporal.io/sdk/activity"
)

// Jailed rounds chain into one conversation per role per workflow run: the
// workflow passes each round's SessionID into the next (see
// AgentRunInput.Role and SessionID). The id reaches the workflow only
// inside a round's *completed* result, so a round killed at its ceiling
// used to strand its session — the retry started a fresh conversation and
// the killed round's accumulated work was lost. Session tracking closes
// that gap: the round's conversation id is persisted to a small state file
// while the round still runs, and a retry whose workflow-provided id is
// empty resumes the recorded conversation (recordedAgentSession). The id's
// source is the session state the CLI itself writes — claude's
// `<uuid>.jsonl` under the worktree's project dir, pi's
// `<timestamp>_<uuid>.jsonl` under the worktree's session dir, codex's
// `rollout-<timestamp>-<session-id>.jsonl` under its sessions tree (a
// worktree's own files told apart by the recorded cwd), opencode's rows in
// its session database, listed by shelling out to
// `opencode session list --format json` — each created the moment the
// session starts and independent of the process afterwards —
// detected as "new since the snapshot taken at spawn" (transcript
// tracking). Nothing the round
// printed is trusted: claude's json output emits a single result object at
// completion, so its stdout carries the id only on success, and command
// output the jailed agent controls must not decide anything (see the
// ErrAgentKilled wrap note in runJailedRound). The record is keyed to the
// worktree path, the workflow run id, and the role, so it can never resume
// into another tree, another run (sessions do not cross runs), or the
// wrong one of the run's six conversations.

// SessionRole names which of a run's chained conversations a jailed round
// belongs to. The dev agent, the test agent, the two reviewers, the
// triage classifier, and the slim flow's planner run separate
// conversations in the same worktree (see FeatureDevWorkflow and
// SlimWorkflow), so one role's id must never resume another's. The
// workflow stamps the role into the activity input; an empty role
// (one-shot rounds like test-command discovery, which never chain) skips
// session tracking.
type SessionRole string

const (
	// RoleDev scopes the implementation, fix, and rebuild rounds — the
	// coding model's conversation.
	RoleDev SessionRole = "dev"
	// RolePlanner scopes the slim flow's planner stage — the plan (and
	// re-plan) rounds that run on the configured slim.planner model in
	// their own conversation, before the coding model writes anything.
	// The planner's output reaches the coding rounds only as prompt text
	// (the approved plan rides the first slim-step prompt), never as
	// shared session state — the coding model does no planner work.
	RolePlanner SessionRole = "planner"
	// RoleTest scopes the tests and test-fix rounds.
	RoleTest SessionRole = "test"
	// RoleDevReview scopes the code reviews.
	RoleDevReview SessionRole = "dev-review"
	// RoleTestReview scopes the test reviews.
	RoleTestReview SessionRole = "test-review"
	// RoleFinalReview scopes the slim flow's terminal review — the last
	// sub-task's review loop, the rounds that see the cumulative diff of
	// the whole run — so its provider staging resolves as the
	// final_reviewer group (falling back to reviewer, then serving) while
	// every earlier sub-task's reviews resolve as the plain reviewer. Only
	// the slim flow produces it, always fresh-review (never resumed).
	RoleFinalReview SessionRole = "final-review"
	// RoleTriage scopes the test-phase entry classification — the
	// read-only round that judges a red suite's failures before the
	// tester loop begins (allowed-to-fail / move-forward-green, or
	// REBUILD back to dev). It stages from the reviewer chain like the
	// review conversations (reviewRole) and never edits.
	RoleTriage SessionRole = "triage"
)

// sessionState is the persisted per-worktree record, re-keyed per workflow
// run id: Runs maps a workflow run id to that run's role slots. A record
// from another run never resumes here (sessions do not cross runs), and a
// lost or corrupt file only costs a fresh start, never a failed round.
type sessionState struct {
	Worktree string               `json:"worktree"`
	Runs     map[string]runRecord `json:"runs,omitempty"`
}

// runRecord holds one workflow run's conversation ids per role within a
// worktree, plus that run's round claims.
type runRecord struct {
	Dev         string             `json:"dev,omitempty"`
	Planner     string             `json:"planner,omitempty"`
	Test        string             `json:"test,omitempty"`
	DevReview   string             `json:"dev_review,omitempty"`
	TestReview  string             `json:"test_review,omitempty"`
	FinalReview string             `json:"final_review,omitempty"`
	Triage      string             `json:"triage,omitempty"`
	Rounds      []RoundAttribution `json:"rounds,omitempty"`
}

// legacySessionState is the pre-fix single-run record shape: one RunID with
// the role slots at the top level. readSessionState folds such records into
// the per-run map keyed by run id, so a resume against an old binary's record
// degrades to a fresh start for this run, never a failed round.
type legacySessionState struct {
	Worktree    string             `json:"worktree"`
	RunID       string             `json:"run_id"`
	Dev         string             `json:"dev,omitempty"`
	Planner     string             `json:"planner,omitempty"`
	Test        string             `json:"test,omitempty"`
	DevReview   string             `json:"dev_review,omitempty"`
	TestReview  string             `json:"test_review,omitempty"`
	FinalReview string             `json:"final_review,omitempty"`
	Triage      string             `json:"triage,omitempty"`
	Rounds      []RoundAttribution `json:"rounds,omitempty"`
}

// RoundAttribution is one accepted round's persisted ownership: the unique
// round id (the scheduled activity's own id — stable across retries, unique
// per round), the workflow execution that scheduled it, the agent and role
// it ran as, the launch instant that bounds its transcript window, and —
// once correlated — the native session id the round's conversation lives
// in. It is what lets every freshness face tell this run's transcript from
// another session's in the same directories: a transcript renders a live
// CoT or advances LastActivityAt only when it is the claimed session's, or
// the single transcript written since the claim's start (the bounded
// window). Best-effort state like the session record it rides: a lost
// claim degrades the faces to the in-flight status line, never
// misattributes.
type RoundAttribution struct {
	ActivityID string    `json:"activity_id"`
	Workflow   string    `json:"workflow,omitempty"`
	RunID      string    `json:"run_id,omitempty"`
	Agent      string    `json:"agent,omitempty"`
	Role       string    `json:"role,omitempty"`
	Started    time.Time `json:"started,omitempty"`
	SessionID  string    `json:"session_id,omitempty"`
}

// roundClaimCap bounds the claims one record keeps; past it the oldest
// claim (by start) is dropped. Every face matches the round in flight or
// the loop's own round, so stale claims serve nothing.
const roundClaimCap = 16

// readSessionState loads the worktree's session record, arbitrating the
// file-name collision the path slug can produce (recordSession's rule: the
// stored path arbitrates, and a collision restarts the record). Records
// written by the old single-RunID binary are folded into the per-run map
// keyed by their run id — a lost resume degrades to a fresh start for this
// run, never a failed round.
func readSessionState(worktree string) (sessionState, string) {
	path, err := sessionStatePath(worktree)
	if err != nil {
		return sessionState{}, ""
	}
	data, err := os.ReadFile(path)
	st := sessionState{Worktree: worktree}
	if err != nil {
		return st, path
	}
	if json.Unmarshal(data, &st) != nil {
		st = sessionState{Worktree: worktree}
	}
	if st.Runs != nil {
		// new per-run format
		if st.Worktree != "" && st.Worktree != worktree {
			st = sessionState{Worktree: worktree}
		}
		st.Worktree = worktree
		return st, path
	}
	// compat: old single-run record (run_id + role slots at top level).
	var legacy legacySessionState
	if json.Unmarshal(data, &legacy) == nil && legacy.RunID != "" && legacy.Worktree == worktree {
		st.Runs = map[string]runRecord{legacy.RunID: recordFromLegacy(legacy)}
	}
	if st.Runs == nil && json.Unmarshal(data, &legacy) == nil && legacy.Worktree == worktree && len(legacy.Rounds) > 0 {
		// A flat single-run record with no run id: key each claim by its own
		// run id so the per-run lookups find it as one run's claims.
		st.Runs = map[string]runRecord{}
		for _, r := range legacy.Rounds {
			rec := st.Runs[r.RunID]
			rec.Rounds = append(rec.Rounds, r)
			st.Runs[r.RunID] = rec
		}
	}
	st.Worktree = worktree
	return st, path
}

// writeSessionState persists the record atomically: marshal to a temp file
// in the same directory, then rename over the path (atomic on POSIX). The
// read-modify-write cycle that feeds it is guarded by sessionLock, so
// concurrent writers cannot drop each other's claims or entries.
// Best-effort like every writer of this file — a failed write costs
// attribution, never a round.
func writeSessionState(path string, st sessionState) {
	if path == "" {
		return
	}
	data, err := json.Marshal(st)
	if err != nil {
		return
	}
	_ = os.MkdirAll(filepath.Dir(path), 0o755)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return
	}
	_ = os.Rename(tmp, path)
}

// sessionLockPath returns the lock file guarding one worktree's session
// record next to the record itself.
func sessionLockPath(path string) string {
	return path + ".lock"
}

// lockSession takes an exclusive (blocking) flock on the worktree's record
// lock file and returns the file to release it with. The flock is released
// when the file is closed — also on process death, so a crashed holder
// cannot wedge the record.
func lockSession(path string) (*os.File, error) {
	f, err := os.OpenFile(sessionLockPath(path), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func unlockSession(f *os.File) {
	if f != nil {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		f.Close()
	}
}

// mutateSessionState serializes concurrent read-modify-write cycles on one
// worktree's session record: lock, read, apply fn, write atomically, unlock.
// So a concurrent writer cannot drop another writer's claims or entries.
func mutateSessionState(worktree string, fn func(sessionState) sessionState) {
	path, err := sessionStatePath(worktree)
	if err != nil {
		return
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return
	}
	lf, err := lockSession(path)
	if err != nil {
		return
	}
	defer unlockSession(lf)
	st, _ := readSessionState(worktree)
	if st.Runs == nil {
		st.Runs = map[string]runRecord{}
	}
	st = fn(st)
	writeSessionState(path, st)
}

func (r *runRecord) role(role SessionRole) string {
	switch role {
	case RolePlanner:
		return r.Planner
	case RoleTest:
		return r.Test
	case RoleDevReview:
		return r.DevReview
	case RoleTestReview:
		return r.TestReview
	case RoleFinalReview:
		return r.FinalReview
	case RoleTriage:
		return r.Triage
	default:
		return r.Dev
	}
}

func (r *runRecord) set(role SessionRole, id string) {
	switch role {
	case RolePlanner:
		r.Planner = id
	case RoleTest:
		r.Test = id
	case RoleDevReview:
		r.DevReview = id
	case RoleTestReview:
		r.TestReview = id
	case RoleFinalReview:
		r.FinalReview = id
	case RoleTriage:
		r.Triage = id
	default:
		r.Dev = id
	}
}

// recordFromLegacy converts a pre-fix single-run record into a runRecord.
func recordFromLegacy(l legacySessionState) runRecord {
	return runRecord{
		Dev: l.Dev, Planner: l.Planner, Test: l.Test, DevReview: l.DevReview,
		TestReview: l.TestReview, FinalReview: l.FinalReview,
		Triage: l.Triage, Rounds: l.Rounds,
	}
}

// pathSlug encodes a path as a file-name-safe token, matching claude's own
// transcript-directory encoding: every character outside [A-Za-z0-9]
// becomes '-' (e.g. /home/u/.repo → -home-u--repo).
func pathSlug(p string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' {
			return r
		}
		return '-'
	}, p)
}

// sessionStatePath keys the record file by the worktree path (pathSlug,
// like claude's transcript dirs) under ~/.daedalus, next to the worktrees
// the activities already manage.
func sessionStatePath(worktree string) (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".daedalus", "sessions", pathSlug(worktree)+".json"), nil
}

// claudeProjectDir returns claude's per-project transcript directory for a
// working directory (the pathSlug of the path under ~/.claude/projects).
// Transcripts are flat <session-id>.jsonl files, one per conversation.
func claudeProjectDir(worktree string) (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".claude", "projects", pathSlug(worktree)), nil
}

// ClaudeProjectDir is claudeProjectDir's exported form, for the CLI's
// task-status brief (`daedalus log <id> --status`), which locates an
// agent's transcripts from the worktree path recorded in the task log.
func ClaudeProjectDir(worktree string) (string, error) {
	return claudeProjectDir(worktree)
}

// PiSessionsDir is piSessionsDir's exported form, for the CLI's
// task-status brief (`daedalus log <id> --status`), which consults both
// claude's and pi's transcript dirs and reports whichever transcript is
// newest — neither dir is ever cleaned, so a previous run's stale
// transcripts must not shadow the other agent's live session.
func PiSessionsDir(worktree string) (string, error) {
	return piSessionsDir(worktree)
}

// SessionStatePath is sessionStatePath's exported form, for the CLI's wipe
// command: the per-worktree session record file it must erase alongside the
// worktree it tracks.
func SessionStatePath(worktree string) (string, error) {
	return sessionStatePath(worktree)
}

// piSessionsDir returns pi's per-working-directory session directory for a
// worktree. Sessions auto-save as JSONL files under
// ~/.pi/agent/sessions/--<path>--/, where <path> is pi's own encoding of
// the working directory — leading separator stripped, then '/', '\', and
// ':' each replaced with '-', wrapped in leading/trailing dashes
// (pi.dev/docs/latest/session-format) — and each file is named
// <timestamp>_<session-id>.jsonl. The host sees these because the jail
// bridges the home: the explicit piJailMounts --rw-map mounts ~/.pi
// read-write (ai-jail 3.x defaults agent-state mounting off, so the pi
// preset's old bridge no longer does; see runJailedRoundFolders), like
// claude's ~/.claude.
func piSessionsDir(worktree string) (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	enc := strings.NewReplacer("/", "-", "\\", "-", ":", "-").Replace(strings.TrimPrefix(worktree, "/"))
	return filepath.Join(home, ".pi", "agent", "sessions", "--"+enc+"--"), nil
}

// piTranscriptExists reports whether pi holds a session file for session id
// in this worktree's session dir.
func piTranscriptExists(worktree, id string) bool {
	_, ok := piSessionFile(worktree, id)
	return ok
}

// workflowRunID returns the workflow execution run id of the running
// activity — the run-scoping half of the session record — "" outside a
// real activity context (unit tests invoke activities directly; the SDK
// panics in that case by design).
func workflowRunID(ctx context.Context) (runID string) {
	defer func() { recover() }()
	return activity.GetInfo(ctx).WorkflowExecution.RunID
}

// recordSession stores the conversation id for this worktree, run, and
// role — only the calling run's slots are touched, so a concurrent run's
// record is never clobbered. Best-effort: every failure is swallowed — a
// lost record costs a fresh start on some future retry, never a failed round.
func recordSession(ctx context.Context, worktree string, role SessionRole, id string) {
	mutateSessionState(worktree, func(st sessionState) sessionState {
		runID := workflowRunID(ctx)
		run := st.Runs[runID]
		run.set(role, id)
		st.Runs[runID] = run
		return st
	})
}

// claimRound persists (or refreshes) the calling round's ownership claim
// before the agent launches: the unique round id, the run that scheduled
// it, the agent and role, and the launch instant bounding its transcript
// window. It rides the same per-run record as recordSession: a resumed round
// seeds its already-known session id so the freshness faces can attribute the
// resumed conversation's transcript from its first write; a fresh round
// claims ownership alone — its session id is correlated later, when the
// transcript watcher sees the session state the CLI creates (recordClaimSession).
// A re-claim of the same round (a retry re-enters the staging) refreshes the
// window and keeps a correlated id. The read-modify write is serialized by
// sessionLock, so concurrent runs staging rounds in one worktree cannot lose
// each other's claims.
func claimRound(ctx context.Context, worktree, agent string, role SessionRole, sessionID string) {
	mutateSessionState(worktree, func(st sessionState) sessionState {
		workflowID, runID := taskLogIdentity(ctx)
		activityID := metricsActivityID(ctx)
		run := st.Runs[runID]
		for i := range run.Rounds {
			r := &run.Rounds[i]
			if r.ActivityID == activityID && activityID != "" &&
				(workflowID == "" || r.Workflow == workflowID) && (runID == "" || r.RunID == runID) {
				r.Agent, r.Role, r.Started = agent, string(role), time.Now()
				if sessionID != "" {
					r.SessionID = sessionID
				}
				st.Runs[runID] = run
				return st
			}
		}
		run.Rounds = append(run.Rounds, RoundAttribution{
			ActivityID: activityID,
			Workflow:   workflowID,
			RunID:      runID,
			Agent:      agent,
			Role:       string(role),
			Started:    time.Now(),
			SessionID:  sessionID,
		})
		if len(run.Rounds) > roundClaimCap {
			oldest := 0
			for i, r := range run.Rounds {
				if r.Started.Before(run.Rounds[oldest].Started) {
					oldest = i
				}
			}
			run.Rounds = append(run.Rounds[:oldest], run.Rounds[oldest+1:]...)
		}
		st.Runs[runID] = run
		return st
	})
}

// recordClaimSession correlates a round's native session id into its
// claim: the transcript watcher's "the round's session state appeared"
// event and hands's stream id both land here, so the freshness faces can
// attribute the round's transcript. Claims only — the per-role resume
// record stays recordSession's business. Best-effort; the round's own
// latest correlation wins (a broken-resume fresh retry's new session must
// replace the seeded dead one).
func recordClaimSession(ctx context.Context, worktree, id string) {
	if id == "" {
		return
	}
	mutateSessionState(worktree, func(st sessionState) sessionState {
		workflowID, runID := taskLogIdentity(ctx)
		activityID := metricsActivityID(ctx)
		if activityID == "" {
			return st
		}
		run := st.Runs[runID]
		for i := range run.Rounds {
			r := &run.Rounds[i]
			if r.ActivityID == activityID &&
				(workflowID == "" || r.Workflow == workflowID) && (runID == "" || r.RunID == runID) {
				r.SessionID = id
				st.Runs[runID] = run
				return st
			}
		}
		return st
	})
}

// RoundAttributionFor returns the ownership claim matching a run's round in
// flight — the task log's run-id prefix, the jailed agent's name, and the
// round's stage select it — so the CLI's freshness faces (`log <id> -cot`'s
// live section, `--status`) can tell this run's transcript from another
// session's in the same directories. The newest-started matching claim
// wins: the round in flight is the one most recently started. The role
// matches exactly when named; a one-shot round's empty stage matches
// whatever the run prefix and agent select. ok is false when no claim
// matches — an old run, a lost record, a foreign worktree — and the caller
// degrades to its unattributed face.
func RoundAttributionFor(worktree, runPrefix, agent, role string) (RoundAttribution, bool) {
	st, _ := readSessionState(worktree)
	var best RoundAttribution
	found := false
	for _, run := range st.Runs {
		for _, r := range run.Rounds {
			if agent != "" && r.Agent != agent {
				continue
			}
			if runPrefix != "" && !strings.HasPrefix(r.RunID, runPrefix) {
				continue
			}
			if role != "" && r.Role != role {
				continue
			}
			if !found || r.Started.After(best.Started) {
				best, found = r, true
			}
		}
	}
	return best, found
}

// roundAttributionByID is the loop-side claim lookup: the exact round the
// activity context names — workflow, execution, and scheduled activity id
// all matching — so a concurrent run's claim can never be mistaken for
// this round's.
func roundAttributionByID(ctx context.Context, worktree string) (RoundAttribution, bool) {
	workflowID, runID := taskLogIdentity(ctx)
	activityID := metricsActivityID(ctx)
	if activityID == "" {
		return RoundAttribution{}, false
	}
	st, _ := readSessionState(worktree)
	run := st.Runs[runID]
	for _, r := range run.Rounds {
		if r.ActivityID == activityID &&
			(workflowID == "" || r.Workflow == workflowID) && (runID == "" || r.RunID == runID) {
			return r, true
		}
	}
	return RoundAttribution{}, false
}

// SessionTranscriptFor locates one session's host-side transcript: the path
// and its newest mtime for the file-based agents (claude's project dir, pi's
// session dir, codex's rollout tree, hands's mirrored stream file — the id
// a UUID, so the file name alone identifies the session wherever its
// recorded cwd points; hands's mirror dir is per-worktree by construction,
// so the worktree picks the file outright), and for
// opencode the empty path with its session database's updated stamp (no
// stat-able file exists — the same convention newestTranscript's opencode
// leg holds). ok is false when the agent keeps no addressable session of
// that id, or its source cannot be read — never a guess.
func SessionTranscriptFor(agent, worktree, sessionID string) (path string, mtime time.Time, ok bool) {
	if sessionID == "" {
		return "", time.Time{}, false
	}
	switch agent {
	case "claude":
		dir, err := claudeProjectDir(worktree)
		if err != nil {
			return "", time.Time{}, false
		}
		path = filepath.Join(dir, sessionID+".jsonl")
	case "pi":
		var found bool
		if path, found = piSessionFile(worktree, sessionID); !found {
			return "", time.Time{}, false
		}
	case "codex":
		var found bool
		if path, found = codexRolloutPath(sessionID); !found {
			return "", time.Time{}, false
		}
	case "hands":
		// daedalus's own mirror (handsCotWatcher): the file exists once
		// the round's stream carried prose, and its mtime is the face's
		// freshness stamp.
		path = filepath.Join(HandsSessionsDir(worktree), sessionID+".txt")
	case "opencode":
		sessions, listed := opencodeSessionList()
		if !listed {
			return "", time.Time{}, false
		}
		for _, s := range sessions {
			if s.ID == sessionID && sameDir(s.Directory, worktree) && s.Updated > 0 {
				return "", time.UnixMilli(s.Updated), true
			}
		}
		return "", time.Time{}, false
	default:
		return "", time.Time{}, false
	}
	info, err := os.Stat(path)
	if err != nil {
		return "", time.Time{}, false
	}
	return path, info.ModTime(), true
}

// WindowTranscriptFor is the bounded transcript window: the single
// transcript written since the claim's round started in the claim agent's
// own host-side source (claude's project dir, pi's session dir, codex's
// rollout tree) — the fallback for a round whose session id has not
// correlated (or whose harness never exposes one). The scan never crosses
// agents: a claim's round writes only its own agent's source — the claim
// stores the post-jail agent name the staging switch keys on — so a
// cross-agent hit could only ever be a foreign round's file, and scanning
// the other sources could only let one pose as this round's. It reports
// ok=false — never a guess — when nothing or more than one thing matches:
// two live writers cannot be told apart by time alone, and a newest-wins
// pick here would be exactly the cross-session attribution the claims exist
// to prevent. Sessions another round has claimed are excluded first, so a
// sibling run's correlated transcript cannot pose as this round's, and the
// same refusal covers the sole survivor a staggered overlap can hide: a
// hit an uncorrelated same-agent sibling could own (siblingCouldOwn — the
// sibling started no later than the hit's stamp, and this round's own file
// may simply not have landed yet) drops out too, and the window reports
// nothing rather than hand the faces the sibling's transcript. opencode
// keeps no stat-able transcript and
// aider none the faces read; their window is vacuously empty.
func WindowTranscriptFor(claim RoundAttribution, worktree string) (path, agent string, mtime time.Time, ok bool) {
	if claim.Started.IsZero() {
		return "", "", time.Time{}, false
	}
	claimed, uncorrelated := siblingClaims(worktree, claim.Agent, claim.ActivityID)
	type hit struct {
		path, agent string
		mtime       time.Time
	}
	var hits []hit
	scan := func(dir, a string, idFromName func(string) (string, bool)) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return
		}
		for _, e := range entries {
			id, ok := idFromName(e.Name())
			if !ok || claimed[id] {
				continue
			}
			info, err := e.Info()
			if err != nil || info.ModTime().Before(claim.Started) || siblingCouldOwn(uncorrelated, info.ModTime()) {
				continue
			}
			hits = append(hits, hit{filepath.Join(dir, e.Name()), a, info.ModTime()})
		}
	}
	switch claim.Agent {
	case "claude":
		if dir, err := claudeProjectDir(worktree); err == nil {
			scan(dir, "claude", claudeSessionID)
		}
	case "pi":
		if dir, err := piSessionsDir(worktree); err == nil {
			scan(dir, "pi", piSessionID)
		}
	case "codex":
		if root, ok := codexSessionsRoot(); ok {
			_ = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
				if err != nil || d.IsDir() {
					return nil
				}
				id, ok := codexSessionID(d.Name())
				if !ok || claimed[id] || !sameDir(codexRolloutCWD(p), worktree) {
					return nil
				}
				info, err := d.Info()
				if err != nil || info.ModTime().Before(claim.Started) || siblingCouldOwn(uncorrelated, info.ModTime()) {
					return nil
				}
				hits = append(hits, hit{p, "codex", info.ModTime()})
				return nil
			})
		}
	}
	if len(hits) != 1 {
		return "", "", time.Time{}, false
	}
	return hits[0].path, hits[0].agent, hits[0].mtime, true
}

// recordedSession returns the conversation id on record for this worktree,
// workflow run, and role — what a retry whose workflow-provided SessionID
// is empty should resume. A record from another run or worktree never
// resumes (sessions do not cross runs); stale reports that a session WAS
// on record but its transcript is gone (claude prunes old transcripts), so
// the caller can warn and start fresh instead of resuming blindly.
func recordedSession(ctx context.Context, worktree string, role SessionRole) (id string, stale bool) {
	return recordedSessionCheck(ctx, worktree, role, claudeTranscriptExists)
}

// recordedPiSession is recordedSession for pi rounds: same record, but the
// staleness check looks in pi's per-worktree session dir.
func recordedPiSession(ctx context.Context, worktree string, role SessionRole) (id string, stale bool) {
	return recordedSessionCheck(ctx, worktree, role, piTranscriptExists)
}

// recordedAgentSession dispatches recordedSession per agent: claude and pi
// get their dedicated wrappers; opencode and codex share the body with
// their own staleness check; hands shares it too, its staleness checked
// against the session store in the worktree's scratch dir; aider
// has no session state the tracking can address. Every caller is gated on
// agentResumeFlag, so anything else never reaches here.
func recordedAgentSession(ctx context.Context, agent, worktree string, role SessionRole) (string, bool) {
	switch agent {
	case "pi":
		return recordedPiSession(ctx, worktree, role)
	case "opencode":
		return recordedSessionCheck(ctx, worktree, role, opencodeTranscriptExists)
	case "codex":
		return recordedSessionCheck(ctx, worktree, role, codexTranscriptExists)
	case "hands":
		return recordedSessionCheck(ctx, worktree, role, handsTranscriptExists)
	}
	return recordedSession(ctx, worktree, role)
}

// recordedSessionCheck is the shared body of recordedSession and
// recordedPiSession; transcriptExists arbitrates staleness against the
// agent's own transcript layout. The read rides readSessionState — not a
// raw unmarshal — so a record written by the old single-RunID binary folds
// into the per-run map and a retry of that run across the upgrade still
// resumes; a foreign worktree's or run's record decodes to no slots and
// never resumes.
func recordedSessionCheck(ctx context.Context, worktree string, role SessionRole, transcriptExists func(worktree, id string) bool) (id string, stale bool) {
	if role == "" {
		return "", false
	}
	st, _ := readSessionState(worktree)
	run := st.Runs[workflowRunID(ctx)]
	id = run.role(role)
	if id == "" {
		return "", false
	}
	if !transcriptExists(worktree, id) {
		return "", true
	}
	return id, false
}

// claudeTranscriptExists reports whether claude holds a transcript
// <id>.jsonl for this worktree.
func claudeTranscriptExists(worktree, id string) bool {
	dir, err := claudeProjectDir(worktree)
	if err != nil {
		return false
	}
	_, err = os.Stat(filepath.Join(dir, id+".jsonl"))
	return err == nil
}

// transcriptScanInterval is how often a tracked round polls for the
// transcript its session creates. The file appears at session start, well
// within any ceiling; the interval only sets how soon the record lands
// after it. A var (not a const) so tests can shorten it.
var transcriptScanInterval = 2 * time.Second

// transcriptIDs lists the session ids claude holds transcripts for in this
// worktree's project dir. ok is false when the dir cannot be read for a
// reason other than not existing yet — detection then stays off for the
// round rather than risk mistaking an old session for this round's.
func transcriptIDs(worktree string) (ids map[string]bool, ok bool) {
	dir, err := claudeProjectDir(worktree)
	if err != nil {
		return nil, false
	}
	return transcriptIDsIn(dir, claudeSessionID)
}

// piTranscriptIDs is transcriptIDs for pi: the session ids pi holds session
// files for in the worktree's session dir.
func piTranscriptIDs(worktree string) (ids map[string]bool, ok bool) {
	dir, err := piSessionsDir(worktree)
	if err != nil {
		return nil, false
	}
	return transcriptIDsIn(dir, piSessionID)
}

// transcriptIDsIn lists session ids for every transcript file in dir that
// idFromName accepts. ok is false when the dir cannot be read for a reason
// other than not existing yet.
func transcriptIDsIn(dir string, idFromName func(string) (string, bool)) (map[string]bool, bool) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			// A first round in a fresh worktree: no transcripts yet, which
			// is a valid empty snapshot — the CLI creates the dir itself.
			return map[string]bool{}, true
		}
		return nil, false
	}
	ids := make(map[string]bool, len(entries))
	for _, e := range entries {
		if id, ok := idFromName(e.Name()); ok {
			ids[id] = true
		}
	}
	return ids, true
}

// claudeSessionID extracts claude's session id from a transcript file name
// (flat <session-id>.jsonl).
func claudeSessionID(name string) (string, bool) {
	if !strings.HasSuffix(name, ".jsonl") {
		return "", false
	}
	return strings.TrimSuffix(name, ".jsonl"), true
}

// piSessionID extracts pi's session id from a session file name
// (<timestamp>_<session-id>.jsonl); the id is the last underscore-separated
// field.
func piSessionID(name string) (string, bool) {
	if !strings.HasSuffix(name, ".jsonl") {
		return "", false
	}
	base := strings.TrimSuffix(name, ".jsonl")
	i := strings.LastIndex(base, "_")
	if i < 0 {
		return "", false
	}
	return base[i+1:], true
}

// claimStartedFloor returns the calling round's persisted launch instant —
// the floor a correlation candidate's stamp must clear. The claim is
// written immediately before spawn (claimRound at the staging site), so a
// foreign session created in the snapshot→spawn gap predates it and drops
// out. ok is false when no claim is on record — a lost row (which
// recordClaimSession could not correlate into anyway), or no activity
// context (the SDK panics there and roundAttributionByID recovers to a
// miss) — and the floor drops out, leaving the ambiguity check to stand
// alone.
func claimStartedFloor(ctx context.Context, worktree string) (time.Time, bool) {
	claim, ok := roundAttributionByID(ctx, worktree)
	return claim.Started, ok
}

// siblingClaims reports the calling run's other rounds' claims, split the
// way the attribution gate needs: claimed holds every session id a sibling
// round has correlated — someone else's session by definition, whatever
// agent claims it — and uncorrelated holds the launch instants of the same
// agent's rounds still uncorrelated, each the start of a window the sibling's
// transcript could still land in. Same-agent is the ownership scope because
// same-agent rounds share one transcript source; a cross-agent sibling writes
// elsewhere and cannot own this round's candidates.
func siblingClaims(worktree, agent, ownActivityID string) (claimed map[string]bool, uncorrelated []time.Time) {
	claimed = map[string]bool{}
	st, _ := readSessionState(worktree)
	// Sibling coverage is the record's, not the querying run's: a concurrent
	// run's same-agent round in the same worktree shares one transcript
	// source with this round's, so its launch instant can still cover this
	// round's candidates. Scan every bucket, not just this run's.
	for _, run := range st.Runs {
		for _, r := range run.Rounds {
			if r.ActivityID == ownActivityID {
				continue
			}
			if r.SessionID != "" {
				claimed[r.SessionID] = true
				continue
			}
			if r.Agent == agent {
				uncorrelated = append(uncorrelated, r.Started)
			}
		}
	}
	return claimed, uncorrelated
}

// siblingCouldOwn reports whether an uncorrelated same-agent round started
// no later than at: its window reaches from its claim's start forward, so
// a candidate stamped at or after that start could be that round's file as
// surely as it could be the calling round's — the staggered overlap where
// the calling round's own file has not landed yet and the sole survivor is
// the sibling's. Such a candidate drops out; the overlap correlates only
// once it clears (the sibling correlates, or its window stops covering the
// candidate).
func siblingCouldOwn(starts []time.Time, at time.Time) bool {
	for _, s := range starts {
		if !at.Before(s) {
			return true
		}
	}
	return false
}

// soleNewTranscriptID is the shared correlation gate of the recordNew*
// watchers: from the session ids new since the round's snapshot — each
// carrying the stamp its face reads (file mtime for claude, pi, and codex;
// opencode's updated stamp) — it returns the one id the round can claim,
// and false when it cannot. Three refusals, each dropping a candidate that
// is not provably this round's: ids another round has already correlated
// into its own claim (siblingClaims); candidates predating the floor
// (claimStartedFloor); candidates an uncorrelated same-agent sibling could
// own just as well (siblingCouldOwn). One survivor correlates; more than
// one — two same-agent rounds staged in one worktree each see both
// sessions as new, and no timestamp can tell their files apart —
// correlates nothing: taking one of them would plant a foreign session in
// the claim at full session-id confidence, exactly the misattribution the
// claims exist to prevent, while an uncorrelated claim degrades to the
// bounded window, which refuses on the same rules. The caller re-checks
// every scan tick, so an overlap resolves into correlation once it clears:
// the sibling correlates and its id drops out as claimed, or its window
// stops covering the survivor.
func soleNewTranscriptID(newIDs map[string]time.Time, floor time.Time, floored bool, claimed map[string]bool, siblingStarts []time.Time) (string, bool) {
	sole, found := "", false
	for id, at := range newIDs {
		if claimed[id] {
			continue
		}
		if floored && at.Before(floor) {
			continue
		}
		if siblingCouldOwn(siblingStarts, at) {
			continue
		}
		if found {
			return "", false
		}
		sole, found = id, true
	}
	return sole, found
}

// recordNewTranscript records the conversation id of a transcript created
// after the round's snapshot — the round's own session — and reports
// whether one was found.
func recordNewTranscript(ctx context.Context, known map[string]bool, worktree string, role SessionRole) bool {
	dir, err := claudeProjectDir(worktree)
	if err != nil {
		return false
	}
	return recordNewTranscriptIn(ctx, dir, "claude", claudeSessionID, known, worktree, role)
}

// recordNewPiTranscript is recordNewTranscript for pi: new session files in
// pi's per-worktree session dir.
func recordNewPiTranscript(ctx context.Context, known map[string]bool, worktree string, role SessionRole) bool {
	dir, err := piSessionsDir(worktree)
	if err != nil {
		return false
	}
	return recordNewTranscriptIn(ctx, dir, "pi", piSessionID, known, worktree, role)
}

// recordNewTranscriptIn is the shared body of recordNewTranscript and
// recordNewPiTranscript: the new-since-snapshot ids go through
// soleNewTranscriptID — the agent naming the sibling-claim scope — and only
// an unambiguous one is taken. The id lands twice: the per-role resume
// record for a chained round, and the round's own ownership claim for every
// round — a one-shot round's empty role maps to the dev resume slot, so
// only the claim may take it.
func recordNewTranscriptIn(ctx context.Context, dir, agent string, idFromName func(string) (string, bool), known map[string]bool, worktree string, role SessionRole) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	newIDs := make(map[string]time.Time, len(entries))
	for _, e := range entries {
		id, ok := idFromName(e.Name())
		if !ok || known[id] {
			continue
		}
		info, err := e.Info()
		if err != nil {
			// No stat, no stamp: the candidate cannot clear the floor, and
			// the faces could not read it either.
			continue
		}
		newIDs[id] = info.ModTime()
	}
	floor, floored := claimStartedFloor(ctx, worktree)
	claimed, siblings := siblingClaims(worktree, agent, metricsActivityID(ctx))
	id, ok := soleNewTranscriptID(newIDs, floor, floored, claimed, siblings)
	if !ok {
		return false
	}
	if role != "" {
		recordSession(ctx, worktree, role, id)
	}
	recordClaimSession(ctx, worktree, id)
	activityLogger(ctx).Info("Conversation transcript recorded for retry resume",
		"Role", string(role), "SessionID", id)
	return true
}

// watchTranscripts polls until the round's transcript appears, the round
// ends (stop closes), or the activity context ends.
func watchTranscripts(ctx context.Context, known map[string]bool, worktree string, role SessionRole, stop <-chan struct{}) {
	watchTranscriptsIn(ctx, known, worktree, role, stop, recordNewTranscript)
}

// watchPiTranscripts is watchTranscripts for pi: it polls pi's per-worktree
// session dir.
func watchPiTranscripts(ctx context.Context, known map[string]bool, worktree string, role SessionRole, stop <-chan struct{}) {
	watchTranscriptsIn(ctx, known, worktree, role, stop, recordNewPiTranscript)
}

// watchTranscriptsIn is the shared body of watchTranscripts and
// watchPiTranscripts.
func watchTranscriptsIn(ctx context.Context, known map[string]bool, worktree string, role SessionRole, stop <-chan struct{}, recordNew func(context.Context, map[string]bool, string, SessionRole) bool) {
	ticker := time.NewTicker(transcriptScanInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			if recordNew(ctx, known, worktree, role) {
				return
			}
		}
	}
}

// sameDir reports whether two path strings name the same directory after
// cleaning. The transcript filters compare paths the CLIs recorded against
// the worktree path daedalus holds; a trailing separator or a non-clean
// form on either side must not split them. An empty string never matches —
// an unreadable codex rollout cannot attribute its session anywhere.
func sameDir(a, b string) bool {
	return a != "" && filepath.Clean(a) == filepath.Clean(b)
}

// opencodeSession is one entry of `opencode session list --format json`.
// Only the fields the tracking and the CLI's task-status brief need are
// modeled; the rest of each entry is ignored. Updated is epoch
// milliseconds (probe-verified against a brew-installed opencode v2.0.25:
// a live session listed as `"updated": 1791468020161`, a JSON number —
// the RFC3339 string this field once assumed would have failed the whole
// list's parse on v2, blinding both tracking and the status brief).
type opencodeSession struct {
	ID        string `json:"id"`
	Directory string `json:"directory"`
	Updated   int64  `json:"updated"`
}

// opencodeListTimeout bounds one `opencode session list` invocation — the
// tracking shells out to it once per round (the spawn-time snapshot) and
// then once per transcriptScanInterval tick, and a wedged opencode must
// cost tracking, not the round.
const opencodeListTimeout = 10 * time.Second

// opencodeSessionList shells out to `opencode session list --format json`.
// Since 1.18.x opencode keeps every session in one SQLite database
// (~/.local/share/opencode/opencode.db) with no per-session files, and the
// list command is its only read that needs no Go sqlite driver — one JSON
// array answers what the transcript walk answers for the file-based CLIs.
// The database is the round's only because the jail bridges that dir in
// (opencodeJailMounts) — an unbridged jailed round's sessions die with its
// sandbox and nothing here can ever see them.
// ok is false when the command fails, times out, or prints anything
// unparseable; tracking stays off for the round rather than mistake an old
// session for this round's.
func opencodeSessionList() ([]opencodeSession, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), opencodeListTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "opencode", "session", "list", "--format", "json").Output()
	if err != nil {
		return nil, false
	}
	var sessions []opencodeSession
	if json.Unmarshal(out, &sessions) != nil {
		return nil, false
	}
	return sessions, true
}

// opencodeTranscriptIDs lists the session ids opencode holds for this
// worktree — the snapshot half of the diff.
func opencodeTranscriptIDs(worktree string) (map[string]bool, bool) {
	sessions, ok := opencodeSessionList()
	if !ok {
		return nil, false
	}
	ids := map[string]bool{}
	for _, s := range sessions {
		if sameDir(s.Directory, worktree) {
			ids[s.ID] = true
		}
	}
	return ids, true
}

// recordNewOpencodeTranscript records the conversation id of a session
// opencode created for this worktree after the round's snapshot — the
// round's own session — and reports whether one was found. The updated
// stamp is the candidate's floor stamp, the same one SessionTranscriptFor
// reports as the session's freshness.
func recordNewOpencodeTranscript(ctx context.Context, known map[string]bool, worktree string, role SessionRole) bool {
	sessions, ok := opencodeSessionList()
	if !ok {
		return false
	}
	newIDs := make(map[string]time.Time, len(sessions))
	for _, s := range sessions {
		if s.ID == "" || known[s.ID] || !sameDir(s.Directory, worktree) {
			continue
		}
		newIDs[s.ID] = time.UnixMilli(s.Updated)
	}
	floor, floored := claimStartedFloor(ctx, worktree)
	claimed, siblings := siblingClaims(worktree, "opencode", metricsActivityID(ctx))
	id, ok := soleNewTranscriptID(newIDs, floor, floored, claimed, siblings)
	if !ok {
		return false
	}
	if role != "" {
		recordSession(ctx, worktree, role, id)
	}
	recordClaimSession(ctx, worktree, id)
	activityLogger(ctx).Info("Conversation transcript recorded for retry resume",
		"Role", string(role), "SessionID", id)
	return true
}

// watchOpencodeTranscripts polls opencode's session list until the round's
// session appears, the round ends (stop closes), or the activity context
// ends.
func watchOpencodeTranscripts(ctx context.Context, known map[string]bool, worktree string, role SessionRole, stop <-chan struct{}) {
	watchTranscriptsIn(ctx, known, worktree, role, stop, recordNewOpencodeTranscript)
}

// opencodeTranscriptExists reports whether opencode still lists session id
// for this worktree — the staleness check for a recorded opencode session
// (the database is never auto-pruned today, but the check keeps the
// contract uniform with the file-based CLIs, whose transcripts claude
// prunes).
func opencodeTranscriptExists(worktree, id string) bool {
	sessions, ok := opencodeSessionList()
	if !ok {
		return false
	}
	for _, s := range sessions {
		if s.ID == id && sameDir(s.Directory, worktree) {
			return true
		}
	}
	return false
}

// OpencodeNewestUpdate returns the newest updated stamp among the sessions
// opencode lists for this worktree. It backs the CLI's task-status brief
// (`daedalus log <id> --status`): opencode keeps no transcript files, so
// its session database's updated stamp is the only freshness signal the
// host can read. ok is false when opencode lists no session for the
// worktree, the command fails, or every listed stamp is missing or zero —
// a stampless entry drops its session from the scan rather than misdating
// it (a non-numeric stamp fails the whole array's decode instead, and the
// scan stays off for the round — the same tracking-off posture
// opencodeSessionList already takes on an unparseable list).
func OpencodeNewestUpdate(worktree string) (time.Time, bool) {
	sessions, ok := opencodeSessionList()
	if !ok {
		return time.Time{}, false
	}
	var newest time.Time
	found := false
	for _, s := range sessions {
		if !sameDir(s.Directory, worktree) {
			continue
		}
		if s.Updated <= 0 {
			// A session with no stamp (the field absent decodes to 0)
			// cannot date anything.
			continue
		}
		t := time.UnixMilli(s.Updated)
		if !found || t.After(newest) {
			newest, found = t, true
		}
	}
	return newest, found
}

// codexSessionsRoot returns codex's session rollout root — ~/.codex/sessions
// (under CODEX_HOME when the operator set it), a tree of YYYY/MM/DD dirs
// holding rollout-<timestamp>-<session-id>.jsonl files, created at session
// start and independent of the process (probe-verified against a live
// 401-failing round: the rollout file lands before any API traffic). ok is
// false only when even the home dir cannot be resolved.
func codexSessionsRoot() (string, bool) {
	dir := os.Getenv("CODEX_HOME")
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", false
		}
		dir = filepath.Join(home, ".codex")
	}
	return filepath.Join(dir, "sessions"), true
}

// codexSessionID extracts codex's session id from a rollout file name —
// rollout-<timestamp>-<session-id>.jsonl, where the timestamp itself
// carries hyphens (2026-10-05T17-45-12) and the id is a UUID (four
// hyphens), so the id is everything after the fifth hyphen from the right
// (piSessionID's last-field rule, five fields deep).
func codexSessionID(name string) (string, bool) {
	if !strings.HasSuffix(name, ".jsonl") {
		return "", false
	}
	base := strings.TrimSuffix(name, ".jsonl")
	i := len(base)
	for n := 0; n < 5; n++ {
		j := strings.LastIndexByte(base[:i], '-')
		if j < 0 {
			return "", false
		}
		i = j
	}
	return base[i+1:], true
}

// codexTranscriptIDs lists the session ids codex holds rollout files for —
// the whole sessions tree, walked because the YYYY/MM/DD nesting is
// codex's own and a session whose file lands after a day boundary sits in
// another dir than its siblings'. The snapshot is global across worktrees
// (claude scopes by per-project dir; codex has no such layout) — the
// record step arbitrates by the recorded cwd. ok is false when the tree
// cannot be read for a reason other than not existing yet — codex creates
// it with its first session, so a missing root is a valid empty snapshot.
func codexTranscriptIDs(worktree string) (map[string]bool, bool) {
	root, ok := codexSessionsRoot()
	if !ok {
		return nil, false
	}
	ids := map[string]bool{}
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			if path == root && errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if d.IsDir() {
			return nil
		}
		if id, ok := codexSessionID(d.Name()); ok {
			ids[id] = true
		}
		return nil
	})
	if err != nil {
		return nil, false
	}
	return ids, true
}

// codexRolloutCWD reads the rollout file's first line and returns the
// cwd codex recorded for the session — the session_meta line's payload.cwd
// (top-level fallback for schema drift). It is what attributes a file in
// the shared sessions tree to this worktree's round: two concurrent rounds
// in different worktrees each see both new files, and only the cwd says
// which is whose. An unreadable, empty, or malformed first line reports ""
// — the caller skips the file rather than record a session it cannot
// attribute.
func codexRolloutCWD(path string) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	var line struct {
		Payload struct {
			CWD string `json:"cwd"`
		} `json:"payload"`
		CWD string `json:"cwd"`
	}
	sc := bufio.NewScanner(f)
	if !sc.Scan() || json.Unmarshal(sc.Bytes(), &line) != nil {
		return ""
	}
	if line.Payload.CWD != "" {
		return line.Payload.CWD
	}
	return line.CWD
}

// recordNewCodexTranscript records the conversation id of a rollout file
// created after the round's snapshot whose recorded cwd is this worktree —
// the round's own session — and reports whether one was found. The walk
// gathers every candidate first; soleNewTranscriptID arbitrates.
func recordNewCodexTranscript(ctx context.Context, known map[string]bool, worktree string, role SessionRole) bool {
	root, ok := codexSessionsRoot()
	if !ok {
		return false
	}
	newIDs := map[string]time.Time{}
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		id, ok := codexSessionID(d.Name())
		if !ok || known[id] || !sameDir(codexRolloutCWD(path), worktree) {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			// No stat, no stamp: the candidate cannot clear the floor.
			return nil
		}
		newIDs[id] = info.ModTime()
		return nil
	})
	if err != nil {
		return false
	}
	floor, floored := claimStartedFloor(ctx, worktree)
	claimed, siblings := siblingClaims(worktree, "codex", metricsActivityID(ctx))
	id, ok := soleNewTranscriptID(newIDs, floor, floored, claimed, siblings)
	if !ok {
		return false
	}
	if role != "" {
		recordSession(ctx, worktree, role, id)
	}
	recordClaimSession(ctx, worktree, id)
	activityLogger(ctx).Info("Conversation transcript recorded for retry resume",
		"Role", string(role), "SessionID", id)
	return true
}

// watchCodexTranscripts polls codex's rollout tree until the round's file
// appears, the round ends (stop closes), or the activity context ends.
func watchCodexTranscripts(ctx context.Context, known map[string]bool, worktree string, role SessionRole, stop <-chan struct{}) {
	watchTranscriptsIn(ctx, known, worktree, role, stop, recordNewCodexTranscript)
}

// codexRolloutPath locates the rollout file codex holds for a session id —
// the sessions tree walked whole (the YYYY/MM/DD nesting is codex's own).
// The id is a UUID, so the file name alone identifies the session wherever
// its recorded cwd points.
func codexRolloutPath(id string) (string, bool) {
	root, ok := codexSessionsRoot()
	if !ok {
		return "", false
	}
	var found string
	filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if own, ok := codexSessionID(d.Name()); ok && own == id {
			found = path
			return filepath.SkipAll
		}
		return nil
	})
	return found, found != ""
}

// codexTranscriptExists reports whether codex holds a rollout file for id —
// the staleness check for a recorded codex session. The worktree parameter
// keeps the transcriptExists contract uniform with the other agents; the
// id is a UUID, so the file name alone identifies the session wherever its
// recorded cwd points, and the walk covers the day-boundary dirs.
func codexTranscriptExists(worktree, id string) bool {
	_, ok := codexRolloutPath(id)
	return ok
}

// CodexNewestRollout returns the newest rollout file codex holds for this
// worktree — the sessions tree walked whole (the YYYY/MM/DD nesting is
// codex's own), the recorded cwd attributing each file to the worktree. It
// backs the CLI's task-status brief (`daedalus log <id> --status`), which
// digests the file the live round is writing. ok is false when the tree
// holds no rollout for this worktree, or cannot be read — unreadable
// individual files just do not count.
func CodexNewestRollout(worktree string) (string, time.Time, bool) {
	root, ok := codexSessionsRoot()
	if !ok {
		return "", time.Time{}, false
	}
	var best string
	var bestT time.Time
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if _, ok := codexSessionID(d.Name()); !ok {
			return nil
		}
		if !sameDir(codexRolloutCWD(path), worktree) {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		if best == "" || info.ModTime().After(bestT) {
			best, bestT = path, info.ModTime()
		}
		return nil
	})
	if err != nil || best == "" {
		return "", time.Time{}, false
	}
	return best, bestT, true
}

// NewestTranscriptMtime returns the newest mtime the worktree's host-side
// transcripts hold, across claude's project dir, pi's session dir, and
// codex's rollout tree — the newest-wins scan, because no source is ever
// cleaned and a previous round's stale file on one side must not shadow the
// live writer's newer write. Aider and opencode keep no stat-able host
// transcript, so they contribute nothing here. ok is false when no source
// holds a transcript; unreadable sources just do not count.
//
// ponytail: no production caller remains — the freshness faces moved to
// round-attributed lookups (roundTranscriptMtime, WindowTranscriptFor),
// because a newest-wins pick across these directories cannot tell this
// run's transcript from another session's in a shared worktree. The scan
// stays as the pinned baseline the attributed lookups supersede.
func NewestTranscriptMtime(worktree string) (time.Time, bool) {
	var newest time.Time
	found := false
	consider := func(t time.Time, ok bool) {
		if ok && (!found || t.After(newest)) {
			newest, found = t, true
		}
	}
	if dir, err := claudeProjectDir(worktree); err == nil {
		consider(newestJSONLMtime(dir))
	}
	if dir, err := piSessionsDir(worktree); err == nil {
		consider(newestJSONLMtime(dir))
	}
	_, t, ok := CodexNewestRollout(worktree)
	consider(t, ok)
	return newest, found
}

// newestJSONLMtime stats dir's *.jsonl transcripts and returns the newest
// mtime; ok is false when the dir holds no transcripts or cannot be read.
func newestJSONLMtime(dir string) (time.Time, bool) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return time.Time{}, false
	}
	var newest time.Time
	found := false
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".jsonl") {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		if m := info.ModTime(); !found || m.After(newest) {
			newest, found = m, true
		}
	}
	return newest, found
}

// brokenResume reports whether err is consistent with the resumed
// conversation itself being dead — the agent launched and exited with an
// error of its own (a missing, pruned, or corrupt session chief among
// them), worth one fresh-start retry. Everything else keeps the round as
// it is: a killed round — including the activity-ceiling kill — resumes
// fine; an exhausted round never really ran; a slots-busy, cancelled, or
// never-spawned round says nothing about the conversation; a round the
// window preflight refused never launched at all, on a prompt no fresh
// start shrinks; and a stuck round is the ruled no-retry face — the
// workflow parks on its sentinel, so a retry here would spend a fresh
// round re-entering the very silence the round was killed for. A
// no-delivery round joins it for the same reason: the harness killed the
// round on its deliver contract after clean turns, the workflow parks
// (or, on the slim planner seat, salvages) on its sentinel, and a fresh
// start here would only regenerate the same prose into the same kill. A
// local-integration failure joins them for the same shape: the MCP
// transport, hook, or jailed ai-memory command the agent's own
// configuration reached for is dead or absent regardless of which
// conversation serves the round, the workflow parks on its sentinel, and
// the one fresh start would only re-enter the same missing integration.
// The classification rides the in-package sentinels (errors.Is), never
// output text — and every excluded class wraps its sentinel with %w
// across runJailedRound's error paths.
func brokenResume(err error) bool {
	return err != nil &&
		!errors.Is(err, ErrAgentKilled) &&
		!errors.Is(err, ErrAPIExhausted) &&
		!errors.Is(err, ErrAgentSlotsBusy) &&
		!errors.Is(err, errAgentStart) &&
		!errors.Is(err, ErrPromptOverWindow) &&
		// The attribution preflight's refusal: the session face it could
		// not read backs every retry the same way, so a fresh start would
		// only re-fail the same preflight (ErrAgentUnattributed).
		!errors.Is(err, ErrAgentUnattributed) &&
		!errors.Is(err, ErrAgentStuck) &&
		!errors.Is(err, ErrAgentNoDelivery) &&
		!errors.Is(err, ErrAgentDetached) &&
		!errors.Is(err, ErrAgentIntegration) &&
		!errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded)
}
