package activities

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestPathSlug pins the transcript-directory encoding: every character
// outside [A-Za-z0-9] becomes '-', matching claude's own project-dir
// encoding so the activities look exactly where claude writes.
func TestPathSlug(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"/home/u/.repo", "-home-u--repo"},
		{"plain", "plain"},
		{"a b/c", "a-b-c"},
		{"", ""},
	} {
		if got := pathSlug(c.in); got != c.want {
			t.Errorf("pathSlug(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

// TestSessionStateRoleAccessors pins the role-to-field mapping: each of
// the run's chained conversations lands in (and reads back from) its own
// field, so one role's id can never be served to another.
func TestSessionStateRoleAccessors(t *testing.T) {
	ids := map[SessionRole]string{
		RoleDev:         "d",
		RolePlanner:     "p",
		RoleTest:        "t",
		RoleDevReview:   "dr",
		RoleTestReview:  "tr",
		RoleFinalReview: "fr",
		RoleTriage:      "tg",
	}
	var st runRecord
	for role, id := range ids {
		st.set(role, id)
	}
	for role, want := range ids {
		if got := st.role(role); got != want {
			t.Errorf("role(%s) = %q, want %q", role, got, want)
		}
	}
}

// TestRecordedSessionRoundTrip pins the record contract: an id recorded for
// a worktree and role reads back for that role only — never for a sibling
// role in the same worktree, and never from another worktree's record.
func TestRecordedSessionRoundTrip(t *testing.T) {
	fakeHome(t)
	ctx := context.Background()
	wt := t.TempDir()

	recordSession(ctx, wt, RoleTest, "sess-t")
	plantTranscript(t, wt, "sess-t")
	id, stale := recordedSession(ctx, wt, RoleTest)
	if id != "sess-t" || stale {
		t.Fatalf("recordedSession = %q (stale=%v), want sess-t live", id, stale)
	}
	for _, role := range []SessionRole{RoleDev, RolePlanner, RoleDevReview, RoleTestReview, RoleFinalReview, RoleTriage} {
		if id, _ := recordedSession(ctx, wt, role); id != "" {
			t.Errorf("role %s resumed %q; one role's session must not serve another", role, id)
		}
	}
	if id, _ := recordedSession(ctx, t.TempDir(), RoleTest); id != "" {
		t.Errorf("another worktree resumed %q; records must not cross trees", id)
	}
}

// TestRecordedSessionOtherRunNeverResumes pins the run scoping: a record
// left by another workflow run never resumes, even with its transcript
// still on disk — sessions do not cross runs. (Unit tests run outside a
// real activity context, so the caller's run id is the empty string.)
func TestRecordedSessionOtherRunNeverResumes(t *testing.T) {
	fakeHome(t)
	ctx := context.Background()
	wt := t.TempDir()

	path, err := sessionStatePath(wt)
	if err != nil {
		t.Fatalf("sessionStatePath: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(sessionState{Worktree: wt, Runs: map[string]runRecord{"run-1": {Dev: "sess-1"}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	plantTranscript(t, wt, "sess-1")

	if id, stale := recordedSession(ctx, wt, RoleDev); id != "" || stale {
		t.Errorf("recordedSession = %q (stale=%v), want no resume across runs", id, stale)
	}
}

// TestRecordedSessionLegacyRecordResumesAcrossUpgrade pins the upgrade
// path: a record written by the old single-RunID binary — run_id and the
// role slots at the top level, no runs map — still serves its session to
// a retry of the same run. (Before the resume lookup rode readSessionState,
// a raw unmarshal of this shape found no per-run slots and the retry
// restarted the conversation from zero.)
func TestRecordedSessionLegacyRecordResumesAcrossUpgrade(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()

	inActivityEnv(t, func(ctx context.Context) error {
		_, runID := taskLogIdentity(ctx)
		path, err := sessionStatePath(wt)
		if err != nil {
			return err
		}
		plantLegacyRecord(t, path, wt, runID, RoleDev, "sess-legacy")
		plantTranscript(t, wt, "sess-legacy")

		id, stale := recordedSession(ctx, wt, RoleDev)
		if id != "sess-legacy" || stale {
			return fmt.Errorf("recordedSession = %q (stale=%v), want sess-legacy live — the old binary's record must still resume", id, stale)
		}
		return nil
	})
}

// TestRecordedSessionLegacyRecordNeverCrossesTreeOrRun pins the scoping on
// the folded shape: a legacy record whose stored worktree differs (the
// slug-collision case) and one left by another run both decode to no
// slots — neither resumes, and neither reports stale (there was never a
// session on record for this caller to lose).
func TestRecordedSessionLegacyRecordNeverCrossesTreeOrRun(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()

	inActivityEnv(t, func(ctx context.Context) error {
		_, runID := taskLogIdentity(ctx)
		path, err := sessionStatePath(wt)
		if err != nil {
			return err
		}

		// A foreign tree's record under this tree's path (the slug
		// collision the read arbitrates by the stored worktree), its run
		// id matching the caller's: only the stored worktree may refuse it.
		plantLegacyRecord(t, path, "/somewhere/else", runID, RoleDev, "sess-foreign")
		plantTranscript(t, wt, "sess-foreign")
		if id, stale := recordedSession(ctx, wt, RoleDev); id != "" || stale {
			return fmt.Errorf("foreign-worktree record resumed %q (stale=%v), want no resume across trees", id, stale)
		}

		// Another run's record in this tree (every old binary's record
		// carries its own run id): the direct call's empty run id — the
		// shape unit tests run under — matches nothing of it.
		plantLegacyRecord(t, path, wt, "run-old", RoleDev, "sess-other")
		plantTranscript(t, wt, "sess-other")
		if id, stale := recordedSession(context.Background(), wt, RoleDev); id != "" || stale {
			return fmt.Errorf("other-run record resumed %q (stale=%v), want no resume across runs", id, stale)
		}
		return nil
	})
}

// TestRecordedSessionStaleWhenTranscriptGone pins the stale signal: a
// session WAS on record but claude pruned its transcript — the caller gets
// stale=true so it can start fresh knowingly instead of resuming blindly.
func TestRecordedSessionStaleWhenTranscriptGone(t *testing.T) {
	fakeHome(t)
	ctx := context.Background()
	wt := t.TempDir()

	recordSession(ctx, wt, RoleDevReview, "sess-gone")
	id, stale := recordedSession(ctx, wt, RoleDevReview)
	if id != "" || !stale {
		t.Errorf("recordedSession = %q (stale=%v), want empty with stale=true", id, stale)
	}
}

// TestRecordedSessionEmptyRoleSkipsFallback pins the one-shot guard: an
// empty role (test-command discovery and every caller that does not chain)
// never resumes, even with a live record on disk.
func TestRecordedSessionEmptyRoleSkipsFallback(t *testing.T) {
	fakeHome(t)
	ctx := context.Background()
	wt := t.TempDir()

	recordSession(ctx, wt, RoleDev, "sess-1")
	plantTranscript(t, wt, "sess-1")
	if id, stale := recordedSession(ctx, wt, ""); id != "" || stale {
		t.Errorf("recordedSession with empty role = %q (stale=%v), want no fallback", id, stale)
	}
}

// TestRecordSessionCollisionResets pins the slug-collision arbitration: a
// record file whose stored worktree differs from the caller's is restarted,
// not merged — two trees' sessions must never mix in one file.
func TestRecordSessionCollisionResets(t *testing.T) {
	fakeHome(t)
	ctx := context.Background()
	wt := t.TempDir()

	path, err := sessionStatePath(wt)
	if err != nil {
		t.Fatalf("sessionStatePath: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path,
		[]byte(`{"worktree":"/somewhere/else","dev":"x","test":"y"}`), 0o644); err != nil {
		t.Fatal(err)
	}

	recordSession(ctx, wt, RoleDev, "sess-mine")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read record: %v", err)
	}
	var st sessionState
	if err := json.Unmarshal(data, &st); err != nil {
		t.Fatalf("parse record: %v", err)
	}
	if st.Worktree != wt || st.Runs[""].Dev != "sess-mine" || st.Runs[""].Test != "" {
		t.Errorf("record after collision = %+v, want a fresh record for %s holding only sess-mine", st, wt)
	}
}

// TestTranscriptIDs pins the snapshot: jsonl transcripts are listed, other
// entries ignored, a missing project dir is a valid empty snapshot (claude
// creates it itself), and an unreadable one disables detection rather than
// risking an old session being mistaken for this round's.
func TestTranscriptIDs(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()

	ids, ok := transcriptIDs(wt)
	if !ok || len(ids) != 0 {
		t.Errorf("transcriptIDs without a project dir = %v, %v; want an empty snapshot", ids, ok)
	}

	dir, err := claudeProjectDir(wt)
	if err != nil {
		t.Fatalf("claudeProjectDir: %v", err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"sess-a.jsonl", "sess-b.jsonl", "notes.txt"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("{}"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	ids, ok = transcriptIDs(wt)
	if !ok || !ids["sess-a"] || !ids["sess-b"] || len(ids) != 2 {
		t.Errorf("transcriptIDs = %v, %v; want exactly sess-a and sess-b", ids, ok)
	}

	t.Setenv("HOME", "")
	if ids, ok = transcriptIDs(t.TempDir()); ok || ids != nil {
		t.Errorf("transcriptIDs without a home = %v, %v; want detection off", ids, ok)
	}
}

// TestRecordNewTranscript pins the recording rule: only a transcript the
// round's snapshot does not already know — the round's own session — gets
// recorded.
func TestRecordNewTranscript(t *testing.T) {
	fakeHome(t)
	ctx := context.Background()
	wt := t.TempDir()
	plantTranscript(t, wt, "sess-old")

	known := map[string]bool{"sess-old": true}
	if recordNewTranscript(ctx, known, wt, RoleDev) {
		t.Error("recordNewTranscript recorded a known transcript")
	}
	if id, _ := recordedSession(ctx, wt, RoleDev); id != "" {
		t.Errorf("record holds %q, want empty", id)
	}

	plantTranscript(t, wt, "sess-new")
	if !recordNewTranscript(ctx, known, wt, RoleDev) {
		t.Error("recordNewTranscript missed the round's new transcript")
	}
	if id, stale := recordedSession(ctx, wt, RoleDev); id != "sess-new" || stale {
		t.Errorf("recorded session = %q (stale=%v), want sess-new live", id, stale)
	}
}

// TestWatchTranscriptsRecordsNewSession pins the polling loop: a transcript
// appearing mid-round is recorded and ends the watch.
func TestWatchTranscriptsRecordsNewSession(t *testing.T) {
	fakeHome(t)
	ctx := context.Background()
	wt := t.TempDir()
	old := transcriptScanInterval
	transcriptScanInterval = 5 * time.Millisecond
	t.Cleanup(func() { transcriptScanInterval = old })

	done := make(chan struct{})
	go func() {
		defer close(done)
		watchTranscripts(ctx, map[string]bool{}, wt, RoleTest, make(chan struct{}))
	}()

	// The transcript lands after the watch is already polling — claude
	// creates it moments after spawn.
	time.Sleep(20 * time.Millisecond)
	plantTranscript(t, wt, "sess-late")

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("watchTranscripts kept polling after the round's transcript appeared")
	}
	if id, _ := recordedSession(ctx, wt, RoleTest); id != "sess-late" {
		t.Errorf("recorded session = %q, want sess-late", id)
	}
}

// TestWatchTranscriptsStopsWhenClosed pins the round-end exit: a closed
// stop channel ends the watch without recording anything.
func TestWatchTranscriptsStopsWhenClosed(t *testing.T) {
	fakeHome(t)
	ctx := context.Background()
	wt := t.TempDir()
	stop := make(chan struct{})
	close(stop)

	done := make(chan struct{})
	go func() {
		defer close(done)
		watchTranscripts(ctx, map[string]bool{}, wt, RoleTest, stop)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("watchTranscripts ignored the stop channel")
	}
	if id, _ := recordedSession(ctx, wt, RoleTest); id != "" {
		t.Errorf("record holds %q after a stop with no transcript, want empty", id)
	}
}

// TestBrokenResume pins the fresh-start classification: a plain failure is
// worth one fresh start, while everything that says nothing about the
// conversation — a killed round (including the ceiling kill), an exhausted
// provider, a busy slot, a round that never launched, a round the window
// preflight refused (its prompt size is session-independent, so no fresh
// start shrinks it), a stuck round (the ruled no-retry face: a fresh
// session would re-enter the very silence the round was killed for), a
// no-delivery round (same ruled face: a fresh session would regenerate the
// same prose into the same deliver-contract kill), a detached round (same
// ruled face: the daemon already drives the conversation — a fresh start
// would put a second driver on it), a local-integration
// failure (same ruled face: the dead MCP transport, hook, or missing
// ai-memory command is there regardless of which conversation serves the
// round), a cancelled or expired context — keeps the round as it is.
func TestBrokenResume(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"plain failure", errors.New("no conversation found with session ID: sess-1"), true},
		{"killed round", fmt.Errorf("wrap: %w", ErrAgentKilled), false},
		{"api exhausted", fmt.Errorf("wrap: %w", ErrAPIExhausted), false},
		{"slots busy", fmt.Errorf("wrap: %w", ErrAgentSlotsBusy), false},
		{"agent never launched", fmt.Errorf("%w: exec: not found", errAgentStart), false},
		{"window preflight refusal", fmt.Errorf("run jailed: %w: pi round refused before launch", ErrPromptOverWindow), false},
		{"stuck round", fmt.Errorf("wrap: %w", ErrAgentStuck), false},
		{"no-delivery round", fmt.Errorf("wrap: %w", ErrAgentNoDelivery), false},
		{"detached round", fmt.Errorf("wrap: %w", ErrAgentDetached), false},
		{"local-integration failure", fmt.Errorf("wrap: %w", ErrAgentIntegration), false},
		{"cancelled", fmt.Errorf("wrap: %w", context.Canceled), false},
		{"deadline exceeded", context.DeadlineExceeded, false},
	}
	for _, c := range cases {
		if got := brokenResume(c.err); got != c.want {
			t.Errorf("brokenResume(%s: %v) = %v, want %v", c.name, c.err, got, c.want)
		}
	}
}

// plantTranscript fakes claude's own record of a session: the transcript
// file under the worktree's project dir, which the activities watch.
func plantTranscript(t *testing.T, worktree, id string) {
	t.Helper()
	dir, err := claudeProjectDir(worktree)
	if err != nil {
		t.Fatalf("claudeProjectDir: %v", err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir project dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, id+".jsonl"),
		[]byte("{\"type\":\"system\",\"subtype\":\"init\"}\n"), 0o644); err != nil {
		t.Fatalf("write transcript: %v", err)
	}
}

// plantLegacyRecord writes the session record in the old single-RunID
// binary's shape — the worktree, the run id, and the role slots all at the
// top level, no runs map — the on-disk shape a retry across the upgrade
// must still resume from. The stored worktree and the path it is written
// to are separate on purpose: the path slug can collide two trees into one
// file, and the stored worktree is what the read arbitrates by.
func plantLegacyRecord(t *testing.T, path, storedWorktree, runID string, role SessionRole, id string) {
	t.Helper()
	var slots runRecord
	slots.set(role, id)
	data, err := json.Marshal(struct {
		Worktree string `json:"worktree"`
		RunID    string `json:"run_id"`
		runRecord
	}{storedWorktree, runID, slots})
	if err != nil {
		t.Fatalf("marshal legacy record: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir record dir: %v", err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write legacy record: %v", err)
	}
}

// shortTranscriptScan makes the transcript watcher poll fast enough for
// tests to observe it; restored on cleanup.
func shortTranscriptScan(t *testing.T) {
	t.Helper()
	old := transcriptScanInterval
	transcriptScanInterval = 20 * time.Millisecond
	t.Cleanup(func() { transcriptScanInterval = old })
}

// TestRunJailedAgentActivityRecordsKilledRoundSession pins the incident
// this feature exists for: a round killed at its ceiling never returns a
// result carrying a session id, but its conversation is still on record by
// the time the round dies — sourced from claude's own transcript file, not
// from anything the round printed.
func TestRunJailedAgentActivityRecordsKilledRoundSession(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()
	slug := pathSlug(wt)
	newStubLog(t)
	shortTranscriptScan(t)
	// The stub plays claude: it creates its transcript at session start,
	// works a while, then dies to a signal mid-round.
	stubBin(t, "ai-jail", `mkdir -p "$HOME/.claude/projects/`+slug+`"
printf '%s\n' '{"type":"system","subtype":"init"}' > "$HOME/.claude/projects/`+slug+`/sess-att-1.jsonl"
sleep 0.3
kill -9 $$`)

	_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "implement",
		Role:         RoleDev,
	})
	if !errors.Is(err, ErrAgentKilled) {
		t.Fatalf("error = %v, want ErrAgentKilled", err)
	}
	id, stale := recordedSession(context.Background(), wt, RoleDev)
	if id != "sess-att-1" || stale {
		t.Errorf("recorded session = %q (stale=%v), want sess-att-1 live — the killed round's conversation must be resumable", id, stale)
	}
}

// TestRunJailedAgentActivityResumesRecordedSession pins the retry path: a
// round whose workflow-provided SessionID is empty — the retry after a
// round killed at its ceiling, licensed by RetryAttempt — resumes the
// recorded conversation instead of restarting from zero.
func TestRunJailedAgentActivityResumesRecordedSession(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()
	slug := pathSlug(wt)
	log := newStubLog(t)
	shortTranscriptScan(t)
	// Round one: killed mid-flight, but its transcript outlives it.
	stubBin(t, "ai-jail", `mkdir -p "$HOME/.claude/projects/`+slug+`"
printf '%s\n' '{"type":"system","subtype":"init"}' > "$HOME/.claude/projects/`+slug+`/sess-att-1.jsonl"
kill -9 $$`)
	if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "implement",
		Role:         RoleDev,
	}); !errors.Is(err, ErrAgentKilled) {
		t.Fatalf("first round error = %v, want ErrAgentKilled", err)
	}

	// Round two: the retry, with no workflow-provided id and the retry
	// license set — the workflow latches it once the killed attempt
	// actually launched.
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","subtype":"success","result":"continued","session_id":"sess-att-2"}'; exit 0`)
	res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "continue the work",
		Role:         RoleDev,
		RetryAttempt: true,
	})
	if err != nil {
		t.Fatalf("retry round: %v", err)
	}
	if res.SessionID != "sess-att-2" {
		t.Errorf("res.SessionID = %q, want sess-att-2", res.SessionID)
	}

	calls := readCalls(t, log)
	if len(calls) != 2 {
		t.Fatalf("ai-jail called %d times, want 2 (killed round, retry)", len(calls))
	}
	if contains(calls[0].Args, "--resume") {
		t.Errorf("killed round args %v must not resume anything (no id existed yet)", calls[0].Args)
	}
	if !contains(calls[1].Args, "--resume") || !contains(calls[1].Args, "sess-att-1") {
		t.Errorf("retry args %v should resume the recorded session sess-att-1", calls[1].Args)
	}
}

// TestRunJailedAgentActivityFirstAttemptNeverResumes pins the leak guard on
// the recorded-session fallback: a live record and transcript for this
// worktree's role are not enough — a first attempt (RetryAttempt unset)
// starts fresh even when the fallback's every other gate would pass. The
// record it would resolve is another phase's conversation whenever the run
// already ran this role: the live leak where the slim parse round (RoleDev
// like the planner, same worktree) opened on the planner's whole
// exploration. Only a genuine retry — the workflow's RetryAttempt latch —
// may resume.
func TestRunJailedAgentActivityFirstAttemptNeverResumes(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()
	log := newStubLog(t)
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","subtype":"success","result":"fresh","session_id":"sess-first"}'; exit 0`)
	// A live record for this role with its transcript on disk: every
	// pre-flight gate the fallback checks would pass.
	recordSession(context.Background(), wt, RoleDev, "sess-other-phase")
	plantTranscript(t, wt, "sess-other-phase")

	res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "first attempt",
		Role:         RoleDev,
	})
	if err != nil {
		t.Fatalf("RunJailedAgentActivity: %v", err)
	}
	if res.SessionID != "sess-first" {
		t.Errorf("res.SessionID = %q, want the fresh session", res.SessionID)
	}
	calls := readCalls(t, log)
	if len(calls) != 1 {
		t.Fatalf("ai-jail called %d times, want 1", len(calls))
	}
	if contains(calls[0].Args, "--resume") || contains(calls[0].Args, "sess-other-phase") {
		t.Errorf("first attempt resumed the recorded session: %v", calls[0].Args)
	}
}

// TestRunJailedAgentActivityFallbackGuards pins the two guards on the
// recorded-session fallback: an empty role (one-shot rounds) never resumes,
// and an agent without --resume support never resumes.
func TestRunJailedAgentActivityFallbackGuards(t *testing.T) {
	for _, tc := range []struct {
		name  string
		role  SessionRole
		agent string
	}{
		{"empty role skips the fallback", "", ""},
		{"non-claude agent skips the fallback", RoleDev, "opencode"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fakeHome(t)
			wt := t.TempDir()
			log := newStubLog(t)
			stubBin(t, "ai-jail", "echo OUTPUT; exit 0")
			if tc.agent != "" {
				t.Setenv("DAEDALUS_AGENT", tc.agent)
			}
			// A live record is on disk for the dev conversation.
			recordSession(context.Background(), wt, RoleDev, "sess-1")
			plantTranscript(t, wt, "sess-1")

			if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
				WorktreePath: wt,
				Prompt:       "discover the test command",
				Role:         tc.role,
			}); err != nil {
				t.Fatalf("RunJailedAgentActivity: %v", err)
			}

			calls := readCalls(t, log)
			if len(calls) != 1 {
				t.Fatalf("ai-jail called %d times, want 1", len(calls))
			}
			if contains(calls[0].Args, "--resume") || contains(calls[0].Args, "sess-1") {
				t.Errorf("%s: round resumed a recorded session: %v", tc.name, calls[0].Args)
			}
		})
	}
}

// TestRunJailedAgentActivityStaleRecordStartsFresh pins the stale guard: a
// record whose transcript claude pruned is not resumed — and does not fail
// the round; it starts fresh instead.
func TestRunJailedAgentActivityStaleRecordStartsFresh(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()
	log := newStubLog(t)
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","subtype":"success","result":"fresh","session_id":"sess-2"}'; exit 0`)
	// On record, but its transcript is gone (claude pruned it).
	recordSession(context.Background(), wt, RoleDev, "sess-gone")

	res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "retry",
		Role:         RoleDev,
	})
	if err != nil {
		t.Fatalf("stale record must not fail the round, got %v", err)
	}
	if res.Text != "fresh" {
		t.Errorf("res.Text = %q, want the fresh round's output", res.Text)
	}
	calls := readCalls(t, log)
	if len(calls) != 1 {
		t.Fatalf("ai-jail called %d times, want 1", len(calls))
	}
	if contains(calls[0].Args, "--resume") || contains(calls[0].Args, "sess-gone") {
		t.Errorf("stale record was resumed: %v", calls[0].Args)
	}
}

// TestRunJailedAgentActivityBrokenResumeRetriesFresh pins the fresh-start
// fallback: when the resumed conversation itself is dead anyway (a miss the
// pre-flight check could not catch), the round retries once without
// --resume instead of failing — and the record is left for the fresh
// round's own transcript to overwrite.
func TestRunJailedAgentActivityBrokenResumeRetriesFresh(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()
	log := newStubLog(t)
	stubBin(t, "ai-jail", `for a in "$@"; do
  if [ "$a" = "sess-dead" ]; then
    echo 'claude: no conversation found with session ID sess-dead' >&2
    exit 1
  fi
done
printf '%s\n' '{"type":"result","subtype":"success","result":"fresh ok","session_id":"sess-fresh"}'; exit 0`)
	// Live-looking record: the pre-flight passes, claude rejects the resume.
	recordSession(context.Background(), wt, RoleDev, "sess-dead")
	plantTranscript(t, wt, "sess-dead")

	res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "retry",
		Role:         RoleDev,
		RetryAttempt: true,
	})
	if err != nil {
		t.Fatalf("broken resume must get one fresh start, got %v", err)
	}
	if res.Text != "fresh ok" {
		t.Errorf("res.Text = %q, want the fresh retry's output", res.Text)
	}

	calls := readCalls(t, log)
	if len(calls) != 2 {
		t.Fatalf("ai-jail called %d times, want 2 (failed resume, fresh retry)", len(calls))
	}
	if !contains(calls[0].Args, "sess-dead") {
		t.Errorf("first attempt args %v should resume sess-dead", calls[0].Args)
	}
	if contains(calls[1].Args, "--resume") || contains(calls[1].Args, "sess-dead") {
		t.Errorf("fresh retry args %v must start clean", calls[1].Args)
	}
	// The record is deliberately untouched: only the fresh round's own
	// transcript overwrites the dead id.
	if id, _ := recordedSession(context.Background(), wt, RoleDev); id != "sess-dead" {
		t.Errorf("record holds %q after the fresh retry, want the dead id left alone", id)
	}
}

// TestRunJailedAgentActivityKilledResumeNotRetriedFresh pins the exclusion:
// a resumed round killed by a signal is not given a fresh start — the kill
// (including the activity-ceiling kill) says nothing about the conversation,
// and the workflow's timeout accounting depends on the kill staying a kill.
func TestRunJailedAgentActivityKilledResumeNotRetriedFresh(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()
	log := newStubLog(t)
	stubBin(t, "ai-jail", `for a in "$@"; do
  if [ "$a" = "sess-live" ]; then kill -9 $$; fi
done
echo SHOULD-NOT-RUN; exit 0`)
	recordSession(context.Background(), wt, RoleDev, "sess-live")
	plantTranscript(t, wt, "sess-live")

	_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "retry",
		Role:         RoleDev,
		RetryAttempt: true,
	})
	if !errors.Is(err, ErrAgentKilled) {
		t.Fatalf("error = %v, want ErrAgentKilled", err)
	}
	if calls := readCalls(t, log); len(calls) != 1 {
		t.Fatalf("ai-jail called %d times, want 1 — a killed resume must not be retried fresh", len(calls))
	}
}

// TestRunJailedReviewerActivityResumesRecordedSession pins the reviewer
// counterpart: a review with no workflow-provided id resumes the recorded
// conversation for its own role — the long review killed at its ceiling
// used to restart from zero and never deliver a verdict.
func TestRunJailedReviewerActivityResumesRecordedSession(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()
	log := newStubLog(t)
	stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M foo.go\n'; fi
exit 0`)
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","subtype":"success","result":"Fine.\nAPPROVED","session_id":"rev-2"}'; exit 0`)
	// A previous review attempt was cut off at its ceiling, leaving its
	// transcript behind.
	recordSession(context.Background(), wt, RoleTestReview, "rev-cut")
	plantTranscript(t, wt, "rev-cut")

	res, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
		WorktreePath: wt,
		Focus:        "the test suite",
		Role:         RoleTestReview,
	})
	if err != nil {
		t.Fatalf("RunJailedReviewerActivity: %v", err)
	}
	if !res.Approved {
		t.Error("Approved = false, want true")
	}

	calls := readCalls(t, log)
	if len(calls) != 7 {
		t.Fatalf("%d subprocess calls, want 7 (diff digest's add/diff HEAD/reset, then the prompt diff's add/diff HEAD/reset, then ai-jail)", len(calls))
	}
	if !contains(calls[6].Args, "--resume") || !contains(calls[6].Args, "rev-cut") {
		t.Errorf("review args %v should resume the recorded reviewer session rev-cut", calls[6].Args)
	}
}

// TestRunJailedReviewerActivityBrokenResumeRetriesFresh pins the reviewer's
// copy of the fresh-start fallback: a rejected resume gets one fresh review
// round instead of failing the review.
func TestRunJailedReviewerActivityBrokenResumeRetriesFresh(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()
	log := newStubLog(t)
	stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M foo.go\n'; fi
exit 0`)
	stubBin(t, "ai-jail", `for a in "$@"; do
  if [ "$a" = "rev-dead" ]; then
    echo 'claude: no conversation found with session ID rev-dead' >&2
    exit 1
  fi
done
printf '%s\n' '{"type":"result","subtype":"success","result":"Looks good.\nAPPROVED","session_id":"rev-fresh"}'; exit 0`)
	recordSession(context.Background(), wt, RoleDevReview, "rev-dead")
	plantTranscript(t, wt, "rev-dead")

	res, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
		WorktreePath: wt,
		Focus:        "the implementation",
		Role:         RoleDevReview,
	})
	if err != nil {
		t.Fatalf("broken resume must get one fresh start, got %v", err)
	}
	if !res.Approved {
		t.Error("Approved = false, want true from the fresh retry")
	}

	calls := readCalls(t, log)
	// 2 failed rounds (git add, git diff, ai-jail) + 1 fresh round's jail
	// call: the fresh round re-runs git too, but only the jail calls carry
	// --resume; count them.
	var jailCalls []stubCall
	for _, c := range calls {
		if len(c.Args) > 0 && c.Args[0] == "--worktree" {
			jailCalls = append(jailCalls, c)
		}
	}
	if len(jailCalls) != 2 {
		t.Fatalf("ai-jail called %d times, want 2 (failed resume, fresh retry)", len(jailCalls))
	}
	if !contains(jailCalls[0].Args, "rev-dead") {
		t.Errorf("first review args %v should resume rev-dead", jailCalls[0].Args)
	}
	if contains(jailCalls[1].Args, "--resume") || contains(jailCalls[1].Args, "rev-dead") {
		t.Errorf("fresh review args %v must start clean", jailCalls[1].Args)
	}
}

// TestRunJailedReviewerActivityEmptyDiffBlindHalt pins the empty-diff
// detector's halt arm: a collected diff that is empty while the branch's
// HEAD has moved past the recorded base is a blind collection — the work
// lives in commits the diff against HEAD cannot see — and halts with the
// NEEDS_MAINTAINER verdict naming the base..head range before any reviewer
// round runs on nothing.
func TestRunJailedReviewerActivityEmptyDiffBlindHalt(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()
	log := newStubLog(t)
	// Empty worktree diff; HEAD resolves to a sha past the recorded base.
	stubBin(t, "git", `if [ "$3" = "rev-parse" ]; then printf 'head999\n'; fi
exit 0`)
	// The reviewer must never run: the stub fails loudly if it does.
	stubBin(t, "ai-jail", `echo "the reviewer must not run on a blind collection" >&2; exit 1`)

	res, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
		WorktreePath: wt,
		Focus:        "the implementation",
		Role:         RoleDevReview,
		BaseHead:     "base111",
	})
	if err != nil {
		t.Fatalf("the blind state halts with a verdict, not an error: %v", err)
	}
	if !res.NeedsMaintainer {
		t.Error("NeedsMaintainer = false, want the blind-collection halt")
	}
	if !strings.Contains(res.Comments, "base111..head999") {
		t.Errorf("halt comments %q should name the base..head range", res.Comments)
	}
	for _, call := range readCalls(t, log) {
		if len(call.Args) > 0 && call.Args[0] == "--worktree" {
			t.Errorf("ai-jail ran for a blind collection: %v", call.Args)
		}
	}
}

// TestRunJailedReviewerActivityEmptyDiffDecides pins the detector's
// pass-through arms: an empty diff with HEAD still at the recorded base is a
// legitimately empty round the reviewer must rule on; an unrecorded base (a
// worktree predating the field, an unborn HEAD) and the hand-off claim
// review both leave the detector off — the ordinary review runs in every
// one.
func TestRunJailedReviewerActivityEmptyDiffDecides(t *testing.T) {
	for _, c := range []struct {
		name        string
		baseHead    string
		head        string
		claimReview bool
	}{
		{"head at base is a real empty round", "base111", "base111", false},
		{"an unrecorded base disables the detector", "", "head999", false},
		{"the hand-off claim review is exempt", "base111", "head999", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			fakeHome(t)
			wt := t.TempDir()
			log := newStubLog(t)
			// Empty worktree diff; HEAD resolves to the case's sha.
			stubBin(t, "git", `if [ "$3" = "rev-parse" ]; then printf '`+c.head+`\n'; fi
exit 0`)
			stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","subtype":"success","result":"Nothing to review yet.\nCHANGES_REQUESTED","session_id":"rev-1"}'; exit 0`)

			res, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
				WorktreePath: wt,
				Focus:        "the implementation",
				Role:         RoleDevReview,
				BaseHead:     c.baseHead,
				ClaimReview:  c.claimReview,
			})
			if err != nil {
				t.Fatalf("RunJailedReviewerActivity: %v", err)
			}
			if res.NeedsMaintainer {
				t.Error("NeedsMaintainer = true, want the ordinary review to run")
			}
			var jailCalls int
			for _, call := range readCalls(t, log) {
				if len(call.Args) > 0 && call.Args[0] == "--worktree" {
					jailCalls++
				}
			}
			if jailCalls != 1 {
				t.Errorf("ai-jail called %d times, want 1 (the reviewer saw the empty diff)", jailCalls)
			}
		})
	}
}

// TestRunJailedReviewerActivityBlindProbeErrorFails pins the detector's
// error arm: a HEAD that cannot be resolved during the blind check is a git
// failure the activity surfaces, never a silent "not moved" that would
// blanket-approve a blind review.
func TestRunJailedReviewerActivityBlindProbeErrorFails(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()
	newStubLog(t)
	stubBin(t, "git", `if [ "$3" = "rev-parse" ]; then exit 1; fi
exit 0`)
	stubBin(t, "ai-jail", `echo "the reviewer must not run" >&2; exit 1`)

	_, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
		WorktreePath: wt,
		Focus:        "the implementation",
		Role:         RoleDevReview,
		BaseHead:     "base111",
	})
	if err == nil || !strings.Contains(err.Error(), "resolve worktree HEAD") {
		t.Fatalf("error = %v, want the HEAD resolution failure surfaced", err)
	}
}

// TestCleanupWorktreeActivityRemovesSessionRecord pins the litter control:
// the worktree's session record goes away with the worktree it is keyed to.
func TestCleanupWorktreeActivityRemovesSessionRecord(t *testing.T) {
	home := fakeHome(t)
	newStubLog(t)
	stubBin(t, "git", "exit 0")
	wt := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
	recordSession(context.Background(), wt, RoleDev, "sess-1")

	if err := CleanupWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42-7",
	}); err != nil {
		t.Fatalf("CleanupWorktreeActivity: %v", err)
	}

	path, err := sessionStatePath(wt)
	if err != nil {
		t.Fatalf("sessionStatePath: %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Errorf("session record survived the worktree's cleanup (stat err = %v)", err)
	}
}

// TestCleanupWorktreeActivityStopsHandsServeDaemon pins the cleanup's
// first step: a recorded hands serve daemon dies before the worktree does
// — the SIGTERM→SIGKILL face, its record and socket going with it — so
// the daemon's mounts and socket go with a stopped daemon rather than a
// live one. The socket file's removal is the ordering witness: only the
// deliberate stop removes it; a straggler sweep never touches records or
// sockets.
func TestCleanupWorktreeActivityStopsHandsServeDaemon(t *testing.T) {
	home := fakeHome(t)
	newStubLog(t)
	stubBin(t, "git", "exit 0")
	wt := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
	dummy := startDummyProcess(t, "hands", "serve", wt)
	pidFile := handsServePidPath(wt)
	if err := os.MkdirAll(filepath.Dir(pidFile), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pidFile, []byte(fmt.Sprintf(`{"pid":%d,"key":"k"}`, dummy.pid)), 0o600); err != nil {
		t.Fatal(err)
	}
	socket := handsServeSocketPath(wt)
	if err := os.MkdirAll(filepath.Dir(socket), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(socket, []byte(""), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := CleanupWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42-7",
	}); err != nil {
		t.Fatalf("CleanupWorktreeActivity: %v", err)
	}

	select {
	case <-dummy.done:
	case <-time.After(5 * time.Second):
		t.Fatalf("hands serve daemon pid %d survived the cleanup", dummy.pid)
	}
	if _, err := os.Stat(pidFile); !os.IsNotExist(err) {
		t.Errorf("pid record survived the cleanup (stat err = %v)", err)
	}
	if _, err := os.Stat(socket); !os.IsNotExist(err) {
		t.Errorf("socket file survived the cleanup (stat err = %v)", err)
	}
}

// plantPiSession fakes pi's own record of a session: the session file under
// the worktree's per-directory session dir, which the activities watch. The
// file name follows pi's <timestamp>_<session-id>.jsonl layout.
func plantPiSession(t *testing.T, worktree, id string) {
	t.Helper()
	dir, err := piSessionsDir(worktree)
	if err != nil {
		t.Fatalf("piSessionsDir: %v", err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir sessions dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "20260920_000000_"+id+".jsonl"),
		[]byte("{\"type\":\"session\"}\n"), 0o644); err != nil {
		t.Fatalf("write session file: %v", err)
	}
}

// TestPiSessionsDir pins the session-dir encoding: pi's own per-working-
// directory layout — leading separator stripped, '/', '\', and ':' each
// replaced with '-', wrapped in dashes — under the home's sessions root.
// Without a home the dir cannot be resolved.
func TestPiSessionsDir(t *testing.T) {
	home := fakeHome(t)
	dir, err := piSessionsDir("/tmp/a:b/c")
	if err != nil {
		t.Fatalf("piSessionsDir: %v", err)
	}
	want := filepath.Join(home, ".pi", "agent", "sessions", "--tmp-a-b-c--")
	if dir != want {
		t.Errorf("piSessionsDir = %q, want %q", dir, want)
	}

	t.Setenv("HOME", "")
	if _, err := piSessionsDir("/tmp/x"); err == nil {
		t.Error("piSessionsDir without a home = nil error, want one")
	}
}

// TestPiSessionID pins the id extraction from pi's session file names: the
// last underscore-separated field of the base name; non-jsonl entries and
// names without an underscore hold no id.
func TestPiSessionID(t *testing.T) {
	for _, c := range []struct {
		name string
		want string
		ok   bool
	}{
		{"20260920_103000_sess-1.jsonl", "sess-1", true},
		{"a_b_c.jsonl", "c", true},
		{"nounderscore.jsonl", "", false},
		{"notes.txt", "", false},
	} {
		got, ok := piSessionID(c.name)
		if got != c.want || ok != c.ok {
			t.Errorf("piSessionID(%q) = %q, %v; want %q, %v", c.name, got, ok, c.want, c.ok)
		}
	}
}

// TestPiTranscriptIDs pins the pi snapshot: session files are listed by
// their extracted id, other entries ignored, a missing sessions dir is a
// valid empty snapshot (pi creates it itself), and an unreadable one
// disables detection rather than risking an old session being mistaken for
// this round's.
func TestPiTranscriptIDs(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()

	ids, ok := piTranscriptIDs(wt)
	if !ok || len(ids) != 0 {
		t.Errorf("piTranscriptIDs without a sessions dir = %v, %v; want an empty snapshot", ids, ok)
	}

	plantPiSession(t, wt, "sess-a")
	plantPiSession(t, wt, "sess-b")
	dir, err := piSessionsDir(wt)
	if err != nil {
		t.Fatalf("piSessionsDir: %v", err)
	}
	for _, name := range []string{"notes.txt", "noid.jsonl"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("{}"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	ids, ok = piTranscriptIDs(wt)
	if !ok || !ids["sess-a"] || !ids["sess-b"] || len(ids) != 2 {
		t.Errorf("piTranscriptIDs = %v, %v; want exactly sess-a and sess-b", ids, ok)
	}

	t.Setenv("HOME", "")
	if ids, ok = piTranscriptIDs(t.TempDir()); ok || ids != nil {
		t.Errorf("piTranscriptIDs without a home = %v, %v; want detection off", ids, ok)
	}
}

// TestRecordedPiSession pins the pi fallback: a recorded id reads back live
// while pi holds its session file, other roles get nothing, a pruned file
// reports stale, and the per-agent dispatch routes pi to pi's session dir —
// not claude's transcripts.
func TestRecordedPiSession(t *testing.T) {
	fakeHome(t)
	ctx := context.Background()
	wt := t.TempDir()

	recordSession(ctx, wt, RoleDev, "sess-pi")
	plantPiSession(t, wt, "sess-pi")

	id, stale := recordedPiSession(ctx, wt, RoleDev)
	if id != "sess-pi" || stale {
		t.Fatalf("recordedPiSession = %q (stale=%v), want sess-pi live", id, stale)
	}
	if id, _ := recordedPiSession(ctx, wt, RoleTest); id != "" {
		t.Errorf("role %s resumed %q; one role's session must not serve another", RoleTest, id)
	}

	if id, stale := recordedAgentSession(ctx, "pi", wt, RoleDev); id != "sess-pi" || stale {
		t.Errorf("recordedAgentSession(pi) = %q (stale=%v), want sess-pi live", id, stale)
	}
	// Claude's dispatch looks in claude's own transcripts, where this
	// session does not exist — the record reads stale, never resumable.
	if id, stale := recordedAgentSession(ctx, "claude", wt, RoleDev); id != "" || !stale {
		t.Errorf("recordedAgentSession(claude) = %q (stale=%v), want empty and stale", id, stale)
	}

	if err := os.Remove(func() string {
		dir, err := piSessionsDir(wt)
		if err != nil {
			t.Fatalf("piSessionsDir: %v", err)
		}
		return filepath.Join(dir, "20260920_000000_sess-pi.jsonl")
	}()); err != nil {
		t.Fatal(err)
	}
	if id, stale := recordedPiSession(ctx, wt, RoleDev); id != "" || !stale {
		t.Errorf("recordedPiSession after pruning = %q (stale=%v), want empty with stale=true", id, stale)
	}
}

// TestRecordNewPiTranscript pins the pi recording rule: only a session file
// the round's snapshot does not already know — the round's own session —
// gets recorded.
func TestRecordNewPiTranscript(t *testing.T) {
	fakeHome(t)
	ctx := context.Background()
	wt := t.TempDir()
	plantPiSession(t, wt, "sess-old")

	known := map[string]bool{"sess-old": true}
	if recordNewPiTranscript(ctx, known, wt, RoleDev) {
		t.Error("recordNewPiTranscript recorded a known session file")
	}
	if id, _ := recordedPiSession(ctx, wt, RoleDev); id != "" {
		t.Errorf("record holds %q, want empty", id)
	}

	plantPiSession(t, wt, "sess-new")
	if !recordNewPiTranscript(ctx, known, wt, RoleDev) {
		t.Error("recordNewPiTranscript missed the round's new session file")
	}
	if id, stale := recordedPiSession(ctx, wt, RoleDev); id != "sess-new" || stale {
		t.Errorf("recorded session = %q (stale=%v), want sess-new live", id, stale)
	}
}

// TestRunJailedAgentActivityPiRecordsKilledRoundSessionAndResumes pins the
// pi path end to end: a killed pi round's conversation is on record from
// pi's own session dir by the time the round dies, and the retry — with no
// workflow-provided id and the RetryAttempt license — resumes it via pi's
// --session flag, not claude's --resume.
func TestRunJailedAgentActivityPiRecordsKilledRoundSessionAndResumes(t *testing.T) {
	scrubBugFilingEnv(t)
	home := piTestHome(t)
	nodeRoot := stubPiNode(t)
	wt := t.TempDir()
	sessionsDir, err := piSessionsDir(wt)
	if err != nil {
		t.Fatalf("piSessionsDir: %v", err)
	}
	log := newStubLog(t)
	shortTranscriptScan(t)
	t.Setenv("DAEDALUS_AGENT", "pi")
	// Round one: killed mid-flight, but pi's session file outlives it.
	stubBin(t, "ai-jail", `mkdir -p '`+sessionsDir+`'
printf '%s\n' '{"type":"session","id":"sess-pi-1"}' > '`+sessionsDir+`/20260920_000000_sess-pi-1.jsonl'
kill -9 $$`)
	if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "implement",
		Role:         RoleDev,
	}); !errors.Is(err, ErrAgentKilled) {
		t.Fatalf("first round error = %v, want ErrAgentKilled", err)
	}
	if id, stale := recordedPiSession(context.Background(), wt, RoleDev); id != "sess-pi-1" || stale {
		t.Fatalf("recorded session = %q (stale=%v), want sess-pi-1 live — the killed round's conversation must be resumable", id, stale)
	}

	// Round two: the retry, with no workflow-provided id.
	stubBin(t, "ai-jail", `printf '%s\n' `+
		`'{"type":"session","id":"sess-pi-2"}' `+
		`'{"type":"message_end","message":{"content":[{"type":"text","text":"continued"}]}}'
printf '%s\n' '{"type":"session"}' > '`+sessionsDir+`/20260920_000001_sess-pi-2.jsonl'
exit 0`)
	res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "continue the work",
		Role:         RoleDev,
		RetryAttempt: true,
	})
	if err != nil {
		t.Fatalf("retry round: %v", err)
	}
	if res.SessionID != "sess-pi-2" {
		t.Errorf("res.SessionID = %q, want sess-pi-2", res.SessionID)
	}
	if res.Text != "continued" {
		t.Errorf("res.Text = %q, want %q", res.Text, "continued")
	}

	calls := readCalls(t, log)
	if len(calls) != 2 {
		t.Fatalf("ai-jail called %d times, want 2 (killed round, retry)", len(calls))
	}
	assertArgs(t, calls[0].Args, slices.Concat(
		[]string{"--worktree", "--no-save-config", "--allow-host", "api.openai.com"},
		roundEnvRiders(calls[0].Env),
		[]string{
			"--mask",
			".claude/settings.json",
			"--mask",
			".claude/settings.local.json",
			"--mask",
			homeClaudeMask(t),
			// pi's state tree mounts explicitly (piJailMounts) — the same
			// mount the session tracking below reads through, with the
			// managed node runtime root riding second.
			"--rw-map",
			filepath.Join(home, ".pi") + ":" + filepath.Join(home, ".pi"),
			"--rw-map",
			nodeRoot + ":" + nodeRoot,
			"--",
			"pi",
			"--mode",
			"json",
			"-p",
		},
	), "killed pi round")
	if !contains(calls[1].Args, "--session") || !contains(calls[1].Args, "sess-pi-1") {
		t.Errorf("retry args %v should resume the recorded session sess-pi-1 via --session", calls[1].Args)
	}
	if contains(calls[1].Args, "--resume") {
		t.Errorf("retry args %v must not use claude's --resume", calls[1].Args)
	}
}

// TestRunJailedReviewerActivityJailSpecRelay pins the reviewer's jail
// carve-out at the activity boundary: only a TaskTouchesJail review reads
// the worktree's .ai-jail and relays it into the prompt (non-empty content
// verbatim, an emptied spec as an explicit marker so the audit is never
// blind), while a review without the flag leaves the file alone even when
// it is present.
func TestRunJailedReviewerActivityJailSpecRelay(t *testing.T) {
	scrubBugFilingEnv(t)
	fakeHome(t)

	for _, tc := range []struct {
		name        string
		touchesJail bool
		spec        string
		want        string
		wantAbsent  string
	}{
		{
			name:        "spec relayed",
			touchesJail: true,
			spec:        "grant read /etc/hosts\n",
			want:        "grant read /etc/hosts",
			wantAbsent:  "(the spec file is empty)",
		},
		{
			name:        "emptied spec relayed as marker",
			touchesJail: true,
			spec:        "",
			want:        "(the spec file is empty)",
		},
		{
			name:        "no flag leaves the file alone",
			touchesJail: false,
			spec:        "grant read /etc/hosts\n",
			wantAbsent:  "relayed here because git ignores it",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wt := t.TempDir()
			log := newStubLog(t)
			stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M foo.go\n'; fi
exit 0`)
			stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","subtype":"success","result":"Fine.\nAPPROVED","session_id":"rev-1"}'; exit 0`)
			if err := os.WriteFile(filepath.Join(wt, ".ai-jail"), []byte(tc.spec), 0o644); err != nil {
				t.Fatal(err)
			}

			_, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
				WorktreePath:    wt,
				Focus:           "the implementation",
				Role:            RoleDevReview,
				TaskTouchesJail: tc.touchesJail,
			})
			if err != nil {
				t.Fatalf("RunJailedReviewerActivity: %v", err)
			}

			var jail *stubCall
			calls := readCalls(t, log)
			for i, c := range calls {
				if len(c.Args) > 0 && c.Args[0] == "--worktree" {
					jail = &calls[i]
				}
			}
			if jail == nil {
				t.Fatal("no ai-jail call recorded")
			}
			if tc.want != "" && !strings.Contains(jail.Stdin, tc.want) {
				t.Errorf("review prompt %q should contain %q", jail.Stdin, tc.want)
			}
			if tc.wantAbsent != "" && strings.Contains(jail.Stdin, tc.wantAbsent) {
				t.Errorf("review prompt %q should not contain %q", jail.Stdin, tc.wantAbsent)
			}
		})
	}
}

// TestRunJailedReviewerActivitySlimCriteria pins the slim routing at the
// activity boundary: a review carrying acceptance criteria renders the
// atomic sub-task framing judged against exactly those criteria, while a
// review without them keeps the ordinary whole-change framing.
func TestRunJailedReviewerActivitySlimCriteria(t *testing.T) {
	scrubBugFilingEnv(t)
	fakeHome(t)

	for _, tc := range []struct {
		name       string
		criteria   []string
		want       string
		wantAbsent string
	}{
		{
			name:     "criteria switch to the sub-task framing",
			criteria: []string{"Add(2,2) returns 4", "adder.go defines Add"},
			want:     "one atomized sub-task of a larger plan",
		},
		{
			name:       "no criteria keeps the ordinary framing",
			wantAbsent: "atomized sub-task",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wt := t.TempDir()
			log := newStubLog(t)
			stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M adder.go\n'; fi
exit 0`)
			stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","subtype":"success","result":"Fine.\nAPPROVED","session_id":"rev-1"}'; exit 0`)

			if _, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
				WorktreePath:       wt,
				Focus:              "subtask 1 (add the adder)",
				Role:               RoleDevReview,
				AcceptanceCriteria: tc.criteria,
			}); err != nil {
				t.Fatalf("RunJailedReviewerActivity: %v", err)
			}

			var jail *stubCall
			calls := readCalls(t, log)
			for i, c := range calls {
				if len(c.Args) > 0 && c.Args[0] == "--worktree" {
					jail = &calls[i]
				}
			}
			if jail == nil {
				t.Fatal("no ai-jail call recorded")
			}
			for _, crit := range tc.criteria {
				if !strings.Contains(jail.Stdin, "- "+crit) {
					t.Errorf("review prompt %q should carry criterion %q verbatim", jail.Stdin, crit)
				}
			}
			if tc.want != "" && !strings.Contains(jail.Stdin, tc.want) {
				t.Errorf("review prompt %q should contain %q", jail.Stdin, tc.want)
			}
			if tc.wantAbsent != "" && strings.Contains(jail.Stdin, tc.wantAbsent) {
				t.Errorf("review prompt %q should not contain %q", jail.Stdin, tc.wantAbsent)
			}
		})
	}
}

// TestRunJailedReviewerActivityTriagePrompt pins the entry-classification
// routing at the activity boundary: a Triage round renders the triage
// prompt — the failing suite output, the brief, the producer's reply, and
// the baseline face in; the classification vocabulary and the three-verdict
// contract out; the review prompt's bug policy has no seat — and its
// output parses through the same verdict parser a review's does. An empty
// baseline face (never run, skipped, or timed out) drops the baseline
// section rather than rendering an unavailable verdict.
func TestRunJailedReviewerActivityTriagePrompt(t *testing.T) {
	scrubBugFilingEnv(t)
	fakeHome(t)

	for _, tc := range []struct {
		name       string
		baseline   string
		want       []string
		wantAbsent []string
	}{
		{
			name:     "baseline face rides the classification",
			baseline: "green",
			want: []string{
				"The change's brief:\n\nthe test-phase entry classification",
				"The producing agent's latest reply",
				"the dev session's own account",
				"Baseline suite face",
				"preflight gate: green.",
				"The failing suite's output:\n\n--- FAIL: TestBoom",
				"NOT ALLOWED",
				"ALLOWED TO FAIL",
				"APPROVED does not exist in this phase",
			},
			wantAbsent: []string{"Bug policy"},
		},
		{
			name: "unavailable baseline face drops the section",
			want: []string{
				"The failing suite's output:\n\n--- FAIL: TestBoom",
			},
			wantAbsent: []string{"Baseline suite face"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wt := t.TempDir()
			log := newStubLog(t)
			stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M adder.go\n'; fi
exit 0`)
			stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","subtype":"success","result":"TestBoom is a regression: the handler drops the error path.\nREBUILD","session_id":"triage-1"}'; exit 0`)

			res, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
				WorktreePath: wt,
				Focus:        "the test-phase entry classification",
				AgentReply:   "the dev session's own account",
				Baseline:     tc.baseline,
				TestLogs:     "--- FAIL: TestBoom",
				Role:         RoleTriage,
				Triage:       true,
			})
			if err != nil {
				t.Fatalf("RunJailedReviewerActivity: %v", err)
			}
			// The same verdict parser consumes the classification: the
			// REBUILD marker routes as a review's rebuild would.
			if !res.Rebuild {
				t.Errorf("Rebuild = false, want the triage REBUILD verdict parsed")
			}
			if !strings.Contains(res.Comments, "TestBoom is a regression") {
				t.Errorf("Comments = %q, want the classification body above the verdict line", res.Comments)
			}

			var jail *stubCall
			calls := readCalls(t, log)
			for i, c := range calls {
				if len(c.Args) > 0 && c.Args[0] == "--worktree" {
					jail = &calls[i]
				}
			}
			if jail == nil {
				t.Fatal("no ai-jail call recorded")
			}
			for _, want := range tc.want {
				if !strings.Contains(jail.Stdin, want) {
					t.Errorf("triage prompt %q should contain %q", jail.Stdin, want)
				}
			}
			for _, absent := range tc.wantAbsent {
				if strings.Contains(jail.Stdin, absent) {
					t.Errorf("triage prompt %q should not contain %q", jail.Stdin, absent)
				}
			}
		})
	}
}

// TestRunJailedReviewerActivityFreshReviewSkipsResume pins the slim flow's
// context isolation at the activity boundary: with FreshReview set, a
// recorded reviewer session for the role is never resumed and the
// recorded-session fallback never fires — every review is a brand-new
// conversation, while without the flag the same state resumes (the
// pre-slim contract, pinned by TestRunJailedReviewerActivityResumesRecordedSession).
func TestRunJailedReviewerActivityFreshReviewSkipsResume(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()
	log := newStubLog(t)
	stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M foo.go\n'; fi
exit 0`)
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","subtype":"success","result":"Fine.\nAPPROVED","session_id":"rev-fresh"}'; exit 0`)
	recordSession(context.Background(), wt, RoleDevReview, "rev-past")
	plantTranscript(t, wt, "rev-past")

	res, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
		WorktreePath: wt,
		Focus:        "subtask 1 (add the adder)",
		Role:         RoleDevReview,
		FreshReview:  true,
	})
	if err != nil {
		t.Fatalf("RunJailedReviewerActivity: %v", err)
	}
	if !res.Approved {
		t.Error("Approved = false, want true")
	}

	calls := readCalls(t, log)
	var jail *stubCall
	for i, c := range calls {
		if len(c.Args) > 0 && c.Args[0] == "--worktree" {
			jail = &calls[i]
		}
	}
	if jail == nil {
		t.Fatal("no ai-jail call recorded")
	}
	if len(calls) != 7 {
		t.Errorf("%d subprocess calls, want 7 (the two diff collections' git calls, one fresh ai-jail) — no resume retry may fire", len(calls))
	}
	if contains(jail.Args, "--resume") || contains(jail.Args, "rev-past") {
		t.Errorf("fresh review args %v must start clean, not resume rev-past", jail.Args)
	}
}

// TestRunJailedReviewerActivityTriageNeverResumesRecordedSession pins the
// classification's context isolation at the activity boundary: a triage
// round whose SessionID is empty never resumes the conversation the
// session watcher recorded for RoleTriage — every classification starts
// fresh (ReviewInput.Triage suppresses the recorded-session fallback; no
// classification conversation survives the dev-loop restart that re-arms
// its gate) — while the same call without Triage does resume it (the
// resume contract the flag suppresses, pinned by
// TestRunJailedReviewerActivityResumesRecordedSession).
func TestRunJailedReviewerActivityTriageNeverResumesRecordedSession(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()
	slug := pathSlug(wt)
	log := newStubLog(t)
	stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M foo.go\n'; fi
exit 0`)
	// Round one: the entry classification, leaving its transcript behind —
	// exactly the record a re-entry classification would otherwise resume.
	stubBin(t, "ai-jail", `mkdir -p "$HOME/.claude/projects/`+slug+`"
printf '%s\n' '{"type":"system","subtype":"init"}' > "$HOME/.claude/projects/`+slug+`/triage-1.jsonl"
printf '%s\n' '{"type":"result","subtype":"success","result":"TestBoom is a regression: the handler drops the error path.\nREBUILD","session_id":"triage-1"}'; exit 0`)

	if _, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
		WorktreePath: wt,
		Focus:        "the test-phase entry classification",
		AgentReply:   "the dev session's own account",
		TestLogs:     "--- FAIL: TestBoom",
		Role:         RoleTriage,
		Triage:       true,
	}); err != nil {
		t.Fatalf("first triage round: %v", err)
	}
	// The round recorded its conversation for the role — the record whose
	// resume the next round forbids.
	if id, stale := recordedSession(context.Background(), wt, RoleTriage); id != "triage-1" || stale {
		t.Fatalf("recorded triage session = %q (stale=%v), want triage-1 live", id, stale)
	}

	// Round two: the restart's re-entry classification — Triage with an
	// empty SessionID starts a fresh conversation, never triage-1.
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","subtype":"success","result":"TestStale is allowed to fail: update it to the renamed handler.\nCHANGES_REQUESTED","session_id":"triage-2"}'; exit 0`)
	res, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
		WorktreePath: wt,
		Focus:        "the test-phase entry classification",
		AgentReply:   "the dev session's own account",
		TestLogs:     "--- FAIL: TestStale",
		Role:         RoleTriage,
		Triage:       true,
	})
	if err != nil {
		t.Fatalf("re-entry triage round: %v", err)
	}
	if res.SessionID != "triage-2" {
		t.Errorf("res.SessionID = %q, want the fresh session triage-2", res.SessionID)
	}
	jailCalls := func() []stubCall {
		var out []stubCall
		for _, c := range readCalls(t, log) {
			if len(c.Args) > 0 && c.Args[0] == "--worktree" {
				out = append(out, c)
			}
		}
		return out
	}
	if calls := jailCalls(); len(calls) != 2 {
		t.Fatalf("ai-jail called %d times, want 2 (the recording round, the fresh re-entry)", len(calls))
	} else if contains(calls[1].Args, "--resume") || contains(calls[1].Args, "triage-1") {
		t.Errorf("triage re-entry args %v must start clean, not resume triage-1", calls[1].Args)
	}

	// Control: the same call without Triage does resume the recorded
	// conversation — the fallback the flag suppresses.
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","subtype":"success","result":"Fine.\nAPPROVED","session_id":"triage-3"}'; exit 0`)
	if _, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
		WorktreePath: wt,
		Focus:        "the test-phase entry classification",
		AgentReply:   "the dev session's own account",
		TestLogs:     "--- FAIL: TestStale",
		Role:         RoleTriage,
	}); err != nil {
		t.Fatalf("control round: %v", err)
	}
	calls := jailCalls()
	if len(calls) != 3 {
		t.Fatalf("ai-jail called %d times, want 3 (recording round, fresh re-entry, resuming control)", len(calls))
	}
	if !contains(calls[2].Args, "--resume") || !contains(calls[2].Args, "triage-1") {
		t.Errorf("control args %v should resume the recorded triage session triage-1", calls[2].Args)
	}
}

// fakeCodexHome points CODEX_HOME at a fresh temp dir and returns it — the
// state dir both codexJailMounts and the rollout tracking resolve, so a
// test must never let them touch the real ~/.codex of the host.
func fakeCodexHome(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("CODEX_HOME", home)
	return home
}

// Codex session ids are UUIDs, and the extraction rule (fifth hyphen from
// the right) is defined over that shape — the rollout fixtures must carry
// realistic ids for the round trip to hold.
const (
	codexUUIDA = "0f8a2b1c-3d4e-5f60-7a8b-9c0d1e2f3a4b"
	codexUUIDB = "abcdef01-2222-3333-4444-555555555555"
	codexUUIDC = "12345678-90ab-4cde-8f01-23456789abcd"
)

// plantCodexRollout fakes codex's own record of a session: the rollout file
// under CODEX_HOME's sessions tree in its YYYY/MM/DD day dir, named
// rollout-<timestamp>-<session-id>.jsonl with the session's recorded cwd in
// the first line's session_meta payload — the field the tracking
// arbitrates by. Returns the file's path.
func plantCodexRollout(t *testing.T, codexHome, day, id, cwd string) string {
	t.Helper()
	dir := filepath.Join(codexHome, "sessions", filepath.FromSlash(day))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir rollout day dir: %v", err)
	}
	meta, err := json.Marshal(map[string]any{
		"timestamp": "2026-10-05T17:45:12.000Z",
		"type":      "session_meta",
		"payload":   map[string]any{"cwd": cwd},
	})
	if err != nil {
		t.Fatalf("marshal session meta: %v", err)
	}
	path := filepath.Join(dir, "rollout-2026-10-05T17-45-12-"+id+".jsonl")
	if err := os.WriteFile(path, append(meta, '\n'), 0o644); err != nil {
		t.Fatalf("write rollout: %v", err)
	}
	return path
}

// TestSameDir pins the path comparison the codex and opencode filters
// arbitrate by: a trailing separator or a non-clean form on either side
// must not split two paths naming one directory, and an empty string never
// matches — an unreadable rollout cannot attribute its session anywhere.
func TestSameDir(t *testing.T) {
	for _, c := range []struct {
		a, b string
		want bool
	}{
		{"/tmp/wt", "/tmp/wt", true},
		{"/tmp/wt/", "/tmp/wt", true},
		{"/tmp/wt", "/tmp/wt/", true},
		{"/tmp/./wt", "/tmp/wt", true},
		{"/tmp/wt", "/tmp/other", false},
		{"/tmp/wt", "", false},
		{"", "/tmp/wt", false},
		{"", "", false},
	} {
		if got := sameDir(c.a, c.b); got != c.want {
			t.Errorf("sameDir(%q, %q) = %v, want %v", c.a, c.b, got, c.want)
		}
	}
}

// TestCodexSessionID pins the id extraction from codex's rollout file
// names: the id is everything after the fifth hyphen from the right — the
// timestamp itself carries hyphens (2026-10-05T17-45-12) and the UUID id
// four more — so a timestamped rollout's id survives whole; non-jsonl
// entries and names too short to carry the shape hold no id.
func TestCodexSessionID(t *testing.T) {
	for _, c := range []struct {
		name string
		want string
		ok   bool
	}{
		{"rollout-2026-10-05T17-45-12-0f8a2b1c-3d4e-5f60-7a8b-9c0d1e2f3a4b.jsonl",
			"0f8a2b1c-3d4e-5f60-7a8b-9c0d1e2f3a4b", true},
		{"rollout-2026-10-06T00-01-02-abcdef01-2222-3333-4444-555555555555.jsonl",
			"abcdef01-2222-3333-4444-555555555555", true},
		{"rollout-1234.jsonl", "", false},
		{"notes.txt", "", false},
	} {
		got, ok := codexSessionID(c.name)
		if got != c.want || ok != c.ok {
			t.Errorf("codexSessionID(%q) = %q, %v; want %q, %v", c.name, got, ok, c.want, c.ok)
		}
	}
}

// TestCodexTranscriptIDs pins the codex snapshot: rollout files are listed
// by their extracted id across the whole day-dir tree (a session whose file
// lands after a day boundary sits in another dir than its siblings),
// non-rollout entries are ignored, a missing sessions tree is a valid empty
// snapshot (codex creates it with its first session), and an unresolvable
// state dir disables detection rather than risking an old session being
// mistaken for this round's.
func TestCodexTranscriptIDs(t *testing.T) {
	cxHome := fakeCodexHome(t)
	wt := t.TempDir()

	ids, ok := codexTranscriptIDs(wt)
	if !ok || len(ids) != 0 {
		t.Errorf("codexTranscriptIDs without a sessions tree = %v, %v; want an empty snapshot", ids, ok)
	}

	plantCodexRollout(t, cxHome, "2026/10/05", codexUUIDA, wt)
	plantCodexRollout(t, cxHome, "2026/10/06", codexUUIDB, wt)
	sessions := filepath.Join(cxHome, "sessions")
	if err := os.WriteFile(filepath.Join(sessions, "notes.txt"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sessions, "rollout-1234.jsonl"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	ids, ok = codexTranscriptIDs(wt)
	if !ok || len(ids) != 2 || !ids[codexUUIDA] || !ids[codexUUIDB] {
		t.Errorf("codexTranscriptIDs = %v, %v; want exactly both UUIDs across the day dirs", ids, ok)
	}

	// An operator-set CODEX_HOME moves the tree the tracking reads.
	other := t.TempDir()
	t.Setenv("CODEX_HOME", other)
	plantCodexRollout(t, other, "2026/10/05", codexUUIDC, wt)
	if ids, ok = codexTranscriptIDs(wt); !ok || len(ids) != 1 || !ids[codexUUIDC] {
		t.Errorf("codexTranscriptIDs under CODEX_HOME = %v, %v; want the other tree's session only", ids, ok)
	}

	t.Setenv("CODEX_HOME", "")
	t.Setenv("HOME", "")
	if ids, ok = codexTranscriptIDs(t.TempDir()); ok || ids != nil {
		t.Errorf("codexTranscriptIDs without a home = %v, %v; want detection off", ids, ok)
	}
}

// TestCodexRolloutCWD pins the attribution read: the recorded cwd comes
// from the first line's session_meta payload (with the top-level cwd as the
// schema-drift fallback), and an unreadable, empty, or malformed first line
// reports "" — the caller skips the file rather than record a session it
// cannot attribute to a worktree.
func TestCodexRolloutCWD(t *testing.T) {
	t.Run("session_meta payload wins", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "rollout.jsonl")
		if err := os.WriteFile(path, []byte(
			`{"timestamp":"t","type":"session_meta","payload":{"cwd":"/tmp/wt"}}`+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if got := codexRolloutCWD(path); got != "/tmp/wt" {
			t.Errorf("codexRolloutCWD = %q, want the payload cwd", got)
		}
	})

	t.Run("top-level cwd fallback", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "rollout.jsonl")
		if err := os.WriteFile(path, []byte(`{"type":"session_meta","cwd":"/tmp/other"}`+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if got := codexRolloutCWD(path); got != "/tmp/other" {
			t.Errorf("codexRolloutCWD = %q, want the top-level cwd", got)
		}
	})

	for _, c := range []struct{ name, line string }{
		{"malformed first line", "{not json"},
		{"empty file", ""},
		{"no cwd recorded", `{"type":"session_meta","payload":{}}`},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "rollout.jsonl")
			if err := os.WriteFile(path, []byte(c.line), 0o644); err != nil {
				t.Fatal(err)
			}
			if got := codexRolloutCWD(path); got != "" {
				t.Errorf("codexRolloutCWD = %q, want %q", got, "")
			}
		})
	}

	if got := codexRolloutCWD(filepath.Join(t.TempDir(), "missing.jsonl")); got != "" {
		t.Errorf("codexRolloutCWD(missing) = %q, want %q", got, "")
	}
}

// TestRecordNewCodexTranscript pins the recording rule: a rollout file the
// round's snapshot does not already know — the round's own session — is
// recorded only when its recorded cwd is this worktree, the shared tree's
// arbitration between concurrent worktrees' rounds.
func TestRecordNewCodexTranscript(t *testing.T) {
	fakeHome(t)
	cxHome := fakeCodexHome(t)
	ctx := context.Background()
	wt := t.TempDir()
	other := t.TempDir()
	plantCodexRollout(t, cxHome, "2026/10/05", codexUUIDA, wt)

	known := map[string]bool{codexUUIDA: true}
	if recordNewCodexTranscript(ctx, known, wt, RoleDev) {
		t.Error("recordNewCodexTranscript recorded a known rollout")
	}
	if id, _ := recordedSession(ctx, wt, RoleDev); id != "" {
		t.Errorf("record holds %q, want empty", id)
	}

	// Another worktree's fresh rollout is not this round's.
	plantCodexRollout(t, cxHome, "2026/10/06", codexUUIDB, other)
	if recordNewCodexTranscript(ctx, known, wt, RoleDev) {
		t.Error("recordNewCodexTranscript recorded a rollout whose cwd is another worktree")
	}
	if id, _ := recordedSession(ctx, wt, RoleDev); id != "" {
		t.Errorf("record holds %q, want empty", id)
	}

	plantCodexRollout(t, cxHome, "2026/10/06", codexUUIDC, wt)
	if !recordNewCodexTranscript(ctx, known, wt, RoleDev) {
		t.Error("recordNewCodexTranscript missed the round's new rollout")
	}
	if id, stale := recordedAgentSession(ctx, "codex", wt, RoleDev); id != codexUUIDC || stale {
		t.Errorf("recorded session = %q (stale=%v), want the new UUID live", id, stale)
	}
}

// TestCodexTranscriptExists pins the staleness check: the UUID-named file
// identifies the session wherever its day dir sits, and a missing sessions
// tree holds nothing.
func TestCodexTranscriptExists(t *testing.T) {
	cxHome := fakeCodexHome(t)
	plantCodexRollout(t, cxHome, "2026/10/06", codexUUIDA, t.TempDir())

	// The worktree argument plays no part: the UUID file name alone
	// identifies the session wherever its recorded cwd points.
	if !codexTranscriptExists("", codexUUIDA) {
		t.Error("codexTranscriptExists = false, want the planted rollout found across the day dirs")
	}
	if codexTranscriptExists("", codexUUIDB) {
		t.Error("codexTranscriptExists = true for an absent id, want false")
	}

	os.RemoveAll(cxHome)
	if codexTranscriptExists("", codexUUIDA) {
		t.Error("codexTranscriptExists after the tree is removed = true, want false")
	}
}

// TestRecordedCodexSession pins the codex fallback: a recorded id reads
// back live while codex holds its rollout, other roles get nothing, and a
// gone rollout reports stale — the per-agent dispatch routes codex to the
// rollout tree, not claude's transcripts.
func TestRecordedCodexSession(t *testing.T) {
	fakeHome(t)
	cxHome := fakeCodexHome(t)
	ctx := context.Background()
	wt := t.TempDir()

	recordSession(ctx, wt, RoleDev, codexUUIDA)
	plantCodexRollout(t, cxHome, "2026/10/05", codexUUIDA, wt)

	id, stale := recordedAgentSession(ctx, "codex", wt, RoleDev)
	if id != codexUUIDA || stale {
		t.Fatalf("recordedAgentSession(codex) = %q (stale=%v), want the recorded UUID live", id, stale)
	}
	if id, _ := recordedAgentSession(ctx, "codex", wt, RoleTest); id != "" {
		t.Errorf("role %s resumed %q; one role's session must not serve another", RoleTest, id)
	}

	if err := os.Remove(filepath.Join(cxHome, "sessions", "2026", "10", "05",
		"rollout-2026-10-05T17-45-12-"+codexUUIDA+".jsonl")); err != nil {
		t.Fatal(err)
	}
	if id, stale := recordedAgentSession(ctx, "codex", wt, RoleDev); id != "" || !stale {
		t.Errorf("recordedAgentSession(codex) after removal = %q (stale=%v), want empty and stale", id, stale)
	}
}

// fakeOpencodeList installs an `opencode` stub whose `session list --format
// json` prints the given body — the read opencodeSessionList shells out to,
// since opencode keeps every session in one SQLite database with no
// per-session files to walk.
func fakeOpencodeList(t *testing.T, body string) {
	t.Helper()
	stubBin(t, "opencode", "printf '%s' '"+body+"'; exit 0")
}

// opencodeListJSON renders the session entries a fake `opencode session
// list` prints.
func opencodeListJSON(entries ...string) string {
	return "[" + strings.Join(entries, ",") + "]"
}

// TestOpencodeSessionList pins the read and its failure posture: the JSON
// array parses into the modeled fields, and a missing binary, a nonzero
// exit, or unparseable output all report not-ok — tracking stays off for
// the round rather than mistake an old session for this round's.
func TestOpencodeSessionList(t *testing.T) {
	t.Run("list parses", func(t *testing.T) {
		fakeOpencodeList(t, opencodeListJSON(
			`{"id":"oc-1","directory":"/tmp/wt","title":"ignored","projectId":"p"}`,
			`{"id":"oc-2","directory":"/tmp/other"}`,
		))
		sessions, ok := opencodeSessionList()
		if !ok || len(sessions) != 2 || sessions[0].ID != "oc-1" || sessions[0].Directory != "/tmp/wt" {
			t.Errorf("opencodeSessionList = %+v, %v; want both sessions parsed", sessions, ok)
		}
	})

	t.Run("garbage output is not ok", func(t *testing.T) {
		fakeOpencodeList(t, "not json at all")
		if sessions, ok := opencodeSessionList(); ok || sessions != nil {
			t.Errorf("opencodeSessionList = %+v, %v; want not-ok on unparseable output", sessions, ok)
		}
	})

	t.Run("failing command is not ok", func(t *testing.T) {
		stubBin(t, "opencode", "exit 1")
		if sessions, ok := opencodeSessionList(); ok || sessions != nil {
			t.Errorf("opencodeSessionList = %+v, %v; want not-ok on a nonzero exit", sessions, ok)
		}
	})

	t.Run("missing binary is not ok", func(t *testing.T) {
		t.Setenv("PATH", t.TempDir())
		if sessions, ok := opencodeSessionList(); ok || sessions != nil {
			t.Errorf("opencodeSessionList = %+v, %v; want not-ok without opencode on PATH", sessions, ok)
		}
	})
}

// TestOpencodeTranscriptIDs pins the opencode snapshot: sessions are listed
// by id, filtered to this worktree's recorded directory (a trailing
// separator on either side must not split them), and a failed list disables
// detection.
func TestOpencodeTranscriptIDs(t *testing.T) {
	wt := t.TempDir()
	fakeOpencodeList(t, opencodeListJSON(
		`{"id":"oc-mine","directory":"`+wt+`"}`,
		`{"id":"oc-mine-slash","directory":"`+wt+`/"}`,
		`{"id":"oc-foreign","directory":"/tmp/elsewhere"}`,
	))
	ids, ok := opencodeTranscriptIDs(wt)
	if !ok || len(ids) != 2 || !ids["oc-mine"] || !ids["oc-mine-slash"] {
		t.Errorf("opencodeTranscriptIDs = %v, %v; want this worktree's two sessions", ids, ok)
	}

	stubBin(t, "opencode", "exit 1")
	if ids, ok = opencodeTranscriptIDs(wt); ok || ids != nil {
		t.Errorf("opencodeTranscriptIDs on a failed list = %v, %v; want detection off", ids, ok)
	}
}

// TestRecordNewOpencodeTranscript pins the recording rule: only a session
// the round's snapshot does not already know — and only one whose recorded
// directory is this worktree — gets recorded.
func TestRecordNewOpencodeTranscript(t *testing.T) {
	fakeHome(t)
	ctx := context.Background()
	wt := t.TempDir()
	list := opencodeListJSON(
		`{"id":"oc-old","directory":"`+wt+`"}`,
		`{"id":"oc-foreign","directory":"/tmp/elsewhere"}`,
	)
	fakeOpencodeList(t, list)

	known := map[string]bool{"oc-old": true}
	if recordNewOpencodeTranscript(ctx, known, wt, RoleDev) {
		t.Error("recordNewOpencodeTranscript recorded a known session")
	}
	if id, _ := recordedSession(ctx, wt, RoleDev); id != "" {
		t.Errorf("record holds %q, want empty", id)
	}

	// A session with no id, and one from another worktree, record nothing.
	fakeOpencodeList(t, opencodeListJSON(
		`{"id":"","directory":"`+wt+`"}`,
		`{"id":"oc-foreign","directory":"/tmp/elsewhere"}`,
	))
	if recordNewOpencodeTranscript(ctx, known, wt, RoleDev) {
		t.Error("recordNewOpencodeTranscript recorded an empty-id or foreign session")
	}

	fakeOpencodeList(t, opencodeListJSON(`{"id":"oc-new","directory":"`+wt+`"}`))
	if !recordNewOpencodeTranscript(ctx, known, wt, RoleDev) {
		t.Error("recordNewOpencodeTranscript missed the round's new session")
	}
	if id, _ := recordedAgentSession(ctx, "opencode", wt, RoleDev); id != "oc-new" {
		t.Errorf("recorded session = %q, want oc-new live", id)
	}

	// A failed list records nothing rather than guessing.
	stubBin(t, "opencode", "exit 1")
	if recordNewOpencodeTranscript(ctx, known, wt, RoleDev) {
		t.Error("recordNewOpencodeTranscript recorded on a failed list")
	}
}

// TestOpencodeTranscriptExists pins the staleness check: the id exists only
// when the list still carries it for this worktree, and a failed list never
// vouches for one.
func TestOpencodeTranscriptExists(t *testing.T) {
	wt := t.TempDir()
	fakeOpencodeList(t, opencodeListJSON(`{"id":"oc-live","directory":"`+wt+`"}`))

	if !opencodeTranscriptExists(wt, "oc-live") {
		t.Error("opencodeTranscriptExists = false, want the listed session found")
	}
	if opencodeTranscriptExists(wt, "oc-gone") {
		t.Error("opencodeTranscriptExists(oc-gone) = true, want false")
	}
	if opencodeTranscriptExists("/tmp/elsewhere", "oc-live") {
		t.Error("opencodeTranscriptExists in another worktree = true, want false")
	}

	stubBin(t, "opencode", "exit 1")
	if opencodeTranscriptExists(wt, "oc-live") {
		t.Error("opencodeTranscriptExists on a failed list = true, want false")
	}
}

// TestRecordedOpencodeSession pins the opencode fallback: a recorded id
// reads back live while opencode still lists it for this worktree, and a
// vanished one reports stale — the per-agent dispatch routes opencode to
// the session list, not claude's transcripts.
func TestRecordedOpencodeSession(t *testing.T) {
	fakeHome(t)
	ctx := context.Background()
	wt := t.TempDir()
	recordSession(ctx, wt, RoleDev, "oc-rec")
	fakeOpencodeList(t, opencodeListJSON(`{"id":"oc-rec","directory":"`+wt+`"}`))

	id, stale := recordedAgentSession(ctx, "opencode", wt, RoleDev)
	if id != "oc-rec" || stale {
		t.Fatalf("recordedAgentSession(opencode) = %q (stale=%v), want oc-rec live", id, stale)
	}

	// The session no longer in the database reads stale, never resumable.
	fakeOpencodeList(t, opencodeListJSON())
	if id, stale := recordedAgentSession(ctx, "opencode", wt, RoleDev); id != "" || !stale {
		t.Errorf("recordedAgentSession(opencode) after the session vanished = %q (stale=%v), want empty and stale", id, stale)
	}
}

// TestOpencodeNewestUpdate pins the freshness scan behind the CLI's
// task-status brief: the newest updated stamp among this worktree's
// sessions wins, other directories' sessions never count, and the stamp is
// epoch milliseconds — the live v2 shape a typed int64 decodes (the
// RFC3339 string this scan once assumed fails the whole list's decode on
// v2, blinding the scan). A non-numeric stamp fails the list's decode the
// same way, so the scan stays off for the round rather than misdate the
// worktree, and an entry with no stamp at all drops out of the scan. A
// failed list reports not-ok.
func TestOpencodeNewestUpdate(t *testing.T) {
	wt := t.TempDir()
	old := time.Now().Add(-2 * time.Hour).UTC().UnixMilli()
	new := time.Now().Add(-time.Hour).UTC().UnixMilli()

	t.Run("newest stamp wins for this worktree", func(t *testing.T) {
		fakeOpencodeList(t, opencodeListJSON(
			`{"id":"oc-old","directory":"`+wt+`","updated":`+strconv.FormatInt(old, 10)+`}`,
			`{"id":"oc-new","directory":"`+wt+`","updated":`+strconv.FormatInt(new, 10)+`}`,
			`{"id":"oc-newest-elsewhere","directory":"/tmp/elsewhere","updated":`+strconv.FormatInt(time.Now().Add(time.Hour).UnixMilli(), 10)+`}`,
		))
		got, ok := OpencodeNewestUpdate(wt)
		if want := time.UnixMilli(new); !ok || !got.Equal(want) {
			t.Errorf("OpencodeNewestUpdate = %v, %v; want the worktree's newest stamp %v", got, ok, want)
		}
	})

	t.Run("a non-numeric stamp blinds the scan", func(t *testing.T) {
		// The RFC3339 string this field once assumed: a typed int64 cannot
		// decode it, so the whole list's decode fails and the scan reports
		// not-ok — the same tracking-off posture opencodeSessionList takes
		// on garbage output — rather than guess a worktree freshness.
		fakeOpencodeList(t, opencodeListJSON(
			`{"id":"oc-iso","directory":"`+wt+`","updated":"2026-10-08T12:00:00Z"}`,
			`{"id":"oc-good","directory":"`+wt+`","updated":`+strconv.FormatInt(old, 10)+`}`,
		))
		if got, ok := OpencodeNewestUpdate(wt); ok || !got.IsZero() {
			t.Errorf("OpencodeNewestUpdate with an undecodable list = %v, %v; want not-ok with no time", got, ok)
		}
	})

	t.Run("stampless entries drop their session", func(t *testing.T) {
		fakeOpencodeList(t, opencodeListJSON(
			`{"id":"oc-nostamp","directory":"`+wt+`"}`,
			`{"id":"oc-zero","directory":"`+wt+`","updated":0}`,
		))
		if got, ok := OpencodeNewestUpdate(wt); ok || !got.IsZero() {
			t.Errorf("OpencodeNewestUpdate = %v, %v; want not-ok with no time", got, ok)
		}
	})

	t.Run("failed list is not ok", func(t *testing.T) {
		stubBin(t, "opencode", "exit 1")
		if got, ok := OpencodeNewestUpdate(wt); ok || !got.IsZero() {
			t.Errorf("OpencodeNewestUpdate on a failed list = %v, %v; want not-ok", got, ok)
		}
	})
}

// TestCodexNewestRollout pins the rollout freshness scan behind the CLI's
// task-status brief: the whole sessions tree is walked (a rollout whose file
// lands after a day boundary sits in another dir), the recorded cwd
// attributes each file to the worktree, non-rollout entries are ignored, and
// a tree with no rollout for this worktree reports not-ok.
func TestCodexNewestRollout(t *testing.T) {
	cxHome := fakeCodexHome(t)
	wt := t.TempDir()
	other := t.TempDir()

	if _, _, ok := CodexNewestRollout(wt); ok {
		t.Error("CodexNewestRollout without a sessions tree = ok, want not-ok")
	}

	old := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	new := time.Now().Add(-time.Hour).Truncate(time.Second)
	older := plantCodexRollout(t, cxHome, "2026/10/05", codexUUIDA, wt)
	foreign := plantCodexRollout(t, cxHome, "2026/10/05", codexUUIDB, other)
	newer := plantCodexRollout(t, cxHome, "2026/10/06", codexUUIDC, wt)
	for path, mtime := range map[string]time.Time{older: old, newer: new} {
		if err := os.Chtimes(path, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	// Non-rollout entries are never candidates, whatever their mtime.
	notes := filepath.Join(cxHome, "sessions", "notes.txt")
	if err := os.WriteFile(notes, []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	fresh := time.Now()
	if err := os.Chtimes(notes, fresh, fresh); err != nil {
		t.Fatal(err)
	}

	path, mtime, ok := CodexNewestRollout(wt)
	if !ok || path != newer || !mtime.Equal(new) {
		t.Errorf("CodexNewestRollout = (%q, %v, %v); want %q at %v — the newer own-worktree rollout across the day dirs", path, mtime, ok, newer, new)
	}

	// The foreign-cwd rollout is not this worktree's even when it is newest.
	if err := os.Chtimes(foreign, fresh, fresh); err != nil {
		t.Fatal(err)
	}
	if path, _, ok := CodexNewestRollout(wt); !ok || path != newer {
		t.Errorf("CodexNewestRollout = (%q, %v) with a newer foreign-cwd rollout, want %q still", path, ok, newer)
	}

	// A missing tree under CODEX_HOME reports not-ok, not an error.
	t.Setenv("CODEX_HOME", t.TempDir())
	if _, _, ok := CodexNewestRollout(wt); ok {
		t.Error("CodexNewestRollout under an empty CODEX_HOME = ok, want not-ok")
	}
}

// piFreshSuccessStubBody plays a successful pi round: the session id and
// reply print to stdout, and the session file pi itself keeps lands in the
// worktree's session dir (what the transcript watcher records).
func piFreshSuccessStubBody(t *testing.T, wt, id, text string) string {
	t.Helper()
	dir, err := piSessionsDir(wt)
	if err != nil {
		t.Fatalf("piSessionsDir: %v", err)
	}
	return `printf '%s\n' '{"type":"session","id":"` + id + `"}' '{"type":"message_end","message":{"content":[{"type":"text","text":"` + text + `"}]}}'
printf '%s\n' '{"type":"session"}' > '` + dir + `/20260920_000001_` + id + `.jsonl'
exit 0`
}

// TestRunJailedAgentActivityFreshRetryPiStartsNewSession pins the
// api-error fresh start: a pi round retried after a provider api error
// (FreshRetry) starts a NEW session — a workflow-provided session id for
// the dead conversation is dropped, and the recorded-session fallback is
// skipped too, since the conversation it would resolve is the dead one —
// and the prompt carries the fresh-session hand-off that replaces the lost
// context. A round that is not an api-error retry keeps today's resume
// behavior untouched and carries no hand-off.
func TestRunJailedAgentActivityFreshRetryPiStartsNewSession(t *testing.T) {
	for _, c := range []struct {
		name       string
		sessionID  string
		freshRetry bool
		plantLive  bool
		wantResume bool
	}{
		{"provided session id is dropped", "sess-pi-dead", true, false, false},
		{"recorded fallback is skipped", "", true, true, false},
		{"non-retry round keeps resuming", "sess-pi-live", false, false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			scrubBugFilingEnv(t)
			piTestHome(t)
			stubPiNode(t)
			wt := t.TempDir()
			log := newStubLog(t)
			stubBin(t, "ai-jail", piFreshSuccessStubBody(t, wt, "sess-fresh", "fresh"))
			if c.plantLive {
				recordSession(context.Background(), wt, RoleDev, "sess-pi-old")
				plantPiSession(t, wt, "sess-pi-old")
			}

			res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
				WorktreePath: wt,
				Prompt:       "continue the work",
				Role:         RoleDev,
				Agent:        "pi",
				SessionID:    c.sessionID,
				FreshRetry:   c.freshRetry,
			})
			if err != nil {
				t.Fatalf("RunJailedAgentActivity: %v", err)
			}
			if res.Text != "fresh" {
				t.Errorf("res.Text = %q, want %q", res.Text, "fresh")
			}

			calls := readCalls(t, log)
			if len(calls) != 1 {
				t.Fatalf("ai-jail called %d times, want 1", len(calls))
			}
			if c.wantResume {
				if !contains(calls[0].Args, "--session") || !contains(calls[0].Args, "sess-pi-live") {
					t.Errorf("round args %v should resume sess-pi-live via --session", calls[0].Args)
				}
				if strings.Contains(calls[0].Stdin, piFreshSessionHandoff) {
					t.Error("a non-retry round's prompt carries the fresh-session hand-off")
				}
				return
			}
			if contains(calls[0].Args, "--session") || contains(calls[0].Args, "sess-pi-dead") || contains(calls[0].Args, "sess-pi-old") {
				t.Errorf("fresh-retry args %v must start a new session, not resume the dead conversation", calls[0].Args)
			}
			if !strings.Contains(calls[0].Stdin, piFreshSessionHandoff) {
				t.Errorf("fresh-retry prompt %q lacks the fresh-session hand-off", calls[0].Stdin)
			}
			if !strings.Contains(calls[0].Stdin, "continue the work") {
				t.Errorf("fresh-retry prompt %q lacks the round's own prompt", calls[0].Stdin)
			}
		})
	}
}

// TestRunJailedAgentActivityFreshRetryIgnoredWithoutPi pins the other
// half of the flag's contract: an api-error retry of a non-pi round ignores
// FreshRetry entirely and keeps today's resume behavior — the session id
// rides, and no hand-off is appended.
func TestRunJailedAgentActivityFreshRetryIgnoredWithoutPi(t *testing.T) {
	fakeHome(t)
	log := newStubLog(t)
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","subtype":"success","result":"resumed","session_id":"sess-next"}'; exit 0`)

	res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "retry the work",
		Role:         RoleDev,
		Agent:        "claude",
		SessionID:    "sess-dead",
		FreshRetry:   true,
	})
	if err != nil {
		t.Fatalf("RunJailedAgentActivity: %v", err)
	}
	if res.Text != "resumed" {
		t.Errorf("res.Text = %q, want %q", res.Text, "resumed")
	}

	calls := readCalls(t, log)
	if len(calls) != 1 {
		t.Fatalf("ai-jail called %d times, want 1", len(calls))
	}
	if !contains(calls[0].Args, "--resume") || !contains(calls[0].Args, "sess-dead") {
		t.Errorf("claude retry args %v should resume sess-dead — FreshRetry is pi-only", calls[0].Args)
	}
	if strings.Contains(calls[0].Stdin, piFreshSessionHandoff) {
		t.Error("a claude retry's prompt carries the pi fresh-session hand-off")
	}
}

// TestRunJailedReviewerActivityFreshRetryStartsNewSession pins the
// reviewer side of the api-error fresh start: Claude and pi retries drop
// the dead conversation's id. The self-contained review prompt needs no
// fresh-session hand-off; a non-retry Claude review still resumes.
func TestRunJailedReviewerActivityFreshRetryStartsNewSession(t *testing.T) {
	for _, c := range []struct {
		name       string
		agent      string
		role       SessionRole
		freshRetry bool
		wantResume bool
	}{
		{"pi reviewer drops the dead session", "pi", RoleDevReview, true, false},
		{"test reviewer drops the dead Claude session", "claude", RoleTestReview, true, false},
		{"ordinary Claude review resumes", "claude", RoleDevReview, false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			scrubBugFilingEnv(t)
			piTestHome(t)
			if c.agent == "pi" {
				// A pi round resolves the node runtime before launch —
				// against a stub layout, never the ambient PATH.
				stubPiNode(t)
			}
			wt := t.TempDir()
			log := newStubLog(t)
			stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M foo.go\n'; fi
exit 0`)
			if c.agent == "pi" {
				// The \n stays literal here: it rides into the stub script
				// as a JSON escape inside a one-line message_end event, and
				// pi's parser hands back a two-line reply whose last line
				// is the verdict.
				stubBin(t, "ai-jail", piFreshSuccessStubBody(t, wt, "sess-rev-fresh", `Looks fine.\nAPPROVED`))
			} else {
				stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","subtype":"success","result":"Fine.\nAPPROVED","session_id":"rev-next"}'; exit 0`)
			}

			res, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
				WorktreePath: wt,
				Focus:        "subtask 1 (add the adder)",
				Role:         c.role,
				Agent:        c.agent,
				SessionID:    "sess-rev-dead",
				FreshRetry:   c.freshRetry,
			})
			if err != nil {
				t.Fatalf("RunJailedReviewerActivity: %v", err)
			}
			if !res.Approved {
				t.Error("Approved = false, want true")
			}

			calls := readCalls(t, log)
			var jail *stubCall
			for i, call := range calls {
				if len(call.Args) > 0 && call.Args[0] == "--worktree" {
					jail = &calls[i]
				}
			}
			if jail == nil {
				t.Fatal("no ai-jail call recorded")
			}
			if c.wantResume {
				if !contains(jail.Args, "--resume") || !contains(jail.Args, "sess-rev-dead") {
					t.Errorf("%s review args %v should resume sess-rev-dead when FreshRetry is false", c.agent, jail.Args)
				}
				return
			}
			if contains(jail.Args, "--resume") || contains(jail.Args, "--session") || contains(jail.Args, "sess-rev-dead") {
				t.Errorf("fresh-retry review args %v must start a new session, not resume the dead conversation", jail.Args)
			}
			if strings.Contains(jail.Stdin, piFreshSessionHandoff) {
				t.Error("the self-contained review prompt carries the fresh-session hand-off")
			}
			if !strings.Contains(jail.Stdin, "subtask 1 (add the adder)") {
				t.Errorf("review prompt %q lacks the focus", jail.Stdin)
			}
		})
	}
}
