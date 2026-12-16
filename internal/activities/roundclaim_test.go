package activities

// Tests for the round-ownership claims (RoundAttribution) and the
// attribution gates built on them: the claim write/read faces (claimRound,
// recordClaimSession, RoundAttributionFor, roundAttributionByID), the
// per-session transcript and bounded-window lookups the CLI's freshness
// faces call (SessionTranscriptFor, WindowTranscriptFor), the correlation
// gate the recordNew* watchers share (soleNewTranscriptID via
// recordNewTranscriptIn), the cot-progress loop's stamp resolver
// (roundTranscriptMtime, latestCaptureAt), and the staging preflight that
// refuses an unattributable round (ErrAgentUnattributed).
//
// Identity-bearing calls run inside a real activity context
// (inActivityEnv): activity.GetInfo panics outside one, and the "" the
// recover leaves is the unattributed contract those paths pin separately.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"

	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/metricsrelay"
)

// inActivityEnv runs probe as a real activity — the only context shape
// that carries the workflow identity claimRound and the attribution
// lookups key on. The probe's error fails the test.
func inActivityEnv(t *testing.T, probe func(ctx context.Context) error) {
	t.Helper()
	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(probe)
	if _, err := env.ExecuteActivity(probe); err != nil {
		t.Fatalf("activity environment: %v", err)
	}
}

// seedClaims writes the worktree's session record holding claims — the
// shape every claim lookup reads back. The record must not outlive the
// test: it is keyed by the worktree path alone, so a leftover would leak
// into later tests sharing the fake home.
func seedClaims(t *testing.T, worktree, runID string, claims ...RoundAttribution) {
	t.Helper()
	path, err := sessionStatePath(worktree)
	if err != nil {
		t.Fatalf("sessionStatePath: %v", err)
	}
	t.Cleanup(func() { _ = os.Remove(path) })
	writeSessionState(path, sessionState{Worktree: worktree, Runs: map[string]runRecord{runID: {Rounds: claims}}})
}

// claimBase is the launch instant the claim fixtures carry; every
// transcript stamp in these tests is a fixed offset from it, so no
// expectation depends on the wall clock.
var claimBase = time.Date(2026, 10, 8, 10, 0, 0, 0, time.UTC)

// stampAt plants a claude transcript named id whose mtime is exactly at —
// the stamp the window and freshness faces read — and returns its path.
func stampAt(t *testing.T, worktree, id string, at time.Time) string {
	t.Helper()
	plantTranscript(t, worktree, id)
	path := filepath.Join(mustClaudeDir(t, worktree), id+".jsonl")
	if err := os.Chtimes(path, at, at); err != nil {
		t.Fatalf("set transcript mtime: %v", err)
	}
	return path
}

// mustClaudeDir resolves claude's project dir for a worktree under the
// (already faked) home.
func mustClaudeDir(t *testing.T, worktree string) string {
	t.Helper()
	dir, err := claudeProjectDir(worktree)
	if err != nil {
		t.Fatalf("claudeProjectDir: %v", err)
	}
	return dir
}

// TestClaimRoundWithoutIdentityStillClaims pins the direct-call shape:
// outside an activity context (unit tests invoke activities directly) the
// claim still lands, with every identity field empty — and a second
// identity-less claim appends rather than refreshing, two such claims
// being indistinguishable by design.
func TestClaimRoundWithoutIdentityStillClaims(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()

	claimRound(context.Background(), wt, "claude", RoleDev, "")
	st, _ := readSessionState(wt)
	if len(st.Runs[""].Rounds) != 1 {
		t.Fatalf("record holds %d claims, want 1", len(st.Runs[""].Rounds))
	}
	c := st.Runs[""].Rounds[0]
	if c.ActivityID != "" || c.Workflow != "" || c.RunID != "" {
		t.Errorf("identity-less claim = %+v, want empty identity fields", c)
	}
	if c.Agent != "claude" || c.Role != string(RoleDev) || c.Started.IsZero() || c.SessionID != "" {
		t.Errorf("claim = %+v, want the fresh claude dev claim, stamped and uncorrelated", c)
	}

	claimRound(context.Background(), wt, "claude", RoleTest, "")
	if st, _ = readSessionState(wt); len(st.Runs[""].Rounds) != 2 {
		t.Errorf("record holds %d claims, want 2 — no identity to refresh by", len(st.Runs[""].Rounds))
	}
}

// TestClaimRoundPersistsAndRefreshes pins the claim's lifecycle inside a
// real round: the first claim persists the full ownership tuple, a
// re-claim seeds the resumed session id and refreshes the window, and a
// further re-claim refreshes the window while keeping the correlated id.
func TestClaimRoundPersistsAndRefreshes(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()

	inActivityEnv(t, func(ctx context.Context) error {
		info := activity.GetInfo(ctx)
		runID := info.WorkflowExecution.RunID
		claimRound(ctx, wt, "claude", RoleDev, "")
		st, _ := readSessionState(wt)
		if len(st.Runs[runID].Rounds) != 1 {
			return fmt.Errorf("record holds %d claims, want 1", len(st.Runs[runID].Rounds))
		}
		c := st.Runs[runID].Rounds[0]
		if c.ActivityID != info.ActivityID {
			return fmt.Errorf("ActivityID = %q, want the activity's own %q", c.ActivityID, info.ActivityID)
		}
		if c.Workflow != info.WorkflowExecution.ID || c.RunID != info.WorkflowExecution.RunID {
			return fmt.Errorf("identity = (%q, %q), want the workflow execution (%q, %q)",
				c.Workflow, c.RunID, info.WorkflowExecution.ID, info.WorkflowExecution.RunID)
		}
		if c.Agent != "claude" || c.Role != string(RoleDev) || c.SessionID != "" || c.Started.IsZero() {
			return fmt.Errorf("claim = %+v, want the fresh claude dev claim", c)
		}

		// A retry re-enters the staging: the re-claim refreshes the window
		// and seeds the session id the round already knows it will run in.
		first := c.Started
		time.Sleep(2 * time.Millisecond)
		claimRound(ctx, wt, "claude", RoleDev, "sess-resume")
		if st, _ = readSessionState(wt); len(st.Runs[runID].Rounds) != 1 || st.Runs[runID].Rounds[0].SessionID != "sess-resume" {
			return fmt.Errorf("re-claim = %+v, want one claim seeded with sess-resume", st.Runs[runID].Rounds)
		}
		if !st.Runs[runID].Rounds[0].Started.After(first) {
			return fmt.Errorf("re-claim Started = %v, want it refreshed past %v", st.Runs[runID].Rounds[0].Started, first)
		}

		// A fresh-start retry re-claims with no seed: the window refreshes,
		// the correlated id stays.
		second := st.Runs[runID].Rounds[0].Started
		time.Sleep(2 * time.Millisecond)
		claimRound(ctx, wt, "claude", RoleDev, "")
		st, _ = readSessionState(wt)
		if len(st.Runs[runID].Rounds) != 1 || st.Runs[runID].Rounds[0].SessionID != "sess-resume" || !st.Runs[runID].Rounds[0].Started.After(second) {
			return fmt.Errorf("third claim = %+v, want the window refreshed past %v with sess-resume kept",
				st.Runs[runID].Rounds, second)
		}
		return nil
	})
}

// TestClaimRoundCapEvictsOldest pins the record's bound: past roundClaimCap
// the claim whose start is oldest is dropped, and the incoming claim is in.
func TestClaimRoundCapEvictsOldest(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()

	inActivityEnv(t, func(ctx context.Context) error {
		_, runID := taskLogIdentity(ctx)
		var claims []RoundAttribution
		for i := 0; i < roundClaimCap; i++ {
			claims = append(claims, RoundAttribution{
				ActivityID: fmt.Sprintf("act-%02d", i),
				Workflow:   "wf",
				RunID:      fmt.Sprintf("run-%02d", i),
				Agent:      "claude",
				Role:       string(RoleDev),
				Started:    claimBase.Add(time.Duration(i) * time.Minute),
			})
		}
		seedClaims(t, wt, runID, claims...)

		claimRound(ctx, wt, "pi", RoleDev, "")

		st, _ := readSessionState(wt)
		if len(st.Runs[runID].Rounds) != roundClaimCap {
			t.Fatalf("record holds %d claims, want the cap %d", len(st.Runs[runID].Rounds), roundClaimCap)
		}
		for _, r := range st.Runs[runID].Rounds {
			if r.ActivityID == "act-00" {
				t.Errorf("the oldest claim survived the eviction: %+v", r)
			}
		}
		var landed bool
		for _, r := range st.Runs[runID].Rounds {
			if r.Agent == "pi" && r.ActivityID != "" {
				landed = true
			}
		}
		if !landed {
			t.Errorf("the incoming claim never landed: %+v", st.Runs[runID].Rounds)
		}
		return nil
	})
}

// TestRoundAttributionForSelectsTheNewestMatchingClaim pins the CLI-side
// lookup: run prefix, agent, and role select; the newest-started matching
// claim wins; an omitted role matches a one-shot claim too; and a query
// nothing matches — an old run, a foreign agent or role — reads as no
// claim.
func TestRoundAttributionForSelectsTheNewestMatchingClaim(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()

	seedClaims(t, wt, "",
		RoundAttribution{ActivityID: "1", Workflow: "wf", RunID: "11111111aaaa", Agent: "claude", Role: "dev", Started: claimBase},
		RoundAttribution{ActivityID: "2", Workflow: "wf", RunID: "11111111bbbb", Agent: "claude", Role: "dev", Started: claimBase.Add(time.Minute)},
		RoundAttribution{ActivityID: "3", Workflow: "other", RunID: "22222222cccc", Agent: "claude", Role: "dev", Started: claimBase.Add(2 * time.Minute)},
		RoundAttribution{ActivityID: "4", Workflow: "wf", RunID: "11111111dddd", Agent: "pi", Role: "dev", Started: claimBase.Add(3 * time.Minute)},
		RoundAttribution{ActivityID: "5", Workflow: "wf", RunID: "11111111eeee", Agent: "claude", Role: "test", Started: claimBase.Add(4 * time.Minute)},
		RoundAttribution{ActivityID: "6", Workflow: "wf", RunID: "11111111ffff", Agent: "claude", Role: "", Started: claimBase.Add(5 * time.Minute)},
	)

	best, ok := RoundAttributionFor(wt, "11111111", "claude", "dev")
	if !ok || best.ActivityID != "2" {
		t.Errorf("claim = (%+v, %v), want the newest-started matching claim 2", best, ok)
	}
	if best, ok = RoundAttributionFor(wt, "11111111", "claude", ""); !ok || best.ActivityID != "6" {
		t.Errorf("roleless claim = (%+v, %v), want the newest claim 6 — an empty role matches any", best, ok)
	}
	if best, ok = RoundAttributionFor(wt, "", "pi", ""); !ok || best.ActivityID != "4" {
		t.Errorf("agent-only claim = (%+v, %v), want pi's claim 4", best, ok)
	}
	for _, c := range []struct {
		name             string
		runPrefix, agent string
		role             string
	}{
		{"a run prefix nothing carries", "33333333", "claude", "dev"},
		{"a foreign agent", "11111111", "aider", "dev"},
		{"a foreign role", "11111111", "claude", "test-review"},
	} {
		if _, ok := RoundAttributionFor(wt, c.runPrefix, c.agent, c.role); ok {
			t.Errorf("%s matched a claim, want none", c.name)
		}
	}
	// A worktree whose record does not exist holds no claims either.
	if _, ok := RoundAttributionFor(t.TempDir(), "11111111", "claude", "dev"); ok {
		t.Error("a foreign worktree matched a claim, want none")
	}
}

// TestRoundAttributionByIDMatchesOnlyThisRound pins the loop-side lookup:
// the exact round the activity context names is found — its start serving
// as the correlation floor — while a claim wearing this activity's id but
// another workflow's execution misses, and a context with no activity
// identity misses without answering at all.
func TestRoundAttributionByIDMatchesOnlyThisRound(t *testing.T) {
	fakeHome(t)

	inActivityEnv(t, func(ctx context.Context) error {
		wt := t.TempDir()
		_, runID := taskLogIdentity(ctx)
		claimRound(ctx, wt, "claude", RoleDev, "")

		claim, ok := roundAttributionByID(ctx, wt)
		if !ok || claim.Agent != "claude" || claim.Started.IsZero() {
			return fmt.Errorf("roundAttributionByID = (%+v, %v), want this round's claim", claim, ok)
		}
		floor, floored := claimStartedFloor(ctx, wt)
		if !floored || !floor.Equal(claim.Started) {
			return fmt.Errorf("claimStartedFloor = (%v, %v), want the claim's own start", floor, floored)
		}

		// A tampered execution — this activity's id under another
		// workflow's workflow id — never matches: the claim is scoped to
		// the workflow execution too.
		st, path := readSessionState(wt)
		st.Runs[runID].Rounds[0].Workflow = "someone-elses-workflow"
		writeSessionState(path, st)
		if _, ok := roundAttributionByID(ctx, wt); ok {
			return errors.New("a foreign workflow's claim matched this round's activity id")
		}
		if _, floored := claimStartedFloor(ctx, wt); floored {
			return errors.New("the floor answered for a claim this round does not own")
		}
		return nil
	})

	// Outside an activity context there is no identity to match by.
	if _, ok := roundAttributionByID(context.Background(), t.TempDir()); ok {
		t.Error("roundAttributionByID answered outside an activity context")
	}
	if _, floored := claimStartedFloor(context.Background(), t.TempDir()); floored {
		t.Error("claimStartedFloor answered outside an activity context")
	}
}

// TestRecordClaimSessionCorrelatesByID pins the correlation write: the
// round's own claim takes the session id — the latest correlation winning —
// while a sibling round's claim stays untouched, an empty id correlates
// nothing, and a context with no activity identity correlates nothing.
func TestRecordClaimSessionCorrelatesByID(t *testing.T) {
	fakeHome(t)

	inActivityEnv(t, func(ctx context.Context) error {
		wt := t.TempDir()
		_, runID := taskLogIdentity(ctx)
		claimRound(ctx, wt, "claude", RoleDev, "")

		// A concurrent run's claim shares the record; its correlation must
		// never move when this round correlates.
		st, path := readSessionState(wt)
		run := st.Runs[runID]
		run.Rounds = append(run.Rounds, RoundAttribution{
			ActivityID: "sibling", Workflow: "other-wf", RunID: "other-run",
			Agent: "claude", Role: string(RoleDev), Started: time.Now(),
		})
		st.Runs[runID] = run
		writeSessionState(path, st)

		recordClaimSession(ctx, wt, "sess-live")
		st, _ = readSessionState(wt)
		if st.Runs[runID].Rounds[0].SessionID != "sess-live" {
			return fmt.Errorf("own claim SessionID = %q, want sess-live", st.Runs[runID].Rounds[0].SessionID)
		}
		if st.Runs[runID].Rounds[1].SessionID != "" {
			return fmt.Errorf("sibling claim correlated %q, want it untouched", st.Runs[runID].Rounds[1].SessionID)
		}

		// The round's own latest correlation wins.
		recordClaimSession(ctx, wt, "sess-newer")
		if st, _ = readSessionState(wt); st.Runs[runID].Rounds[0].SessionID != "sess-newer" {
			return fmt.Errorf("own claim SessionID = %q, want the latest correlation sess-newer",
				st.Runs[runID].Rounds[0].SessionID)
		}

		// No identity, no correlation: outside this round nothing moves.
		recordClaimSession(context.Background(), wt, "sess-outside")
		if st, _ = readSessionState(wt); st.Runs[runID].Rounds[0].SessionID != "sess-newer" || st.Runs[runID].Rounds[1].SessionID != "" {
			return fmt.Errorf("an identity-less correlation moved a claim: %+v", st.Runs[runID].Rounds)
		}

		// An empty id is a no-op too.
		recordClaimSession(ctx, wt, "")
		if st, _ = readSessionState(wt); st.Runs[runID].Rounds[0].SessionID != "sess-newer" {
			return fmt.Errorf("an empty id clobbered the correlation to %q", st.Runs[runID].Rounds[0].SessionID)
		}
		return nil
	})
}

// TestSessionTranscriptFor pins the per-agent transcript lookup: each file
// agent resolves its own session's path and stamp, opencode answers its
// session database's updated stamp with no path, and every miss — a
// session the agent keeps none of, a failed source, an empty id, an
// unknown agent — reports not-ok rather than a guess.
func TestSessionTranscriptFor(t *testing.T) {
	t.Run("claude resolves its own transcript", func(t *testing.T) {
		fakeHome(t)
		wt := t.TempDir()
		plantTranscript(t, wt, "sess-live")

		path, mtime, ok := SessionTranscriptFor("claude", wt, "sess-live")
		if want := filepath.Join(mustClaudeDir(t, wt), "sess-live.jsonl"); !ok || path != want || mtime.IsZero() {
			t.Errorf("SessionTranscriptFor = (%q, %v, %v), want %q with a stamp", path, mtime, ok, want)
		}
		if _, _, ok := SessionTranscriptFor("claude", wt, "sess-gone"); ok {
			t.Error("a session claude holds none of answered, want not-ok")
		}
	})

	t.Run("pi resolves its own session file", func(t *testing.T) {
		fakeHome(t)
		wt := t.TempDir()
		plantPiSession(t, wt, "sess-pi")

		path, _, ok := SessionTranscriptFor("pi", wt, "sess-pi")
		if !ok || !strings.HasSuffix(path, "sess-pi.jsonl") {
			t.Errorf("SessionTranscriptFor = (%q, %v), want pi's session file for sess-pi", path, ok)
		}
		if _, _, ok := SessionTranscriptFor("pi", wt, "sess-gone"); ok {
			t.Error("a session pi holds none of answered, want not-ok")
		}
	})

	t.Run("hands resolves its mirrored stream file", func(t *testing.T) {
		// The mirror dir hangs off the worktree alone (the scratch store)
		// — no home is consulted.
		wt := t.TempDir()
		mirror := filepath.Join(HandsSessionsDir(wt), "sess-hands.txt")
		if err := os.MkdirAll(filepath.Dir(mirror), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(mirror, []byte("the mirrored prose"), 0o600); err != nil {
			t.Fatal(err)
		}

		path, mtime, ok := SessionTranscriptFor("hands", wt, "sess-hands")
		if !ok || path != mirror || mtime.IsZero() {
			t.Errorf("SessionTranscriptFor = (%q, %v, %v), want the mirror %q with a stamp", path, mtime, ok, mirror)
		}
		if _, _, ok := SessionTranscriptFor("hands", wt, "sess-gone"); ok {
			t.Error("a session hands holds no mirror for answered, want not-ok")
		}
	})

	t.Run("codex resolves its rollout by id alone", func(t *testing.T) {
		fakeHome(t)
		cxHome := fakeCodexHome(t)
		rollout := plantCodexRollout(t, cxHome, "2026/10/07", codexUUIDA, t.TempDir())

		path, _, ok := SessionTranscriptFor("codex", "", codexUUIDA)
		if !ok || path != rollout {
			t.Errorf("SessionTranscriptFor = (%q, %v), want the planted rollout %q", path, ok, rollout)
		}
		if _, _, ok := SessionTranscriptFor("codex", "", codexUUIDB); ok {
			t.Error("a session codex holds none of answered, want not-ok")
		}
	})

	t.Run("opencode answers its database stamp with no path", func(t *testing.T) {
		wt := t.TempDir()
		updated := claimBase.Add(30 * time.Minute)
		ms := strconv.FormatInt(updated.UnixMilli(), 10)
		fakeOpencodeList(t, opencodeListJSON(
			`{"id":"oc-live","directory":"`+wt+`","updated":`+ms+`}`,
		))
		path, mtime, ok := SessionTranscriptFor("opencode", wt, "oc-live")
		if !ok || path != "" || !mtime.Equal(updated) {
			t.Errorf("SessionTranscriptFor = (%q, %v, %v), want no path at %v", path, mtime, ok, updated)
		}

		fakeOpencodeList(t, opencodeListJSON(
			`{"id":"oc-foreign","directory":"/tmp/elsewhere","updated":`+ms+`}`,
			`{"id":"oc-zero","directory":"`+wt+`","updated":0}`,
		))
		for _, id := range []string{"oc-foreign", "oc-zero", "oc-absent"} {
			if _, _, ok := SessionTranscriptFor("opencode", wt, id); ok {
				t.Errorf("opencode answered for %q, want not-ok", id)
			}
		}

		stubBin(t, "opencode", "exit 1")
		if _, _, ok := SessionTranscriptFor("opencode", wt, "oc-live"); ok {
			t.Error("opencode answered through a failed list, want not-ok")
		}
	})

	t.Run("empty ids and unknown agents never answer", func(t *testing.T) {
		fakeHome(t)
		wt := t.TempDir()
		if _, _, ok := SessionTranscriptFor("claude", wt, ""); ok {
			t.Error("an empty session id answered, want not-ok")
		}
		if _, _, ok := SessionTranscriptFor("aider", wt, "sess-1"); ok {
			t.Error("an agent with no addressable session answered, want not-ok")
		}
	})

	t.Run("no home resolves nothing", func(t *testing.T) {
		fakeHome(t)
		wt := t.TempDir()
		t.Setenv("HOME", "")
		if _, _, ok := SessionTranscriptFor("claude", wt, "sess-live"); ok {
			t.Error("claude answered with no home, want not-ok")
		}
	})
}

// TestWindowTranscriptFor pins the bounded window: the single transcript
// written since the claim's start, in the claim agent's own source — a
// claimed sibling session excluded first, a candidate an uncorrelated
// same-agent sibling could own dropped next, ambiguity refused, and no
// claim start (or an agent with no stat-able source) reporting nothing.
func TestWindowTranscriptFor(t *testing.T) {
	fresh := claimBase.Add(30 * time.Minute)
	stale := claimBase.Add(-time.Hour)
	claim := RoundAttribution{ActivityID: "own", Workflow: "wf", RunID: "run-own", Agent: "claude", Role: "dev", Started: claimBase}

	t.Run("the single fresh transcript is the window", func(t *testing.T) {
		fakeHome(t)
		wt := t.TempDir()
		stampAt(t, wt, "sess-stale", stale)
		want := stampAt(t, wt, "sess-fresh", fresh)

		path, agent, mtime, ok := WindowTranscriptFor(claim, wt)
		if !ok || path != want || agent != "claude" || !mtime.Equal(fresh) {
			t.Errorf("window = (%q, %q, %v, %v), want %q (claude) at %v", path, agent, mtime, ok, want, fresh)
		}
	})

	t.Run("everything stale is nothing", func(t *testing.T) {
		fakeHome(t)
		wt := t.TempDir()
		stampAt(t, wt, "sess-stale", stale)
		if _, _, _, ok := WindowTranscriptFor(claim, wt); ok {
			t.Error("a window of only pre-claim transcripts answered, want not-ok")
		}
	})

	t.Run("two fresh transcripts are ambiguous", func(t *testing.T) {
		fakeHome(t)
		wt := t.TempDir()
		stampAt(t, wt, "sess-a", fresh)
		stampAt(t, wt, "sess-b", fresh.Add(time.Minute))
		if _, _, _, ok := WindowTranscriptFor(claim, wt); ok {
			t.Error("an ambiguous window answered, want not-ok")
		}
	})

	t.Run("a claimed sibling session is excluded", func(t *testing.T) {
		fakeHome(t)
		wt := t.TempDir()
		sibling := RoundAttribution{ActivityID: "sib", Agent: "pi", Role: "test", Started: claimBase, SessionID: "sess-fresh"}
		seedClaims(t, wt, "", claim, sibling)
		stampAt(t, wt, "sess-fresh", fresh)
		if _, _, _, ok := WindowTranscriptFor(claim, wt); ok {
			t.Error("a sibling's correlated session rendered as this round's window, want not-ok")
		}
	})

	t.Run("a candidate a staggered sibling could own drops out", func(t *testing.T) {
		fakeHome(t)
		wt := t.TempDir()
		// The sibling started before the candidate: its window reaches
		// forward over the candidate, so time alone cannot attribute it.
		sibling := RoundAttribution{ActivityID: "sib", Agent: "claude", Role: "dev", Started: claimBase.Add(10 * time.Minute)}
		seedClaims(t, wt, "", claim, sibling)
		stampAt(t, wt, "sess-fresh", fresh)
		if _, _, _, ok := WindowTranscriptFor(claim, wt); ok {
			t.Error("a candidate a same-agent sibling could own rendered as this round's, want not-ok")
		}

		// Control: the sibling started after the candidate, its window
		// cannot cover it, and the candidate stands.
		later := RoundAttribution{ActivityID: "sib", Agent: "claude", Role: "dev", Started: claimBase.Add(50 * time.Minute)}
		seedClaims(t, wt, "", claim, later)
		if _, _, _, ok := WindowTranscriptFor(claim, wt); !ok {
			t.Error("a candidate no sibling could own was refused anyway, want the window")
		}
	})

	t.Run("the scan never crosses agents", func(t *testing.T) {
		fakeHome(t)
		wt := t.TempDir()
		plantPiSession(t, wt, "sess-pi-fresh")
		if _, _, _, ok := WindowTranscriptFor(claim, wt); ok {
			t.Error("a pi session rendered as a claude round's window, want not-ok")
		}
	})

	t.Run("pi resolves its own fresh session", func(t *testing.T) {
		fakeHome(t)
		wt := t.TempDir()
		plantPiSession(t, wt, "sess-pi-fresh")
		piClaim := RoundAttribution{ActivityID: "own", Agent: "pi", Role: "test", Started: claimBase}
		path, agent, _, ok := WindowTranscriptFor(piClaim, wt)
		if !ok || agent != "pi" || !strings.HasSuffix(path, "sess-pi-fresh.jsonl") {
			t.Errorf("pi window = (%q, %q, %v), want pi's fresh session file", path, agent, ok)
		}
	})

	t.Run("codex attributes its rollouts by recorded cwd and claimed ids", func(t *testing.T) {
		fakeHome(t)
		cxHome := fakeCodexHome(t)
		wt := t.TempDir()
		other := t.TempDir()
		foreign := plantCodexRollout(t, cxHome, "2026/10/07", codexUUIDB, other)
		own := plantCodexRollout(t, cxHome, "2026/10/07", codexUUIDA, wt)
		for _, p := range []string{foreign, own} {
			if err := os.Chtimes(p, fresh, fresh); err != nil {
				t.Fatal(err)
			}
		}
		codexClaim := RoundAttribution{ActivityID: "own", Agent: "codex", Role: "dev", Started: claimBase}

		path, agent, _, ok := WindowTranscriptFor(codexClaim, wt)
		if !ok || agent != "codex" || path != own {
			t.Errorf("codex window = (%q, %q, %v), want the own-worktree rollout %q", path, agent, ok, own)
		}

		// A sibling's correlated rollout cannot pose as this round's; with
		// it excluded and the own candidate stale, the window reports
		// nothing rather than the sibling's session.
		sibling := RoundAttribution{ActivityID: "sib", Agent: "codex", Role: "dev", Started: claimBase, SessionID: codexUUIDA}
		seedClaims(t, wt, "", codexClaim, sibling)
		if err := os.Chtimes(own, stale, stale); err != nil {
			t.Fatal(err)
		}
		if _, _, _, ok := WindowTranscriptFor(codexClaim, wt); ok {
			t.Error("the window answered past a claimed sibling's rollout, want not-ok")
		}
	})

	t.Run("no start or no stat-able source is nothing", func(t *testing.T) {
		fakeHome(t)
		wt := t.TempDir()
		if _, _, _, ok := WindowTranscriptFor(RoundAttribution{Agent: "claude"}, wt); ok {
			t.Error("a window without a start answered, want not-ok")
		}
		oc := RoundAttribution{ActivityID: "own", Agent: "opencode", Role: "dev", Started: claimBase}
		if _, _, _, ok := WindowTranscriptFor(oc, wt); ok {
			t.Error("opencode's vacuous window answered, want not-ok")
		}
	})
}

// TestSiblingClaimsSplit pins the sibling split: another round's correlated
// id is claimed outright, its uncorrelated same-agent start is a window to
// watch, a cross-agent sibling's start is not (different source entirely),
// and the calling round's own claim is skipped whatever it carries.
func TestSiblingClaimsSplit(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()
	seedClaims(t, wt, "",
		RoundAttribution{ActivityID: "own", Agent: "claude", Role: "dev", Started: claimBase, SessionID: "sess-own"},
		RoundAttribution{ActivityID: "sib-corr", Workflow: "wf", RunID: "r1", Agent: "pi", Role: "test", Started: claimBase, SessionID: "sess-x"},
		RoundAttribution{ActivityID: "sib-uncorr", Agent: "claude", Role: "dev", Started: claimBase.Add(time.Minute)},
		RoundAttribution{ActivityID: "sib-cross", Agent: "aider", Role: "dev", Started: claimBase.Add(2 * time.Minute)},
	)

	claimed, uncorrelated := siblingClaims(wt, "claude", "own")
	if len(claimed) != 1 || !claimed["sess-x"] {
		t.Errorf("claimed = %v, want exactly the sibling's correlated sess-x", claimed)
	}
	if len(uncorrelated) != 1 || !uncorrelated[0].Equal(claimBase.Add(time.Minute)) {
		t.Errorf("uncorrelated = %v, want exactly the same-agent sibling's start", uncorrelated)
	}
}

// TestSiblingCouldOwn pins the window-cover rule: a candidate stamped at or
// after an uncorrelated sibling's start could be that sibling's file as
// surely as the caller's, and no sibling means no cover.
func TestSiblingCouldOwn(t *testing.T) {
	start := claimBase.Add(10 * time.Minute)
	for _, c := range []struct {
		name string
		at   time.Time
		want bool
	}{
		{"at the sibling's start", start, true},
		{"after it", start.Add(time.Minute), true},
		{"before it", start.Add(-time.Minute), false},
	} {
		if got := siblingCouldOwn([]time.Time{start}, c.at); got != c.want {
			t.Errorf("siblingCouldOwn(%s) = %v, want %v", c.name, got, c.want)
		}
	}
	if siblingCouldOwn(nil, start) {
		t.Error("siblingCouldOwn with no siblings = true, want false")
	}
}

// TestSoleNewTranscriptID pins the correlation gate's refusals: claimed
// ids drop, pre-floor candidates drop only when the floor stands, a
// sibling-covered candidate drops, and more than one clean candidate
// correlates nothing.
func TestSoleNewTranscriptID(t *testing.T) {
	t0 := claimBase
	fresh := claimBase.Add(time.Hour)
	for _, c := range []struct {
		name    string
		newIDs  map[string]time.Time
		floor   time.Time
		floored bool
		claimed map[string]bool
		sibs    []time.Time
		wantID  string
		wantOK  bool
	}{
		{
			name:   "one clean candidate correlates",
			newIDs: map[string]time.Time{"a": fresh},
			wantID: "a", wantOK: true,
		},
		{
			name:    "a claimed id drops out",
			newIDs:  map[string]time.Time{"a": fresh, "b": fresh},
			claimed: map[string]bool{"a": true},
			wantID:  "b", wantOK: true,
		},
		{
			name:    "a pre-floor candidate drops when the floor stands",
			newIDs:  map[string]time.Time{"a": t0},
			floor:   fresh,
			floored: true,
			wantOK:  false,
		},
		{
			name:   "a pre-floor candidate stands when no floor exists",
			newIDs: map[string]time.Time{"a": t0},
			floor:  fresh,
			wantID: "a", wantOK: true,
		},
		{
			name:   "a candidate a sibling's window covers drops out",
			newIDs: map[string]time.Time{"a": fresh},
			sibs:   []time.Time{t0.Add(30 * time.Minute)},
			wantOK: false,
		},
		{
			name:   "two clean candidates are ambiguous",
			newIDs: map[string]time.Time{"a": fresh, "b": fresh.Add(time.Minute)},
			wantOK: false,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			id, ok := soleNewTranscriptID(c.newIDs, c.floor, c.floored, c.claimed, c.sibs)
			if id != c.wantID || ok != c.wantOK {
				t.Errorf("soleNewTranscriptID = (%q, %v), want (%q, %v)", id, ok, c.wantID, c.wantOK)
			}
		})
	}
}

// TestRecordNewTranscriptCorrelatesTheClaim pins the watcher's double
// write: the sole new session lands both in the role's resume record and
// in the round's own claim — a one-shot round's empty role leaving the
// resume record alone — and an ambiguous scan correlates nothing.
func TestRecordNewTranscriptCorrelatesTheClaim(t *testing.T) {
	fakeHome(t)
	wt := t.TempDir()
	plantTranscript(t, wt, "sess-old")
	known := map[string]bool{"sess-old": true}

	inActivityEnv(t, func(ctx context.Context) error {
		_, runID := taskLogIdentity(ctx)
		claimRound(ctx, wt, "claude", RoleDev, "")
		// Rewind the window to a fixed past instant: the fixtures' stamps
		// then clear it deterministically, whatever the filesystem's
		// timestamp granularity.
		st, path := readSessionState(wt)
		st.Runs[runID].Rounds[0].Started = claimBase
		writeSessionState(path, st)

		plantTranscript(t, wt, "sess-new")
		if !recordNewTranscript(ctx, known, wt, RoleDev) {
			return errors.New("recordNewTranscript missed the round's own transcript")
		}
		claim, ok := roundAttributionByID(ctx, wt)
		if !ok || claim.SessionID != "sess-new" {
			return fmt.Errorf("claim = (%+v, %v), want sess-new correlated", claim, ok)
		}
		if id, stale := recordedSession(ctx, wt, RoleDev); id != "sess-new" || stale {
			return fmt.Errorf("resume record = (%q, %v), want sess-new live", id, stale)
		}

		// A one-shot round correlates the claim only: the empty role keeps
		// the resume record (which maps to dev) out.
		plantTranscript(t, wt, "sess-next")
		oneShot := map[string]bool{"sess-old": true, "sess-new": true}
		if !recordNewTranscript(ctx, oneShot, wt, "") {
			return errors.New("the one-shot round's transcript did not correlate")
		}
		if claim, _ = roundAttributionByID(ctx, wt); claim.SessionID != "sess-next" {
			return fmt.Errorf("claim SessionID = %q, want sess-next", claim.SessionID)
		}
		if id, _ := recordedSession(ctx, wt, RoleDev); id != "sess-new" {
			return fmt.Errorf("resume record = %q, want the dev record untouched at sess-new", id)
		}

		// Ambiguity correlates nothing and moves nothing.
		plantTranscript(t, wt, "sess-a")
		plantTranscript(t, wt, "sess-b")
		all := map[string]bool{"sess-old": true, "sess-new": true, "sess-next": true}
		if recordNewTranscript(ctx, all, wt, RoleDev) {
			return errors.New("an ambiguous scan correlated a session anyway")
		}
		if claim, _ = roundAttributionByID(ctx, wt); claim.SessionID != "sess-next" {
			return fmt.Errorf("the ambiguous scan moved the claim to %q", claim.SessionID)
		}
		return nil
	})
}

// TestCodexRolloutPath pins the id-addressed rollout lookup: the UUID file
// name finds the session across the day dirs wherever its cwd points, and
// an absent id — or an unresolvable sessions tree — finds nothing.
func TestCodexRolloutPath(t *testing.T) {
	cxHome := fakeCodexHome(t)
	wt := t.TempDir()
	rollout := plantCodexRollout(t, cxHome, "2026/10/07", codexUUIDA, wt)

	path, ok := codexRolloutPath(codexUUIDA)
	if !ok || path != rollout {
		t.Errorf("codexRolloutPath = (%q, %v), want %q", path, ok, rollout)
	}
	if _, ok := codexRolloutPath(codexUUIDB); ok {
		t.Error("codexRolloutPath answered for an absent id, want not-ok")
	}

	t.Setenv("CODEX_HOME", "")
	t.Setenv("HOME", "")
	if _, ok := codexRolloutPath(codexUUIDA); ok {
		t.Error("codexRolloutPath answered with no sessions tree, want not-ok")
	}
}

// TestRoundTranscriptMtime pins the cot-progress loop's stamp resolver: a
// round with a correlated session reads its own transcript, an
// uncorrelated one reads the bounded window, and every unattributable
// shape — no identity, no claim, an ambiguous window — reports not-ok so
// the loop advances on the run-keyed capture alone.
func TestRoundTranscriptMtime(t *testing.T) {
	t.Run("no identity is nothing", func(t *testing.T) {
		fakeHome(t)
		wt := t.TempDir()
		seedClaims(t, wt, "", RoundAttribution{ActivityID: "someone-else", Agent: "claude", Role: "dev", Started: claimBase})
		if _, ok := roundTranscriptMtime(context.Background(), wt); ok {
			t.Error("roundTranscriptMtime answered outside an activity context, want not-ok")
		}
	})

	t.Run("the claimed session's transcript is the stamp", func(t *testing.T) {
		fakeHome(t)
		wt := t.TempDir()
		inActivityEnv(t, func(ctx context.Context) error {
			_, runID := taskLogIdentity(ctx)
			claimRound(ctx, wt, "claude", RoleDev, "sess-live")
			stampAt(t, wt, "sess-live", claimBase.Add(time.Minute))
			// Rewind the claim's start under the fixture stamp so the
			// resolution is deterministic on any filesystem.
			st, path := readSessionState(wt)
			st.Runs[runID].Rounds[0].Started = claimBase
			writeSessionState(path, st)

			at, ok := roundTranscriptMtime(ctx, wt)
			if !ok || !at.Equal(claimBase.Add(time.Minute)) {
				return fmt.Errorf("roundTranscriptMtime = (%v, %v), want the claimed session's stamp", at, ok)
			}
			return nil
		})
	})

	t.Run("an uncorrelated round reads the bounded window", func(t *testing.T) {
		fakeHome(t)
		wt := t.TempDir()
		inActivityEnv(t, func(ctx context.Context) error {
			_, runID := taskLogIdentity(ctx)
			claimRound(ctx, wt, "pi", RoleTest, "")
			st, path := readSessionState(wt)
			st.Runs[runID].Rounds[0].Started = claimBase
			writeSessionState(path, st)
			plantPiSession(t, wt, "sess-pi-win")

			if at, ok := roundTranscriptMtime(ctx, wt); !ok || at.IsZero() {
				return fmt.Errorf("roundTranscriptMtime = (%v, %v), want the window's stamp", at, ok)
			}
			return nil
		})
	})

	t.Run("an ambiguous window is nothing", func(t *testing.T) {
		fakeHome(t)
		wt := t.TempDir()
		inActivityEnv(t, func(ctx context.Context) error {
			_, runID := taskLogIdentity(ctx)
			claimRound(ctx, wt, "claude", RoleDev, "")
			st, path := readSessionState(wt)
			st.Runs[runID].Rounds[0].Started = claimBase
			writeSessionState(path, st)
			stampAt(t, wt, "sess-a", claimBase.Add(time.Minute))
			stampAt(t, wt, "sess-b", claimBase.Add(2*time.Minute))

			if _, ok := roundTranscriptMtime(ctx, wt); ok {
				return errors.New("an ambiguous window answered, want not-ok")
			}
			return nil
		})
	})
}

// serveRecord answers every request with code and body — the stand-in
// relay the capture-stamp tests point the relay-root env at.
func serveRecord(t *testing.T, code int, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// encodeRecord renders a CapturedRound the way the relay serves it.
func encodeRecord(t *testing.T, cr metricsrelay.CapturedRound) string {
	t.Helper()
	b, err := json.Marshal(cr)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// TestLatestCaptureAt pins the cot-progress loop's relay stamp: the run's
// task key (the scrubbed workflow id) names the lookup and the run id
// narrows it to this execution — a concurrent same-id execution's capture
// can advance nothing here — a record answers its stamp, and every
// degraded shape — no identity, no relay root, an unreachable relay, a
// non-200, an undecodable body, a stamp-less record — reports not-ok
// rather than an error, so the caller falls back to the transcript stamp.
func TestLatestCaptureAt(t *testing.T) {
	at := claimBase.Add(45 * time.Minute)
	body := encodeRecord(t, metricsrelay.CapturedRound{At: at, Response: "words"})

	t.Run("the run's scrubbed task answers with its stamp", func(t *testing.T) {
		gotTask := make(chan string, 1)
		gotRun := make(chan string, 1)
		var gotWF, gotRunID string
		var gotAt time.Time
		ok := false
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotTask <- r.URL.Query().Get("task")
			gotRun <- r.URL.Query().Get("run")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(body))
		}))
		t.Cleanup(srv.Close)
		t.Setenv(config.MetricsRelayAnthropicEnv, srv.URL)

		inActivityEnv(t, func(ctx context.Context) error {
			info := activity.GetInfo(ctx)
			gotWF = info.WorkflowExecution.ID
			gotRunID = info.WorkflowExecution.RunID
			gotAt, ok = latestCaptureAt(ctx)
			return nil
		})
		if !ok || !gotAt.Equal(at) {
			t.Errorf("latestCaptureAt = (%v, %v), want %v", gotAt, ok, at)
		}
		select {
		case task := <-gotTask:
			if want := AttributionScrub.Replace(gotWF); task != want {
				t.Errorf("task param = %q, want the scrubbed workflow id %q", task, want)
			}
		case <-time.After(2 * time.Second):
			t.Error("the relay never answered the capture lookup")
		}
		select {
		case run := <-gotRun:
			if run != gotRunID {
				t.Errorf("run param = %q, want this execution's run id %q", run, gotRunID)
			}
		case <-time.After(2 * time.Second):
			t.Error("the relay never answered the capture lookup")
		}
	})

	t.Run("the openai root serves when anthropic's is absent", func(t *testing.T) {
		srv := serveRecord(t, http.StatusOK, body)
		t.Setenv(config.MetricsRelayAnthropicEnv, "")
		t.Setenv(config.MetricsRelayOpenAIEnv, srv.URL)
		inActivityEnv(t, func(ctx context.Context) error {
			if got, ok := latestCaptureAt(ctx); !ok || !got.Equal(at) {
				return fmt.Errorf("latestCaptureAt = (%v, %v), want %v off the openai root", got, ok, at)
			}
			return nil
		})
	})

	t.Run("a non-200 is capture-absent", func(t *testing.T) {
		srv := serveRecord(t, http.StatusNotFound, "no capture")
		t.Setenv(config.MetricsRelayAnthropicEnv, srv.URL)
		inActivityEnv(t, func(ctx context.Context) error {
			if got, ok := latestCaptureAt(ctx); ok || !got.IsZero() {
				return fmt.Errorf("latestCaptureAt = (%v, %v), want not-ok on a 404", got, ok)
			}
			return nil
		})
	})

	t.Run("an undecodable body is capture-absent", func(t *testing.T) {
		srv := serveRecord(t, http.StatusOK, "not json at all")
		t.Setenv(config.MetricsRelayAnthropicEnv, srv.URL)
		inActivityEnv(t, func(ctx context.Context) error {
			if got, ok := latestCaptureAt(ctx); ok || !got.IsZero() {
				return fmt.Errorf("latestCaptureAt = (%v, %v), want not-ok on garbage", got, ok)
			}
			return nil
		})
	})

	t.Run("a stamp-less record is capture-absent", func(t *testing.T) {
		srv := serveRecord(t, http.StatusOK, encodeRecord(t, metricsrelay.CapturedRound{Response: "words, no stamp"}))
		t.Setenv(config.MetricsRelayAnthropicEnv, srv.URL)
		inActivityEnv(t, func(ctx context.Context) error {
			if got, ok := latestCaptureAt(ctx); ok || !got.IsZero() {
				return fmt.Errorf("latestCaptureAt = (%v, %v), want not-ok without a stamp", got, ok)
			}
			return nil
		})
	})

	t.Run("an unreachable relay is capture-absent", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		url := srv.URL
		srv.Close() // the port is closed now: every dial to it refuses
		t.Setenv(config.MetricsRelayAnthropicEnv, url)
		inActivityEnv(t, func(ctx context.Context) error {
			if got, ok := latestCaptureAt(ctx); ok || !got.IsZero() {
				return fmt.Errorf("latestCaptureAt = (%v, %v), want not-ok on a refused dial", got, ok)
			}
			return nil
		})
	})

	t.Run("no relay root is capture-absent", func(t *testing.T) {
		t.Setenv(config.MetricsRelayAnthropicEnv, "")
		t.Setenv(config.MetricsRelayOpenAIEnv, "")
		inActivityEnv(t, func(ctx context.Context) error {
			if got, ok := latestCaptureAt(ctx); ok || !got.IsZero() {
				return fmt.Errorf("latestCaptureAt = (%v, %v), want not-ok with no root", got, ok)
			}
			return nil
		})
	})

	t.Run("no workflow identity is capture-absent", func(t *testing.T) {
		srv := serveRecord(t, http.StatusOK, body)
		t.Setenv(config.MetricsRelayAnthropicEnv, srv.URL)
		if got, ok := latestCaptureAt(context.Background()); ok || !got.IsZero() {
			t.Errorf("latestCaptureAt outside an activity = (%v, %v), want not-ok", got, ok)
		}
	})
}

// TestRunJailedAgentActivityAttributionPreflight pins the staging
// preflight: a transcript-writing agent whose session face cannot be
// snapshotted is refused before launch (ErrAgentUnattributed, never
// classified as a broken resume), the record carries no claim for the
// refused round, an agent whose face failing is tolerable (opencode keeps
// no stat-able transcript) and an agent with no face at all (aider) launch
// untouched.
func TestRunJailedAgentActivityAttributionPreflight(t *testing.T) {
	t.Run("an unreadable claude snapshot refuses before launch", func(t *testing.T) {
		scrubBugFilingEnv(t)
		fakeHome(t)
		wt := t.TempDir()
		log := newStubLog(t)
		// Pre-create the log so a round that fails before spawn — never
		// invoking ai-jail, hence never appending — parses as zero calls.
		if err := os.WriteFile(log, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		stubBin(t, "ai-jail", `echo "the refused round must never launch" >&2; exit 1`)
		// The claude project dir cannot be listed: a file stands where the
		// transcript dir belongs — deterministic under any uid, unlike a
		// permission bit. The path is computed, never created, so its
		// parent comes up first.
		dir, err := claudeProjectDir(wt)
		if err != nil {
			t.Fatalf("claudeProjectDir: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dir, []byte("not a directory\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		_, err = RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "implement",
			Role:         RoleDev,
		})
		if !errors.Is(err, ErrAgentUnattributed) {
			t.Fatalf("error = %v, want ErrAgentUnattributed", err)
		}
		if brokenResume(err) {
			t.Error("the preflight refusal classified as broken-resume; a fresh start would only re-fail it")
		}
		// The refusal lands inside the round runner, after the caller's
		// pre-launch claim seed (RoundAttribution): the record keeps
		// exactly that seeded claim, and it carries no session id —
		// nothing the refused round could have attributed.
		st, _ := readSessionState(wt)
		if len(st.Runs[""].Rounds) != 1 {
			t.Fatalf("the refused round left %d claim(s) on record, want the one caller-seeded claim", len(st.Runs[""].Rounds))
		}
		if st.Runs[""].Rounds[0].SessionID != "" {
			t.Errorf("the refused round claimed session %q, want none", st.Runs[""].Rounds[0].SessionID)
		}
		for _, call := range readCalls(t, log) {
			if len(call.Args) > 0 && call.Args[0] == "--worktree" {
				t.Errorf("the refused round launched ai-jail: %v", call.Args)
			}
		}
	})

	t.Run("opencode's failed list is exempt", func(t *testing.T) {
		scrubBugFilingEnv(t)
		fakeHome(t)
		wt := t.TempDir()
		log := newStubLog(t)
		stubBin(t, "ai-jail", `echo opencode-ok; exit 0`)
		stubBin(t, "opencode", "exit 1") // the list fails: opencode is still exempt
		t.Setenv("DAEDALUS_AGENT", "opencode")

		res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "discover the test command",
		})
		if err != nil {
			t.Fatalf("opencode round = %v, want the failed list tolerated", err)
		}
		if res.Text != "opencode-ok\n" {
			t.Errorf("res.Text = %q, want the round's own output", res.Text)
		}
		// The attribution snapshot's own failed list call sits in the log
		// beside the round; the pin is the one launch, not the total.
		jails := 0
		for _, call := range readCalls(t, log) {
			if len(call.Args) > 0 && call.Args[0] == "--worktree" {
				jails++
			}
		}
		if jails != 1 {
			t.Errorf("ai-jail called %d times, want 1 (the round ran)", jails)
		}
	})

	t.Run("a faceless agent skips the preflight", func(t *testing.T) {
		scrubBugFilingEnv(t)
		fakeHome(t)
		// The scratch-dir staging still resolves the git dir before any
		// face is consulted, so the worktree is a real repo — a real `git
		// init`, not a stubbed git, whose logged calls would pollute the
		// launch count pinned below.
		wt := gitRepo(t)
		log := newStubLog(t)
		stubBin(t, "ai-jail", `echo aider-ok; exit 0`)
		// The staging still resolves aider's venv layout for the jail
		// mounts before any face is consulted: a launcher shaped
		// <venv>/bin/aider whose #! interpreter resolves satisfies it, and
		// the launcher itself never runs — the ai-jail stub is what
		// executes.
		venv := filepath.Join(t.TempDir(), "venv")
		if err := os.MkdirAll(filepath.Join(venv, "bin"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(venv, "bin", "aider"),
			[]byte("#!/bin/sh\necho unused\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", filepath.Join(venv, "bin")+string(os.PathListSeparator)+os.Getenv("PATH"))
		t.Setenv("DAEDALUS_AGENT", "aider")

		res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "edit the file",
			Role:         RoleDev,
		})
		if err != nil {
			t.Fatalf("aider round = %v, want the faceless agent to run", err)
		}
		if res.Text != "aider-ok\n" {
			t.Errorf("res.Text = %q, want the round's own output", res.Text)
		}
		if calls := readCalls(t, log); len(calls) != 1 {
			t.Errorf("ai-jail called %d times, want 1", len(calls))
		}
	})
}
