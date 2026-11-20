package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/ozzono/daedalus/internal/activities"
	"github.com/ozzono/daedalus/internal/metricsrelay"
)

// useTaskLogDir points activities.TaskLogDir — the source daemonDir and the
// task-log paths both resolve through — at a fresh temp dir for the test's
// duration and returns it, so no test reads or writes the real /tmp/daedalus.
func useTaskLogDir(t *testing.T) string {
	t.Helper()
	reset := activities.TaskLogDir
	t.Cleanup(func() { activities.TaskLogDir = reset })
	activities.TaskLogDir = t.TempDir()
	return activities.TaskLogDir
}

// writeTaskLogFile seeds the task log for id with lines, creating it in the
// (already redirected) task log dir.
func writeTaskLogFile(t *testing.T, id string, lines ...string) {
	t.Helper()
	path, err := activities.TaskLogPath(id)
	if err != nil {
		t.Fatalf("TaskLogPath(%s): %v", id, err)
	}
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestRunningRound pins the current-round derivation from a task log: the
// last "round started" block without a matching "round exited" names the
// running agent (its stage) and worktree, an exit block drops the state back
// to idle, and nothing else can — test-suite blocks embed an arbitrary test
// command in the header, and escaped (writer-prefixed) body lines still carry
// header-shaped text, so both must be inert (see
// backlog/bugs/tasklog-test-command-round-marker-corruption.md and
// backlog/bugs/tasklog-brief-forged-header-lines.md).
func TestRunningRound(t *testing.T) {
	const startedDev = "=== 2026-09-20T10:00:00Z jailed claude round started: stage=dev worktree=/home/x/wt pgid=4242 (run abcd1234) ==="
	const exited = "=== 2026-09-20T10:05:00Z jailed claude round exited after 5m0s (run abcd1234) ==="

	cases := []struct {
		name         string
		log          []string
		wantAgent    string
		wantWorktree string
	}{
		{
			name:         "empty log is idle with no worktree",
			wantAgent:    "idle",
			wantWorktree: "",
		},
		{
			name:         "a started block names the running round",
			log:          []string{startedDev},
			wantAgent:    "dev",
			wantWorktree: "/home/x/wt",
		},
		{
			name: "an exited block returns to idle",
			log:  []string{startedDev, "stdout of the round", exited},
			// The worktree of the finished round is kept: the brief keeps
			// reporting last-update lines for an idle agent instead of
			// silently dropping them.
			wantAgent:    "idle",
			wantWorktree: "/home/x/wt",
		},
		{
			name: "the latest started block wins",
			log: []string{startedDev, exited,
				"=== 2026-09-20T10:06:00Z jailed claude round started: stage=test-review worktree=/home/x/wt pgid=4243 (run abcd1234) ==="},
			wantAgent:    "test-review",
			wantWorktree: "/home/x/wt",
		},
		{
			name: "a test-suite header with a round-shaped command is inert",
			log: []string{startedDev,
				"=== 2026-09-20T10:01:00Z test suite exited after 5s: echo jailed claude round started: stage=evil worktree=/evil pgid=1 (run abcd1234) ===",
				"=== 2026-09-20T10:02:00Z test suite exited after 5s: go test ./... (run abcd1234) ==="},
			wantAgent:    "dev",
			wantWorktree: "/home/x/wt",
		},
		{
			name: "an escaped body header line is inert",
			log: []string{startedDev,
				" === 2026-09-20T10:03:00Z jailed amp round started: stage=evil worktree=/evil pgid=9 (run deadbeef) ==="},
			wantAgent:    "dev",
			wantWorktree: "/home/x/wt",
		},
		{
			name:         "plain output lines are inert",
			log:          []string{"some agent stdout", "=== just a section header in output", "more output"},
			wantAgent:    "idle",
			wantWorktree: "",
		},
		{
			name: "an empty stage reads as unknown",
			log:  []string{"=== 2026-09-20T10:00:00Z jailed claude round started: stage= worktree=/wt pgid=1 (run abcd1234) ==="},
			// The agent falls back; the worktree is still derived.
			wantAgent:    "unknown",
			wantWorktree: "/wt",
		},
		{
			name:         "a non-jailed event never sets the state",
			log:          []string{"=== 2026-09-20T10:00:00Z test suite exited after 5s: go test ./... (run abcd1234) ==="},
			wantAgent:    "idle",
			wantWorktree: "",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			agent, worktree := runningRound(strings.Join(c.log, "\n"))
			if agent != c.wantAgent {
				t.Errorf("runningRound agent = %q, want %q", agent, c.wantAgent)
			}
			if worktree != c.wantWorktree {
				t.Errorf("runningRound worktree = %q, want %q", worktree, c.wantWorktree)
			}
		})
	}
}

// TestDigestLastEntry pins the transcript digest: the last parseable json
// line renders as "<type> <tool name>" for tool_use content, "<type>
// <snippet>" for text content, and the bare type when the shape is not
// recognized; a trailing partial line (an entry mid-write) is skipped; a
// file with nothing parseable at all renders as <unreadable transcript>.
func TestDigestLastEntry(t *testing.T) {
	longText := `{"type":"assistant","message":{"content":[{"type":"text","text":"` +
		strings.Repeat("a", 85) + `"}]}}`

	cases := []struct {
		name, transcript, want string
	}{
		{
			name:       "empty file",
			transcript: "",
			want:       "<unreadable transcript>",
		},
		{
			name:       "nothing parseable",
			transcript: "not json at all",
			want:       "<unreadable transcript>",
		},
		{
			name:       "tool_use names the tool",
			transcript: `{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Bash","input":{}}]}}`,
			want:       "assistant Bash",
		},
		{
			name:       "text content is snippeted",
			transcript: `{"type":"assistant","message":{"content":[{"type":"text","text":"hello there"}]}}`,
			want:       "assistant hello there",
		},
		{
			name:       "string content is snippeted",
			transcript: `{"type":"user","message":{"content":"a plain string"}}`,
			want:       "user a plain string",
		},
		{
			name:       "long text truncates at 80 runes",
			transcript: longText,
			want:       "assistant " + strings.Repeat("a", 80) + "…",
		},
		{
			name:       "newlines and tabs collapse to one line",
			transcript: `{"type":"assistant","message":{"content":"first line\nsecond\tline"}}`,
			want:       "assistant first line second line",
		},
		{
			name:       "trailing partial entry is skipped",
			transcript: `{"type":"assistant","message":{"content":"complete"}}` + "\n" + `{"type":"assi`,
			want:       "assistant complete",
		},
		{
			name:       "unrecognized shape falls back to the bare type",
			transcript: `{"type":"system"}`,
			want:       "system",
		},
		{
			// codex's rollout lines carry everything one level down in a
			// payload envelope; an event message digests by its payload type.
			name:       "codex event message digests by payload type",
			transcript: `{"timestamp":"t","type":"event_msg","payload":{"type":"agent_message","message":"checking the failing test"}}`,
			want:       "agent_message checking the failing test",
		},
		{
			// A response_item message is role-attributed: the role, not the
			// payload type, names the speaker.
			name:       "codex response_item message digests by role",
			transcript: `{"timestamp":"t","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"the prompt text"}]}}`,
			want:       "user the prompt text",
		},
		{
			// A function call digests like claude's tool_use: the item type
			// plus the tool name.
			name:       "codex function call names the tool",
			transcript: `{"timestamp":"t","type":"response_item","payload":{"type":"function_call","name":"shell","arguments":"ls"}}`,
			want:       "function_call shell",
		},
		{
			// A payload shape with neither message, text, nor name falls
			// back to the bare payload type.
			name:       "codex unrecognized payload falls back to its type",
			transcript: `{"timestamp":"t","type":"event_msg","payload":{"type":"token_count","info":{}}}`,
			want:       "token_count",
		},
		{
			name:       "array without tool_use takes the first item with text",
			transcript: `{"type":"assistant","message":{"content":[{"type":"tool_result","text":"first"},{"type":"text","text":"second"}]}}`,
			want:       "assistant first",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := digestLastEntry(c.transcript); got != c.want {
				t.Errorf("digestLastEntry(%q) = %q, want %q", c.transcript, got, c.want)
			}
		})
	}
}

// TestLastTranscriptUpdate pins the transcript lookup: the newest *.jsonl in
// the directory wins (other extensions ignored), and a missing or
// transcript-free directory reports ok=false so the brief says so instead of
// guessing.
func TestLastTranscriptUpdate(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string, mtime time.Time) {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	old := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	new := time.Now().Add(-time.Hour).Truncate(time.Second)
	write("a.jsonl", `{"type":"assistant","message":{"content":"older transcript"}}`, old)
	write("b.jsonl", `{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Bash"}]}}`, new)
	write("c.txt", "not a transcript, and newer still", new)

	mtime, digest, ok := lastTranscriptUpdate(dir)
	if !ok {
		t.Fatal("lastTranscriptUpdate = !ok, want the newest .jsonl")
	}
	if !mtime.Equal(new) {
		t.Errorf("mtime = %v, want the newest .jsonl's %v", mtime, new)
	}
	if digest != "assistant Bash" {
		t.Errorf("digest = %q, want the newest transcript's last entry", digest)
	}

	// A directory without transcripts — and a missing one — report no data.
	empty := t.TempDir()
	if _, _, ok := lastTranscriptUpdate(empty); ok {
		t.Error("lastTranscriptUpdate(empty dir) = ok, want !ok")
	}
	if _, _, ok := lastTranscriptUpdate(filepath.Join(dir, "missing")); ok {
		t.Error("lastTranscriptUpdate(missing dir) = ok, want !ok")
	}
}

// TestTaskStatusBrief pins the brief's render from a task log plus the
// round-ownership record: the round in flight is dated and digested from
// its OWN session — the claimed session's transcript when one correlated,
// else the single transcript written since the claim's start — and every
// unattributable shape degrades to its named line: a round with no claim
// on record reads unknown even with fresh transcripts on disk, a claimed
// id that misses reads no-transcripts-yet (never the window), an
// ambiguous or sibling-covered window reads unknown, and no source ever
// crosses agents. The record and the transcript dirs resolve under a
// redirected home, so the brief is checked purely as a function of its
// file inputs.
func TestTaskStatusBrief(t *testing.T) {
	const briefLog = "=== 2026-09-20T10:00:00Z jailed claude round started: stage=dev worktree=/wt pgid=1 (run abcd1234) ===\n"
	base := time.Date(2026, 10, 8, 10, 0, 0, 0, time.UTC)

	t.Run("the claimed session's transcript dates and digests the brief", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		plantClaims(t, "/wt", claimFor("own", "claude", "dev", "abcd1234ffffffff", "sess-live", base))
		mtime := base.Add(30 * time.Minute)
		seedClaudeTranscript(t, "/wt", "sess-live",
			`{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Bash"}]}}`, mtime)

		out := captureStdout(t, func() { taskStatusBrief(briefLog) })
		want := "current agent: dev\nlast update: " + mtime.UTC().Format(time.RFC3339) + "\nlast update text: assistant Bash\n"
		if out != want {
			t.Errorf("brief = %q, want %q", out, want)
		}
	})

	t.Run("a round with no claim stays unknown even with fresh transcripts", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		// A fresh transcript sits in claude's dir — exactly what the
		// newest-wins scan this brief once read would have dated it from.
		// With no claim on record the brief may not: unknown, never a
		// foreign stamp.
		seedClaudeTranscript(t, "/wt", "sess-foreign",
			`{"type":"assistant","message":{"content":[{"type":"text","text":"someone else's work"}]}}`,
			base.Add(30*time.Minute))

		out := captureStdout(t, func() { taskStatusBrief(briefLog) })
		if out != "current agent: dev\nlast update: unknown\n" {
			t.Errorf("brief = %q, want the unknown line with no claim on record", out)
		}
	})

	t.Run("a claimed id that misses reads no-transcripts-yet", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		plantClaims(t, "/wt", claimFor("own", "claude", "dev", "abcd1234ffffffff", "sess-pruned", base))

		out := captureStdout(t, func() { taskStatusBrief(briefLog) })
		if out != "current agent: dev\nlast update: no transcripts yet\n" {
			t.Errorf("brief = %q, want the no-transcripts line for a known-but-missing session", out)
		}
	})

	t.Run("the bounded window dates an uncorrelated round's single transcript", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		plantClaims(t, "/wt", claimFor("own", "claude", "dev", "abcd1234ffffffff", "", base))
		mtime := base.Add(30 * time.Minute)
		seedClaudeTranscript(t, "/wt", "sess-window",
			`{"type":"assistant","message":{"content":[{"type":"text","text":"mid-round words"}]}}`, mtime)

		out := captureStdout(t, func() { taskStatusBrief(briefLog) })
		want := "current agent: dev\nlast update: " + mtime.UTC().Format(time.RFC3339) + "\nlast update text: assistant mid-round words\n"
		if out != want {
			t.Errorf("brief = %q, want the window transcript's stamp and digest", out)
		}
	})

	t.Run("an ambiguous window stays unknown", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		plantClaims(t, "/wt", claimFor("own", "claude", "dev", "abcd1234ffffffff", "", base))
		seedClaudeTranscript(t, "/wt", "sess-a", `{"type":"assistant","message":{"content":"first"}}`, base.Add(30*time.Minute))
		seedClaudeTranscript(t, "/wt", "sess-b", `{"type":"assistant","message":{"content":"second"}}`, base.Add(31*time.Minute))

		out := captureStdout(t, func() { taskStatusBrief(briefLog) })
		if out != "current agent: dev\nlast update: unknown\n" {
			t.Errorf("brief = %q, want unknown for a window time alone cannot attribute", out)
		}
	})

	t.Run("a sibling's claimed session cannot date this round", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		plantClaims(t, "/wt",
			claimFor("own", "claude", "dev", "abcd1234ffffffff", "", base),
			claimFor("sib", "claude", "dev", "deadbeef11111111", "sess-sib", base),
		)
		// The only fresh transcript is the sibling's correlated session:
		// claimed sessions are excluded before the window counts anything.
		seedClaudeTranscript(t, "/wt", "sess-sib",
			`{"type":"assistant","message":{"content":[{"type":"text","text":"sibling's work"}]}}`,
			base.Add(30*time.Minute))

		out := captureStdout(t, func() { taskStatusBrief(briefLog) })
		if out != "current agent: dev\nlast update: unknown\n" {
			t.Errorf("brief = %q, want unknown with the only fresh transcript claimed by a sibling", out)
		}
	})

	t.Run("a transcript a staggered sibling could own drops out", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		// A concurrent run's same-agent claim, started before the only
		// candidate: its window reaches forward over the candidate, so the
		// brief may not attribute it. The sibling carries another run's
		// prefix, so the brief's own claim lookup (this run's) never
		// matches it — sibling coverage is the record's, not the query's.
		plantClaims(t, "/wt",
			claimFor("own", "claude", "dev", "abcd1234ffffffff", "", base.Add(10*time.Minute)),
			claimFor("sib", "claude", "dev", "deadbeef11111111", "", base),
		)
		seedClaudeTranscript(t, "/wt", "sess-mine",
			`{"type":"assistant","message":{"content":[{"type":"text","text":"possibly mine"}]}}`,
			base.Add(30*time.Minute))

		out := captureStdout(t, func() { taskStatusBrief(briefLog) })
		if out != "current agent: dev\nlast update: unknown\n" {
			t.Errorf("brief = %q, want unknown with a sibling's window covering the candidate", out)
		}

		// Control: the sibling started after the candidate, its window
		// cannot cover it, and the candidate dates the brief.
		plantClaims(t, "/wt",
			claimFor("own", "claude", "dev", "abcd1234ffffffff", "", base.Add(10*time.Minute)),
			claimFor("sib", "claude", "dev", "deadbeef11111111", "", base.Add(time.Hour)),
		)
		mtime := base.Add(30 * time.Minute)
		out = captureStdout(t, func() { taskStatusBrief(briefLog) })
		want := "current agent: dev\nlast update: " + mtime.UTC().Format(time.RFC3339) + "\nlast update text: assistant possibly mine\n"
		if out != want {
			t.Errorf("brief = %q, want the candidate's stamp once no sibling's window covers it", out)
		}
	})

	t.Run("a pi session never dates a claude round", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		plantClaims(t, "/wt", claimFor("own", "claude", "dev", "abcd1234ffffffff", "", base))
		seedPiTranscript(t, "/wt", "sess-pi-live",
			`{"type":"assistant","message":{"content":[{"type":"text","text":"pi's work"}]}}`,
			base.Add(30*time.Minute))

		out := captureStdout(t, func() { taskStatusBrief(briefLog) })
		if out != "current agent: dev\nlast update: unknown\n" {
			t.Errorf("brief = %q, want unknown — the window never crosses agents", out)
		}
	})

	t.Run("opencode prints its database stamp with no digest", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		ocLog := "=== 2026-09-20T10:00:00Z jailed opencode round started: stage=dev worktree=/wt pgid=1 (run abcd1234) ===\n"
		plantClaims(t, "/wt", claimFor("own", "opencode", "dev", "abcd1234ffffffff", "oc-live", base))
		updated := base.Add(30 * time.Minute)
		stubOpencodeList(t, `[{"id":"oc-live","directory":"/wt","updated":`+
			strconv.FormatInt(updated.UnixMilli(), 10)+`}]`)

		out := captureStdout(t, func() { taskStatusBrief(ocLog) })
		want := "current agent: dev\nlast update: " + updated.UTC().Format(time.RFC3339) + "\n" +
			"last update text: opencode session database — the brief reads no message bodies\n"
		if out != want {
			t.Errorf("brief = %q, want the opencode stamp line with no digest", out)
		}
	})

	// codex's correlated rollout digests like any transcript file: the
	// payload envelope unwraps to the same one-line shape the claude/pi
	// digests render, resolved under the faked CODEX_HOME.
	t.Run("codex rollout digest reads the payload envelope", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		codexHome := t.TempDir()
		t.Setenv("CODEX_HOME", codexHome)
		cxLog := "=== 2026-09-20T10:00:00Z jailed codex round started: stage=dev worktree=/wt pgid=1 (run abcd1234) ===\n"
		plantClaims(t, "/wt", claimFor("own", "codex", "dev", "abcd1234ffffffff", codexStatusUUID, base))
		mtime := base.Add(30 * time.Minute)
		seedCodexRollout(t, codexHome, codexStatusUUID, "/wt",
			`{"timestamp":"t","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"digging through the rollout"}]}}`+"\n",
			mtime)

		out := captureStdout(t, func() { taskStatusBrief(cxLog) })
		want := "current agent: dev\nlast update: " + mtime.UTC().Format(time.RFC3339) + "\nlast update text: assistant digging through the rollout\n"
		if out != want {
			t.Errorf("brief = %q, want the codex payload's digest line", out)
		}
	})

	t.Run("idle log with no worktree stops at the agent line", func(t *testing.T) {
		fakeAgentHome(t)
		out := captureStdout(t, func() { taskStatusBrief("") })
		if out != "current agent: idle\n" {
			t.Errorf("brief = %q, want only the idle agent line", out)
		}
	})
}

// fakeAgentHome redirects HOME at a fresh temp dir for the test's
// duration: the round-ownership record and the claude/pi transcript dirs
// the attributed faces resolve all hang off the home, so no test reads
// the host's real state.
func fakeAgentHome(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	return home
}

// claimFor builds one ownership claim for the fixtures. The activity id
// keeps sibling claims distinct (the sibling split skips the caller's own
// id), and the run id carries the task log's 8-character prefix as its
// head, the shape the log header carries.
func claimFor(id, agent, role, runID, sessionID string, started time.Time) activities.RoundAttribution {
	return activities.RoundAttribution{
		ActivityID: id, Workflow: "wf-fixture", RunID: runID,
		Agent: agent, Role: role, Started: started, SessionID: sessionID,
	}
}

// plantClaims writes the worktree's round-ownership record with claims —
// the file the brief's and live section's faces resolve under the faked
// home — and removes it again at cleanup, the record being keyed by the
// worktree path alone.
func plantClaims(t *testing.T, worktree string, claims ...activities.RoundAttribution) {
	t.Helper()
	path, err := activities.SessionStatePath(worktree)
	if err != nil {
		t.Fatalf("SessionStatePath(%s): %v", worktree, err)
	}
	st := struct {
		Worktree string                        `json:"worktree"`
		Rounds   []activities.RoundAttribution `json:"rounds"`
	}{Worktree: worktree, Rounds: claims}
	data, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(path) })
}

// seedClaudeTranscript plants a claude transcript named <id>.jsonl in the
// worktree's project dir (resolved under the faked home) with content and
// mtime — the session file the freshness faces stat and digest.
func seedClaudeTranscript(t *testing.T, worktree, id, content string, mtime time.Time) {
	t.Helper()
	dir, err := activities.ClaudeProjectDir(worktree)
	if err != nil {
		t.Fatalf("ClaudeProjectDir(%s): %v", worktree, err)
	}
	seedTranscriptFile(t, dir, id+".jsonl", content, mtime)
}

// seedPiTranscript plants a pi session file carrying id in the worktree's
// per-worktree session dir, named in pi's <timestamp>_<id>.jsonl layout.
func seedPiTranscript(t *testing.T, worktree, id, content string, mtime time.Time) {
	t.Helper()
	dir, err := activities.PiSessionsDir(worktree)
	if err != nil {
		t.Fatalf("PiSessionsDir(%s): %v", worktree, err)
	}
	seedTranscriptFile(t, dir, "20260920_101010_"+id+".jsonl", content, mtime)
}

// seedTranscriptFile writes content into dir/name and stamps its mtime —
// the mtime is what every freshness face reports.
func seedTranscriptFile(t *testing.T, dir, name, content string, mtime time.Time) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, mtime, mtime); err != nil {
		t.Fatal(err)
	}
}

// seedCodexRollout plants a codex rollout for session id under codexHome's
// sessions tree, the recorded cwd attributing it to worktree, with content
// and mtime — the file the codex freshness face resolves and digests.
func seedCodexRollout(t *testing.T, codexHome, id, worktree, content string, mtime time.Time) {
	t.Helper()
	dir := filepath.Join(codexHome, "sessions", "2026", "10", "07")
	meta := `{"timestamp":"2026-10-07T09:00:00.000Z","type":"session_meta","payload":{"cwd":"` + worktree + `"}}` + "\n"
	path := filepath.Join(dir, "rollout-2026-10-07T09-00-00-"+id+".jsonl")
	seedTranscriptFile(t, dir, filepath.Base(path), meta+content, mtime)
}

// stubOpencodeList installs an `opencode` whose session list prints body —
// the one call the opencode freshness face shells out to, its sessions
// living in a database with no per-session files to plant.
func stubOpencodeList(t *testing.T, body string) {
	t.Helper()
	dir := t.TempDir()
	script := "#!/bin/sh\nprintf '%s' '" + body + "'\nexit 0\n"
	if err := os.WriteFile(filepath.Join(dir, "opencode"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// TestLastRoundRun pins the run-id prefix the live faces match the round's
// persisted claim with: the newest round-start header's run wins, an
// exited header does not reset it, and nothing but the writer's own
// round-start grammar can produce one — an escaped body line or a
// test-suite header naming a round is inert.
func TestLastRoundRun(t *testing.T) {
	started := func(run string) string {
		return "=== 2026-09-25T10:00:00Z jailed claude round started: stage=dev worktree=/wt pgid=1 (run " + run + ") ==="
	}
	t.Run("the newest started header's run wins", func(t *testing.T) {
		log := started("aaaa1111") + "\n" + started("bbbb2222")
		if got := lastRoundRun(log); got != "bbbb2222" {
			t.Errorf("lastRoundRun = %q, want bbbb2222", got)
		}
	})
	t.Run("an exited header does not reset the run", func(t *testing.T) {
		log := started("abcd1234") + "\n" +
			"=== 2026-09-25T10:05:00Z jailed claude round exited after 5m0s (run abcd1234) ===\n"
		if got := lastRoundRun(log); got != "abcd1234" {
			t.Errorf("lastRoundRun = %q, want abcd1234 — the exited round's start still names the run", got)
		}
	})
	t.Run("a log with no started round carries none", func(t *testing.T) {
		if got := lastRoundRun(""); got != "" {
			t.Errorf("lastRoundRun(\"\") = %q, want empty", got)
		}
		if got := lastRoundRun("=== 2026-09-25T10:00:00Z test suite exited after 5s: go test ./... (run abcd1234) ==="); got != "" {
			t.Errorf("lastRoundRun(test-suite header) = %q, want empty", got)
		}
	})
	t.Run("an escaped body line is inert", func(t *testing.T) {
		log := started("abcd1234") + "\n" +
			" === 2026-09-25T10:01:00Z jailed amp round started: stage=evil worktree=/evil pgid=9 (run deadbeef) ==="
		if got := lastRoundRun(log); got != "abcd1234" {
			t.Errorf("lastRoundRun = %q, want abcd1234 — body lines cannot forge the run", got)
		}
	})
}

// TestRunTaskLogPrintsFile pins the raw mode in-process (its success path
// never exits): the log file's bytes verbatim on stdout, followed by the
// log-tail block — whose arrival stamp is the file's mtime and whose state
// clause follows the file's round state. The tail exists only in the dump:
// the file's bytes are untouched, so the parsers never see the block.
func TestRunTaskLogPrintsFile(t *testing.T) {
	const started = "=== 2026-09-20T10:00:00Z jailed claude round started: stage=dev worktree=/wt pgid=1 (run abcd1234) ==="
	const exited = "=== 2026-09-20T10:05:00Z jailed claude round exited after 5m0s (run abcd1234) ==="
	const runningTail = "=== log tail: last log %s — workflow wf-raw — round in flight (stage=dev): run still going — this dump is not final ===\n"
	const notRunningTail = "=== log tail: last log %s — workflow wf-raw — run not running (no round in flight per task log): this dump is final as far as the file shows — completed vs crashed needs the temporal view (-cot) ===\n"

	t.Run("a round in flight appends the still-going tail", func(t *testing.T) {
		useTaskLogDir(t)
		content := started + "\nround output\n"
		writeTaskLogFile(t, "wf-raw", strings.TrimSuffix(content, "\n"))
		mtime := stampTaskLog(t, "wf-raw")

		out := captureStdout(t, func() { runTaskLog("wf-raw", false) })
		want := content + fmt.Sprintf(runningTail, mtime.UTC().Format(time.RFC3339))
		if out != want {
			t.Errorf("daedalus log printed %q, want the file verbatim plus the tail block %q", out, want)
		}
	})

	t.Run("a finished round appends the not-running tail", func(t *testing.T) {
		useTaskLogDir(t)
		content := started + "\nround output\n" + exited + "\n"
		writeTaskLogFile(t, "wf-raw", strings.TrimSuffix(content, "\n"))
		mtime := stampTaskLog(t, "wf-raw")

		out := captureStdout(t, func() { runTaskLog("wf-raw", false) })
		want := content + fmt.Sprintf(notRunningTail, mtime.UTC().Format(time.RFC3339))
		if out != want {
			t.Errorf("daedalus log printed %q, want the file verbatim plus the tail block %q", out, want)
		}
	})
}

// stampTaskLog pins the log file for id to a known mtime (truncate to the
// second so the RFC3339 render is exact) and returns it. The task log dir
// must already be redirected (useTaskLogDir).
func stampTaskLog(t *testing.T, id string) time.Time {
	t.Helper()
	path, err := activities.TaskLogPath(id)
	if err != nil {
		t.Fatal(err)
	}
	mtime := time.Now().Add(-time.Minute).Truncate(time.Second)
	if err := os.Chtimes(path, mtime, mtime); err != nil {
		t.Fatal(err)
	}
	return mtime
}

// TestLogTailNeverEntersTheFile pins the tail's write scope: the dump
// appends the block to stdout only — the task log's bytes are the same
// before and after, so a re-read (lastRoundState and friends) can never
// trip over the tail's own === === line.
func TestLogTailNeverEntersTheFile(t *testing.T) {
	useTaskLogDir(t)
	writeTaskLogFile(t, "wf-keep",
		"=== 2026-09-20T10:00:00Z jailed claude round started: stage=dev worktree=/wt pgid=1 (run abcd1234) ===",
		"round output")
	path, err := activities.TaskLogPath("wf-keep")
	if err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	captureStdout(t, func() { runTaskLog("wf-keep", false) })
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(after) != string(before) {
		t.Errorf("task log after the dump = %q, want the untouched %q", after, before)
	}
}

// TestPlainTailState pins the plain log's state clause: derived from the
// task log alone, so a round in flight reads still going (an empty stage
// reads unknown) and everything else — never started, finished, or a
// dependent held by its dependency gate — reads not-running, naming
// completed-vs-crashed as unknowable from the file rather than guessing an
// outcome.
func TestPlainTailState(t *testing.T) {
	const started = "=== 2026-09-25T10:00:00Z jailed claude round started: stage=dev worktree=/wt pgid=1 (run abcd1234) ==="
	const exited = "=== 2026-09-25T10:05:00Z jailed claude round exited after 5m0s (run abcd1234) ==="
	const notRunning = "run not running (no round in flight per task log): this dump is final as far as the file shows — completed vs crashed needs the temporal view (-cot)"

	cases := []struct{ name, log, want string }{
		{
			name: "an empty log has no round in flight",
			want: notRunning,
		},
		{
			name: "a round in flight reads still going",
			log:  started,
			want: "round in flight (stage=dev): run still going — this dump is not final",
		},
		{
			name: "an empty stage reads unknown",
			log:  "=== 2026-09-25T10:00:00Z jailed aider round started: stage= worktree=/wt pgid=1 (run abcd1234) ===",
			want: "round in flight (stage=unknown): run still going — this dump is not final",
		},
		{
			name: "an exited round is not running",
			log:  started + "\n" + exited,
			want: notRunning,
		},
		{
			name: "a dependent held by its gate is not running",
			log:  "waiting on dependency: wf-1\n",
			want: notRunning,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := plainTailState(c.log); got != c.want {
				t.Errorf("plainTailState(%q) = %q, want %q", c.log, got, c.want)
			}
		})
	}
}

// TestTaskLogTailWindow pins the detail view's seek-window read: a file
// larger than the render window contributes only its final 8192 bytes —
// earlier content is absent from the payload, and the freshness state is
// derived from the window's final round headers — a smaller file arrives
// whole, a missing log degrades to the not-started note, and a window that
// splits a multi-byte rune trims the orphaned continuation bytes instead of
// emitting them.
func TestTaskLogTailWindow(t *testing.T) {
	useTaskLogDir(t)
	const started = "=== 2026-09-25T10:00:00Z jailed claude round started: stage=dev worktree=/wt pgid=1 (run abcd1234) ==="

	t.Run("a missing log degrades to the not-started note", func(t *testing.T) {
		got := taskLogTail("wf-absent")
		if want := "(no task log yet — the run has not started any rounds)"; got != want {
			t.Errorf("taskLogTail(no log) = %q, want %q", got, want)
		}
	})

	t.Run("a small file arrives whole with the freshness block", func(t *testing.T) {
		writeTaskLogFile(t, "wf-small", started, "round output")
		got := taskLogTail("wf-small")
		if !strings.Contains(got, started) || !strings.Contains(got, "round output") {
			t.Errorf("taskLogTail = %q, want the whole log", got)
		}
		if !strings.Contains(got, "round in flight (stage=dev)") {
			t.Errorf("taskLogTail = %q, want the freshness state from the log's final round", got)
		}
	})

	t.Run("a large file contributes only its final window", func(t *testing.T) {
		const beginMark = "BEGIN-MARK"
		writeTaskLogFile(t, "wf-big", beginMark+"\n"+strings.Repeat("a", 10000), started)
		got := taskLogTail("wf-big")
		if strings.Contains(got, beginMark) {
			t.Errorf("taskLogTail read past the window: %q…", got[:80])
		}
		if !strings.Contains(got, started) {
			t.Errorf("taskLogTail = %q…, want the window's final round header", got[:80])
		}
		if !strings.Contains(got, "round in flight (stage=dev)") {
			t.Errorf("taskLogTail = %q…, want the freshness state from the window", got[:80])
		}
	})

	t.Run("a split rune is trimmed from the window's first byte", func(t *testing.T) {
		// 10 x's, a two-byte é straddling the window start, then a b-run
		// pushing the size past 8192: the window opens on é's continuation
		// byte, which must be trimmed, not printed.
		writeTaskLogFile(t, "wf-rune", strings.Repeat("x", 10)+"é"+strings.Repeat("b", 8191))
		got := taskLogTail("wf-rune")
		if !strings.HasPrefix(got, "b") {
			t.Errorf("taskLogTail starts %q, want the trimmed window opening on the b-run", got[:8])
		}
		if strings.Contains(got, "é") {
			t.Error("taskLogTail emitted the split rune's bytes")
		}
	})
}

// fakeTailClient answers only DescribeWorkflowExecution — the one client
// call the contentful live face makes (its activity half). The embedded nil
// interface keeps the rest of client.Client unreachable: a panic there is
// the test failing loudly, not a silent wrong clause.
type fakeTailClient struct {
	client.Client
	resp       *workflowservice.DescribeWorkflowExecutionResponse
	describeEr error
	workflowID string
	runID      string
}

func (f *fakeTailClient) DescribeWorkflowExecution(_ context.Context, workflowID, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	f.workflowID, f.runID = workflowID, runID
	return f.resp, f.describeEr
}

// TestLogTail pins the tail block's identity fields: the arrival stamp is
// the task log file's mtime in UTC RFC3339, the block carries the workflow
// id and the state phrase in the log's own === === header style — and on a
// host the worker never touched the stamp degrades to unknown instead of
// failing a dump that already rendered.
func TestLogTail(t *testing.T) {
	t.Run("the stamp is the log file's mtime", func(t *testing.T) {
		useTaskLogDir(t)
		writeTaskLogFile(t, "wf-tail", "=== 2026-09-25T10:00:00Z jailed claude round started: stage=dev worktree=/wt pgid=1 (run abcd1234) ===")
		mtime := stampTaskLog(t, "wf-tail")

		want := "=== log tail: last log " + mtime.UTC().Format(time.RFC3339) +
			" — workflow wf-tail — round in flight (stage=dev): run still going — this dump is not final ===\n"
		if got := logTail("wf-tail", "round in flight (stage=dev): run still going — this dump is not final"); got != want {
			t.Errorf("logTail = %q, want %q", got, want)
		}
	})

	t.Run("no task log degrades the stamp to unknown", func(t *testing.T) {
		useTaskLogDir(t)
		want := "=== log tail: last log unknown (task log not readable on this host)" +
			" — workflow wf-absent — temporal state Completed: run not running — this dump is final ===\n"
		if got := logTail("wf-absent", "temporal state Completed: run not running — this dump is final"); got != want {
			t.Errorf("logTail = %q, want %q", got, want)
		}
	})
}

// TestMainLogDispatch pins the `daedalus log` dispatch wiring in-process:
// log is config-exempt (it runs with no config resolvable anywhere) and
// --status switches to the brief. The task log dir is redirected, so the
// real /tmp/daedalus is never touched.
func TestMainLogDispatch(t *testing.T) {
	useTaskLogDir(t)
	writeTaskLogFile(t, "wf-dispatch",
		"=== 2026-09-20T10:00:00Z jailed claude round started: stage=dev worktree=/wt pgid=1 (run abcd1234) ===")

	t.Setenv("HOME", t.TempDir()) // no ~/.config/daedalus/config.yaml fallback
	t.Chdir(t.TempDir())          // no ./config.yaml

	t.Run("raw mode prints the file", func(t *testing.T) {
		args := os.Args
		t.Cleanup(func() { os.Args = args })
		os.Args = []string{"daedalus", "log", "wf-dispatch"}
		out := captureStdout(t, main)
		if !strings.Contains(out, "round started") {
			t.Errorf("daedalus log output %q should carry the log's blocks", out)
		}
	})

	t.Run("--status prints the brief", func(t *testing.T) {
		// No transcripts on disk: the brief's degraded line proves the
		// dispatch reached the brief, not the raw printer. The brief reads
		// only through the attributed lookups, and those resolve claude's,
		// pi's, codex's, and opencode's session state under the redirected
		// HOME alone — an empty home, so no host session state can leak
		// into the pinned line.
		// "no transcripts yet" is the seeded-but-missing shape now: the
		// round's claim correlates a session whose transcript has not
		// landed. Without a claim on record the brief reads "unknown", so
		// this dispatch pin carries the claim its line presumes.
		plantClaims(t, "/wt", claimFor("dispatch", "claude", "dev", "abcd1234ffffffff",
			"sess-dispatch", time.Now().Add(-time.Minute)))

		args := os.Args
		t.Cleanup(func() { os.Args = args })
		os.Args = []string{"daedalus", "log", "wf-dispatch", "--status"}
		out := captureStdout(t, main)
		if !strings.HasPrefix(out, "current agent: dev\nlast update: no transcripts yet\n") {
			t.Errorf("daedalus log --status output %q, want the status brief", out)
		}
		// The brief already is the freshness summary: no tail block on it.
		if strings.Contains(out, "log tail") {
			t.Errorf("daedalus log --status output %q, want no log-tail block on the brief", out)
		}
	})
}

// TestMainTaskLogMissingExits pins the not-started error through the CLI
// (subprocess: exitf calls os.Exit): a workflow id with no log file exits 1
// with the not-started diagnostic — the same either way, --status included.
// The id is chosen so no real run can hold it; nothing is written.
func TestMainTaskLogMissingExits(t *testing.T) {
	// The child resolves its own state home from the inherited HOME —
	// pinned to a temp dir here, so the diagnostic is asserted against a
	// path no real deployment holds.
	home := t.TempDir()
	t.Setenv("HOME", home)
	want := "no task log for daedalus-tasklog-missing-probe at " +
		filepath.Join(home, ".local", "state", "daedalus", "daedalus-tasklog-missing-probe.log")
	for _, args := range [][]string{
		{"log", "daedalus-tasklog-missing-probe"},
		{"log", "daedalus-tasklog-missing-probe", "--status"},
	} {
		stdout, stderr, code := runMainIn(t, "", args...)
		if code != 1 {
			t.Errorf("daedalus %v exit code = %d, want 1", args, code)
		}
		if stdout != "" {
			t.Errorf("daedalus %v stdout = %q, want empty", args, stdout)
		}
		if !strings.HasPrefix(stderr, want) {
			t.Errorf("daedalus %v stderr = %q, want the not-started diagnostic %q", args, stderr, want)
		}
		if strings.Contains(stderr, "Usage:") {
			t.Errorf("daedalus %v must not append the usage text, got %q", args, stderr)
		}
	}
}

// TestMainTaskLogArgCount pins the argument-count contract (subprocess:
// usageFail exits): `log` takes exactly one workflow id.
func TestMainTaskLogArgCount(t *testing.T) {
	for _, args := range [][]string{{"log"}, {"log", "a", "b"}} {
		stdout, stderr, code := runMainIn(t, "", args...)
		if code != 1 {
			t.Errorf("daedalus %v exit code = %d, want 1", args, code)
		}
		if stdout != "" {
			t.Errorf("daedalus %v stdout = %q, want empty", args, stdout)
		}
		if !strings.HasPrefix(stderr, "log takes <workflow-id>\n\n") || !strings.HasSuffix(stderr, usage) {
			t.Errorf("daedalus %v stderr = %q, want the usage-fail shape (diagnostic, blank line, usage)", args, stderr)
		}
	}
}

// TestInlineCoT pins the <think>-fence extraction behind -cot's inline-CoT
// view: only fenced reasoning is split from the visible text, whitespace is
// trimmed, and an unclosed fence still holds what the round thought. Rounds
// that reasoned inline without tags render as no CoT — tagless text cannot
// be told apart from the answer, so it is never guessed at.
func TestInlineCoT(t *testing.T) {
	cases := []struct {
		name, text, want string
	}{
		{
			name: "fenced reasoning is split from the answer",
			text: "Working on it.\n<think>\nneed to check the diff first\n</think>\nDone, here is the summary.",
			want: "need to check the diff first",
		},
		{
			name: "whitespace around the fence body is trimmed",
			text: "<think>\n  spaced out  \n</think>",
			want: "spaced out",
		},
		{
			name: "an unclosed fence still holds the reasoning",
			text: "prefix text <think>cut off mid-thought",
			want: "cut off mid-thought",
		},
		{
			name: "an empty fence renders as no CoT",
			text: "<think></think>answer",
			want: "",
		},
		{
			name: "no fence at all renders as no CoT",
			text: "a plain answer",
			want: "",
		},
		{
			name: "tagless inline reasoning is not guessed at",
			text: "Let me reason step by step. First the diff, then the tests. The answer is 4.",
			want: "",
		},
		{
			name: "a stray close tag before the open one does not end the fence",
			text: "</think>earlier text<think>the thought",
			want: "the thought",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := inlineCoT(c.text); got != c.want {
				t.Errorf("inlineCoT(%q) = %q, want %q", c.text, got, c.want)
			}
		})
	}
}

// TestTaskLogCotFlags pins -cot's parse-time surface: both spellings are
// accepted on `daedalus log <id>`, -cot is rejected anywhere else with the
// same wording --status gets, and one invocation prints one view — --status
// and -cot together are refused.
func TestTaskLogCotFlags(t *testing.T) {
	f, _, err := parseFlags([]string{"log", "wf-1", "-cot"})
	if err != nil || !f.cot {
		t.Errorf("parseFlags(log wf-1 -cot) = %v, %v, want cot set with no error", f, err)
	}

	f, _, err = parseFlags([]string{"log", "wf-1", "--cot"})
	if err != nil || !f.cot {
		t.Errorf("parseFlags(log wf-1 --cot) = %v, %v, want cot set with no error", f, err)
	}

	if _, _, err := parseFlags([]string{"-cot", "worker", "status"}); err == nil ||
		err.Error() != "-cot only applies to daedalus log <workflow-id>" {
		t.Errorf("parseFlags(-cot worker status) err = %v, want the cot-only-on-log rejection", err)
	}

	if _, _, err := parseFlags([]string{"log", "wf-1", "--status", "-cot"}); err == nil ||
		err.Error() != "--status and -cot are mutually exclusive" {
		t.Errorf("parseFlags(log wf-1 --status -cot) err = %v, want the mutual-exclusion rejection", err)
	}
}

// TestTaskLogCotNFlags pins -cot-n's parse-time surface: it defaults to -1
// (every round prints), parses on the same invocation as -cot in both
// spellings plus the "--cot-n=" form, keeps 0 distinct from unset (0 tails
// to no completed sections), and is refused anywhere -cot itself would be —
// without -cot, off `log`, and for a negative or non-numeric count. Note the
// unset sentinel itself is rejected as explicit input: -cot-n -1 is an error,
// not a synonym for omitting the flag.
func TestTaskLogCotNFlags(t *testing.T) {
	f, _, err := parseFlags([]string{"run"})
	if err != nil || f.cotN != -1 {
		t.Errorf("parseFlags(run) cotN = %d, %v, want the unset sentinel -1 with no error", f.cotN, err)
	}

	f, _, err = parseFlags([]string{"log", "wf-1", "-cot", "-cot-n", "3"})
	if err != nil || !f.cot || f.cotN != 3 {
		t.Errorf("parseFlags(log wf-1 -cot -cot-n 3) = (%v, %d), %v, want cot set and cotN 3", f.cot, f.cotN, err)
	}

	f, _, err = parseFlags([]string{"log", "wf-1", "-cot", "--cot-n", "3"})
	if err != nil || f.cotN != 3 {
		t.Errorf("parseFlags(log wf-1 -cot --cot-n 3) cotN = %d, %v, want 3 with no error", f.cotN, err)
	}

	f, _, err = parseFlags([]string{"log", "wf-1", "--cot-n=2", "-cot"})
	if err != nil || f.cotN != 2 {
		t.Errorf("parseFlags(log wf-1 --cot-n=2 -cot) cotN = %d, %v, want 2 with no error", f.cotN, err)
	}

	// 0 is a real value, not "unset": the tail shows no completed sections
	// (a live in-flight section still follows — untestable in-suite, since
	// runTaskLogCot dials Temporal directly).
	f, _, err = parseFlags([]string{"log", "wf-1", "-cot", "-cot-n", "0"})
	if err != nil || f.cotN != 0 {
		t.Errorf("parseFlags(log wf-1 -cot -cot-n 0) cotN = %d, %v, want 0 with no error", f.cotN, err)
	}

	// Without -cot there is nothing to tail.
	if _, _, err := parseFlags([]string{"log", "wf-1", "-cot-n", "3"}); err == nil ||
		err.Error() != "-cot-n only applies to daedalus log <workflow-id> -cot" {
		t.Errorf("parseFlags(log wf-1 -cot-n 3) err = %v, want the cot-n-needs-cot rejection", err)
	}

	// Anywhere -cot itself would be rejected, -cot-n rides along.
	if _, _, err := parseFlags([]string{"-cot-n", "3", "worker", "status"}); err == nil ||
		err.Error() != "-cot-n only applies to daedalus log <workflow-id> -cot" {
		t.Errorf("parseFlags(-cot-n 3 worker status) err = %v, want the cot-n-only-on-log rejection", err)
	}

	if _, _, err := parseFlags([]string{"log", "wf-1", "-cot", "-cot-n", "-1"}); err == nil ||
		err.Error() != `-cot-n wants a non-negative round count, got "-1"` {
		t.Errorf("parseFlags(log wf-1 -cot -cot-n -1) err = %v, want the negative-count rejection", err)
	}

	if _, _, err := parseFlags([]string{"log", "wf-1", "-cot", "-cot-n", "three"}); err == nil ||
		err.Error() != `-cot-n wants a non-negative round count, got "three"` {
		t.Errorf("parseFlags(log wf-1 -cot -cot-n three) err = %v, want the non-numeric-count rejection", err)
	}

	if _, _, err := parseFlags([]string{"log", "wf-1", "-cot", "-cot-n"}); err == nil ||
		err.Error() != "-cot-n requires a value" {
		t.Errorf("parseFlags(log wf-1 -cot -cot-n) err = %v, want the missing-value rejection", err)
	}
}

// TestMainLogCotDispatch pins the `-cot` dispatch through the CLI
// (subprocess: runTaskLogCot dials Temporal, and exitf exits): with a
// resolved config pointing at a dead host, the invocation fails with that
// host's connect error — proving -cot routed to the CoT view and took its
// Temporal address from the resolved config file, rather than falling
// through to the raw printer (which never dials and would report the
// missing task log instead).
func TestMainLogCotDispatch(t *testing.T) {
	dir := t.TempDir()
	cfg := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(cfg, []byte("agent: claude\ntemporal:\n  host: 127.0.0.1:1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	stdout, stderr, code := runMainIn(t, dir, "log", "daedalus-cot-dial-probe", "-cot")
	if code != 1 {
		t.Errorf("daedalus log <id> -cot exit code = %d, want 1", code)
	}
	if stdout != "" {
		t.Errorf("daedalus log <id> -cot stdout = %q, want empty", stdout)
	}
	if !strings.HasPrefix(stderr, "connect to temporal at 127.0.0.1:1: ") {
		t.Errorf("daedalus log <id> -cot stderr = %q, want the config-host connect error", stderr)
	}
	if strings.Contains(stderr, "no task log") {
		t.Errorf("daedalus log <id> -cot stderr = %q, must not fall through to the raw log", stderr)
	}
}

// TestMainLogCotNDispatch pins the `-cot -cot-n` pair through the CLI
// (subprocess, same dead-host trick as TestMainLogCotDispatch): the tail
// count parses and dispatches with -cot to the CoT view — the connect error
// proves the pair reached runTaskLogCot rather than a usage failure or the
// raw-log fall-through. How many sections the tail itself keeps is
// observable only against a live Temporal (runTaskLogCot dials directly),
// so it is pinned by live probe, not here.
func TestMainLogCotNDispatch(t *testing.T) {
	dir := t.TempDir()
	cfg := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(cfg, []byte("agent: claude\ntemporal:\n  host: 127.0.0.1:1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	stdout, stderr, code := runMainIn(t, dir, "log", "daedalus-cotn-dial-probe", "-cot", "-cot-n", "2")
	if code != 1 {
		t.Errorf("daedalus log <id> -cot -cot-n 2 exit code = %d, want 1", code)
	}
	if stdout != "" {
		t.Errorf("daedalus log <id> -cot -cot-n 2 stdout = %q, want empty", stdout)
	}
	if !strings.HasPrefix(stderr, "connect to temporal at 127.0.0.1:1: ") {
		t.Errorf("daedalus log <id> -cot -cot-n 2 stderr = %q, want the config-host connect error", stderr)
	}
	if strings.Contains(stderr, "only applies") || strings.Contains(stderr, "no task log") {
		t.Errorf("daedalus log <id> -cot -cot-n 2 stderr = %q, want the CoT dial, not a rejection or raw-log fall-through", stderr)
	}
}

// TestLastRoundState pins the extended round walk behind both --status and
// the -cot live section: alongside the stage and worktree it keeps the
// jailed agent's name and whether the round is still in flight — a start
// block sets running, a matching exit drops it, the latest block wins, and
// the same inert lines as runningRound can never set the state. The stage
// is returned raw (an empty "stage=" stays empty); the "unknown" fallback
// is each caller's render decision.
func TestLastRoundState(t *testing.T) {
	const startedClaude = "=== 2026-09-25T10:00:00Z jailed claude round started: stage=dev worktree=/home/x/wt pgid=4242 (run abcd1234) ==="
	const exitedClaude = "=== 2026-09-25T10:05:00Z jailed claude round exited after 5m0s (run abcd1234) ==="

	cases := []struct {
		name              string
		log               []string
		wantName, wantStg string
		wantWorktree      string
		wantRunning       bool
	}{
		{
			name: "empty log has no round state",
		},
		{
			name:         "a started block keeps the agent name",
			log:          []string{startedClaude},
			wantName:     "claude",
			wantStg:      "dev",
			wantWorktree: "/home/x/wt",
			wantRunning:  true,
		},
		{
			name:         "an exit block drops running but keeps the round",
			log:          []string{startedClaude, exitedClaude},
			wantName:     "claude",
			wantStg:      "dev",
			wantWorktree: "/home/x/wt",
		},
		{
			name: "the latest started block wins, name included",
			log: []string{startedClaude, exitedClaude,
				"=== 2026-09-25T10:06:00Z jailed pi round started: stage=test-review worktree=/home/x/wt2 pgid=4243 (run abcd1234) ==="},
			wantName:     "pi",
			wantStg:      "test-review",
			wantWorktree: "/home/x/wt2",
			wantRunning:  true,
		},
		{
			name:         "an empty stage is returned raw",
			log:          []string{"=== 2026-09-25T10:00:00Z jailed aider round started: stage= worktree=/wt pgid=1 (run abcd1234) ==="},
			wantName:     "aider",
			wantWorktree: "/wt",
			wantRunning:  true,
		},
		{
			name: "forged and escaped header lines are inert",
			log: []string{startedClaude,
				"=== 2026-09-25T10:01:00Z test suite exited after 5s: echo jailed pi round started: stage=evil worktree=/evil pgid=1 (run abcd1234) ===",
				" === 2026-09-25T10:02:00Z jailed amp round started: stage=evil worktree=/evil pgid=9 (run deadbeef) ==="},
			wantName:     "claude",
			wantStg:      "dev",
			wantWorktree: "/home/x/wt",
			wantRunning:  true,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			name, stage, worktree, running := lastRoundState(strings.Join(c.log, "\n"))
			if name != c.wantName || stage != c.wantStg || worktree != c.wantWorktree || running != c.wantRunning {
				t.Errorf("lastRoundState = (%q, %q, %q, %v), want (%q, %q, %q, %v)",
					name, stage, worktree, running, c.wantName, c.wantStg, c.wantWorktree, c.wantRunning)
			}
		})
	}
}

// TestLastRoundStart pins the restart alert's age anchor: the newest
// "jailed … round started" header timestamp in the log, whatever the
// round's exit state (the callers gate on lastRoundState's running flag —
// the parser only reports the stamps it sees). The same inert lines as
// lastRoundState — test-suite headers echoing the round grammar, escaped
// body lines — yield nothing, and an unparseable stamp is skipped rather
// than fabricating an age.
func TestLastRoundStart(t *testing.T) {
	start := func(h, m int) string {
		return fmt.Sprintf("2026-09-25T%02d:%02d:00Z", h, m)
	}
	startedAt := func(h, m int, agent string) string {
		return "=== " + start(h, m) + " jailed " + agent + " round started: stage=dev worktree=/wt pgid=1 (run abcd1234) ==="
	}

	cases := []struct {
		name string
		log  []string
		want time.Time
	}{
		{
			name: "an empty log has no started round",
			want: time.Time{},
		},
		{
			name: "a started round yields its stamp",
			log:  []string{startedAt(10, 0, "claude")},
			want: time.Date(2026, 9, 25, 10, 0, 0, 0, time.UTC),
		},
		{
			name: "the newest started header wins, file order aside",
			log: []string{
				startedAt(10, 30, "pi"),
				startedAt(10, 5, "claude"),
			},
			want: time.Date(2026, 9, 25, 10, 30, 0, 0, time.UTC),
		},
		{
			name: "an exited round still yields its start stamp",
			log: []string{
				startedAt(10, 0, "claude"),
				"=== " + start(10, 5) + " jailed claude round exited after 5m0s (run abcd1234) ===",
			},
			want: time.Date(2026, 9, 25, 10, 0, 0, 0, time.UTC),
		},
		{
			name: "a header without a run id still parses",
			log:  []string{"=== " + start(11, 0) + " jailed aider round started: stage=dev worktree=/wt pgid=2 ==="},
			want: time.Date(2026, 9, 25, 11, 0, 0, 0, time.UTC),
		},
		{
			name: "a test-suite header echoing the round grammar is inert",
			log: []string{
				startedAt(10, 0, "claude"),
				"=== " + start(11, 0) + " test suite exited after 5s: echo jailed pi round started: stage=evil worktree=/evil pgid=1 (run deadbeef) ===",
			},
			want: time.Date(2026, 9, 25, 10, 0, 0, 0, time.UTC),
		},
		{
			name: "an escaped body line is inert",
			log: []string{
				startedAt(10, 0, "claude"),
				" === " + start(11, 0) + " jailed amp round started: stage=evil worktree=/evil pgid=9 (run deadbeef) ===",
			},
			want: time.Date(2026, 9, 25, 10, 0, 0, 0, time.UTC),
		},
		{
			name: "an unparseable stamp is skipped",
			log:  []string{"=== not-a-stamp jailed claude round started: stage=dev worktree=/wt pgid=1 (run abcd1234) ==="},
			want: time.Time{},
		},
		{
			name: "a good stamp beside a bad one wins",
			log: []string{
				"=== garbage jailed claude round started: stage=dev worktree=/wt pgid=1 (run abcd1234) ===",
				startedAt(9, 0, "claude"),
			},
			want: time.Date(2026, 9, 25, 9, 0, 0, 0, time.UTC),
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := lastRoundStart(strings.Join(c.log, "\n")); !got.Equal(c.want) {
				t.Errorf("lastRoundStart = %v, want %v", got, c.want)
			}
		})
	}
}

// codexStatusUUID gives this file's rollout fixtures a realistic codex
// session id — the status reader treats the file as opaque bytes to digest,
// but the name should stay indistinguishable from a real rollout's.
const codexStatusUUID = "0f8a2b1c-3d4e-5f60-7a8b-9c0d1e2f3a4b"

// noCodexRollout is the inert codex freshness source: no rollout anywhere.
func noCodexRollout(string) (string, time.Time, bool) { return "", time.Time{}, false }

// noOpencodeUpdate is the inert opencode freshness source: no session stamp.
func noOpencodeUpdate(string) (time.Time, bool) { return time.Time{}, false }

// fakeSessionSources points newestTranscript's codex and opencode consultees
// at fakes, so no test reads the host's real ~/.codex tree or shells out to
// the real opencode — the two sources the file-based dirs sit alongside. A
// test wanting a live fake calls it again after its fakeDirs call; cleanups
// run LIFO, so the override unwinds first.
func fakeSessionSources(t *testing.T,
	codex func(string) (string, time.Time, bool),
	opencode func(string) (time.Time, bool)) {
	t.Helper()
	resetCodex := codexNewestRollout
	t.Cleanup(func() { codexNewestRollout = resetCodex })
	codexNewestRollout = codex
	resetOc := opencodeNewestUpdate
	t.Cleanup(func() { opencodeNewestUpdate = resetOc })
	opencodeNewestUpdate = opencode
}

// TestNewestTranscript pins the newest-wins transcript lookup behind --status
// and the live section: claude's project dir, pi's session dir, codex's
// rollout tree, and opencode's session stamp are all consulted and the
// newest wins with its agent's name — a stale transcript on one side must
// not shadow a live session on another — and an unresolvable claude dir is
// an error, while an unresolvable pi dir is simply ignored.
func TestNewestTranscript(t *testing.T) {
	fakeDirs := func(t *testing.T, claudeDir, piDir string, claudeErr, piErr error) {
		t.Helper()
		resetC := claudeProjectsDir
		t.Cleanup(func() { claudeProjectsDir = resetC })
		claudeProjectsDir = func(string) (string, error) { return claudeDir, claudeErr }
		resetP := piSessionsDir
		t.Cleanup(func() { piSessionsDir = resetP })
		piSessionsDir = func(string) (string, error) { return piDir, piErr }
		fakeSessionSources(t, noCodexRollout, noOpencodeUpdate)
	}
	seed := func(t *testing.T, dir, name string, mtime time.Time) string {
		t.Helper()
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte("{}\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, mtime, mtime); err != nil {
			t.Fatal(err)
		}
		return path
	}
	old := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	new := time.Now().Add(-time.Hour).Truncate(time.Second)

	t.Run("newest file wins with its agent", func(t *testing.T) {
		claudeDir, piDir := t.TempDir(), t.TempDir()
		want := seed(t, piDir, "pi.jsonl", new)
		seed(t, claudeDir, "claude.jsonl", old)
		fakeDirs(t, claudeDir, piDir, nil, nil)

		path, agent, mtime, ok, err := newestTranscript("/wt")
		if err != nil || !ok || path != want || agent != "pi" || !mtime.Equal(new) {
			t.Errorf("newestTranscript = (%q, %q, %v, %v, %v), want the newer pi file", path, agent, mtime, ok, err)
		}
	})

	t.Run("pi-only report when claude has no transcripts", func(t *testing.T) {
		piDir := t.TempDir()
		want := seed(t, piDir, "pi.jsonl", new)
		fakeDirs(t, t.TempDir(), piDir, nil, nil)

		path, agent, _, ok, err := newestTranscript("/wt")
		if err != nil || !ok || path != want || agent != "pi" {
			t.Errorf("newestTranscript = (%q, %q, %v, %v), want the pi file", path, agent, ok, err)
		}
	})

	t.Run("no transcripts anywhere is !ok with no error", func(t *testing.T) {
		fakeDirs(t, t.TempDir(), t.TempDir(), nil, nil)
		// agent is only meaningful when ok — no consumer reads it otherwise.
		path, _, _, ok, err := newestTranscript("/wt")
		if err != nil || ok || path != "" {
			t.Errorf("newestTranscript = (%q, _, _, %v, %v), want !ok with no error", path, ok, err)
		}
	})

	t.Run("unresolvable claude dir is an error", func(t *testing.T) {
		fakeDirs(t, "", "", os.ErrPermission, nil)
		if _, _, _, _, err := newestTranscript("/wt"); err == nil {
			t.Error("newestTranscript err = nil, want the claude dir error")
		}
	})

	t.Run("unresolvable pi dir is inert", func(t *testing.T) {
		claudeDir := t.TempDir()
		want := seed(t, claudeDir, "claude.jsonl", new)
		fakeDirs(t, claudeDir, "", nil, os.ErrPermission)

		path, agent, _, ok, err := newestTranscript("/wt")
		if err != nil || !ok || path != want || agent != "claude" {
			t.Errorf("newestTranscript = (%q, %q, _, %v, %v), want the claude file with pi ignored", path, agent, ok, err)
		}
	})

	// codex keeps no per-project dir: its rollout path arrives from the
	// shared tree walk, attributed by the recorded cwd — the caller only
	// sees the newest file and its agent name.
	t.Run("newest codex rollout wins with its path", func(t *testing.T) {
		claudeDir := t.TempDir()
		seed(t, claudeDir, "claude.jsonl", old)
		fakeDirs(t, claudeDir, t.TempDir(), nil, nil)
		rollout := filepath.Join(t.TempDir(), "rollout-2026-10-07T09-00-00-"+codexStatusUUID+".jsonl")
		fakeSessionSources(t, func(string) (string, time.Time, bool) { return rollout, new, true }, noOpencodeUpdate)

		path, agent, mtime, ok, err := newestTranscript("/wt")
		if err != nil || !ok || path != rollout || agent != "codex" || !mtime.Equal(new) {
			t.Errorf("newestTranscript = (%q, %q, %v, %v, %v), want the codex rollout over the stale claude file", path, agent, mtime, ok, err)
		}
	})

	// opencode keeps no files at all: its stamp wins with an empty path —
	// there is no body to digest — however new the file sources are stale.
	t.Run("newest opencode stamp wins with an empty path", func(t *testing.T) {
		claudeDir := t.TempDir()
		seed(t, claudeDir, "claude.jsonl", old)
		fakeDirs(t, claudeDir, t.TempDir(), nil, nil)
		fakeSessionSources(t, noCodexRollout, func(string) (time.Time, bool) { return new, true })

		path, agent, mtime, ok, err := newestTranscript("/wt")
		if err != nil || !ok || path != "" || agent != "opencode" || !mtime.Equal(new) {
			t.Errorf("newestTranscript = (%q, %q, %v, %v, %v), want the opencode stamp with no path", path, agent, mtime, ok, err)
		}
	})

	t.Run("a newer file beats a stale opencode stamp", func(t *testing.T) {
		claudeDir := t.TempDir()
		want := seed(t, claudeDir, "claude.jsonl", new)
		fakeDirs(t, claudeDir, t.TempDir(), nil, nil)
		fakeSessionSources(t, noCodexRollout, func(string) (time.Time, bool) { return old, true })

		path, agent, _, ok, err := newestTranscript("/wt")
		if err != nil || !ok || path != want || agent != "claude" {
			t.Errorf("newestTranscript = (%q, %q, _, %v, %v), want the claude file — a stale opencode stamp must not blank it", path, agent, ok, err)
		}
	})

	t.Run("newest wins between codex and opencode", func(t *testing.T) {
		claudeDir := t.TempDir()
		seed(t, claudeDir, "claude.jsonl", old)
		fakeDirs(t, claudeDir, t.TempDir(), nil, nil)
		rollout := filepath.Join(t.TempDir(), "rollout-2026-10-07T09-00-00-"+codexStatusUUID+".jsonl")
		fakeSessionSources(t,
			func(string) (string, time.Time, bool) { return rollout, old, true },
			func(string) (time.Time, bool) { return new, true })

		path, agent, _, ok, err := newestTranscript("/wt")
		if err != nil || !ok || path != "" || agent != "opencode" {
			t.Errorf("newestTranscript = (%q, %q, _, %v, %v), want the newer opencode stamp with no path", path, agent, ok, err)
		}
	})
}

// TestTranscriptCoT pins the live CoT render from one transcript file: the
// assistant's thinking and text blocks in transcript order, joined by blank
// lines and never truncated; tool calls, results, and non-assistant entries
// are omitted; unparsable (mid-write) lines are skipped; and a file with no
// assistant output at all reports found=false so the caller can say so.
func TestTranscriptCoT(t *testing.T) {
	write := func(t *testing.T, content string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "transcript.jsonl")
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		return path
	}

	t.Run("claude assistant blocks in order", func(t *testing.T) {
		path := write(t, strings.Join([]string{
			`{"type":"assistant","message":{"content":[{"type":"thinking","thinking":"check the diff"}]}}`,
			`{"type":"user","message":{"content":"tool result the agent must not surface"}}`,
			`{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Bash","input":{}}]}}`,
			`{"type":"assistant","message":{"content":[{"type":"text","text":"here is the answer"}]}}`,
		}, "\n"))

		cot, found := transcriptCoT(path, "claude")
		if !found {
			t.Fatal("transcriptCoT found = false, want the assistant blocks")
		}
		want := "check the diff\n\nhere is the answer\n"
		if cot != want {
			t.Errorf("transcriptCoT = %q, want %q", cot, want)
		}
	})

	t.Run("pi entries are picked by the message role", func(t *testing.T) {
		path := write(t, strings.Join([]string{
			`{"type":"message","message":{"role":"user","content":[{"type":"text","text":"the prompt"}]}}`,
			`{"type":"message","message":{"role":"assistant","content":[{"type":"thinking","thinking":"pi reasoning"},{"type":"text","text":"pi answer"}]}}`,
		}, "\n"))

		cot, found := transcriptCoT(path, "pi")
		if !found {
			t.Fatal("transcriptCoT found = false, want the assistant entry")
		}
		want := "pi reasoning\n\npi answer\n"
		if cot != want {
			t.Errorf("transcriptCoT = %q, want %q", cot, want)
		}
	})

	t.Run("a trailing partial entry is skipped", func(t *testing.T) {
		path := write(t, `{"type":"assistant","message":{"content":[{"type":"text","text":"complete"}]}}`+"\n"+`{"type":"assi`)

		cot, found := transcriptCoT(path, "claude")
		if !found || cot != "complete\n" {
			t.Errorf("transcriptCoT = (%q, %v), want the complete entry only", cot, found)
		}
	})

	t.Run("no assistant output is not found", func(t *testing.T) {
		path := write(t, `{"type":"user","message":{"content":"just the prompt"}}`+"\n"+"\n")

		if cot, found := transcriptCoT(path, "claude"); found || cot != "" {
			t.Errorf("transcriptCoT = (%q, %v), want not found", cot, found)
		}
	})

	t.Run("a missing file is not found", func(t *testing.T) {
		if _, found := transcriptCoT(filepath.Join(t.TempDir(), "missing.jsonl"), "claude"); found {
			t.Error("transcriptCoT found = true for a missing file, want false")
		}
	})
}

// TestLiveCotSection pins the -cot live section as a function of its file
// inputs — the redirected task log, the round-ownership record, and the
// transcript dirs under a faked home. The section renders the round's OWN
// material only: the relay's newest capture for this run's task first
// (agent-agnostic — it is how codex and opencode render live at all),
// else the claimed session's transcript or the bounded window for a
// claude/pi round. Every unattributable or contentless shape renders as
// ONE status line — never a foreign pick, never a placeholder block. The
// nil-client subtests pin the unknown activity half; the fake-client ones
// pin what a live describe adds; the httptest relay pins the capture face
// and its task key. Every subtest fakes its own HOME — the transcript dirs
// hang off it, and a seeded file that outlived its subtest would turn a
// sibling's bounded window ambiguous.
func TestLiveCotSection(t *testing.T) {
	useDaemonDir(t) // the capture face starts from a daemon-less dir
	startedLine := func(agent, stage string) string {
		return "=== 2026-09-25T10:00:00Z jailed " + agent + " round started: stage=" + stage +
			" worktree=/wt pgid=1 (run abcd1234) ==="
	}
	base := time.Date(2026, 10, 8, 9, 0, 0, 0, time.UTC)
	cotMtime := time.Date(2026, 10, 8, 11, 22, 33, 0, time.FixedZone("CET", 2*3600))
	claudeCoT := `{"type":"assistant","message":{"content":[{"type":"thinking","thinking":"the reasoning"},{"type":"text","text":"the answer"}]}}`

	t.Run("no task log is no section", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		if got := liveCotSectionWith("wf-live-none", nil); got != "" {
			t.Errorf("liveCotSectionWith = %q, want empty with no log file", got)
		}
	})

	t.Run("idle log is no section", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		writeTaskLogFile(t, "wf-live-idle", startedLine("claude", "dev"),
			"=== 2026-09-25T10:05:00Z jailed claude round exited after 5m0s (run abcd1234) ===")
		if got := liveCotSectionWith("wf-live-idle", nil); got != "" {
			t.Errorf("liveCotSectionWith = %q, want empty for a finished round", got)
		}
	})

	// The contentless face is ONE line, agent-agnostic — no placeholder
	// block, no header. It keeps the one signal the old block carried (a
	// round is mid-flight, so the finished capture above is stale),
	// anchored on the round's start stamp the task-log scan already
	// parses.
	t.Run("non-transcript agent gets the one-line status", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		writeTaskLogFile(t, "wf-live-aider", startedLine("aider", "dev"))

		want := "round in flight (stage=dev) since 2026-09-25T10:00:00Z — CoT appears here when the round completes\n"
		if got := liveCotSectionWith("wf-live-aider", nil); got != want {
			t.Errorf("liveCotSectionWith = %q, want %q", got, want)
		}
	})

	t.Run("codex round gets the same one-line status", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		writeTaskLogFile(t, "wf-live-codex", startedLine("codex", "dev"))

		// codex keeps a host transcript (its rollout tree), but the status
		// claims nothing about transcripts — the same line every
		// not-yet-followable round renders.
		want := "round in flight (stage=dev) since 2026-09-25T10:00:00Z — CoT appears here when the round completes\n"
		if got := liveCotSectionWith("wf-live-codex", nil); got != want {
			t.Errorf("liveCotSectionWith = %q, want %q", got, want)
		}
	})

	t.Run("an empty stage reads as unknown in the status line", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		writeTaskLogFile(t, "wf-live-unknown", startedLine("claude", ""))

		// A one-shot round's empty stage matches any claim, but no claim is
		// on record here — the status line is the render either way.
		want := "round in flight (stage=unknown) since 2026-09-25T10:00:00Z — CoT appears here when the round completes\n"
		if got := liveCotSectionWith("wf-live-unknown", nil); got != want {
			t.Errorf("liveCotSectionWith = %q, want %q", got, want)
		}
	})

	t.Run("a start stamp the parser cannot read degrades to unknown start", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		// lastRoundState keeps the round running off the header grammar
		// alone — the stamp's parseability is lastRoundStart's business, and
		// its failure degrades the anchor rather than fabricating an age.
		writeTaskLogFile(t, "wf-live-nostamp",
			"=== not-a-stamp jailed claude round started: stage=dev worktree=/wt pgid=1 (run abcd1234) ===")

		want := "round in flight (stage=dev) since unknown start — CoT appears here when the round completes\n"
		if got := liveCotSectionWith("wf-live-nostamp", nil); got != want {
			t.Errorf("liveCotSectionWith = %q, want %q", got, want)
		}
	})

	t.Run("a claimed session renders its CoT", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		writeTaskLogFile(t, "wf-live-claude", startedLine("claude", "dev"))
		plantClaims(t, "/wt", claimFor("own", "claude", "dev", "abcd1234ffffffff", "sess-live", base))
		seedClaudeTranscript(t, "/wt", "sess-live", claudeCoT, cotMtime)

		// The mtime feeds the header's `last write` half, so a fixed
		// non-UTC stamp pins both the sourcing and the UTC rendering —
		// and a nil client stubs no connection, so `activity unknown`
		// here is the nil-shape degradation, never a fabricated stamp.
		want := "=== in-flight round (stage=dev, live, last write 2026-10-08T09:22:33Z|activity unknown) ===\n" +
			"the reasoning\n\nthe answer\n\n"
		if got := liveCotSectionWith("wf-live-claude", nil); got != want {
			t.Errorf("liveCotSectionWith = %q, want %q", got, want)
		}
	})

	t.Run("the bounded window renders an uncorrelated round's transcript", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		writeTaskLogFile(t, "wf-live-window", startedLine("claude", "dev"))
		plantClaims(t, "/wt", claimFor("own", "claude", "dev", "abcd1234ffffffff", "", base))
		seedClaudeTranscript(t, "/wt", "sess-window",
			`{"type":"assistant","message":{"content":[{"type":"text","text":"window words"}]}}`, cotMtime)

		want := "=== in-flight round (stage=dev, live, last write 2026-10-08T09:22:33Z|activity unknown) ===\n" +
			"window words\n\n"
		if got := liveCotSectionWith("wf-live-window", nil); got != want {
			t.Errorf("liveCotSectionWith = %q, want %q", got, want)
		}
	})

	t.Run("no claim on record is the status line even with fresh transcripts", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		writeTaskLogFile(t, "wf-live-noclaim", startedLine("claude", "dev"))
		// A fresh transcript sits in claude's dir — exactly what the
		// newest-wins scan this face once fell back to would have rendered.
		// With no persisted claim the face may not: status line, never a
		// foreign pick.
		seedClaudeTranscript(t, "/wt", "sess-foreign",
			`{"type":"assistant","message":{"content":[{"type":"text","text":"someone else's round"}]}}`, cotMtime)

		want := "round in flight (stage=dev) since 2026-09-25T10:00:00Z — CoT appears here when the round completes\n"
		if got := liveCotSectionWith("wf-live-noclaim", nil); got != want {
			t.Errorf("liveCotSectionWith = %q, want %q", got, want)
		}
	})

	t.Run("a claimed id that misses never falls back to the window", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		writeTaskLogFile(t, "wf-live-miss", startedLine("claude", "dev"))
		plantClaims(t, "/wt", claimFor("own", "claude", "dev", "abcd1234ffffffff", "sess-pruned", base))
		// A fresh foreign transcript is on disk; past a known id a window
		// hit could only be another session's, and the faces must not
		// disagree — the status line is the render.
		seedClaudeTranscript(t, "/wt", "sess-foreign", claudeCoT, cotMtime)

		want := "round in flight (stage=dev) since 2026-09-25T10:00:00Z — CoT appears here when the round completes\n"
		if got := liveCotSectionWith("wf-live-miss", nil); got != want {
			t.Errorf("liveCotSectionWith = %q, want %q", got, want)
		}
	})

	t.Run("a sibling's correlated transcript is the status line", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		writeTaskLogFile(t, "wf-live-sib", startedLine("claude", "dev"))
		plantClaims(t, "/wt",
			claimFor("own", "claude", "dev", "abcd1234ffffffff", "", base),
			claimFor("sib", "claude", "dev", "deadbeef11111111", "sess-sib", base),
		)
		// The only fresh transcript is the sibling's correlated session.
		seedClaudeTranscript(t, "/wt", "sess-sib", claudeCoT, cotMtime)

		want := "round in flight (stage=dev) since 2026-09-25T10:00:00Z — CoT appears here when the round completes\n"
		if got := liveCotSectionWith("wf-live-sib", nil); got != want {
			t.Errorf("liveCotSectionWith = %q, want %q", got, want)
		}
	})

	t.Run("running with no transcript yet is the status line", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		writeTaskLogFile(t, "wf-live-notyet", startedLine("claude", "dev"))
		plantClaims(t, "/wt", claimFor("own", "claude", "dev", "abcd1234ffffffff", "", base))

		want := "round in flight (stage=dev) since 2026-09-25T10:00:00Z — CoT appears here when the round completes\n"
		if got := liveCotSectionWith("wf-live-notyet", nil); got != want {
			t.Errorf("liveCotSectionWith = %q, want %q", got, want)
		}
	})

	t.Run("a transcript without assistant output is the status line too", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		writeTaskLogFile(t, "wf-live-empty", startedLine("claude", "dev"))
		plantClaims(t, "/wt", claimFor("own", "claude", "dev", "abcd1234ffffffff", "sess-quiet", base))
		// A transcript on disk with no assistant output in it yet is not a
		// contentful face: no stamped header, no mtime — the one-line
		// status is all a dump mid-first-round shows.
		seedClaudeTranscript(t, "/wt", "sess-quiet",
			`{"type":"user","message":{"content":"the prompt"}}`, cotMtime)

		want := "round in flight (stage=dev) since 2026-09-25T10:00:00Z — CoT appears here when the round completes\n"
		if got := liveCotSectionWith("wf-live-empty", nil); got != want {
			t.Errorf("liveCotSectionWith = %q, want %q", got, want)
		}
	})

	t.Run("a pi round renders its claimed session's CoT", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		writeTaskLogFile(t, "wf-live-pi", startedLine("pi", "test-review"))
		plantClaims(t, "/wt", claimFor("own", "pi", "test-review", "abcd1234ffffffff", "sess-pi", base))
		seedPiTranscript(t, "/wt", "sess-pi",
			`{"type":"message","message":{"role":"assistant","content":[{"type":"thinking","thinking":"pi reasoning"},{"type":"text","text":"pi answer"}]}}`,
			cotMtime)

		want := "=== in-flight round (stage=test-review, live, last write 2026-10-08T09:22:33Z|activity unknown) ===\n" +
			"pi reasoning\n\npi answer\n\n"
		if got := liveCotSectionWith("wf-live-pi", nil); got != want {
			t.Errorf("liveCotSectionWith = %q, want %q", got, want)
		}
	})

	// The activity half comes off the live describe — the same
	// empty-run-id call the runs table's decode makes — so these run
	// through liveCotSectionWith with the fake client. A failed describe
	// or a run that never backfilled LastActivityAt degrades that half
	// alone: the section still renders, on the last-write half's own stamp.
	t.Run("a live describe stamps the activity half", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		writeTaskLogFile(t, "wf-live-act", startedLine("claude", "dev"))
		plantClaims(t, "/wt", claimFor("own", "claude", "dev", "abcd1234ffffffff", "sess-live", base))
		seedClaudeTranscript(t, "/wt", "sess-live", claudeCoT, cotMtime)

		// Encoded in a non-UTC zone on purpose: the header renders the
		// same UTC shape the last-write half is held to.
		last := time.Date(2026, 10, 8, 12, 30, 5, 0, time.FixedZone("CET", 2*3600))
		lastPayload, err := converter.GetDefaultDataConverter().ToPayload(last)
		if err != nil {
			t.Fatal(err)
		}
		c := &fakeTailClient{resp: &workflowservice.DescribeWorkflowExecutionResponse{
			WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
				Status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
				SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
					"LastActivityAt": lastPayload,
				}},
			},
		}}

		want := "=== in-flight round (stage=dev, live, last write 2026-10-08T09:22:33Z|activity 2026-10-08T10:30:05Z) ===\n" +
			"the reasoning\n\nthe answer\n\n"
		if got := liveCotSectionWith("wf-live-act", c); got != want {
			t.Errorf("liveCotSectionWith = %q, want %q", got, want)
		}
		if c.workflowID != "wf-live-act" || c.runID != "" {
			t.Errorf("DescribeWorkflowExecution = (%q, %q), want (workflow, empty run id)", c.workflowID, c.runID)
		}
	})

	t.Run("a describe failure leaves the activity half unknown", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		writeTaskLogFile(t, "wf-live-acterr", startedLine("claude", "dev"))
		plantClaims(t, "/wt", claimFor("own", "claude", "dev", "abcd1234ffffffff", "sess-live", base))
		seedClaudeTranscript(t, "/wt", "sess-live", claudeCoT, cotMtime)

		c := &fakeTailClient{describeEr: errors.New("dial failed")}
		want := "=== in-flight round (stage=dev, live, last write 2026-10-08T09:22:33Z|activity unknown) ===\n" +
			"the reasoning\n\nthe answer\n\n"
		if got := liveCotSectionWith("wf-live-acterr", c); got != want {
			t.Errorf("liveCotSectionWith(describe error) = %q, want %q", got, want)
		}
	})

	t.Run("a describe without the attribute degrades alone", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		writeTaskLogFile(t, "wf-live-actold", startedLine("claude", "dev"))
		plantClaims(t, "/wt", claimFor("own", "claude", "dev", "abcd1234ffffffff", "sess-live", base))
		seedClaudeTranscript(t, "/wt", "sess-live", claudeCoT, cotMtime)

		// preflightDescribe carries no search attributes — the old-run
		// shape that never backfilled LastActivityAt.
		c := &fakeTailClient{resp: preflightDescribe(enums.WORKFLOW_EXECUTION_STATUS_RUNNING, "")}
		want := "=== in-flight round (stage=dev, live, last write 2026-10-08T09:22:33Z|activity unknown) ===\n" +
			"the reasoning\n\nthe answer\n\n"
		if got := liveCotSectionWith("wf-live-actold", c); got != want {
			t.Errorf("liveCotSectionWith(no LastActivityAt) = %q, want %q", got, want)
		}
	})

	// The capture face, agent-agnostic and keyed to this run's task: the
	// relay's newest capture for the scrubbed workflow id is the
	// attributed in-flight material, rendered ahead of any transcript —
	// how a codex or opencode round shows live work at all.
	t.Run("the relay's newest capture renders ahead of the transcript", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		writeTaskLogFile(t, "wf-live-capture", startedLine("claude", "dev"))
		gotTask := make(chan string, 1)
		captureAt := time.Date(2026, 10, 8, 10, 15, 0, 0, time.UTC)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			gotTask <- req.URL.Query().Get("task")
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(metricsrelay.CapturedRound{At: captureAt, Response: "live provider words"})
		}))
		defer srv.Close()
		u, err := url.Parse(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		port, err := strconv.Atoi(u.Port())
		if err != nil {
			t.Fatal(err)
		}
		useMetricsDaemonDir(t, metricsStatusDoc{PID: os.Getpid(), Updated: time.Now(), RelayPort: port})

		want := "=== in-flight round (stage=dev, live, last write 2026-10-08T10:15:00Z|activity unknown) ===\n" +
			"live provider words\n"
		if got := liveCotSectionWith("wf-live-capture", nil); got != want {
			t.Errorf("liveCotSectionWith = %q, want %q", got, want)
		}
		select {
		case task := <-gotTask:
			if wantTask := ledgerTaskID("wf-live-capture"); task != wantTask {
				t.Errorf("capture task param = %q, want %q", task, wantTask)
			}
		case <-time.After(2 * time.Second):
			t.Error("the relay never answered the capture lookup")
		}
	})

	t.Run("a text-less capture degrades below the capture face", func(t *testing.T) {
		fakeAgentHome(t)
		useTaskLogDir(t)
		writeTaskLogFile(t, "wf-live-toolturn", startedLine("claude", "dev"))
		// A pure tool-call turn extracts to no response text — the record
		// is real but renders nothing. With no claim on record either, the
		// transcript face below has nothing to attribute: the one-line
		// status is the render, never an empty block.
		captureAt := time.Date(2026, 10, 8, 10, 20, 0, 0, time.UTC)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(metricsrelay.CapturedRound{At: captureAt})
		}))
		defer srv.Close()
		u, err := url.Parse(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		port, err := strconv.Atoi(u.Port())
		if err != nil {
			t.Fatal(err)
		}
		useMetricsDaemonDir(t, metricsStatusDoc{PID: os.Getpid(), Updated: time.Now(), RelayPort: port})

		want := "round in flight (stage=dev) since 2026-09-25T10:00:00Z — CoT appears here when the round completes\n"
		if got := liveCotSectionWith("wf-live-toolturn", nil); got != want {
			t.Errorf("liveCotSectionWith = %q, want %q", got, want)
		}
	})
}

// TestTaskLogFlags pins `log`'s option surface at parse time: --status is
// accepted on (and only on) `daedalus log <id>`, and -c/--config is rejected
// there with log's own wording — the log is read by name alone, while the
// worker commands keep their shared rejection.
func TestTaskLogFlags(t *testing.T) {
	f, rest, err := parseFlags([]string{"log", "wf-1"})
	if err != nil || f.status {
		t.Errorf("parseFlags(log wf-1) = %v, %v, want status unset with no error", f, err)
	}
	if !isTaskLog(rest) {
		t.Errorf("rest = %v, want isTaskLog", rest)
	}

	f, _, err = parseFlags([]string{"log", "wf-1", "--status"})
	if err != nil || !f.status {
		t.Errorf("parseFlags(log wf-1 --status) = %v, %v, want status set with no error", f, err)
	}

	if _, _, err := parseFlags([]string{"-c", "/no/such/cfg.yaml", "log", "wf-1"}); err == nil ||
		err.Error() != "-c/--config does not apply to daedalus log" {
		t.Errorf("parseFlags(-c ... log) err = %v, want log's own config rejection", err)
	}

	if _, _, err := parseFlags([]string{"--status", "worker", "status"}); err == nil ||
		err.Error() != "--status only applies to daedalus log <workflow-id>" {
		t.Errorf("parseFlags(--status worker status) err = %v, want the status-only-on-log rejection", err)
	}

	if isTaskLog([]string{"log"}) || isTaskLog([]string{"log", "a", "b"}) || isTaskLog([]string{"logs", "a"}) {
		t.Error("isTaskLog accepted a non `log <id>` argument list")
	}
}

// TestLastSubmitNote pins the brief's dependency-line lookup: the last
// "waiting on dependency" line wins (an appended run's own note is the
// truthful one), and a log without one reports absence — a plain-prefix
// match on a writer-produced line, so nothing else can masquerade as it.
func TestLastSubmitNote(t *testing.T) {
	if _, ok := lastSubmitNote("=== round started ===\nround exited\n"); ok {
		t.Error("lastSubmitNote(log without a note) = ok, want false")
	}
	log := "waiting on dependency: wf-old\n" +
		"=== 2026-10-03T10:00:00Z jailed claude round started: stage=dev worktree=/wt pgid=1 (run abcd1234) ===\n" +
		"waiting on dependency: wf-new\n"
	line, ok := lastSubmitNote(log)
	if !ok || line != "waiting on dependency: wf-new" {
		t.Errorf("lastSubmitNote = %q, %v; want the last note line, true", line, ok)
	}
	// A near-miss line is not a note: the prefix must span the whole
	// leading segment.
	if _, ok := lastSubmitNote("still waiting on dependency: wf-1\n"); ok {
		t.Error("lastSubmitNote(near-miss prefix) = ok, want false")
	}
}

// TestTaskStatusBriefDependent pins the idle dependent's brief: with no
// worktree and only the submit note in the log, the note is the one "why"
// the brief can give — printed after the agent line, nothing else.
func TestTaskStatusBriefDependent(t *testing.T) {
	out := captureStdout(t, func() {
		taskStatusBrief("waiting on dependency: wf-1\n")
	})
	want := "current agent: idle\nwaiting on dependency: wf-1\n"
	if out != want {
		t.Errorf("brief = %q, want the idle agent line plus the dependency note", out)
	}
}
