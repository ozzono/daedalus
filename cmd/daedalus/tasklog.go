package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/ozzono/daedalus/internal/activities"
	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/metricsrelay"
)

// claudeProjectsDir returns claude's transcript directory for a worktree.
// A package var so tests can point it at a fake tree.
var claudeProjectsDir = activities.ClaudeProjectDir

// piSessionsDir returns pi's per-worktree session directory for a worktree.
// A package var so tests can point it at a fake tree.
var piSessionsDir = activities.PiSessionsDir

// codexNewestRollout returns the newest rollout file codex holds for a
// worktree. A package var so tests can point it at a fake tree.
var codexNewestRollout = activities.CodexNewestRollout

// opencodeNewestUpdate returns the newest updated stamp opencode lists for
// a worktree. A package var so tests can point it at a fake list.
var opencodeNewestUpdate = activities.OpencodeNewestUpdate

// runTaskLog implements `daedalus log <workflow-id>`: print the task's
// captured log file — with a log-tail block appended naming when the last
// log arrived and the run's state (see logTail) — or, with --status, a
// short status brief instead (the brief already is the freshness summary,
// so it carries no tail). File- and session-state-derived only: no
// temporal connection, no config (the one subprocess is opencode's session
// list, for opencode freshness).
func runTaskLog(workflowID string, status bool) {
	path, err := activities.TaskLogPath(workflowID)
	if err != nil {
		exitf("%v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			exitf("no task log for %s at %s — the run has not started any rounds yet", workflowID, path)
		}
		exitf("%v", err)
	}
	if status {
		taskStatusBrief(string(data))
		return
	}
	os.Stdout.Write(data)
	fmt.Print(logTail(workflowID, plainTailState(string(data))))
}

// plainTailState renders the plain log's run-state clause for the tail
// block, derived from the task log alone — the command never dials
// Temporal, so a finished run and a crashed one are both "no round in
// flight", and the clause says so rather than guessing an outcome.
func plainTailState(log string) string {
	_, stage, _, running := lastRoundState(log)
	if !running {
		return "run not running (no round in flight per task log): this dump is final as far as the file shows — completed vs crashed needs the temporal view (-cot)"
	}
	if stage == "" {
		stage = "unknown"
	}
	return fmt.Sprintf("round in flight (stage=%s): run still going — this dump is not final", stage)
}

// runTaskLogCot implements `daedalus log <wf>[/<run-id>] -cot`: print the
// addressed execution's chain of thought instead of the task log. The
// argument is one execution, addressed exactly: a bare workflow id
// resolves the latest execution's run id (the empty-run-id describe the
// run detail page uses); `<wf>/<run-id>` pins the execution, a full run
// id passing through and a proper prefix resolving against the id's
// executions. With -cot-n <N> the view prints the last N finished
// sections (completed or dead) of that one execution, headers kept,
// oldest first — the only way to see more than one. Without it, the
// last-CoT face: the last CoT the API outputted for the addressed
// execution, bare text, no header and no footer — an execution that
// produced nothing prints nothing (exit 0). The Temporal address comes
// from the resolved config when one is found — an unloadable one fails
// like every other client command — else the default, so the command
// works wherever the Temporal service is reachable.
func runTaskLogCot(arg string, cotN int) {
	workflowID, runPart, _ := strings.Cut(arg, "/")
	if strings.ContainsAny(workflowID, "'\\") {
		exitf("log -cot wants a plain workflow id, got %q", workflowID)
	}
	if runPart != "" && !validRunAddress(runPart) {
		exitf("log -cot wants <workflow-id> or <workflow-id>/<run-id>, got run part %q", runPart)
	}
	host := config.DefaultTemporalHost
	if path, err := resolveConfigPath(defaultConfigPath); err == nil {
		host = loadConfig(path).Temporal.Host
	}
	c, err := newClient(config.Config{Temporal: config.TemporalConfig{Host: host}})
	if err != nil {
		exitf("%v", err)
	}
	defer c.Close()
	runID := resolveCotRun(c, workflowID, runPart)
	// The live daemon is the face's primary source (the relay capture's
	// content, the otel ledger's usage stamps); an unreachable one
	// degrades the view to the transcript and Temporal legs, never an
	// error.
	src := ""
	if root, ok := metricsRelayEndpoint(); ok {
		src = root
	}
	if cotN >= 0 {
		// -cot-n: the addressed execution's finished sections only —
		// whole-section tailed to the last N, headers kept, oldest
		// first; no live face and no footer.
		sections, err := cotSectionsWith(c, workflowID, []string{runID}, src)
		if err != nil {
			exitf("%v", err)
		}
		if len(sections) == 0 {
			exitf("no jailed agent rounds in %s's Temporal history — the run has not started any rounds yet, or predates structured round capture", workflowID)
		}
		shown := sections
		if len(sections) > cotN {
			shown = sections[len(sections)-cotN:]
		}
		for _, s := range shown {
			fmt.Print("=====================================\n")
			fmt.Print(s)
			fmt.Print("\n")
		}
		return
	}
	// The last-CoT face: content or empty, nothing else.
	if face := liveCotSectionWith(c, workflowID, runID, src); face != "" {
		fmt.Println(strings.TrimRight(face, "\n"))
	}
}

// validRunAddress reports whether s is a plain UUID prefix — the only run
// spelling the -cot addressing accepts (hex digits and dashes, at most a
// full id's 36 characters).
func validRunAddress(s string) bool {
	if s == "" || len(s) > 36 {
		return false
	}
	for _, r := range s {
		if !(r >= '0' && r <= '9' || r >= 'a' && r <= 'f' || r >= 'A' && r <= 'F' || r == '-') {
			return false
		}
	}
	return true
}

// resolveCotRun turns the -cot argument into the addressed execution's
// run id: a bare workflow id resolves the latest execution (the
// empty-run-id describe the run detail page uses), a full run id passes
// through, and a proper prefix resolves against the id's executions —
// exactly one match; an ambiguous or unknown prefix fails the invocation.
func resolveCotRun(c client.Client, workflowID, runPart string) string {
	if runPart == "" {
		resp, err := c.DescribeWorkflowExecution(context.Background(), workflowID, "")
		if err != nil {
			exitf("resolve %s: %v", workflowID, err)
		}
		runID := resp.GetWorkflowExecutionInfo().GetExecution().GetRunId()
		if runID == "" {
			exitf("no execution of %s found", workflowID)
		}
		return runID
	}
	if len(runPart) == 36 {
		return runPart // a full run id addresses Temporal directly
	}
	resp, err := c.ListWorkflow(context.Background(), &workflowservice.ListWorkflowExecutionsRequest{
		Namespace: "default",
		// ponytail: first page only — the 100 most recent executions of
		// the id; a session restarted past that is beyond the view's
		// scope (listWorkflowRuns' own bound).
		PageSize: 100,
		Query:    fmt.Sprintf("WorkflowId = '%s'", workflowID),
	})
	if err != nil {
		exitf("resolve %s/%s: %v", workflowID, runPart, err)
	}
	var matches []string
	for _, e := range resp.GetExecutions() {
		if id := e.GetExecution().GetRunId(); strings.HasPrefix(id, runPart) {
			matches = append(matches, id)
		}
	}
	switch len(matches) {
	case 1:
		return matches[0]
	case 0:
		exitf("no execution of %s has a run id matching %q", workflowID, runPart)
	default:
		exitf("run id prefix %q matches %d executions of %s — use more characters", runPart, len(matches), workflowID)
	}
	return ""
}

// cotSectionsWith walks each run's history like the usage report does: pair
// every jailed round's terminal event with its scheduled input, which
// carries the round's role and (when the run pinned one) its agent, and
// render one section per finished round — completed, or dead by failure,
// cancellation, or timeout (the dead ones render their degraded section;
// see the terminal branch below) — oldest first. Each section is its header line then its
// body — the round's CoT, or the no-CoT note — without the ===== divider;
// the printers add their own. Rendered by the CLI's `-cot-n` view: the
// addressed execution's finished sections, headers kept.
//
// src names the live metrics daemon's relay root and turns on the source
// precedence: a keyed round's relay capture (content, stamped relay), else
// its otel ledger entries (usage stamp over the Temporal CoT, stamped
// otel), else the Temporal walk itself (stamped temporal). An empty src —
// no daemon — is the plain walk, unstamped: a capture-absent dump and a
// daemon-less one render byte-identically to the pre-capture shape.
func cotSectionsWith(c client.Client, workflowID string, runs []string, src string) ([]string, error) {
	dc := converter.GetDefaultDataConverter()
	type scheduledRound struct {
		typ        string
		role       activities.SessionRole
		agent      string
		worktree   string
		activityID string
	}
	otel, live := cotOtelUsage(src)
	// deadSection renders a failed, cancelled, or timed-out round's
	// degraded section: the shared header stamped with the terminal
	// event's time, the terminal face, then the usual source-precedence
	// body — the relay capture still matches by roundKey because the
	// activity id rode the scheduled event, so a killed round renders
	// whatever wire traffic it managed to stream. temporal is empty: no
	// result payload exists to walk.
	deadSection := func(n int, sr scheduledRound, runID, face string, at time.Time) string {
		roleName := string(sr.role)
		if roleName == "" {
			roleName = "none"
		}
		return cotHeader(n, string(sr.role), sr.agent, runID, at) + "\n" +
			face + "\n" +
			cotRoundBody(src, &live, otel, ledgerTaskID(workflowID), roleName, sr.activityID, runID, "")
	}
	var sections []string
	for _, runID := range runs {
		scheduled := map[int64]scheduledRound{}
		iter := c.GetWorkflowHistory(context.Background(), workflowID, runID,
			false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for iter.HasNext() {
			ev, err := iter.Next()
			if err != nil {
				return nil, fmt.Errorf("read history of %s: %w", workflowID, err)
			}
			if s := ev.GetActivityTaskScheduledEventAttributes(); s != nil {
				typ := s.GetActivityType().GetName()
				if !agentActivityTypes[typ] {
					continue
				}
				sr := scheduledRound{typ: typ, activityID: s.GetActivityId()}
				if ps := s.GetInput().GetPayloads(); len(ps) > 0 {
					// Same shape-vs-type dispatch as the result decode below:
					// each activity type carries its own input struct. The
					// legacy spelling joins the agent arm for histories
					// recorded before the activity's rename
					// (agentActivityTypes note).
					if typ == "RunJailedAgentActivity" || typ == "RunJailedClaudeActivity" {
						var in activities.AgentRunInput
						if dc.FromPayload(ps[0], &in) == nil {
							sr.role, sr.agent, sr.worktree = in.Role, in.Agent, in.WorktreePath
						}
					} else {
						var in activities.ReviewInput
						if dc.FromPayload(ps[0], &in) == nil {
							sr.role, sr.agent, sr.worktree = in.Role, in.Agent, in.WorktreePath
						}
					}
				}
				scheduled[ev.GetEventId()] = sr
				continue
			}
			a := ev.GetActivityTaskCompletedEventAttributes()
			if a == nil {
				// A round that died before completing — a failure or a
				// cancellation (a kill, an abort) — still owns a section:
				// rendering only completed rounds left every view tailing
				// the walk pointing at a hours-stale predecessor, with the
				// dead round's own relay capture sitting unrendered. Only a
				// terminal event emits: a scheduled event with no terminal
				// yet is the live round, and the live path
				// (liveCotSectionWith) owns that face — emitting here too
				// would double-render it.
				if f := ev.GetActivityTaskFailedEventAttributes(); f != nil {
					if sr := scheduled[f.GetScheduledEventId()]; agentActivityTypes[sr.typ] {
						face := "round failed"
						if msg := singleLine(f.GetFailure().GetMessage()); msg != "" {
							face += ": " + msg
						}
						sections = append(sections, deadSection(len(sections)+1, sr, runID,
							face, ev.GetEventTime().AsTime()))
					}
					continue
				}
				// A cancelled round carries no result payload to name a
				// reason with — the plain face says all that is known.
				if cx := ev.GetActivityTaskCanceledEventAttributes(); cx != nil {
					if sr := scheduled[cx.GetScheduledEventId()]; agentActivityTypes[sr.typ] {
						sections = append(sections, deadSection(len(sections)+1, sr, runID,
							"round cancelled", ev.GetEventTime().AsTime()))
					}
					continue
				}
				// The third terminal a round can die by: its StartToClose
				// burned before the activity could honor its own deadline —
				// rare (the round's wait paths watch ctx), but reachable,
				// and the walk renders it like any other killed round.
				if tx := ev.GetActivityTaskTimedOutEventAttributes(); tx != nil {
					if sr := scheduled[tx.GetScheduledEventId()]; agentActivityTypes[sr.typ] {
						sections = append(sections, deadSection(len(sections)+1, sr, runID,
							"round timed out", ev.GetEventTime().AsTime()))
					}
				}
				continue
			}
			sr := scheduled[a.GetScheduledEventId()]
			ps := a.GetResult().GetPayloads()
			if len(ps) == 0 {
				continue
			}
			cot, decoded := roundResultCoT(sr.typ, ps, dc, sr.worktree)
			if !decoded {
				continue
			}
			var b strings.Builder
			b.WriteString(cotHeader(len(sections)+1, string(sr.role), sr.agent, runID,
				ev.GetEventTime().AsTime()) + "\n")
			roleName := string(sr.role)
			if roleName == "" {
				roleName = "none"
			}
			b.WriteString(cotRoundBody(src, &live, otel, ledgerTaskID(workflowID), roleName, sr.activityID, runID, cot))
			sections = append(sections, b.String())
		}
	}
	return sections, nil
}

// roundResultCoT decodes one finished round's result payload into its CoT
// — the native thinking, the inline <think>-fenced CoT, or (json-mode
// claude) the host-side transcript — the extraction every section body
// renders. decoded is false for a payload that does not decode or an
// activity type the view does not render; a valid round with no CoT
// decodes true with an empty cot (the section renders its no-CoT note).
// ps[0] must exist — every caller has passed the len check.
func roundResultCoT(typ string, ps []*commonpb.Payload, dc converter.DataConverter, worktree string) (cot string, decoded bool) {
	if len(ps) == 0 {
		return "", false
	}
	switch typ {
	case "RunJailedAgentActivity", "RunJailedClaudeActivity":
		var r activities.AgentRunResult
		if dc.FromPayload(ps[0], &r) != nil {
			return "", false
		}
		cot = r.Thinking
		if cot == "" {
			cot = inlineCoT(r.Text)
		}
		if cot == "" {
			// json-mode claude stdout carries only the terminal
			// result event, so Thinking is structurally empty for
			// every json-mode claude round; the host-side
			// transcript holds the round's full assistant stream,
			// and the round's own SessionID pins the file
			// (claudeTranscriptCoT). Empty when that transcript is
			// absent — a round that ran on another host, or a
			// pruned ~/.claude — and the no-CoT note stands.
			cot = claudeTranscriptCoT(worktree, r.SessionID)
		}
		return cot, true
	case "RunJailedReviewerActivity":
		var r activities.ReviewResult
		if dc.FromPayload(ps[0], &r) != nil {
			return "", false
		}
		// Native thinking first (the activity captures it since the
		// reviewer-thinking fix), the inline fenced CoT second —
		// rounds whose history predates the Thinking field, and
		// plain-text reviewers, still surface what they have.
		cot = r.Thinking
		if cot == "" {
			cot = inlineCoT(r.Comments)
		}
		return cot, true
	}
	return "", false
}

// cotHeader renders a section's header line: the round ordinal, the role,
// the pinned agent, the run-id attribution, and the stamp. Shared by the
// completed and the degraded (failed/cancelled) section builders, so the
// shapes cannot drift.
//
// Run-id attribution, the task-log blocks' own convention (an 8-char
// prefix): a continued session's identically-headed retry sections
// attribute to the execution that produced them. The visibility-lag
// fallback walks the latest run without an id — there is nothing to stamp,
// and the section says so by omission.
func cotHeader(n int, role, agent, runID string, at time.Time) string {
	header := fmt.Sprintf("=== round %d: %s", n, role)
	if agent != "" {
		header += fmt.Sprintf(" (%s)", agent)
	}
	if runID != "" {
		short := runID
		if len(short) > 8 {
			short = short[:8]
		}
		header += " (run " + short + ")"
	}
	// The stamp is when this round's material became final — a completed
	// event's time (the CoT became final) or a terminal event's (the round
	// died).
	return header + fmt.Sprintf(" @ %s ===", at.Format("2006-01-02 15:04:05 MST"))
}

// singleLine flattens s onto one line — a failure message with newlines
// inside a section would carry header-shaped material past every parser —
// without truncating it: the no-truncation rule holds for the terminal
// face the way it holds for a section's body.
func singleLine(s string) string {
	return strings.TrimSpace(strings.NewReplacer("\r", " ", "\n", " ", "\t", " ").Replace(s))
}

// otelUsage is one round's folded otel ledger counters — the usage stamp
// -cot renders when the relay never saw the round's wire traffic (otel
// carries no content, only these counts and the attribution).
type otelUsage struct {
	in, out, cacheRead, cacheWrite int64
}

func roundKey(task, role, round string) string {
	return task + "\x00" + role + "\x00" + round
}

// cotOtelUsage folds the daemon ledger's otel entries into per-round usage
// stamps for cotRoundBody's precedence. live is false when root is empty
// or the daemon is unreachable — the caller renders every round from the
// unstamped Temporal walk, never an error.
func cotOtelUsage(root string) (map[string]otelUsage, bool) {
	if root == "" {
		return nil, false
	}
	resp, err := metricsHTTP.Get(root + "/ledger?page=1&page_size=1000000")
	if err != nil {
		return nil, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, false
	}
	var page struct {
		Entries []metricsrelay.Entry `json:"entries"`
	}
	if json.NewDecoder(resp.Body).Decode(&page) != nil {
		return nil, false
	}
	otel := map[string]otelUsage{}
	for _, e := range page.Entries {
		if e.Source != metricsrelay.SourceOtel || e.Task == "" {
			continue
		}
		k := roundKey(e.Task, e.Role, e.Round)
		u := otel[k]
		u.in += e.InputTokens
		u.out += e.OutputTokens
		u.cacheRead += e.CacheReadTokens
		u.cacheWrite += e.CacheWriteTokens
		otel[k] = u
	}
	return otel, true
}

// fetchCotCapture fetches one round's relay-captured content from the
// daemon's /capture endpoint. found is false for a capture the daemon
// does not hold (404 — a round from before metrics was enabled, content
// aged out of the ring, an otel-staged round) and for any other
// answered-but-not-served status, which degrades this round to the next
// source rather than failing the dump; up is false only when the daemon
// is unreachable, which flips the whole dump's liveness off.
func fetchCotCapture(root, task, role, round, run string) (cr metricsrelay.CapturedRound, found, up bool) {
	resp, err := metricsHTTP.Get(root + "/capture?task=" + url.QueryEscape(task) +
		"&role=" + url.QueryEscape(role) + "&round=" + url.QueryEscape(round) +
		"&run=" + url.QueryEscape(run))
	if err != nil {
		return cr, false, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return cr, false, true
	}
	if json.NewDecoder(resp.Body).Decode(&cr) != nil {
		return cr, false, true
	}
	return cr, true, true
}

// cotRoundBody renders one finished round's body (completed, or dead by
// failure, cancellation, or timeout) from the source precedence: the
// relay capture (the round's real prompt and response, stamped relay),
// else the otel ledger's usage stamp over the Temporal walk's CoT
// (stamped otel — otel carries the counts, Temporal the text),
// else the Temporal walk itself (stamped temporal). The unstamped shape —
// !*live, or a daemon that died mid-dump, which flips *live off — is the
// pre-capture body byte-for-byte, so a daemon-less dump renders exactly
// today's walk.
func cotRoundBody(src string, live *bool, otel map[string]otelUsage, task, role, round, run, temporal string) string {
	unstamped := func() string {
		if temporal == "" {
			return "no CoT captured for this round\n"
		}
		return temporal + "\n"
	}
	if !*live {
		return unstamped()
	}
	cr, found, up := fetchCotCapture(src, task, role, round, run)
	if !up {
		*live = false
		return unstamped()
	}
	if found {
		var b strings.Builder
		b.WriteString("source: relay\n")
		if cr.Prompt != "" {
			b.WriteString("--- prompt ---\n" + cr.Prompt + "\n")
		}
		if cr.Response != "" {
			b.WriteString("--- response ---\n" + cr.Response + "\n")
		}
		return b.String()
	}
	if u, ok := otel[roundKey(task, role, round)]; ok {
		b := fmt.Sprintf("source: otel\nusage: in %d, out %d, cache read %d/write %d\n",
			u.in, u.out, u.cacheRead, u.cacheWrite)
		// The otel stamp is metadata, not a replacement: a completed
		// round's Temporal result still carries its real CoT (a dead
		// round walked no result, so only the counts render), and otel
		// staging must never downgrade the diagnostic surface to four
		// numbers.
		if temporal != "" {
			b += temporal + "\n"
		}
		return b
	}
	if temporal == "" {
		return "source: temporal\nno CoT captured for this round\n"
	}
	return "source: temporal\n" + temporal + "\n"
}

// lastRoundStart parses the newest "jailed … round started" header
// timestamp from a task log — the in-flight round's age anchor for the
// restart alert (dash-hardening Q6). Zero when the log carries no started
// round.
func lastRoundStart(log string) time.Time {
	var newest time.Time
	for line := range strings.SplitSeq(log, "\n") {
		header, ok := strings.CutPrefix(line, "=== ")
		if !ok {
			continue
		}
		header, ok = strings.CutSuffix(header, " ===")
		if !ok {
			continue
		}
		stamp, rest, ok := strings.Cut(header, " ")
		if !ok {
			continue
		}
		event, _, _ := strings.Cut(rest, " (run ")
		if !strings.HasPrefix(event, "jailed ") || !strings.Contains(event, " round started: ") {
			continue
		}
		t, err := time.Parse(time.RFC3339, stamp)
		if err == nil && t.After(newest) {
			newest = t
		}
	}
	return newest
}

// claudeTranscriptCoT renders a completed claude round's CoT from its
// host-side session transcript: <claude-projects>/<worktree-slug>/<session
// id>.jsonl. Empty when the round ran with no worktree or session id on
// record, or the transcript is unreadable — the caller's no-CoT note
// stands, never a fabricated section.
func claudeTranscriptCoT(worktree, sessionID string) string {
	if worktree == "" || sessionID == "" {
		return ""
	}
	dir, err := claudeProjectsDir(worktree)
	if err != nil {
		return ""
	}
	cot, found := transcriptCoT(filepath.Join(dir, sessionID+".jsonl"), "claude")
	if !found {
		return ""
	}
	return cot
}

// lastLogArrival renders the task log file's last-write stamp — when the
// last log material arrived (the writer appends each block in a single
// O_APPEND write, so mtime is the last arrival) — degrading to a named
// "unknown" when the file is absent or unreadable: both dump modes run on
// hosts the worker never touched (the dash's plain task-log face appends
// the same stamp), and a missing file must not fail a dump that already
// rendered. A read/stat race with a concurrent block write shifts the
// stamp by at most one block — this is an observability aid, not a
// transaction. The stamp never enters the log file itself, so the file
// parsers (lastRoundState and friends) never see it; even if one did, a
// "log tail" event matches no state-bearing grammar.
func lastLogArrival(workflowID string) string {
	if path, err := activities.TaskLogPath(workflowID); err == nil {
		if info, serr := os.Stat(path); serr == nil {
			return info.ModTime().UTC().Format(time.RFC3339)
		}
	}
	return "unknown (task log not readable on this host)"
}

// logTail renders the tail block appended to the plain log dump: one more
// === === line in the task log's own header style, naming when the last
// log material arrived (lastLogArrival) and the run's state. The `-cot`
// view ends at its newest section plus the bare arrival stamp, with no
// header and no state clause.
func logTail(workflowID, statePhrase string) string {
	return fmt.Sprintf("=== log tail: last log %s — workflow %s — %s ===\n", lastLogArrival(workflowID), workflowID, statePhrase)
}

// listWorkflowRuns returns the run ids of every execution recorded for
// workflowID, oldest first — a restarted session's earlier runs included,
// since its task log spans them. A visibility failure returns nil (the
// caller falls back to the latest run alone). An id that could not ride
// safely inside the visibility query never gets there: the guard below
// exits with a diagnostic first.
func listWorkflowRuns(c client.Client, workflowID string) []string {
	if strings.ContainsAny(workflowID, "'\\") {
		exitf("log -cot wants a plain workflow id, got %q", workflowID)
	}
	resp, err := c.ListWorkflow(context.Background(), &workflowservice.ListWorkflowExecutionsRequest{
		Namespace: "default",
		// ponytail: first page only — the 100 most recent executions of the
		// id; a session restarted past that is beyond the view's scope.
		PageSize: 100,
		Query:    fmt.Sprintf("WorkflowId = '%s'", workflowID),
	})
	if err != nil {
		return nil
	}
	type runStart struct {
		id    string
		start time.Time
	}
	runs := make([]runStart, 0, len(resp.GetExecutions()))
	for _, e := range resp.GetExecutions() {
		runs = append(runs, runStart{e.GetExecution().GetRunId(), e.GetStartTime().AsTime()})
	}
	sort.Slice(runs, func(i, j int) bool { return runs[i].start.Before(runs[j].start) })
	ids := make([]string, len(runs))
	for i, r := range runs {
		ids[i] = r.id
	}
	return ids
}

// inlineCoT extracts chain-of-thought fenced in <think>...</think> tags
// from a round's visible text — the one inline-CoT shape that can be told
// apart reliably at render time. openai-wire models that reason inline
// without tags (lite-omlx among them) cannot be split from their answer,
// so their rounds render as no CoT rather than a guess; the tagless split
// is a parked maintainer decision. An unclosed fence still holds the
// reasoning — a round cut off mid-thought shows what it thought.
func inlineCoT(text string) string {
	open := strings.Index(text, "<think>")
	if open < 0 {
		return ""
	}
	rest := text[open+len("<think>"):]
	if end := strings.Index(rest, "</think>"); end >= 0 {
		rest = rest[:end]
	}
	return strings.TrimSpace(rest)
}

// liveCotSectionWith renders the addressed execution's last-CoT face: the
// last CoT the API outputted for this one execution — content or empty,
// no round framing, no headers, no status lines. Shared verbatim by the
// CLI's `log -cot` and the dash's CoT box. The state machine:
//
//   - round in flight for the addressed run: the round's own content —
//     the round-scoped relay capture keyed to the claim's activity id
//     (whose in-flight leg the relay serves from its live tee: the
//     ongoing call's decode stream at token grain), else the claimed
//     session's transcript; when the round's own legs miss — no claim on
//     record, or the prefill window before any material — the face shows
//     the previous CoT (the ruled fallback): the run-scoped latest
//     capture, then the newest CoT-bearing finished round from the
//     addressed run's Temporal history.
//   - no round in flight: the run-scoped latest relay capture, else the
//     last round's claimed transcript, else the newest CoT-bearing
//     finished round from the addressed run's Temporal history (the
//     daemon-down / aged-out fallback).
//   - the execution produced nothing: "".
//
// runID may be a full run id or a prefix — every file and capture leg
// matches prefixes (the task-log headers carry the 8-char form, the
// relay's run param and the ownership claims prefix-match); only the
// history fallback walks Temporal, and a nil client skips it. src names
// the relay root ("" — no relay — skips the capture legs). An empty runID
// answers "": a CoT face is one addressed execution, never task-keyed.
func liveCotSectionWith(c client.Client, workflowID, runID, src string) string {
	if runID == "" {
		return ""
	}
	task := ledgerTaskID(workflowID)
	// The task log is per workflow id — shared by sibling executions of
	// the id — so the round state is scoped by the run prefixes its
	// headers carry, never by the file's newest block alone.
	log := ""
	if path, err := activities.TaskLogPath(workflowID); err == nil {
		if data, rerr := os.ReadFile(path); rerr == nil {
			log = string(data)
		}
	}
	name, stage, worktree, inFlight, found := roundStateFor(log, runID)
	var claim activities.RoundAttribution
	var claimed bool
	if found {
		claim, claimed = activities.RoundAttributionFor(worktree, runID, name, stage)
	}
	if inFlight {
		// The round's own sources, keyed to its claim. The relay's
		// capture leg carries the ongoing call's live extraction (the
		// relay's in-flight overlay serves it off the forward's tee
		// while the call streams); a round whose own legs miss — no
		// persisted claim, or the prefill window before its first
		// material — shows the previous CoT (ruled): the run-scoped
		// latest capture, the stored record the in-flight call has not
		// overwritten, then the newest history CoT.
		if claimed {
			if src != "" && claim.ActivityID != "" {
				role := claim.Role
				if role == "" {
					role = "none" // the attribution key's empty-role naming
				}
				if cr, ok, _ := fetchCotCapture(src, task, role, claim.ActivityID, claim.RunID); ok && cr.Response != "" {
					return cr.Response
				}
			}
			if cot := claimedTranscriptCoT(claim, worktree, name); cot != "" {
				return cot
			}
		}
		if src != "" {
			if cr, ok := fetchLatestCapture(src, task, runID); ok && cr.Response != "" {
				return cr.Response
			}
		}
		return historyCotFor(c, workflowID, runID)
	}
	// No round in flight: the run-scoped latest capture is the last
	// content the API outputted for this execution; a 404 (aged out,
	// relay off), an unreachable relay, or a text-less record (a pure
	// tool-call turn) falls through to the older legs.
	if src != "" {
		if cr, ok := fetchLatestCapture(src, task, runID); ok && cr.Response != "" {
			return cr.Response
		}
	}
	if found {
		if cot := claimedTranscriptCoT(claim, worktree, name); cot != "" {
			return cot
		}
	}
	return historyCotFor(c, workflowID, runID)
}

// roundStateFor parses the addressed run's newest round state out of the
// shared per-workflow task log: the newest "round started" header whose
// run prefix matches runID, cleared by a later "round exited" header of
// the same prefix — a sibling execution's rounds neither advance nor stop
// this face. runID may be a prefix itself (the headers carry the 8-char
// form); found is false when the log holds no round of this run at all.
func roundStateFor(log, runID string) (name, stage, worktree string, inFlight, found bool) {
	if runID == "" {
		return "", "", "", false, false
	}
	for line := range strings.SplitSeq(log, "\n") {
		if !strings.HasPrefix(line, "=== ") {
			continue
		}
		header := strings.TrimSuffix(strings.TrimPrefix(line, "=== "), " ===")
		_, rest, _ := strings.Cut(header, " ") // first field is the timestamp
		event, tail, _ := strings.Cut(rest, " (run ")
		prefix, _, _ := strings.Cut(tail, ")")
		if prefix == "" ||
			(!strings.HasPrefix(runID, prefix) && !strings.HasPrefix(prefix, runID)) {
			continue
		}
		const started = " round started: "
		if !strings.HasPrefix(event, "jailed ") {
			continue
		}
		if i := strings.Index(event, started); i >= 0 {
			name = strings.TrimSpace(event[len("jailed "):i])
			st, fields, _ := strings.Cut(event[i+len(started):], " ")
			stage = strings.TrimPrefix(st, "stage=")
			worktree = strings.TrimPrefix(fields, "worktree=")
			if j := strings.LastIndex(worktree, " pgid="); j >= 0 {
				worktree = worktree[:j]
			}
			inFlight, found = true, true
			continue
		}
		if strings.Contains(event, " round exited ") {
			inFlight = false
		}
	}
	return name, stage, worktree, inFlight, found
}

// roundOrdinal is the addressed run's newest round's ordinal — the count
// of the log's round-start headers whose run prefix matches, the number
// the dash CoT box's cotHeader frame carries so box and log read as one
// grammar. Zero when the log holds no round of this run.
func roundOrdinal(log, runID string) int {
	n := 0
	for line := range strings.SplitSeq(log, "\n") {
		if !strings.HasPrefix(line, "=== ") {
			continue
		}
		header := strings.TrimSuffix(strings.TrimPrefix(line, "=== "), " ===")
		_, rest, _ := strings.Cut(header, " ") // first field is the timestamp
		event, tail, _ := strings.Cut(rest, " (run ")
		prefix, _, _ := strings.Cut(tail, ")")
		if prefix == "" ||
			(!strings.HasPrefix(runID, prefix) && !strings.HasPrefix(prefix, runID)) {
			continue
		}
		const started = " round started: "
		if strings.HasPrefix(event, "jailed ") && strings.Contains(event, started) {
			n++
		}
	}
	return n
}

// claimedTranscriptCoT renders the claim-attributed transcript's CoT —
// the claimed session's file, else the single transcript written since
// the round claimed its start (the bounded window) — for the agents
// whose transcripts the view reads (claude, pi, and hands's mirrored
// stream file; the window never returns hands — its stream is claimed,
// not scanned). "" when nothing
// attributed carries assistant output yet: the caller's empty face
// stands, never a foreign session's content.
func claimedTranscriptCoT(claim activities.RoundAttribution, worktree, name string) string {
	if worktree == "" {
		return ""
	}
	var tpath, tagent string
	if claim.SessionID != "" {
		if p, _, ok := activities.SessionTranscriptFor(name, worktree, claim.SessionID); ok {
			tpath = p
		}
	} else if p, a, _, ok := activities.WindowTranscriptFor(claim, worktree); ok {
		tpath, tagent = p, a
	}
	if tagent != "" {
		name = tagent
	}
	if tpath == "" || (name != "claude" && name != "pi" && name != "hands") {
		return ""
	}
	cot, found := transcriptCoT(tpath, name)
	if !found {
		return ""
	}
	return cot
}

// fetchLatestCapture fetches the run-scoped newest capture — GET
// /capture/latest with the task and the run (prefix-matched at the relay)
// — the idle face's first leg. ok is false for an unreachable relay, a
// non-200 answer (404 — no capture under that key — included), and an
// undecodable body: the caller falls through to its older legs, never
// fails.
func fetchLatestCapture(root, task, run string) (cr metricsrelay.CapturedRound, ok bool) {
	resp, err := metricsHTTP.Get(root + "/capture/latest?task=" + url.QueryEscape(task) +
		"&run=" + url.QueryEscape(run))
	if err != nil {
		return cr, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return cr, false
	}
	if json.NewDecoder(resp.Body).Decode(&cr) != nil {
		return cr, false
	}
	return cr, true
}

// historyCotFor returns the newest CoT-bearing finished round's CoT from
// the addressed run's Temporal history — the daemon-down / aged-out
// fallback, the capture legs' third source. Only completed rounds decode
// a result payload; a dead round's streamed capture is the latest-capture
// leg's to serve. A nil client returns "" and a failed walk returns what
// was decoded before it — a partial history renders the older round,
// never an error.
func historyCotFor(c client.Client, workflowID, runID string) string {
	if c == nil {
		return ""
	}
	dc := converter.GetDefaultDataConverter()
	type sched struct {
		typ      string
		worktree string
	}
	scheduled := map[int64]sched{}
	var cot string
	iter := c.GetWorkflowHistory(context.Background(), workflowID, runID,
		false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		ev, err := iter.Next()
		if err != nil {
			return cot
		}
		if s := ev.GetActivityTaskScheduledEventAttributes(); s != nil {
			typ := s.GetActivityType().GetName()
			if !agentActivityTypes[typ] {
				continue
			}
			sc := sched{typ: typ}
			if ps := s.GetInput().GetPayloads(); len(ps) > 0 {
				// Same shape-vs-type dispatch as the result decode below:
				// each activity type carries its own input struct. The
				// legacy spelling joins the agent arm for histories
				// recorded before the activity's rename
				// (agentActivityTypes note).
				if typ == "RunJailedAgentActivity" || typ == "RunJailedClaudeActivity" {
					var in activities.AgentRunInput
					if dc.FromPayload(ps[0], &in) == nil {
						sc.worktree = in.WorktreePath
					}
				} else {
					var in activities.ReviewInput
					if dc.FromPayload(ps[0], &in) == nil {
						sc.worktree = in.WorktreePath
					}
				}
			}
			scheduled[ev.GetEventId()] = sc
			continue
		}
		a := ev.GetActivityTaskCompletedEventAttributes()
		if a == nil {
			continue
		}
		sc := scheduled[a.GetScheduledEventId()]
		ps := a.GetResult().GetPayloads()
		if len(ps) == 0 {
			continue
		}
		if got, decoded := roundResultCoT(sc.typ, ps, dc, sc.worktree); decoded && got != "" {
			cot = got
		}
	}
	return cot
}

// transcriptCoT renders the live chain of thought from one transcript
// file: the assistant's thinking and text blocks, interleaved in
// transcript order, never truncated — the same material a completed
// round's captured Thinking carries, plus the visible answer. hands's
// mirrored stream file (HandsSessionsDir) is plain prose and returns
// verbatim as the single piece — no thinking channel, no per-line
// schema. Tool calls
// and results are omitted (the CoT-only focus the completed sections
// already have). Unparsable lines are skipped — a trailing partial line is
// an entry the live writer is still mid-way through, the same tolerance
// digestLastEntry exercises. found is false when no assistant output has
// landed in the file yet.
func transcriptCoT(path, agent string) (cot string, found bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", false
	}
	if agent == "hands" {
		if strings.TrimSpace(string(data)) == "" {
			return "", false
		}
		return string(data), true
	}
	var pieces []string
	for line := range strings.SplitSeq(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var e struct {
			Type    string `json:"type"`
			Message struct {
				Role    string `json:"role"`
				Content []struct {
					Type     string `json:"type"`
					Thinking string `json:"thinking"`
					Text     string `json:"text"`
				} `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal([]byte(line), &e) != nil {
			continue
		}
		switch agent {
		case "claude":
			// claude's transcript entries are typed at the top level;
			// only assistant entries carry reasoning or the answer.
			if e.Type != "assistant" {
				continue
			}
		case "pi":
			// pi's session entries carry the role inside the message (per
			// pi.dev's session-format/message-types docs; pi is not
			// probe-verified on any host daedalus runs on) — the
			// assistant's are the reasoning.
			if e.Message.Role != "assistant" {
				continue
			}
		}
		for _, block := range e.Message.Content {
			switch block.Type {
			case "thinking":
				if block.Thinking != "" {
					pieces = append(pieces, block.Thinking)
				}
			case "text":
				if block.Text != "" {
					pieces = append(pieces, block.Text)
				}
			}
		}
	}
	if len(pieces) == 0 {
		return "", false
	}
	return strings.Join(pieces, "\n\n") + "\n", true
}

// taskStatusBrief prints the maintainer-facing brief derived from the task
// log alone: which agent round is running right now, when its transcript
// was last touched, and a one-line digest of the transcript's latest entry
// — the "looks stuck" check, computed from files so it works while the
// worker or Temporal are down. The freshness line follows the same
// attribution the live CoT face holds: the round in flight's OWN session —
// the claimed session's transcript when one correlated, the single
// transcript written since the round claimed its start only for a claim no
// session has correlated into yet. A known id that misses prints
// no-transcripts-yet, never the window: past a known id a fresh window hit
// could only be another session's, and the faces must not disagree. The
// newest-wins scan this brief once read is gone: another run's session in
// the same directories must neither date nor digest this round, so a round
// with no persisted claim, no correlated session, and no unambiguous
// window prints unknown rather than a foreign stamp.
func taskStatusBrief(log string) {
	agent, worktree := runningRound(log)
	fmt.Printf("current agent: %s\n", agent)
	if worktree == "" {
		// An idle run with no worktree has either never started or is a
		// dependent held in pending by its dependency gate — the submit
		// note is the only line its log carries, and the only "why" the
		// brief can give.
		if line, ok := lastSubmitNote(log); ok {
			fmt.Println(line)
		}
		return
	}
	name, stage, _, _ := lastRoundState(log)
	var path string
	var mtime time.Time
	attributed, seeded := false, false
	if claim, claimed := activities.RoundAttributionFor(worktree, lastRoundRun(log), name, stage); claimed {
		if claim.SessionID != "" {
			seeded = true
			path, mtime, attributed = activities.SessionTranscriptFor(name, worktree, claim.SessionID)
		} else {
			// The window is for uncorrelated claims only. Once the round's
			// own session id is known, a miss means the transcript has not
			// landed (or was pruned) — windowing past a known id could only
			// return a foreign fresh pick and would disagree with the live
			// -cot face, which holds the same line.
			path, _, mtime, attributed = activities.WindowTranscriptFor(claim, worktree)
		}
	}
	if !attributed {
		if seeded {
			// The round owns a session whose transcript has not landed yet
			// (or was pruned) — a state worth naming, not an unknown.
			fmt.Println("last update: no transcripts yet")
			return
		}
		fmt.Println("last update: unknown")
		return
	}
	if path == "" {
		// opencode keeps no transcript files: freshness is its session
		// database's updated stamp, and the brief has no body to digest.
		fmt.Printf("last update: %s\n", mtime.UTC().Format(time.RFC3339))
		fmt.Println("last update text: opencode session database — the brief reads no message bodies")
		return
	}
	digest := "<unreadable transcript>"
	if data, rerr := os.ReadFile(path); rerr == nil {
		digest = digestLastEntry(string(data))
	}
	fmt.Printf("last update: %s\n", mtime.UTC().Format(time.RFC3339))
	fmt.Printf("last update text: %s\n", digest)
}

// lastSubmitNote returns the run's submit-time dependency note, if any —
// the one line a dependent's task log carries while the gate holds it in
// pending, before any round exists. Plain-prefix match: the line is
// writer-produced (AppendSubmitNote), and the brief only displays it.
func lastSubmitNote(log string) (string, bool) {
	var found string
	for line := range strings.SplitSeq(log, "\n") {
		if strings.HasPrefix(line, "waiting on dependency: ") {
			found = line
		}
	}
	return found, found != ""
}

// runningRound derives the current agent from the task log: the last
// "round started" block with no matching "round exited" block is the round
// in flight, and its stage (the round's session role) is the label. The
// worktree path comes from the same block — the transcripts live under it.
// ponytail: no workflow-terminal block is ever written (workflow-level
// events are out of the task log's scope), so the "done" state is
// unreachable — a finished run's log reads "idle".
func runningRound(log string) (agent, worktree string) {
	_, stage, worktree, running := lastRoundState(log)
	if !running {
		return "idle", worktree
	}
	if stage == "" {
		stage = "unknown"
	}
	return stage, worktree
}

// lastRoundRun returns the run-id prefix the newest round-start header
// carries — the key the live faces match the round's persisted ownership
// claim with (activities.RoundAttributionFor), so a concurrent run's claim
// in the same worktree can never be mistaken for this run's round. ""
// when the log carries no started round.
func lastRoundRun(log string) string {
	var run string
	for line := range strings.SplitSeq(log, "\n") {
		if !strings.HasPrefix(line, "=== ") {
			continue
		}
		header := strings.TrimSuffix(strings.TrimPrefix(line, "=== "), " ===")
		_, rest, _ := strings.Cut(header, " ") // first field is the timestamp
		event, tail, _ := strings.Cut(rest, " (run ")
		if !strings.HasPrefix(event, "jailed ") || !strings.Contains(event, " round started: ") {
			continue
		}
		run, _, _ = strings.Cut(tail, ")")
	}
	return run
}

// lastRoundState is runningRound's walk over the task log, keeping more of
// the last round block: the jailed agent's name (claude, pi, aider, …),
// the stage label, the worktree path, and whether that round is still in
// flight. Same grammar discipline as before: only the writer's own
// "jailed … round started/exited" headers count.
func lastRoundState(log string) (name, stage, worktree string, running bool) {
	for line := range strings.SplitSeq(log, "\n") {
		if !strings.HasPrefix(line, "=== ") {
			continue
		}
		header := strings.TrimSuffix(strings.TrimPrefix(line, "=== "), " ===")
		_, rest, _ := strings.Cut(header, " ") // first field is the timestamp
		event, _, _ := strings.Cut(rest, " (run ")
		// Only the writer's own round grammar counts. Anything else a
		// header line can carry — notably the raw test command embedded in
		// test-suite events — must never flip the derived state (see
		// backlog/bugs/tasklog-test-command-round-marker-corruption.md).
		const started = " round started: "
		if strings.HasPrefix(event, "jailed ") {
			if i := strings.Index(event, started); i >= 0 {
				name = strings.TrimSpace(event[len("jailed "):i])
				st, fields, _ := strings.Cut(event[i+len(started):], " ")
				stage = strings.TrimPrefix(st, "stage=")
				worktree = strings.TrimPrefix(fields, "worktree=")
				if j := strings.LastIndex(worktree, " pgid="); j >= 0 {
					worktree = worktree[:j]
				}
				running = true
				continue
			}
			if strings.Contains(event, " round exited ") {
				running = false
			}
		}
	}
	return name, stage, worktree, running
}

// roundStarts counts the task log's started rounds — the same strict
// header grammar lastRoundState parses, never a raw substring count, so a
// test command echoing "round started" inside a suite block cannot
// inflate it. The count is how many rounds the log says ever ran; the CoT
// walk's finished-section count answers against it.
func roundStarts(log string) int {
	n := 0
	for line := range strings.SplitSeq(log, "\n") {
		if !strings.HasPrefix(line, "=== ") {
			continue
		}
		header := strings.TrimSuffix(strings.TrimPrefix(line, "=== "), " ===")
		_, rest, _ := strings.Cut(header, " ") // first field is the timestamp
		event, _, _ := strings.Cut(rest, " (run ")
		if strings.HasPrefix(event, "jailed ") && strings.Contains(event, " round started: ") {
			n++
		}
	}
	return n
}

// newestTranscript returns the newest transcript written for a worktree,
// naming the agent that wrote it: claude's project dir, pi's session dir,
// and codex's rollout tree (the cwd recorded in each rollout file
// attributes it) are consulted newest-wins — no source is ever cleaned, so
// a previous run's stale transcripts on one side must not shadow another
// agent's live session (and the newest file is the live writer's either
// way). opencode keeps no files: its session database's newest updated
// stamp wins the same way, and the path comes back empty — there is no
// body to digest. ok is false when no source holds a transcript. err —
// returned alone, without a path — means claude's dir could not even be
// located, which --status degrades to its "last update: unknown" line.
//
// ponytail: no production caller remains — the --status and live -cot
// faces moved to round-attributed lookups (activities.RoundAttributionFor
// with SessionTranscriptFor / WindowTranscriptFor), because a newest-wins
// pick across these directories cannot tell this run's transcript from
// another session's in a shared worktree. The scan stays as the pinned
// baseline the attributed lookups supersede.
func newestTranscript(worktree string) (path, agent string, mtime time.Time, ok bool, err error) {
	cdir, err := claudeProjectsDir(worktree)
	if err != nil {
		return "", "", time.Time{}, false, err
	}
	path, mtime, ok = newestTranscriptFile(cdir)
	agent = "claude"
	if pdir, err := piSessionsDir(worktree); err == nil {
		if p, t, pok := newestTranscriptFile(pdir); pok && (path == "" || t.After(mtime)) {
			path, agent, mtime, ok = p, "pi", t, true
		}
	}
	if p, t, cok := codexNewestRollout(worktree); cok && (path == "" || t.After(mtime)) {
		path, agent, mtime, ok = p, "codex", t, true
	}
	if t, ook := opencodeNewestUpdate(worktree); ook && (path == "" || t.After(mtime)) {
		path, agent, mtime, ok = "", "opencode", t, true
	}
	return path, agent, mtime, ok, nil
}

// newestTranscriptFile returns the path and mtime of the newest *.jsonl
// transcript in dir; ok is false when the dir holds no transcripts.
func newestTranscriptFile(dir string) (path string, mtime time.Time, ok bool) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", time.Time{}, false
	}
	var newest string
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".jsonl") {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		if newest == "" || info.ModTime().After(mtime) {
			newest, mtime = name, info.ModTime()
		}
	}
	if newest == "" {
		return "", time.Time{}, false
	}
	return filepath.Join(dir, newest), mtime, true
}

// lastTranscriptUpdate stats the newest *.jsonl transcript in dir and
// digests its last parseable entry. ok is false when the dir holds no
// transcripts. ponytail: production callers moved to newestTranscript —
// this stays because its tests pin it; the test round may fold it away.
func lastTranscriptUpdate(dir string) (mtime time.Time, digest string, ok bool) {
	path, mtime, ok := newestTranscriptFile(dir)
	if !ok {
		return time.Time{}, "", false
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return mtime, "<unreadable transcript>", true
	}
	return mtime, digestLastEntry(string(data)), true
}

// digestLastEntry digests the transcript's last parseable json line;
// trailing partial lines (an entry mid-write) are skipped. A file with no
// parseable line at all renders as <unreadable transcript>.
func digestLastEntry(data string) string {
	lines := strings.Split(data, "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if line == "" {
			continue
		}
		if d, ok := digestEntry(line); ok {
			return d
		}
	}
	return "<unreadable transcript>"
}

// digestEntry renders one transcript entry as a one-line digest: the entry
// type plus the tool name for tool_use content (e.g. "assistant Bash"), or
// the first ~80 chars of text content. codex's rollout lines carry
// everything one level down in a payload envelope, and are digested by the
// same rule there: role-attributed message text when there is any, the
// tool name for a function call, else the bare item type. A shape it does
// not recognize falls back to the bare entry type.
func digestEntry(line string) (string, bool) {
	var e struct {
		Type    string `json:"type"`
		Message struct {
			Content json.RawMessage `json:"content"`
		} `json:"message"`
		Payload struct {
			Type    string `json:"type"`
			Role    string `json:"role"`
			Name    string `json:"name"`
			Message string `json:"message"`
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"payload"`
	}
	if err := json.Unmarshal([]byte(line), &e); err != nil {
		return "", false
	}
	// claude's and pi's entries have no payload; only codex rollout lines
	// land in this branch.
	if p := e.Payload; p.Type != "" {
		switch {
		case p.Message != "":
			return briefSnippet(p.Type, p.Message), true
		case p.Type == "message":
			for _, it := range p.Content {
				if it.Text != "" {
					return briefSnippet(p.Role, it.Text), true
				}
			}
		case p.Name != "":
			return p.Type + " " + p.Name, true
		}
		return p.Type, true
	}
	if len(e.Message.Content) == 0 {
		return e.Type, true
	}
	if e.Message.Content[0] == '[' {
		var items []struct {
			Type string `json:"type"`
			Name string `json:"name"`
			Text string `json:"text"`
		}
		if json.Unmarshal(e.Message.Content, &items) != nil {
			return "", false
		}
		for _, it := range items {
			if it.Type == "tool_use" {
				return strings.TrimSpace(e.Type + " " + it.Name), true
			}
		}
		for _, it := range items {
			if it.Text != "" {
				return briefSnippet(e.Type, it.Text), true
			}
		}
		return e.Type, true
	}
	var text string
	if json.Unmarshal(e.Message.Content, &text) == nil && text != "" {
		return briefSnippet(e.Type, text), true
	}
	return e.Type, true
}

// briefSnippet prefixes s's first ~80 characters with the entry type.
// Transcript text routinely carries newlines; the digest is one line by
// contract, so whitespace collapses before truncation — overflow lines
// would otherwise masquerade as further brief fields (see
// backlog/bugs/tasklog-multiline-digest.md).
func briefSnippet(typ, s string) string {
	s = strings.NewReplacer("\r", " ", "\n", " ", "\t", " ").Replace(s)
	s = strings.TrimSpace(s)
	if runes := []rune(s); len(runes) > 80 {
		s = string(runes[:80]) + "…"
	}
	if typ == "" {
		return s
	}
	return typ + " " + s
}
