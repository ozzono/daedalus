package main

import (
	"context"
	"encoding/json"
	"net"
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
	enums "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	workflowservice "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ozzono/daedalus/internal/activities"
	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/metricsrelay"
)

// fakeCotServer is an in-process stand-in for the Temporal frontend the
// -cot view walks: per workflow id the execution rows listWorkflowExecutions
// pages out (and the bare-id describe resolves against — the newest start
// wins), per run id that execution's full history. Everything else is
// unreachable for a -cot dump and left unimplemented: calling it fails the
// RPC, which is the stub saying so.
type fakeCotServer struct {
	workflowservice.UnimplementedWorkflowServiceServer

	rows    []*workflowpb.WorkflowExecutionInfo  // served to WorkflowId queries
	history map[string][]*historypb.HistoryEvent // run id → the execution's events
	status  enums.WorkflowExecutionStatus        // the describe's live status

	queries   []string // every list query, in order
	describes []string // every describe, as workflowID/runID
	reads     []string // every history read, as workflowID/runID
}

func (s *fakeCotServer) GetSystemInfo(_ context.Context, _ *workflowservice.GetSystemInfoRequest) (*workflowservice.GetSystemInfoResponse, error) {
	return &workflowservice.GetSystemInfoResponse{Capabilities: &workflowservice.GetSystemInfoResponse_Capabilities{}}, nil
}

func (s *fakeCotServer) ListWorkflowExecutions(_ context.Context, req *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	q := req.GetQuery()
	s.queries = append(s.queries, q)
	var rows []*workflowpb.WorkflowExecutionInfo
	if rest, ok := strings.CutPrefix(q, "WorkflowId = '"); ok {
		id := strings.TrimSuffix(rest, "'")
		for _, row := range s.rows {
			if row.GetExecution().GetWorkflowId() == id {
				rows = append(rows, row)
			}
		}
	}
	return &workflowservice.ListWorkflowExecutionsResponse{Executions: rows}, nil
}

func (s *fakeCotServer) GetWorkflowExecutionHistory(_ context.Context, req *workflowservice.GetWorkflowExecutionHistoryRequest) (*workflowservice.GetWorkflowExecutionHistoryResponse, error) {
	ex := req.GetExecution()
	s.reads = append(s.reads, ex.GetWorkflowId()+"/"+ex.GetRunId())
	return &workflowservice.GetWorkflowExecutionHistoryResponse{
		History: &historypb.History{Events: s.history[ex.GetRunId()]},
	}, nil
}

func (s *fakeCotServer) DescribeWorkflowExecution(_ context.Context, req *workflowservice.DescribeWorkflowExecutionRequest) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	id := req.GetExecution().GetWorkflowId()
	s.describes = append(s.describes, id+"/"+req.GetExecution().GetRunId())
	var newest *workflowpb.WorkflowExecutionInfo
	for _, row := range s.rows {
		if row.GetExecution().GetWorkflowId() != id {
			continue
		}
		if newest == nil || row.GetStartTime().AsTime().After(newest.GetStartTime().AsTime()) {
			newest = row
		}
	}
	if newest == nil {
		return nil, status.Error(codes.NotFound, "workflow not found: "+id)
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Execution: newest.GetExecution(), Status: s.status},
	}, nil
}

// serveCotFake binds the fake on a loopback port, registers it, and returns
// the address — the one leg both the in-process dial and the child-process
// config hang off.
func serveCotFake(t *testing.T, fake *fakeCotServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("bind the fake temporal frontend: %v", err)
	}
	srv := grpc.NewServer()
	workflowservice.RegisterWorkflowServiceServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

// startCotServer serves fake on a loopback port and resolves the -cot config
// lookup (./config.yaml in a fresh working directory) at it. The task log
// dir moves aside too: no task log file exists for the probed ids, which is
// what keeps the live face empty and the walk the only source — the
// finished-round render is what these tests pin. The daemon dir moves aside
// as well: the walk resolves the relay from the ambient metrics.pid record,
// and on a host running a live daemon every round would legitimately stamp
// source: temporal through it — these tests' unstamped dumps are pinned
// against a daemon-less dir. Tests wanting the stub daemon re-seed the dir
// after (useMetricsDaemonDir).
func startCotServer(t *testing.T, fake *fakeCotServer) string {
	t.Helper()
	addr := serveCotFake(t, fake)
	useTaskLogDir(t)
	useDaemonDir(t)
	t.Chdir(t.TempDir())
	cfg := "agent: claude\ntemporal:\n  host: " + addr + "\n"
	if err := os.WriteFile("config.yaml", []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	return addr
}

// startCotChildServer points child-process invocations (runMainIn re-execs
// the test binary with dir as its working directory) at the fake frontend:
// dir/config.yaml names the fake's address, so the child's resolution lands
// on the same stub this process can observe.
func startCotChildServer(t *testing.T, dir, addr string) {
	t.Helper()
	cfg := "agent: claude\ntemporal:\n  host: " + addr + "\n"
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
}

// cotRound builds one jailed round's scheduled+completed event pair: the
// scheduled input decodes into the section header's role and agent, the
// completed result into the section body.
func cotRound(t *testing.T, dc converter.DataConverter, id int64, when time.Time, typ string, input, result any) []*historypb.HistoryEvent {
	t.Helper()
	inPayload, err := dc.ToPayload(input)
	if err != nil {
		t.Fatalf("encode %s input: %v", typ, err)
	}
	outPayload, err := dc.ToPayload(result)
	if err != nil {
		t.Fatalf("encode %s result: %v", typ, err)
	}
	scheduled := &historypb.HistoryEvent{
		EventId:   id,
		EventTime: timestamppb.New(when),
		Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
			ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
				ActivityId:   strconv.FormatInt(id, 10),
				ActivityType: &commonpb.ActivityType{Name: typ},
				Input:        &commonpb.Payloads{Payloads: []*commonpb.Payload{inPayload}},
			},
		},
	}
	completed := &historypb.HistoryEvent{
		EventId:   id + 1,
		EventTime: timestamppb.New(when.Add(time.Minute)),
		Attributes: &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{
			ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{
				ScheduledEventId: id,
				Result:           &commonpb.Payloads{Payloads: []*commonpb.Payload{outPayload}},
			},
		},
	}
	return []*historypb.HistoryEvent{scheduled, completed}
}

// cotDeadRound builds one jailed round's scheduled+terminal event pair —
// term naming how the round died: "failed" (carrying msg as the failure's
// message), "canceled", or "timed_out". No result payload rides a terminal:
// the degraded section the walk must render from these events is the shape
// on trial. The scheduled event sits a minute before the terminal one, so a
// header stamped with the terminal event's time is tellable from one stamped
// with the schedule's.
func cotDeadRound(t *testing.T, dc converter.DataConverter, id int64, when time.Time, typ string, input any, term, msg string) []*historypb.HistoryEvent {
	t.Helper()
	inPayload, err := dc.ToPayload(input)
	if err != nil {
		t.Fatalf("encode %s input: %v", typ, err)
	}
	scheduled := &historypb.HistoryEvent{
		EventId:   id,
		EventTime: timestamppb.New(when.Add(-time.Minute)),
		Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
			ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
				ActivityId:   strconv.FormatInt(id, 10),
				ActivityType: &commonpb.ActivityType{Name: typ},
				Input:        &commonpb.Payloads{Payloads: []*commonpb.Payload{inPayload}},
			},
		},
	}
	var terminal *historypb.HistoryEvent
	switch term {
	case "failed":
		terminal = &historypb.HistoryEvent{
			EventId:   id + 1,
			EventTime: timestamppb.New(when),
			Attributes: &historypb.HistoryEvent_ActivityTaskFailedEventAttributes{
				ActivityTaskFailedEventAttributes: &historypb.ActivityTaskFailedEventAttributes{
					ScheduledEventId: id,
					Failure:          &failurepb.Failure{Message: msg},
				},
			},
		}
	case "canceled":
		terminal = &historypb.HistoryEvent{
			EventId:   id + 1,
			EventTime: timestamppb.New(when),
			Attributes: &historypb.HistoryEvent_ActivityTaskCanceledEventAttributes{
				ActivityTaskCanceledEventAttributes: &historypb.ActivityTaskCanceledEventAttributes{
					ScheduledEventId: id,
				},
			},
		}
	case "timed_out":
		terminal = &historypb.HistoryEvent{
			EventId:   id + 1,
			EventTime: timestamppb.New(when),
			Attributes: &historypb.HistoryEvent_ActivityTaskTimedOutEventAttributes{
				ActivityTaskTimedOutEventAttributes: &historypb.ActivityTaskTimedOutEventAttributes{
					ScheduledEventId: id,
				},
			},
		}
	default:
		t.Fatalf("cotDeadRound: unknown terminal kind %q", term)
	}
	return []*historypb.HistoryEvent{scheduled, terminal}
}

// seedCotRun registers a two-execution workflow on a fake frontend: the
// older execution holds one dev round, the newer one three reviewer
// rounds — native thinking first, then a Thinking-less round whose inline
// <think> fence must fall back, then a round with neither. The runs list
// carries the newest execution first (as visibility lists them). The
// addressed-execution dump — one run per invocation — is what puts the
// per-run scoping on trial. Run ids are hex-and-dash — the only spelling
// validRunAddress lets through.
func seedCotRun(t *testing.T) *fakeCotServer {
	t.Helper()
	dc := converter.GetDefaultDataConverter()
	at := func(mins int) time.Time {
		return time.Date(2026, 10, 14, 10, 0, 0, 0, time.UTC).Add(time.Duration(mins) * time.Minute)
	}
	fake := &fakeCotServer{
		rows: []*workflowpb.WorkflowExecutionInfo{
			{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-cot", RunId: "bbbb2222-0000-0000-0000-000000000002"}, StartTime: timestamppb.New(at(60))},
			{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-cot", RunId: "aaaa1111-0000-0000-0000-000000000001"}, StartTime: timestamppb.New(at(0))},
			{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-cot", RunId: "cccc3333-0000-0000-0000-000000000003"}, StartTime: timestamppb.New(at(30))},
		},
		history: map[string][]*historypb.HistoryEvent{
			"aaaa1111-0000-0000-0000-000000000001": cotRound(t, dc, 1, at(5), "RunJailedClaudeActivity",
				activities.AgentRunInput{Role: activities.RoleDev},
				activities.AgentRunResult{Thinking: "dev reasoning", Text: "dev answer"}),
			"bbbb2222-0000-0000-0000-000000000002": append(
				cotRound(t, dc, 1, at(65), "RunJailedReviewerActivity",
					activities.ReviewInput{Role: activities.RoleDevReview},
					activities.ReviewResult{Approved: false, Comments: "looks off\n<think>fenced review thought</think>\nCHANGES_REQUESTED", Thinking: "reviewer native reasoning"}),
				cotRound(t, dc, 3, at(95), "RunJailedReviewerActivity",
					activities.ReviewInput{Role: activities.RoleDevReview},
					activities.ReviewResult{Approved: true, Comments: "looks fine\n<think>fenced fallback</think>\nAPPROVED"})...,
			),
		},
		status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}
	// The third reviewer round: no Thinking, no fence — the no-CoT render.
	fake.history["bbbb2222-0000-0000-0000-000000000002"] = append(fake.history["bbbb2222-0000-0000-0000-000000000002"],
		cotRound(t, dc, 5, at(125), "RunJailedReviewerActivity",
			activities.ReviewInput{Role: activities.RoleDevReview},
			activities.ReviewResult{Approved: true, Comments: "plain review\nAPPROVED"})...)
	startCotServer(t, fake)
	return fake
}

// TestTaskLogCotRendersRounds pins the -cot-n render end to end,
// in-process against the fake frontend: the dump covers the addressed
// execution alone — the sibling execution's history stays unread — one
// section per jailed round, oldest first, each numbered and stamped with
// its run id (the task-log blocks' 8-char-prefix convention); reviewer
// rounds prefer their native Thinking over the inline <think> fence, a
// Thinking-less round falls back to the fence, a round with neither says so
// rather than rendering an empty section; and no tail follows — the
// sections are all there is, no live face, no freshness line.
func TestTaskLogCotRendersRounds(t *testing.T) {
	fake := seedCotRun(t)

	out := captureStdout(t, func() { runTaskLogCot("wf-cot/bbbb", 5) })

	for _, want := range []string{
		"=== round 1: dev-review (run bbbb2222) @",
		"reviewer native reasoning",
		"=== round 2: dev-review (run bbbb2222) @",
		"fenced fallback",
		"=== round 3: dev-review (run bbbb2222) @",
		"no CoT captured for this round",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("-cot-n output should contain %q; got:\n%s", want, out)
		}
	}
	// The sibling execution's round renders nowhere in this dump — the
	// argument addresses one execution.
	if strings.Contains(out, "dev reasoning") || strings.Contains(out, "aaaa1111") {
		t.Errorf("-cot-n leaked the sibling execution's round into the dump:\n%s", out)
	}
	// Native thinking wins over the fenced part of the same round.
	if strings.Contains(out, "fenced review thought") {
		t.Errorf("-cot-n output rendered the inline fence of a round with native thinking:\n%s", out)
	}
	// The tail is the plain mode's, never this view's: sections only.
	if strings.Contains(out, "log tail") || strings.Contains(out, "source: ") {
		t.Errorf("-cot-n output grew a tail or a source stamp:\n%s", out)
	}
	if !strings.HasSuffix(strings.TrimRight(out, "\n"), "no CoT captured for this round") {
		t.Errorf("-cot-n output should end at its last section; output ends:\n%s",
			out[strings.LastIndex(out, "====="):])
	}
	// The prefix resolved against the id's executions, then the one
	// execution's history was read under its own run id.
	if len(fake.queries) != 1 || fake.queries[0] != "WorkflowId = 'wf-cot'" {
		t.Errorf("list queries = %v, want the one WorkflowId query the prefix resolution issues", fake.queries)
	}
	if strings.Join(fake.reads, "|") != "wf-cot/bbbb2222-0000-0000-0000-000000000002" {
		t.Errorf("history reads = %v, want the addressed execution alone", fake.reads)
	}
	if len(fake.describes) != 0 {
		t.Errorf("describes = %v, want none — a run-addressed argument never describes", fake.describes)
	}
}

// TestTaskLogCotTailKeepsLastSections pins -cot-n: the tail keeps whole
// sections only — the last N of the addressed execution's finished rounds,
// never a truncation inside one — and rounds older than the window print
// nothing.
func TestTaskLogCotTailKeepsLastSections(t *testing.T) {
	seedCotRun(t)

	out := captureStdout(t, func() { runTaskLogCot("wf-cot/bbbb2222-0000-0000-0000-000000000002", 2) })
	for _, want := range []string{"round 2:", "round 3:"} {
		if !strings.Contains(out, want) {
			t.Errorf("-cot-n 2 output should keep %q; got:\n%s", want, out)
		}
	}
	for _, absent := range []string{"round 1:", "reviewer native reasoning"} {
		if strings.Contains(out, absent) {
			t.Errorf("-cot-n 2 output should drop %q; got:\n%s", absent, out)
		}
	}
}

// TestTaskLogCotLastFace pins the default `-cot` face end to end: the bare
// CoT the addressed execution last outputted — no header, no divider, no
// tail, the newest CoT-bearing finished round winning — and an execution
// that produced nothing printing nothing (exit 0, empty stdout).
func TestTaskLogCotLastFace(t *testing.T) {
	dc := converter.GetDefaultDataConverter()
	at := func(mins int) time.Time {
		return time.Date(2026, 10, 14, 10, 0, 0, 0, time.UTC).Add(time.Duration(mins) * time.Minute)
	}
	fake := &fakeCotServer{
		rows: []*workflowpb.WorkflowExecutionInfo{
			{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-last", RunId: "bead0000-0000-0000-0000-00000000000b"}, StartTime: timestamppb.New(at(0))},
		},
		history: map[string][]*historypb.HistoryEvent{
			"bead0000-0000-0000-0000-00000000000b": append(append(
				cotRound(t, dc, 1, at(5), "RunJailedClaudeActivity",
					activities.AgentRunInput{Role: activities.RoleDev},
					activities.AgentRunResult{Thinking: "earlier reasoning", Text: "answer"}),
				cotRound(t, dc, 3, at(15), "RunJailedReviewerActivity",
					activities.ReviewInput{Role: activities.RoleDevReview},
					activities.ReviewResult{Approved: true, Comments: "plain review\nAPPROVED"})...),
				cotRound(t, dc, 5, at(25), "RunJailedClaudeActivity",
					activities.AgentRunInput{Role: activities.RoleDev},
					activities.AgentRunResult{Thinking: "newest reasoning", Text: "answer"})...),
		},
		status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}
	startCotServer(t, fake)

	out := captureStdout(t, func() { runTaskLogCot("wf-last", -1) })
	if strings.TrimSpace(out) != "newest reasoning" {
		t.Errorf("-cot face = %q, want the bare newest CoT alone", out)
	}
	for _, absent := range []string{"=== round", "earlier reasoning", "source: ", "====="} {
		if strings.Contains(out, absent) {
			t.Errorf("-cot face carries round framing (%q present):\n%s", absent, out)
		}
	}
	// The bare id resolved through the empty-run-id describe.
	if len(fake.describes) != 1 || fake.describes[0] != "wf-last/" {
		t.Errorf("describes = %v, want the one empty-run-id resolve", fake.describes)
	}

	// An execution that produced nothing prints nothing.
	fake2 := &fakeCotServer{
		rows: []*workflowpb.WorkflowExecutionInfo{
			{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-nocot", RunId: "f00d0000-0000-0000-0000-00000000000f"}, StartTime: timestamppb.New(at(0))},
		},
		history: map[string][]*historypb.HistoryEvent{},
		status:  enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}
	startCotServer(t, fake2)
	if out := captureStdout(t, func() { runTaskLogCot("wf-nocot", -1) }); out != "" {
		t.Errorf("-cot face for a round-less execution = %q, want empty stdout", out)
	}
}

// TestTaskLogCotRendersDeadRounds pins the degraded-section render end to
// end against a live daemon: a round that died carries a section like any
// other — the header stamped with the terminal event's time, the terminal
// face naming how it died, and the same source-precedence body keyed by the
// activity id that rode the scheduled event. A failure's message renders
// flattened onto the one face line (no truncation), a cancel says plainly
// what is known, and a non-agent activity's failure emits nothing.
func TestTaskLogCotRendersDeadRounds(t *testing.T) {
	dc := converter.GetDefaultDataConverter()
	at := func(mins int) time.Time {
		return time.Date(2026, 10, 14, 10, 0, 0, 0, time.UTC).Add(time.Duration(mins) * time.Minute)
	}
	// The walk re-materializes event times through protobuf, so the
	// expected stamps render the way the walk itself will see them —
	// zone included — rather than the way the fixtures built them.
	stamp := func(mins int) string {
		return timestamppb.New(at(mins)).AsTime().Format("2006-01-02 15:04:05 MST")
	}
	fake := &fakeCotServer{
		rows: []*workflowpb.WorkflowExecutionInfo{
			{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-dead", RunId: "dead0000-0000-0000-0000-00000000000d"}, StartTime: timestamppb.New(at(0))},
		},
		history: map[string][]*historypb.HistoryEvent{
			"dead0000-0000-0000-0000-00000000000d": append(append(append(
				cotDeadRound(t, dc, 1, at(5), "RunJailedClaudeActivity",
					activities.AgentRunInput{Role: activities.RoleDev},
					"failed", "jailed agent killed by signal: signal: killed\nsecond line\ttabbed tail"),
				cotDeadRound(t, dc, 3, at(8), "RecaptureActivity",
					activities.AgentRunInput{Role: activities.RoleTest},
					"failed", "nonagent boom")...),
				cotDeadRound(t, dc, 5, at(25), "RunJailedClaudeActivity",
					activities.AgentRunInput{Role: activities.RoleDev},
					"canceled", "")...),
				cotDeadRound(t, dc, 7, at(35), "RunJailedReviewerActivity",
					activities.ReviewInput{Role: activities.RoleTest},
					"timed_out", "")...),
		},
		status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}
	startCotServer(t, fake)

	stub := startCotStubRelay(t, "wf-dead")
	port := stub.srv.Listener.Addr().(*net.TCPAddr).Port
	useMetricsDaemonDir(t, metricsStatusDoc{PID: os.Getpid(), Updated: time.Now().UTC(), RelayPort: port})

	out := captureStdout(t, func() { runTaskLogCot("wf-dead/dead0000", 5) })

	// Round 1, failed: the face carries the failure message flattened onto
	// one line — every word, none of the newlines — and the body is the
	// round's relay capture, matched by the scheduled event's activity id.
	for _, want := range []string{
		"=== round 1: dev (run dead0000) @ " + stamp(5) + " ===",
		"round failed: jailed agent killed by signal: signal: killed second line tabbed tail\n",
		"source: relay",
		"--- prompt ---\nthe staged prompt",
		"--- response ---\nthe staged answer",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("-cot output should contain %q; got:\n%s", want, out)
		}
	}
	// Round 2, cancelled: no payload rides a cancel, so the face is plain —
	// and the body renders the round's otel usage alone, a dead round having
	// no Temporal text to stamp it over.
	for _, want := range []string{
		"=== round 2: dev (run dead0000) @ " + stamp(25) + " ===",
		"round cancelled\n",
		"source: otel",
		"usage: in 10, out 5, cache read 2/write 1\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("-cot output should contain %q; got:\n%s", want, out)
		}
	}
	// Round 3, timed out: the third terminal renders like any other killed
	// round, degrading to the stamped no-CoT note with neither capture nor
	// ledger entry.
	for _, want := range []string{
		"=== round 3: test (run dead0000) @ " + stamp(35) + " ===",
		"round timed out\n",
		"source: temporal\nno CoT captured for this round\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("-cot output should contain %q; got:\n%s", want, out)
		}
	}
	// The non-agent activity's failure emitted nothing, and nothing
	// doubled: three dead rounds, three sections, three source stamps.
	if n := strings.Count(out, "=== round "); n != 3 {
		t.Errorf("-cot output rendered %d sections, want the 3 dead rounds alone (the non-agent failure silent):\n%s", n, out)
	}
	if n := strings.Count(out, "source: "); n != 3 {
		t.Errorf("every dead section stamps its source once; got:\n%s", out)
	}
	if strings.Contains(out, "nonagent boom") {
		t.Errorf("-cot output rendered a non-agent activity's failure:\n%s", out)
	}
	// Oldest terminal first.
	if i, j := strings.Index(out, "round 1:"), strings.Index(out, "round 2:"); i > j {
		t.Errorf("-cot output ordered the newer terminal first:\n%s", out)
	}
}

// TestTaskLogCotLeavesTheLiveRoundToTheLivePath pins the walk's exclusivity
// face: a scheduled agent activity with no terminal event yet is the round
// in flight — it owns no walk section, or the dash would double-render it
// beside the live view. Only a terminal event emits.
func TestTaskLogCotLeavesTheLiveRoundToTheLivePath(t *testing.T) {
	dc := converter.GetDefaultDataConverter()
	when := time.Date(2026, 10, 14, 10, 0, 0, 0, time.UTC)
	inPayload, err := dc.ToPayload(activities.AgentRunInput{Role: activities.RoleDevReview})
	if err != nil {
		t.Fatalf("encode pending input: %v", err)
	}
	// The round in flight: scheduled, no terminal event after it.
	pending := &historypb.HistoryEvent{
		EventId:   3,
		EventTime: timestamppb.New(when.Add(5 * time.Minute)),
		Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
			ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
				ActivityId:   "3",
				ActivityType: &commonpb.ActivityType{Name: "RunJailedClaudeActivity"},
				Input:        &commonpb.Payloads{Payloads: []*commonpb.Payload{inPayload}},
			},
		},
	}
	fake := &fakeCotServer{
		rows: []*workflowpb.WorkflowExecutionInfo{
			{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-inflight", RunId: "feed0000-0000-0000-0000-00000000000f"}, StartTime: timestamppb.New(when)},
		},
		history: map[string][]*historypb.HistoryEvent{
			"feed0000-0000-0000-0000-00000000000f": append(cotRound(t, dc, 1, when, "RunJailedClaudeActivity",
				activities.AgentRunInput{Role: activities.RoleDev},
				activities.AgentRunResult{Thinking: "finished reasoning", Text: "answer"}), pending),
		},
		status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}
	startCotServer(t, fake)

	out := captureStdout(t, func() { runTaskLogCot("wf-inflight/feed0000", 5) })

	if !strings.Contains(out, "=== round 1: dev (run feed0000) @") || !strings.Contains(out, "finished reasoning") {
		t.Errorf("the completed round should render as the walk's only section; got:\n%s", out)
	}
	if n := strings.Count(out, "=== round "); n != 1 {
		t.Errorf("the scheduled-without-terminal round must own no walk section; got %d sections:\n%s", n, out)
	}
	for _, absent := range []string{"round 2:", "round failed", "round cancelled", "round timed out"} {
		if strings.Contains(out, absent) {
			t.Errorf("the in-flight round must not render as a finished one (%q present):\n%s", absent, out)
		}
	}
}

// cotStubRelay is the in-process stand-in for the live daemon the -cot
// dump reads first: a /capture endpoint holding one round's record (404
// for every other) and a /ledger page carrying one otel-stamped entry.
type cotStubRelay struct {
	srv *httptest.Server
}

// startCotStubRelay mounts the stub; the round-1 capture and the round-2
// otel entry are fixed so the precedence walk has one of each source.
func startCotStubRelay(t *testing.T, task string) *cotStubRelay {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/capture":
			q := r.URL.Query()
			if q.Get("task") == task && q.Get("role") == "dev" && q.Get("round") == "1" {
				w.Header().Set("Content-Type", "application/json")
				json.NewEncoder(w).Encode(metricsrelay.CapturedRound{
					At:       time.Date(2026, 10, 22, 10, 0, 0, 0, time.UTC),
					Prompt:   "the staged prompt",
					Response: "the staged answer",
				})
				return
			}
			http.Error(w, "metricsrelay: no capture for that round", http.StatusNotFound)
		case "/ledger":
			// The round field is the activity id — the walk's third round
			// (scheduled id 5) is the otel-staged one.
			entries := []metricsrelay.Entry{
				{Source: metricsrelay.SourceOtel, Task: task, Role: "dev", Round: "5",
					InputTokens: 10, OutputTokens: 5, CacheReadTokens: 2, CacheWriteTokens: 1},
				// A relay-era and an external entry: neither may read as
				// the round's otel usage.
				{Task: task, Role: "dev", Round: "5", InputTokens: 999},
				{Source: metricsrelay.SourceOtelExternal, Task: task, Role: "dev", Round: "1", InputTokens: 999},
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{"total": len(entries), "page": 1, "page_size": len(entries), "entries": entries})
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return &cotStubRelay{srv: srv}
}

// TestTaskLogCotLiveDaemonPrecedence pins the dump's source precedence end
// to end, in-process against a fake frontend and a stub daemon: a keyed
// round's relay capture renders the round's real prompt and response
// instead of the Temporal CoT, a capture-absent round with otel ledger
// usage renders the usage stamp over its Temporal CoT (metadata, not a
// replacement), and a round with neither renders from the walk stamped
// temporal. The live daemon is resolved from the status record, not the
// config.
func TestTaskLogCotLiveDaemonPrecedence(t *testing.T) {
	dc := converter.GetDefaultDataConverter()
	at := func(mins int) time.Time {
		return time.Date(2026, 10, 14, 10, 0, 0, 0, time.UTC).Add(time.Duration(mins) * time.Minute)
	}
	round := func(id int64, mins int, thinking string) []*historypb.HistoryEvent {
		return cotRound(t, dc, id, at(mins), "RunJailedClaudeActivity",
			activities.AgentRunInput{Role: activities.RoleDev},
			activities.AgentRunResult{Thinking: thinking, Text: "the walk text " + thinking})
	}
	fake := &fakeCotServer{
		rows: []*workflowpb.WorkflowExecutionInfo{
			{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-live", RunId: "cafe0000-0000-0000-0000-00000000000a"}, StartTime: timestamppb.New(at(0))},
		},
		history: map[string][]*historypb.HistoryEvent{
			"cafe0000-0000-0000-0000-00000000000a": append(round(1, 5, "capture round"), round(3, 15, "plain round")...),
		},
		status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}
	fake.history["cafe0000-0000-0000-0000-00000000000a"] = append(fake.history["cafe0000-0000-0000-0000-00000000000a"], round(5, 25, "otel round")...)
	startCotServer(t, fake)

	stub := startCotStubRelay(t, "wf-live")
	port := stub.srv.Listener.Addr().(*net.TCPAddr).Port
	useMetricsDaemonDir(t, metricsStatusDoc{PID: os.Getpid(), Updated: time.Now().UTC(), RelayPort: port})

	out := captureStdout(t, func() { runTaskLogCot("wf-live/cafe0000", 5) })

	// Round 1: the relay capture — the walk's own CoT must not surface.
	for _, want := range []string{
		"source: relay",
		"--- prompt ---\nthe staged prompt",
		"--- response ---\nthe staged answer",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("-cot output should contain %q; got:\n%s", want, out)
		}
	}
	if strings.Contains(out, "capture round") {
		t.Errorf("a relay-captured round must render the capture, not the walk's CoT:\n%s", out)
	}
	// Round 2: the otel usage stamp over the Temporal walk's text.
	for _, want := range []string{
		"source: otel",
		"usage: in 10, out 5, cache read 2/write 1",
		"otel round",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("-cot output should contain %q; got:\n%s", want, out)
		}
	}
	// Round 3: the walk itself, stamped temporal — and the external
	// ledger entry staging round 3's usage must not read as otel.
	for _, want := range []string{
		"source: temporal",
		"plain round",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("-cot output should contain %q; got:\n%s", want, out)
		}
	}
	if strings.Count(out, "source: ") != 3 {
		t.Errorf("every live section stamps its source once; got:\n%s", out)
	}
}

// TestResolveCotRun pins the argument's resolution as a unit against the
// fake frontend: a bare workflow id describes the newest execution (the
// empty-run-id describe), a full run id passes through with no RPC, and a
// proper prefix lists the id's executions — the discriminating prefix
// resolving to exactly the one execution, oldest and newest alike. The
// ambiguous- and unknown-prefix exits are subprocess pins
// (TestMainLogCotResolveExits), exitf being an os.Exit.
func TestResolveCotRun(t *testing.T) {
	at := func(mins int) time.Time {
		return time.Date(2026, 10, 14, 10, 0, 0, 0, time.UTC).Add(time.Duration(mins) * time.Minute)
	}
	full := "0f0e0d0c-1111-2222-3333-444455556666"
	older := "0f0e0d0c-9999-8888-7777-666655554444"
	fake := &fakeCotServer{
		rows: []*workflowpb.WorkflowExecutionInfo{
			{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-res", RunId: full}, StartTime: timestamppb.New(at(60))},
			{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-res", RunId: older}, StartTime: timestamppb.New(at(0))},
			{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-other", RunId: "ffff0000-1234-5678-9abc-def012345678"}, StartTime: timestamppb.New(at(0))},
		},
		status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}
	addr := startCotServer(t, fake)
	c, err := newClient(config.Config{Temporal: config.TemporalConfig{Host: addr}})
	if err != nil {
		t.Fatalf("dial the fake: %v", err)
	}
	defer c.Close()

	// The bare id describes: the newest execution's run id answers.
	if got := resolveCotRun(c, "wf-res", ""); got != full {
		t.Errorf("resolveCotRun(bare id) = %q, want the newest execution's %q", got, full)
	}
	if len(fake.describes) != 1 || fake.describes[0] != "wf-res/" {
		t.Errorf("describes = %v, want the one empty-run-id describe", fake.describes)
	}

	// A full run id addresses Temporal directly: no list, no describe.
	fake.queries, fake.describes = nil, nil
	if got := resolveCotRun(c, "wf-res", full); got != full {
		t.Errorf("resolveCotRun(full id) = %q, want pass-through", got)
	}
	if len(fake.queries) != 0 || len(fake.describes) != 0 {
		t.Errorf("full-id resolution issued RPCs (queries %v, describes %v), want none", fake.queries, fake.describes)
	}

	// A discriminating prefix resolves against the id's executions.
	if got := resolveCotRun(c, "wf-res", "0f0e0d0c-9"); got != older {
		t.Errorf("resolveCotRun(older prefix) = %q, want %q", got, older)
	}
	if got := resolveCotRun(c, "wf-res", "0f0e0d0c-1"); got != full {
		t.Errorf("resolveCotRun(newest prefix) = %q, want %q", got, full)
	}
	if len(fake.queries) != 2 || fake.queries[0] != "WorkflowId = 'wf-res'" || fake.queries[1] != "WorkflowId = 'wf-res'" {
		t.Errorf("prefix resolution queries = %v, want one WorkflowId query per resolve", fake.queries)
	}

	// Another id's prefix never resolves this id's executions.
	if got := resolveCotRun(c, "wf-other", "ffff0000"); !strings.HasPrefix(got, "ffff0000-") {
		t.Errorf("resolveCotRun(other id's prefix) = %q, want that id's own execution", got)
	}
}

// TestValidRunAddress pins the run-spelling guard: plain hex and dashes, at
// most a full run id's 36 characters — everything else (an empty part, an
// over-long one, a non-hex character, a quote, a slash) is refused before
// any Temporal traffic.
func TestValidRunAddress(t *testing.T) {
	for _, s := range []string{"a", "0f0e0d0c", "DEADBEEF", strings.Repeat("a", 36)} {
		if !validRunAddress(s) {
			t.Errorf("validRunAddress(%q) = false, want true", s)
		}
	}
	for _, s := range []string{"", strings.Repeat("a", 37), "0f0e0d0c g", "g", "0f/0e", "'", `\x`, "."} {
		if validRunAddress(s) {
			t.Errorf("validRunAddress(%q) = true, want false", s)
		}
	}
}

// TestMainLogCotResolveExits pins the resolution's failure exits through
// the CLI (subprocess: every one of these calls exitf): an ambiguous
// prefix, an unknown one, a bare id with no execution, a run part no
// hex-and-dash spelling can carry, a workflow id that cannot ride the
// visibility query, and a -cot-n invocation whose execution holds no
// finished rounds — each exiting 1 with its own diagnostic.
func TestMainLogCotResolveExits(t *testing.T) {
	dc := converter.GetDefaultDataConverter()
	at := func(mins int) time.Time {
		return time.Date(2026, 10, 14, 10, 0, 0, 0, time.UTC).Add(time.Duration(mins) * time.Minute)
	}
	fake := &fakeCotServer{
		rows: []*workflowpb.WorkflowExecutionInfo{
			{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-res", RunId: "aaaa1111-0000-0000-0000-000000000001"}, StartTime: timestamppb.New(at(0))},
			{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-res", RunId: "aaaa2222-0000-0000-0000-000000000002"}, StartTime: timestamppb.New(at(60))},
			{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-res", RunId: "eeee0000-0000-0000-0000-000000000003"}, StartTime: timestamppb.New(at(30))},
		},
		history: map[string][]*historypb.HistoryEvent{
			"aaaa1111-0000-0000-0000-000000000001": cotRound(t, dc, 1, at(5), "RunJailedClaudeActivity",
				activities.AgentRunInput{Role: activities.RoleDev},
				activities.AgentRunResult{Thinking: "old reasoning", Text: "answer"}),
		},
		status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}
	addr := serveCotFake(t, fake)

	for _, c := range []struct {
		name  string
		arg   string
		flags []string
		want  string
	}{
		{"an ambiguous prefix names the count", "wf-res/aaaa", []string{"-cot"}, `matches 2 executions of wf-res`},
		{"an unknown prefix names the miss", "wf-res/ffff", []string{"-cot"}, `no execution of wf-res has a run id matching "ffff"`},
		{"a bare id with no execution exits on the describe", "wf-ghost", []string{"-cot"}, "resolve wf-ghost"},
		{"a hostile run part is a usage refusal", "wf-res/../etc", []string{"-cot"}, `got run part "../etc"`},
		{"a hostile workflow id is a usage refusal", "wf'res", []string{"-cot"}, "wants a plain workflow id"},
		{"a round-less execution refuses the tail", "wf-res/eeee0000", []string{"-cot", "-cot-n", "2"}, "no jailed agent rounds in wf-res"},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			startCotChildServer(t, dir, addr)
			args := append([]string{"log", c.arg}, c.flags...)
			stdout, stderr, code := runMainIn(t, dir, args...)
			if code != 1 {
				t.Errorf("daedalus log %s %v exit code = %d, want 1", c.arg, c.flags, code)
			}
			if stdout != "" {
				t.Errorf("daedalus log %s %v stdout = %q, want empty", c.arg, c.flags, stdout)
			}
			if !strings.Contains(stderr, c.want) {
				t.Errorf("daedalus log %s %v stderr = %q, want %q", c.arg, c.flags, stderr, c.want)
			}
		})
	}
}

// TestCotRoundBody pins the per-round render precedence as a unit: the
// relay capture wins (its empty sides omitted), the otel usage stamp rides
// over the Temporal text, the walk alone stamps temporal, and an off or
// mid-dump-dead daemon degrades the unstamped pre-capture shape byte for
// byte — never an error, never a half-stamped dump.
func TestCotRoundBody(t *testing.T) {
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("round") {
		case "1":
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(metricsrelay.CapturedRound{Prompt: "p1", Response: "r1"})
		case "2":
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(metricsrelay.CapturedRound{At: time.Now()})
		default:
			http.Error(w, "no capture", http.StatusNotFound)
		}
	}))
	t.Cleanup(stub.Close)

	otel := map[string]otelUsage{
		roundKey("wf", "dev", "4"): {in: 10, out: 5, cacheRead: 2, cacheWrite: 1},
	}

	t.Run("capture wins, empty sides omitted", func(t *testing.T) {
		live := true
		got := cotRoundBody(stub.URL, &live, otel, "wf", "dev", "1", "", "walk text")
		if want := "source: relay\n--- prompt ---\np1\n--- response ---\nr1\n"; got != want {
			t.Errorf("body = %q, want %q", got, want)
		}
		if !live {
			t.Errorf("a served capture must not flip the dump's liveness off")
		}
		got = cotRoundBody(stub.URL, &live, otel, "wf", "dev", "2", "", "walk text")
		if got != "source: relay\n" {
			t.Errorf("body = %q, want the bare stamp for a capture with no content", got)
		}
	})

	t.Run("otel stamps usage over the walk's text", func(t *testing.T) {
		live := true
		got := cotRoundBody(stub.URL, &live, otel, "wf", "dev", "4", "", "walk text")
		want := "source: otel\nusage: in 10, out 5, cache read 2/write 1\nwalk text\n"
		if got != want {
			t.Errorf("body = %q, want %q", got, want)
		}
		// A dead round walked no result: the counts alone render.
		got = cotRoundBody(stub.URL, &live, otel, "wf", "dev", "4", "", "")
		if got != "source: otel\nusage: in 10, out 5, cache read 2/write 1\n" {
			t.Errorf("body = %q, want the usage stamp alone", got)
		}
	})

	t.Run("the walk alone stamps temporal", func(t *testing.T) {
		live := true
		if got := cotRoundBody(stub.URL, &live, otel, "wf", "dev", "3", "", "walk text"); got != "source: temporal\nwalk text\n" {
			t.Errorf("body = %q, want the stamped walk", got)
		}
		if got := cotRoundBody(stub.URL, &live, otel, "wf", "dev", "3", "", ""); got != "source: temporal\nno CoT captured for this round\n" {
			t.Errorf("body = %q, want the stamped no-CoT note", got)
		}
		if !live {
			t.Errorf("answered-but-unserved lookups must not flip the dump's liveness off")
		}
	})

	t.Run("a dying daemon degrades the whole dump unstamped", func(t *testing.T) {
		dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		deadURL := dead.URL
		live := true
		dead.Close()
		got := cotRoundBody(deadURL, &live, otel, "wf", "dev", "1", "", "walk text")
		if got != "walk text\n" {
			t.Errorf("body = %q, want the unstamped walk for the dying daemon", got)
		}
		if live {
			t.Fatalf("the death must flip the dump's liveness off")
		}
		// The next round renders unstamped without another dial.
		if got := cotRoundBody(deadURL, &live, otel, "wf", "dev", "2", "", ""); got != "no CoT captured for this round\n" {
			t.Errorf("body = %q, want the unstamped no-CoT note after the death", got)
		}
	})

	t.Run("an answered error degrades only that round", func(t *testing.T) {
		flaky := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "boom", http.StatusInternalServerError)
		}))
		defer flaky.Close()
		live := true
		// The failed capture fetch falls to the next source — the otel
		// map (absent here), then the stamped walk — never to the
		// unstamped shape, and never off.
		if got := cotRoundBody(flaky.URL, &live, otel, "wf", "dev", "1", "", "walk text"); got != "source: temporal\nwalk text\n" {
			t.Errorf("body = %q, want the walk from the next source for the failing round", got)
		}
		if !live {
			t.Errorf("an answered error must not flip the dump's liveness off")
		}
	})

	t.Run("a daemon-less dump is the pre-capture shape", func(t *testing.T) {
		live := false
		if got := cotRoundBody("", &live, otel, "wf", "dev", "1", "", "walk text"); got != "walk text\n" {
			t.Errorf("body = %q, want the unstamped walk", got)
		}
		if got := cotRoundBody("", &live, otel, "wf", "dev", "1", "", ""); got != "no CoT captured for this round\n" {
			t.Errorf("body = %q, want the unstamped no-CoT note", got)
		}
	})
}

// TestFetchCotCapture pins the capture fetch's degrade-on shape: a capture
// the daemon does not hold — a 404 as much as any other answered-but-not-
// served status — is found=false but up (the round falls to the next
// source), a served record decodes on the wire shape with its query parts
// escaped, and only an unreachable daemon reports the daemon down.
func TestFetchCotCapture(t *testing.T) {
	var seen url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = r.URL.Query()
		if r.URL.Query().Get("round") == "1" {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(metricsrelay.CapturedRound{Prompt: "p", Response: "r"})
			return
		}
		if r.URL.Query().Get("round") == "5" {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		http.Error(w, "no capture", http.StatusNotFound)
	}))
	defer srv.Close()

	cr, found, up := fetchCotCapture(srv.URL, "wf one", "dev", "1", "01234567-89ab-cdef")
	if !found || !up || cr.Prompt != "p" || cr.Response != "r" {
		t.Errorf("fetch = (%+v, %v, %v), want the record found on a live daemon", cr, found, up)
	}
	if seen.Get("task") != "wf one" || seen.Get("role") != "dev" || seen.Get("round") != "1" || seen.Get("run") != "01234567-89ab-cdef" {
		t.Errorf("query = %v, want the escaped parts landing whole", seen)
	}

	if _, found, up = fetchCotCapture(srv.URL, "wf", "dev", "2", ""); found || !up {
		t.Errorf("absent capture = (found %v, up %v), want found=false up=true", found, up)
	}
	if _, found, up = fetchCotCapture(srv.URL, "wf", "dev", "5", ""); found || !up {
		t.Errorf("erroring capture = (found %v, up %v), want found=false up=true", found, up)
	}

	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := dead.URL
	dead.Close()
	if _, _, up = fetchCotCapture(deadURL, "wf", "dev", "1", ""); up {
		t.Errorf("an unreachable daemon read as up; only unreachability flips the dump's liveness")
	}
}

// TestCotOtelUsageFold pins the ledger's otel face as the dump reads it:
// only SourceOtel entries with a task fold into per-round usage stamps,
// same-round entries sum, and an unreachable, absent, or erroring daemon
// degrades to not-live — the walk then renders unstamped, never an error.
func TestCotOtelUsageFold(t *testing.T) {
	if otel, live := cotOtelUsage(""); otel != nil || live {
		t.Errorf("cotOtelUsage(empty root) = (%v, %v), want nothing live", otel, live)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entries := []metricsrelay.Entry{
			{Source: metricsrelay.SourceOtel, Task: "wf", Role: "dev", Round: "1", InputTokens: 10, OutputTokens: 5},
			{Source: metricsrelay.SourceOtel, Task: "wf", Role: "dev", Round: "1", InputTokens: 3, CacheReadTokens: 2, CacheWriteTokens: 1},
			{Source: metricsrelay.SourceOtel, Task: "wf", Role: "dev", Round: "2", InputTokens: 7},
			// A relay-era entry and an external one: neither is the otel face.
			{Task: "wf", Role: "dev", Round: "3", InputTokens: 999},
			{Source: metricsrelay.SourceOtelExternal, Task: "wf", Role: "dev", Round: "4", InputTokens: 999},
			// An otel row with no task has nothing to file under.
			{Source: metricsrelay.SourceOtel, InputTokens: 999},
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"total": len(entries), "page": 1, "page_size": len(entries), "entries": entries})
	}))
	defer srv.Close()

	otel, live := cotOtelUsage(srv.URL)
	if !live {
		t.Fatalf("a serving daemon read as not live")
	}
	if got, want := otel[roundKey("wf", "dev", "1")], (otelUsage{in: 13, out: 5, cacheRead: 2, cacheWrite: 1}); got != want {
		t.Errorf("round 1 usage = %+v, want the same-round entries summed (%+v)", got, want)
	}
	if got := otel[roundKey("wf", "dev", "2")]; got.in != 7 {
		t.Errorf("round 2 usage = %+v, want its own fold", got)
	}
	if n := len(otel); n != 2 {
		t.Errorf("fold holds %d rounds, want 2 (relay, external, and unattributed rows excluded)", n)
	}

	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer bad.Close()
	if _, live := cotOtelUsage(bad.URL); live {
		t.Errorf("an erroring daemon read as live")
	}

	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := dead.URL
	dead.Close()
	if _, live := cotOtelUsage(deadURL); live {
		t.Errorf("an unreachable daemon read as live")
	}
}

// TestRoundStarts pins the round-count parse the CoT box's lag arm answers
// against: only the writer's own "jailed … round started" headers count —
// the same strict grammar lastRoundState walks, never a raw substring
// count — so a suite event embeds the test command in a writer header, the
// writer escapes suite output lines that begin header-shaped, and stdout
// quoting the phrase carries no header at all — a substring count would
// read all three as rounds — while exits, verdicts, and submit notes never
// count as starts.
func TestRoundStarts(t *testing.T) {
	started := func(ts, agent, stage string) string {
		return "=== " + ts + " jailed " + agent + " round started: stage=" + stage +
			" worktree=/wt pgid=4242 (run abcd1234) ==="
	}
	exited := func(ts, agent string) string {
		return "=== " + ts + " jailed " + agent + " round exited after 5m0s (run abcd1234) ==="
	}

	t.Run("every started header counts once", func(t *testing.T) {
		log := strings.Join([]string{
			started("2026-10-22T10:00:00Z", "claude", "dev"),
			started("2026-10-22T10:05:00Z", "pi", "test-review"),
		}, "\n")
		if got := roundStarts(log); got != 2 {
			t.Errorf("roundStarts = %d, want one per started header (2)", got)
		}
	})

	t.Run("a started-and-exited round counts once", func(t *testing.T) {
		log := started("2026-10-22T10:00:00Z", "claude", "dev") + "\n" +
			exited("2026-10-22T10:05:00Z", "claude")
		if got := roundStarts(log); got != 1 {
			t.Errorf("roundStarts = %d, want the paired exit ignored (1)", got)
		}
	})

	t.Run("everything that is not a started round is inert", func(t *testing.T) {
		log := strings.Join([]string{
			"run started: issue 42",
			started("2026-10-22T10:00:00Z", "claude", "dev"),
			"=== 2026-10-22T10:01:00Z reviewer: CHANGES_REQUESTED (run abcd1234) ===",
			"=== 2026-10-22T10:02:00Z native test run finished: go test ./... (run abcd1234) ===",
			exited("2026-10-22T10:03:00Z", "claude"),
			"waiting on dependency: issue 7",
		}, "\n")
		if got := roundStarts(log); got != 1 {
			t.Errorf("roundStarts = %d, want only the writer's started header (1)", got)
		}
	})

	t.Run("a test command echoing the round grammar cannot inflate", func(t *testing.T) {
		// The corruption the strict parse exists to resist: a suite event
		// embeds the test command in a writer header, the writer escapes
		// suite output lines that begin header-shaped, and stdout quoting
		// the phrase carries no header at all — a substring count would
		// read all three as rounds.
		log := strings.Join([]string{
			started("2026-10-22T10:00:00Z", "claude", "dev"),
			exited("2026-10-22T10:05:00Z", "claude"),
			`=== 2026-10-22T10:06:00Z test suite exited after 5s: echo "jailed claude round started: stage=dev worktree=/wt pgid=9 (run deadbeef)" (run abcd1234) ===`,
			" === 2026-10-22T10:07:00Z jailed pi round started: stage=test worktree=/wt pgid=8 (run deadbeef) ===",
			"progress: jailed pi round started: stage=test worktree=/wt pgid=8",
		}, "\n")
		if got := roundStarts(log); got != 1 {
			t.Errorf("roundStarts = %d, want only the writer's own header (1)", got)
		}
	})

	t.Run("a log without headers counts zero", func(t *testing.T) {
		if got := roundStarts("output only\nno headers"); got != 0 {
			t.Errorf("roundStarts = %d, want 0", got)
		}
		if got := roundStarts(""); got != 0 {
			t.Errorf("roundStarts(empty) = %d, want 0", got)
		}
	})
}

// TestTaskLogCotRendersRenamedAgentRounds pins the rename's forward face on
// the -cot walk: a round recorded after the agent activity's rename carries
// "RunJailedAgentActivity" as its history type, and its section decodes
// exactly like the legacy spelling its older histories hold (the legacy
// face is already on trial in the seeded fixtures above).
func TestTaskLogCotRendersRenamedAgentRounds(t *testing.T) {
	dc := converter.GetDefaultDataConverter()
	when := time.Date(2026, 10, 14, 10, 0, 0, 0, time.UTC)
	fake := &fakeCotServer{
		rows: []*workflowpb.WorkflowExecutionInfo{
			{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-renamed", RunId: "a11ce000-0000-0000-0000-00000000000e"}, StartTime: timestamppb.New(when)},
		},
		history: map[string][]*historypb.HistoryEvent{
			"a11ce000-0000-0000-0000-00000000000e": cotRound(t, dc, 1, when, "RunJailedAgentActivity",
				activities.AgentRunInput{Role: activities.RoleDev},
				activities.AgentRunResult{Thinking: "renamed-round reasoning", Text: "renamed answer"}),
		},
		status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}
	startCotServer(t, fake)

	out := captureStdout(t, func() { runTaskLogCot("wf-renamed/a11ce000", 1) })

	if !strings.Contains(out, "=== round 1: dev (run a11ce000") || !strings.Contains(out, "renamed-round reasoning") {
		t.Errorf("-cot output should render the renamed activity's round; got:\n%s", out)
	}
}

// cotFallbackStubRelay is the in-process stand-in for the live daemon's
// capture faces as the in-flight fallback reads them: /capture/latest
// holds the planted latest records keyed by full run id (a query run
// prefix-matches, the relay's scoping contract) and /capture the planted
// round records keyed by activity id; everything else answers 404 — the
// capture-absent shape the CLI degrades on.
type cotFallbackStubRelay struct {
	srv *httptest.Server
}

// startCotFallbackStubRelay mounts the stub and seeds the daemon record at
// it, so the -cot dump resolves the relay endpoint to the stub.
func startCotFallbackStubRelay(t *testing.T, task string, latest map[string]string, rounds map[string]string) *cotFallbackStubRelay {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/capture/latest" && r.URL.Path != "/capture" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		q := r.URL.Query()
		if q.Get("task") != task {
			http.Error(w, "metricsrelay: no capture for that task", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/capture/latest" {
			for keyRun, resp := range latest {
				if strings.HasPrefix(keyRun, q.Get("run")) {
					json.NewEncoder(w).Encode(metricsrelay.CapturedRound{Response: resp})
					return
				}
			}
			http.Error(w, "metricsrelay: no capture for that task", http.StatusNotFound)
			return
		}
		if resp, ok := rounds[q.Get("round")]; ok {
			json.NewEncoder(w).Encode(metricsrelay.CapturedRound{Response: resp})
			return
		}
		http.Error(w, "metricsrelay: no capture for that round", http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)
	useMetricsDaemonDir(t, metricsStatusDoc{PID: os.Getpid(), Updated: time.Now().UTC(),
		RelayPort: srv.Listener.Addr().(*net.TCPAddr).Port})
	return &cotFallbackStubRelay{srv: srv}
}

// TestTaskLogCotInflightFallback pins the in-flight face's fallback: when
// the round's own legs miss — no claim on record, or the prefill window
// before its first material — the face shows the previous CoT instead of
// blanking: the run-scoped latest capture, then the newest CoT-bearing
// finished round of the addressed run's history. The fallback stays scoped
// to the addressed execution (a sibling run's latest capture never
// answers), the claim's own capture leg still outranks it, and a face with
// nothing anywhere stays empty.
func TestTaskLogCotInflightFallback(t *testing.T) {
	dc := converter.GetDefaultDataConverter()
	at := time.Date(2026, 10, 14, 10, 0, 0, 0, time.UTC)
	const (
		wf       = "wf-ifb"
		runFull  = "cafebabe-0000-0000-0000-000000000009"
		runShort = "cafebabe"
	)
	// The task log holds the round in flight: an unpaired started header
	// for this run — and no ownership claim anywhere (a fresh HOME), so
	// the claim-keyed legs are all misses.
	inflightLog := func(wt string) string {
		return "=== " + at.Format(time.RFC3339) + " jailed claude round started: stage=dev worktree=" + wt +
			" pgid=4242 (run " + runShort + ") ==="
	}
	seedRun := func(t *testing.T, thinking string) {
		fake := &fakeCotServer{
			rows: []*workflowpb.WorkflowExecutionInfo{
				{Execution: &commonpb.WorkflowExecution{WorkflowId: wf, RunId: runFull}, StartTime: timestamppb.New(at)},
			},
			status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
		}
		if thinking != "" {
			fake.history = map[string][]*historypb.HistoryEvent{
				runFull: cotRound(t, dc, 1, at.Add(5*time.Minute), "RunJailedClaudeActivity",
					activities.AgentRunInput{Role: activities.RoleDev},
					activities.AgentRunResult{Thinking: thinking, Text: "history answer"}),
			}
		}
		startCotServer(t, fake)
		writeTaskLogFile(t, wf, inflightLog(t.TempDir()))
	}

	t.Run("the run-scoped latest capture is the previous CoT", func(t *testing.T) {
		seedRun(t, "history reasoning")
		startCotFallbackStubRelay(t, wf, map[string]string{runFull: "the previous round's answer"}, nil)

		out := captureStdout(t, func() { runTaskLogCot(wf+"/"+runShort, -1) })
		if strings.TrimSpace(out) != "the previous round's answer" {
			t.Errorf("-cot face = %q, want the run-scoped latest capture instead of a blank", out)
		}
		if strings.Contains(out, "history reasoning") {
			t.Errorf("-cot face rendered the history fallback with a latest capture standing:\n%s", out)
		}
	})

	t.Run("the fallback never borrows a sibling execution's capture", func(t *testing.T) {
		seedRun(t, "history reasoning")
		// Only the sibling's latest record is on the relay: the addressed
		// execution's run-scoped lookup misses it and the history leg —
		// this run's own finished round — serves.
		startCotFallbackStubRelay(t, wf, map[string]string{"deadbeef-0000-0000-0000-00000000000d": "the sibling's answer"}, nil)

		out := captureStdout(t, func() { runTaskLogCot(wf+"/"+runShort, -1) })
		if strings.TrimSpace(out) != "history reasoning" {
			t.Errorf("-cot face = %q, want this run's history CoT, never the sibling's capture", out)
		}
		if strings.Contains(out, "the sibling's answer") {
			t.Errorf("-cot face leaked the sibling execution's latest capture:\n%s", out)
		}
	})

	t.Run("nothing anywhere leaves the face empty", func(t *testing.T) {
		// No daemon record either (startCotServer's daemon-less dir): the
		// latest-capture leg skips entirely, the history holds no CoT —
		// the prefill window renders the bare empty face, not an error.
		seedRun(t, "")
		out := captureStdout(t, func() { runTaskLogCot(wf+"/"+runShort, -1) })
		if out != "" {
			t.Errorf("-cot face = %q, want empty stdout for a round with no material anywhere", out)
		}
	})

	t.Run("the claim's own capture outranks the fallback", func(t *testing.T) {
		seedRun(t, "history reasoning")
		// The round's ownership claim on record, its activity-id capture
		// standing on the relay beside the previous round's latest: the
		// in-flight face is the round's own material, the fallback legs
		// never reached.
		wt := t.TempDir()
		writeTaskLogFile(t, wf, inflightLog(wt))
		plantClaims(t, wt, claimFor("9", "claude", "dev", runFull, "", at))
		startCotFallbackStubRelay(t, wf,
			map[string]string{runFull: "the previous round's answer"},
			map[string]string{"9": "the round's own words"})

		out := captureStdout(t, func() { runTaskLogCot(wf+"/"+runShort, -1) })
		if strings.TrimSpace(out) != "the round's own words" {
			t.Errorf("-cot face = %q, want the claim's own capture, not the fallback", out)
		}
	})
}

// TestRoundOrdinal pins the dash CoT box's frame number: the count of the
// log's round-start headers whose run prefix matches the addressed run —
// the same strict started-header grammar roundStarts walks, scoped to the
// one execution (a sibling's rounds neither count nor stop the count),
// matching prefixes in both directions (the log's 8-char form against a
// full run id and vice versa), and zero when the log holds no round of
// this run at all.
func TestRoundOrdinal(t *testing.T) {
	started := func(ts, agent, stage, run string) string {
		return "=== " + ts + " jailed " + agent + " round started: stage=" + stage +
			" worktree=/wt pgid=4242 (run " + run + ") ==="
	}
	exited := func(ts, agent, run string) string {
		return "=== " + ts + " jailed " + agent + " round exited after 5m0s (run " + run + ") ==="
	}

	t.Run("every started header of the run counts once", func(t *testing.T) {
		log := strings.Join([]string{
			started("2026-10-22T10:00:00Z", "claude", "dev", "abcd1234"),
			started("2026-10-22T10:05:00Z", "pi", "test-review", "abcd1234"),
		}, "\n")
		if got := roundOrdinal(log, "abcd1234-0000-0000-0000-000000000001"); got != 2 {
			t.Errorf("roundOrdinal = %d, want one per started header (2)", got)
		}
	})

	t.Run("exits and other events of the run count nothing", func(t *testing.T) {
		log := strings.Join([]string{
			started("2026-10-22T10:00:00Z", "claude", "dev", "abcd1234"),
			exited("2026-10-22T10:05:00Z", "claude", "abcd1234"),
			"=== 2026-10-22T10:06:00Z reviewer: CHANGES_REQUESTED (run abcd1234) ===",
			"=== 2026-10-22T10:07:00Z native test run finished: go test ./... (run abcd1234) ===",
		}, "\n")
		if got := roundOrdinal(log, "abcd1234"); got != 1 {
			t.Errorf("roundOrdinal = %d, want the started header alone (1)", got)
		}
	})

	t.Run("a sibling execution's rounds count nothing", func(t *testing.T) {
		log := strings.Join([]string{
			started("2026-10-22T10:00:00Z", "claude", "dev", "aaaa1111"),
			started("2026-10-22T10:01:00Z", "pi", "dev", "bbbb2222"),
			started("2026-10-22T10:02:00Z", "claude", "dev", "aaaa1111"),
		}, "\n")
		if got := roundOrdinal(log, "aaaa1111"); got != 2 {
			t.Errorf("roundOrdinal = %d, want only this run's started headers (2)", got)
		}
	})

	t.Run("prefixes match in both directions", func(t *testing.T) {
		// The log's 8-char form against the full run id...
		log := started("2026-10-22T10:00:00Z", "claude", "dev", "abcd1234")
		if got := roundOrdinal(log, "abcd1234-0000-0000-0000-000000000009"); got != 1 {
			t.Errorf("roundOrdinal(full id) = %d, want the 8-char header matched (1)", got)
		}
		// ...and a full-run header against the 8-char address.
		log = started("2026-10-22T10:00:00Z", "claude", "dev", "abcd1234-0000-0000-0000-000000000009")
		if got := roundOrdinal(log, "abcd1234"); got != 1 {
			t.Errorf("roundOrdinal(8-char) = %d, want the full-run header matched (1)", got)
		}
	})

	t.Run("nothing that is not a started header of the run can inflate", func(t *testing.T) {
		// The corruption the strict parse exists to resist, mirroring
		// TestRoundStarts: a suite event embedding the round grammar, an
		// escaped writer-shaped line, and a sibling's headers together
		// cannot move this run's count.
		log := strings.Join([]string{
			started("2026-10-22T10:00:00Z", "claude", "dev", "abcd1234"),
			`=== 2026-10-22T10:06:00Z test suite exited after 5s: echo "jailed pi round started: stage=test worktree=/wt pgid=9 (run abcd1234)" (run abcd1234) ===`,
			" === 2026-10-22T10:07:00Z jailed pi round started: stage=test worktree=/wt pgid=8 (run abcd1234) ===",
			"progress: jailed pi round started: stage=test worktree=/wt pgid=8",
			started("2026-10-22T10:08:00Z", "pi", "test", "ffff9999"),
		}, "\n")
		if got := roundOrdinal(log, "abcd1234"); got != 1 {
			t.Errorf("roundOrdinal = %d, want only the writer's own header of this run (1)", got)
		}
	})

	t.Run("a log without rounds of this run counts zero", func(t *testing.T) {
		if got := roundOrdinal(started("2026-10-22T10:00:00Z", "claude", "dev", "aaaa1111"), "abcd1234"); got != 0 {
			t.Errorf("roundOrdinal = %d, want 0 for a sibling-only log", got)
		}
		if got := roundOrdinal("output only\nno headers", "abcd1234"); got != 0 {
			t.Errorf("roundOrdinal = %d, want 0 for a header-less log", got)
		}
		if got := roundOrdinal("", "abcd1234"); got != 0 {
			t.Errorf("roundOrdinal(empty) = %d, want 0", got)
		}
	})
}
