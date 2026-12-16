package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	workflowservice "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/version"
	"github.com/ozzono/daedalus/internal/workflows"
)

// statusRunningRow builds one live run's list entry: ids, the Running enum,
// and an optional DaedalusStatus stamp ("" = none — a pre-marker run that
// must read as running).
func statusRunningRow(t *testing.T, id string, stamp workflows.RunStatus) *workflowpb.WorkflowExecutionInfo {
	t.Helper()
	row := &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: id + "-run"},
		Status:    enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
		StartTime: timestamppb.New(time.Now().Add(-time.Hour)),
	}
	if stamp != "" {
		payload, err := converter.GetDefaultDataConverter().ToPayload(stamp)
		if err != nil {
			t.Fatalf("encode DaedalusStatus %q: %v", stamp, err)
		}
		row.SearchAttributes = &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
			workflows.DaedalusStatusAttr: payload,
		}}
	}
	return row
}

// statusClosedRow builds one closed run slipped into a canned page: a stub
// that ignores queries hands it over whole, so only the client-side guard
// (the close enum plus a valid close time) can keep it out of the count.
func statusClosedRow(id string) *workflowpb.WorkflowExecutionInfo {
	return &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: id + "-run"},
		Status:    enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		StartTime: timestamppb.New(time.Now().Add(-2 * time.Hour)),
		CloseTime: timestamppb.New(time.Now().Add(-time.Hour)),
	}
}

// fakeStatusServer is an in-process stand-in for the Temporal frontend a
// status render talks to: it pages the canned execution rows out under
// NextPageToken exactly as each request's PageSize names — a stub returning
// everything at once could never catch a walk that stops after one page —
// and records every query and page size. Queries are deliberately ignored:
// the walk's own guard must decide what counts.
type fakeStatusServer struct {
	workflowservice.UnimplementedWorkflowServiceServer

	rows      []*workflowpb.WorkflowExecutionInfo
	queries   []string
	pageSizes []int
}

func (s *fakeStatusServer) GetSystemInfo(_ context.Context, _ *workflowservice.GetSystemInfoRequest) (*workflowservice.GetSystemInfoResponse, error) {
	return &workflowservice.GetSystemInfoResponse{Capabilities: &workflowservice.GetSystemInfoResponse_Capabilities{}}, nil
}

func (s *fakeStatusServer) ListWorkflowExecutions(_ context.Context, req *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	s.queries = append(s.queries, req.GetQuery())
	s.pageSizes = append(s.pageSizes, int(req.GetPageSize()))
	idx := 0
	if tok := req.GetNextPageToken(); len(tok) > 0 {
		var err error
		if idx, err = strconv.Atoi(string(tok)); err != nil {
			return nil, grpcstatus.Error(codes.InvalidArgument, "bad page token")
		}
	}
	end := idx + int(req.GetPageSize())
	if end > len(s.rows) {
		end = len(s.rows)
	}
	resp := &workflowservice.ListWorkflowExecutionsResponse{Executions: s.rows[idx:end]}
	if end < len(s.rows) {
		resp.NextPageToken = []byte(strconv.Itoa(end))
	}
	return resp, nil
}

// startStatusServer serves fake on a loopback port and returns the config
// pointing the status command at it, plus a config-path stand-in for the
// verbose context line.
func startStatusServer(t *testing.T, fake *fakeStatusServer) (config.Config, string) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("bind the fake temporal frontend: %v", err)
	}
	srv := grpc.NewServer()
	workflowservice.RegisterWorkflowServiceServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return config.Config{
		Temporal: config.TemporalConfig{Host: lis.Addr().String(), TaskQueue: "statusq"},
	}, filepath.Join(t.TempDir(), "config.yaml")
}

// startStatusRelay serves body at GET /status on a loopback port and returns
// the port for the config's relay_port.
func startStatusRelay(t *testing.T, body string) int {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/status" {
			t.Errorf("relay status path = %q, want /status", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	port, err := strconv.Atoi(strings.TrimPrefix(srv.URL, "http://127.0.0.1:"))
	if err != nil {
		t.Fatalf("resolve the relay port from %s: %v", srv.URL, err)
	}
	return port
}

// statusQueueConfig writes the child dispatch tests' config file: the fake
// frontend's host, the statusq queue, and relay_port 1 (the guaranteed-
// refused probe, so the verbose keys line is deterministic in the child).
func statusQueueConfig(t *testing.T, dir, host string) string {
	t.Helper()
	body := "agent: claude\nmetrics:\n  enabled: false\n  relay_port: 1\ntemporal:\n  host: " + host + "\n  task_queue: statusq\n"
	conf := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(conf, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return conf
}

// TestParseFlagsVerboseScoping pins -v/--verbose's two-faced parse: after a
// command word it re-scopes to `status`'s verbose flag, while a bare -v
// ahead of every positional word stays the version flag (the dispatch's
// version short-circuit matches args[0], so it must survive as a
// positional) — and anywhere but `status` the verbose flag is rejected
// instead of silently ignored.
func TestParseFlagsVerboseScoping(t *testing.T) {
	t.Run("accepted on status in both spellings", func(t *testing.T) {
		for _, c := range []struct {
			args       []string
			wantRest   []string
			wantConfig string
		}{
			{[]string{"status", "-v"}, []string{"status"}, defaultConfigPath},
			{[]string{"status", "--verbose"}, []string{"status"}, defaultConfigPath},
			{[]string{"-c", "cfg.yaml", "status", "--verbose"}, []string{"status"}, "cfg.yaml"},
		} {
			f, rest, err := parseFlags(c.args)
			if err != nil {
				t.Errorf("parseFlags(%v): %v", c.args, err)
				continue
			}
			if !f.verbose {
				t.Errorf("parseFlags(%v) verbose = false, want true", c.args)
			}
			if f.configPath != c.wantConfig {
				t.Errorf("parseFlags(%v) configPath = %q, want %q", c.args, f.configPath, c.wantConfig)
			}
			if !reflect.DeepEqual(rest, c.wantRest) {
				t.Errorf("parseFlags(%v) rest = %v, want %v", c.args, rest, c.wantRest)
			}
		}
	})

	t.Run("a bare -v ahead of every positional word stays the version flag", func(t *testing.T) {
		for _, c := range []struct {
			args     []string
			wantRest []string
		}{
			{[]string{"-v"}, []string{"-v"}},
			{[]string{"-v", "status"}, []string{"-v", "status"}},
			{[]string{"-c", "cfg.yaml", "-v"}, []string{"-v"}},
		} {
			f, rest, err := parseFlags(c.args)
			if err != nil {
				t.Errorf("parseFlags(%v): %v", c.args, err)
				continue
			}
			if f.verbose {
				t.Errorf("parseFlags(%v) verbose = true, want false — the flag must reach the dispatch as a positional word", c.args)
			}
			if !reflect.DeepEqual(rest, c.wantRest) {
				t.Errorf("parseFlags(%v) rest = %v, want %v", c.args, rest, c.wantRest)
			}
		}
	})

	t.Run("rejected on every other command", func(t *testing.T) {
		const rejection = "verbose only applies to daedalus status"
		for _, args := range [][]string{
			{"list", "-v"},
			{"run", "/repo", "42", "do it", "-v"},
			{"log", "wf-1", "--verbose"},
			{"worker", "status", "--verbose"},
			{"--verbose"},
			{"-c", "cfg.yaml", "--verbose"},
		} {
			if _, _, err := parseFlags(args); err == nil || err.Error() != rejection {
				t.Errorf("parseFlags(%v) err = %v, want %q", args, err, rejection)
			}
		}
	})
}

// TestRunStatusPlainFace pins the at-a-glance read: the running-plus-queued
// count with the queued breakout, sleeping runs (starved/waiting) outside
// it, the no-stamp fallback to running, the single idle line when nothing
// is active and no worker lives, and the exact-count walk that follows
// every visibility page — a single-page read would silently undercount a
// busy queue — while the client-side guard keeps a closed row that slipped
// into a page out of the count.
func TestRunStatusPlainFace(t *testing.T) {
	const query = "TaskQueue = 'statusq' AND ExecutionStatus = 'Running'"

	t.Run("counts active runs with the queued breakout and hides sleeping", func(t *testing.T) {
		useDaemonDir(t)
		fake := &fakeStatusServer{rows: []*workflowpb.WorkflowExecutionInfo{
			statusRunningRow(t, "daedalus-plain", ""), // no stamp → running
			statusRunningRow(t, "daedalus-live", workflows.StatusRunning),
			statusRunningRow(t, "daedalus-gated", workflows.StatusPending),
			statusRunningRow(t, "daedalus-starved", workflows.StatusStarved),
			statusRunningRow(t, "daedalus-waiting", workflows.StatusWaiting),
		}}
		cfg, _ := startStatusServer(t, fake)

		var err error
		out := captureStdout(t, func() { err = runStatus(cfg, "unused.yaml", false) })
		if err != nil {
			t.Fatalf("runStatus: %v", err)
		}
		if want := "runs: 3 active (1 queued)\nworkers: 0 live\n"; out != want {
			t.Errorf("plain status = %q, want %q", out, want)
		}
		if len(fake.queries) != 1 || fake.queries[0] != query {
			t.Errorf("status queried %v, want one %q", fake.queries, query)
		}
	})

	t.Run("idle when nothing is active and no worker lives", func(t *testing.T) {
		useDaemonDir(t)
		cfg, _ := startStatusServer(t, &fakeStatusServer{})
		var err error
		out := captureStdout(t, func() { err = runStatus(cfg, "unused.yaml", false) })
		if err != nil {
			t.Fatalf("runStatus: %v", err)
		}
		if out != "idle\n" {
			t.Errorf("plain status = %q, want the single idle line", out)
		}
	})

	t.Run("a starved-only queue still reads idle", func(t *testing.T) {
		useDaemonDir(t)
		fake := &fakeStatusServer{rows: []*workflowpb.WorkflowExecutionInfo{
			statusRunningRow(t, "daedalus-starved", workflows.StatusStarved),
			statusRunningRow(t, "daedalus-waiting", workflows.StatusWaiting),
		}}
		cfg, _ := startStatusServer(t, fake)
		var err error
		out := captureStdout(t, func() { err = runStatus(cfg, "unused.yaml", false) })
		if err != nil {
			t.Fatalf("runStatus: %v", err)
		}
		if out != "idle\n" {
			t.Errorf("plain status = %q, want idle — starved and waiting runs use no tokens and are not active", out)
		}
	})

	t.Run("the exact-count walk follows every page and never counts a closed row", func(t *testing.T) {
		useDaemonDir(t)
		var rows []*workflowpb.WorkflowExecutionInfo
		for i := 0; i < 150; i++ {
			rows = append(rows, statusRunningRow(t, fmt.Sprintf("daedalus-page-%03d", i), ""))
		}
		// A closed row slipped mid-list: the stub ignores queries, so only
		// the walk's own guard can keep it out of the count.
		rows = append(rows[:75], append([]*workflowpb.WorkflowExecutionInfo{statusClosedRow("daedalus-closed")}, rows[75:]...)...)
		fake := &fakeStatusServer{rows: rows}
		cfg, _ := startStatusServer(t, fake)

		var err error
		out := captureStdout(t, func() { err = runStatus(cfg, "unused.yaml", false) })
		if err != nil {
			t.Fatalf("runStatus: %v", err)
		}
		if want := "runs: 150 active\nworkers: 0 live\n"; out != want {
			t.Errorf("plain status = %q, want %q", out, want)
		}
		if !reflect.DeepEqual(fake.pageSizes, []int{statusListPage, statusListPage}) {
			t.Errorf("list page sizes = %v, want [%d, %d] — the walk must follow NextPageToken to the last page (151 rows over two requests)", fake.pageSizes, statusListPage, statusListPage)
		}
	})
}

// TestRunStatusVerboseFace pins -v's detailed face: the context line, the
// live count with per-worker name/state rows (a booting worker counts live
// and keeps its booting row, a live stray without a record shows too), the
// runs by id sorted with the queued ones marked, the sleeping listing, and
// the keys block — with the idle collapse never firing on the verbose face
// and a dead relay degrading its one cell instead of failing the command.
func TestRunStatusVerboseFace(t *testing.T) {
	t.Run("the full detail", func(t *testing.T) {
		useDaemonDir(t)
		fake := &fakeStatusServer{rows: []*workflowpb.WorkflowExecutionInfo{
			statusRunningRow(t, "daedalus-b", workflows.StatusPending),
			statusRunningRow(t, "daedalus-a", workflows.StatusRunning),
			statusRunningRow(t, "daedalus-d", workflows.StatusWaiting),
			statusRunningRow(t, "daedalus-c", workflows.StatusStarved),
		}}
		cfg, confPath := startStatusServer(t, fake)
		cfg.Metrics.RelayPort = startStatusRelay(t, `{"live_registrations":2,"pools":{"openai":{"live":1},"anthropic":{"live":2}}}`)

		writeRecord(t, "alpha", "config.yaml")
		writeLivePidFile(t, "alpha") // recorded, running
		writeLivePidFile(t, "beta")  // live stray, no record
		writeRecord(t, "gamma", "config.yaml")
		writeLivePidFile(t, "gamma")
		writeBootMarker(t, "gamma", os.Getpid(), time.Now().Add(2*time.Minute)) // mid-boot
		writeRecord(t, "zeta", "config.yaml")                                   // recorded, not running

		var err error
		out := captureStdout(t, func() { err = runStatus(cfg, confPath, true) })
		if err != nil {
			t.Fatalf("runStatus: %v", err)
		}

		if want := "queue: statusq  config: " + confPath + "\n"; !strings.HasPrefix(out, want) {
			t.Errorf("verbose status should open with %q; got:\n%s", want, out)
		}
		if !strings.Contains(out, "workers: 3 live\n") {
			t.Errorf("verbose status %q should count alpha, beta, and the booting gamma as live", out)
		}
		pid := strconv.Itoa(os.Getpid())
		for _, want := range []string{
			"  alpha: running (pid " + pid + ")\n",
			"  beta: running (pid " + pid + ")\n",
			"  gamma: booting (pid " + pid + ", metrics relay registration retry, ~",
			"  zeta: not running\n",
		} {
			if !strings.Contains(out, want) {
				t.Errorf("verbose status should carry the worker row %q; got:\n%s", want, out)
			}
		}
		ia, ib, iz := strings.Index(out, "\n  alpha:"), strings.Index(out, "\n  beta:"), strings.Index(out, "\n  zeta:")
		if ia < 0 || ib < 0 || iz < 0 || !(ia < ib && ib < iz) {
			t.Errorf("verbose status should list the workers sorted (alpha %d, beta %d, zeta %d):\n%s", ia, ib, iz, out)
		}
		if !strings.Contains(out, "runs: 2 active (1 queued)\n") {
			t.Errorf("verbose status %q should carry the active line with the queued breakout", out)
		}
		for _, want := range []string{
			"  daedalus-a: running\n",
			"  daedalus-b: pending (queued)\n",
		} {
			if !strings.Contains(out, want) {
				t.Errorf("verbose status should carry the run row %q; got:\n%s", want, out)
			}
		}
		// The page delivered b before a; the listing must come back sorted.
		iar, ibr := strings.Index(out, "\n  daedalus-a:"), strings.Index(out, "\n  daedalus-b:")
		if iar < 0 || ibr < 0 || iar > ibr {
			t.Errorf("verbose status should list the runs sorted by id (a %d, b %d):\n%s", iar, ibr, out)
		}
		if !strings.Contains(out, "sleeping: 2\n") ||
			!strings.Contains(out, "  daedalus-c: starved\n") ||
			!strings.Contains(out, "  daedalus-d: waiting\n") {
			t.Errorf("verbose status should list the sleeping runs; got:\n%s", out)
		}
		if !strings.Contains(out, "keys: 3 live (anthropic: 2, openai: 1) — relay: 2 workers connected\n") {
			t.Errorf("verbose status should carry the keys block; got:\n%s", out)
		}
		if strings.Contains(out, "idle") {
			t.Errorf("verbose status %q must never collapse to idle — the detail keeps flowing", out)
		}
	})

	t.Run("verbose never collapses to idle and a dead relay degrades one cell", func(t *testing.T) {
		useDaemonDir(t)
		cfg, confPath := startStatusServer(t, &fakeStatusServer{})
		cfg.Metrics.RelayPort = 1 // the guaranteed-refused probe

		var err error
		out := captureStdout(t, func() { err = runStatus(cfg, confPath, true) })
		if err != nil {
			t.Fatalf("runStatus: %v", err)
		}
		want := "queue: statusq  config: " + confPath + "\n" +
			"workers: 0 live\n" +
			"runs: 0 active\n" +
			"keys: n/a (relay unreachable at 127.0.0.1:1)\n"
		if out != want {
			t.Errorf("verbose status = %q, want %q — no idle collapse on the verbose face, the relay down degrading its cell alone", out, want)
		}
	})
}

// TestStatusKeysFace pins verbose's managed-key block, rendered straight
// from the host relay's count-only /status: the per-wire live counts sorted
// with their sum and the relay's connected-worker count, the
// no-managed-keys face when the reply names no pools, and the degradation
// note — that cell alone, never the command — when the relay is
// unreachable.
func TestStatusKeysFace(t *testing.T) {
	t.Run("counts live keys per wire, sorted, with the sum", func(t *testing.T) {
		cfg := config.Config{Metrics: config.MetricsConfig{RelayPort: startStatusRelay(t,
			`{"live_registrations":3,"pools":{"openai":{"live":1},"anthropic":{"live":2}}}`)}}
		out := captureStdout(t, func() { printStatusKeys(cfg) })
		if want := "keys: 3 live (anthropic: 2, openai: 1) — relay: 3 workers connected\n"; out != want {
			t.Errorf("keys face = %q, want %q", out, want)
		}
	})

	t.Run("no pools reads as no managed keys", func(t *testing.T) {
		cfg := config.Config{Metrics: config.MetricsConfig{RelayPort: startStatusRelay(t, `{"live_registrations":4}`)}}
		out := captureStdout(t, func() { printStatusKeys(cfg) })
		if want := "keys: no managed keys (relay: 4 workers connected)\n"; out != want {
			t.Errorf("keys face = %q, want %q", out, want)
		}
	})

	t.Run("an unreachable relay degrades the cell", func(t *testing.T) {
		cfg := config.Config{Metrics: config.MetricsConfig{RelayPort: 1}}
		out := captureStdout(t, func() { printStatusKeys(cfg) })
		if want := "keys: n/a (relay unreachable at 127.0.0.1:1)\n"; out != want {
			t.Errorf("keys face = %q, want %q", out, want)
		}
	})
}

// TestStatusDispatch pins the command's wiring through main: the arity
// refusal, the plain face with nothing to report, -v reaching the verbose
// face through the dispatch, a bare -v ahead of the command staying the
// version, and the unreachable-Temporal failure surfacing as "status
// failed" with no usage text.
func TestStatusDispatch(t *testing.T) {
	t.Run("status takes no arguments", func(t *testing.T) {
		dir := t.TempDir()
		// A resolvable config, so the refusal is the arity guard's and not
		// the config lookup's.
		writeConfig(t, filepath.Join(dir, "config.yaml"))
		stdout, stderr, code := runMainIn(t, dir, "status", "extra")
		if code != 1 {
			t.Errorf("daedalus status extra exit = %d, want 1 (stdout %q)", code, stdout)
		}
		if !strings.HasPrefix(stderr, "status takes no arguments") || !strings.HasSuffix(stderr, usage) {
			t.Errorf("daedalus status extra stderr = %q, want the diagnostic then the usage text", stderr)
		}
	})

	t.Run("the plain face flows through the dispatch", func(t *testing.T) {
		// One live run: the child must walk this config's queue and count
		// it — an empty queue would read as the idle collapse, proving
		// nothing about the walk.
		cfg, _ := startStatusServer(t, &fakeStatusServer{rows: []*workflowpb.WorkflowExecutionInfo{
			statusRunningRow(t, "daedalus-dispatch", workflows.StatusRunning),
		}})
		dir := t.TempDir()
		statusQueueConfig(t, dir, cfg.Temporal.Host)
		t.Setenv("HOME", t.TempDir()) // the child's daemon dir rides HOME — an empty roster

		stdout, stderr, code := runMainIn(t, dir, "status")
		if code != 0 {
			t.Fatalf("daedalus status exit = %d, want 0 (stdout %q, stderr %q)", code, stdout, stderr)
		}
		if want := "runs: 1 active\nworkers: 0 live\n"; stdout != want {
			t.Errorf("daedalus status stdout = %q, want %q — the plain face names no queue and no keys", stdout, want)
		}
	})

	t.Run("the dispatch flows -v into the verbose face", func(t *testing.T) {
		cfg, _ := startStatusServer(t, &fakeStatusServer{})
		dir := t.TempDir()
		conf := statusQueueConfig(t, dir, cfg.Temporal.Host)
		t.Setenv("HOME", t.TempDir())

		stdout, stderr, code := runMainIn(t, dir, "status", "-v")
		if code != 0 {
			t.Fatalf("daedalus status -v exit = %d, want 0 (stdout %q, stderr %q)", code, stdout, stderr)
		}
		for _, want := range []string{
			"queue: statusq  config: " + conf + "\n",
			"runs: 0 active\n",
			"workers: 0 live\n",
			"keys: n/a (relay unreachable at 127.0.0.1:1)\n",
		} {
			if !strings.Contains(stdout, want) {
				t.Errorf("daedalus status -v stdout should carry %q; got:\n%s", want, stdout)
			}
		}
	})

	t.Run("a bare -v ahead of status stays the version", func(t *testing.T) {
		stdout, stderr, code := runMainIn(t, "", "-v", "status")
		if code != 0 {
			t.Fatalf("daedalus -v status exit = %d, want 0 (stderr %q)", code, stderr)
		}
		if want := version.String() + "\n"; stdout != want {
			t.Errorf("daedalus -v status stdout = %q, want %q — the version flag must win over the status dispatch", stdout, want)
		}
	})

	t.Run("an unreachable temporal fails with the status diagnostic", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte("agent: claude\ntemporal:\n  host: 127.0.0.1:1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		stdout, stderr, code := runMainIn(t, dir, "status")
		if code != 1 {
			t.Errorf("daedalus status (dead temporal) exit = %d, want 1 (stdout %q)", code, stdout)
		}
		if !strings.HasPrefix(stderr, "status failed: connect to temporal at 127.0.0.1:1: ") {
			t.Errorf("stderr = %q, want the status failure naming the unreachable frontend", stderr)
		}
		if strings.Contains(stderr, "Usage:") {
			t.Errorf("fail must not append the usage text, got %q", stderr)
		}
	})
}
