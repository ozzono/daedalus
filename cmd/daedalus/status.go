package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"go.temporal.io/api/enums/v1"
	workflowservice "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/workflows"
)

// statusListPage is each visibility page's size on the exact-count walk:
// a small page under a busy queue would mean more round trips, a
// single-page read would silently undercount.
const statusListPage = 100

// statusRelayTimeout bounds the keys face's probe of the host relay.
const statusRelayTimeout = 2 * time.Second

// statusRun is one live execution on the queue: its workflow id and the
// DaedalusStatus stamp it upserts (an old run without the stamp reads as
// running — the same enum fallback the runs table renders).
type statusRun struct {
	id    string
	stamp workflows.RunStatus
}

// statusWorker is one roster entry with the pid-file faces the verbose
// rows render: pid-file liveness outranked by a live boot marker, the
// same state derivation worker status's roster uses.
type statusWorker struct {
	name     string
	pid      int
	live     bool
	booting  bool
	bootLeft time.Duration
}

// state renders the worker's state cell — worker status's wording, so the
// two surfaces never contradict each other.
func (w statusWorker) state() string {
	if w.booting {
		return fmt.Sprintf("booting (pid %d, metrics relay registration retry, ~%s left)", w.pid, w.bootLeft.Round(time.Second))
	}
	if w.live {
		return fmt.Sprintf("running (pid %d)", w.pid)
	}
	return "not running"
}

// runStatus answers "is daedalus doing anything right now?" for the
// resolved config's task queue: the active runs (running now plus queued
// at their dependency gate — those using or about to use tokens), with
// the queued count broken out, and the host's live workers. No active
// runs and no live worker: a single idle line — parked, failed, and
// otherwise closed runs are not active and never block it. Plain status
// is observational; only -v adds the detailed faces, and a dead relay
// degrades its one cell instead of failing the command.
func runStatus(cfg config.Config, configPath string, verbose bool) error {
	c, err := newClient(cfg)
	if err != nil {
		return err
	}
	defer c.Close()

	runs, err := statusLiveRuns(c, cfg.Temporal.TaskQueue)
	if err != nil {
		return err
	}
	var active, queued, sleeping []statusRun
	for _, r := range runs {
		switch r.stamp {
		case workflows.StatusStarved, workflows.StatusWaiting:
			// Not using nor about to use tokens: outside the active
			// count; verbose's sleeping listing is where they show.
			sleeping = append(sleeping, r)
		default:
			active = append(active, r)
			if r.stamp == workflows.StatusPending {
				queued = append(queued, r)
			}
		}
	}

	workers, err := statusWorkers()
	if err != nil {
		return err
	}
	liveCount := 0
	for _, w := range workers {
		if w.live {
			liveCount++
		}
	}

	if verbose {
		fmt.Printf("queue: %s  config: %s\n", cfg.Temporal.TaskQueue, configPath)
		fmt.Printf("workers: %d live\n", liveCount)
		for _, w := range workers {
			fmt.Printf("  %s: %s\n", w.name, w.state())
		}
	}

	// The idle collapse is the plain face only: verbose keeps the detail
	// flowing, so a starved-only deployment with no live worker (the
	// recorded corner) still shows its sleeping run and keys here.
	if len(active) == 0 && liveCount == 0 && !verbose {
		fmt.Println("idle")
		return nil
	}
	if len(queued) > 0 {
		fmt.Printf("runs: %d active (%d queued)\n", len(active), len(queued))
	} else {
		fmt.Printf("runs: %d active\n", len(active))
	}
	if !verbose {
		fmt.Printf("workers: %d live\n", liveCount)
		return nil
	}
	for _, r := range active {
		if r.stamp == workflows.StatusPending {
			fmt.Printf("  %s: %s (queued)\n", r.id, r.stamp)
			continue
		}
		fmt.Printf("  %s: %s\n", r.id, r.stamp)
	}
	if len(sleeping) > 0 {
		fmt.Printf("sleeping: %d\n", len(sleeping))
		for _, r := range sleeping {
			fmt.Printf("  %s: %s\n", r.id, r.stamp)
		}
	}
	printStatusKeys(cfg)
	return nil
}

// statusLiveRuns lists the queue's live executions exactly: the visibility
// query filters to ExecutionStatus Running and the walk follows
// NextPageToken to the last page — a single page (the faces fetch 10–100
// rows) would silently undercount the active total. Rows are sorted by id
// so the verbose listing is deterministic.
func statusLiveRuns(c client.Client, queue string) ([]statusRun, error) {
	dc := converter.GetDefaultDataConverter()
	ctx := context.Background()
	var out []statusRun
	var token []byte
	for {
		resp, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Namespace:     "default",
			PageSize:      statusListPage,
			Query:         fmt.Sprintf("TaskQueue = '%s' AND ExecutionStatus = 'Running'", queue),
			NextPageToken: token,
		})
		if err != nil {
			return nil, fmt.Errorf("list workflows: %w", err)
		}
		for _, info := range resp.GetExecutions() {
			// The client-side guard mirrors the query filter: a closed
			// row that slipped into a page (or a stub ignoring queries)
			// never counts.
			if info.GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_RUNNING || info.GetCloseTime().IsValid() {
				continue
			}
			vis := decodeRunVisibility(info.GetSearchAttributes(), dc)
			stamp := workflows.RunStatus(vis.Status)
			if stamp == "" {
				// A live execution without the stamp — a run from a
				// worker predating the visibility marker — counts as
				// running: the runs table renders it Running too.
				stamp = workflows.StatusRunning
			}
			out = append(out, statusRun{id: info.GetExecution().GetWorkflowId(), stamp: stamp})
		}
		token = resp.GetNextPageToken()
		if len(token) == 0 {
			sort.Slice(out, func(i, j int) bool { return out[i].id < out[j].id })
			return out, nil
		}
	}
}

// statusWorkers walks the host roster face — every worker on record plus
// any live stray running without one — with each entry's pid-file
// liveness and boot phase: one mechanism for the summary count and the
// verbose rows, the same faces `worker status` renders.
func statusWorkers() ([]statusWorker, error) {
	names, err := recordedWorkers()
	if err != nil {
		return nil, err
	}
	onRecord := make(map[string]bool, len(names))
	for _, name := range names {
		onRecord[name] = true
	}
	names = append(names, runningUnrecordedWorkers(onRecord)...)
	sort.Strings(names)
	out := make([]statusWorker, 0, len(names))
	for _, name := range names {
		pidFile, _, _ := daemonPaths(name)
		w := statusWorker{name: name}
		w.pid, w.live = readLivePid(pidFile)
		if bpid, left, booting := workerBootingPhase(name); booting {
			w.pid, w.live, w.booting, w.bootLeft = bpid, true, true, left
		}
		out = append(out, w)
	}
	return out, nil
}

// relayStatusDoc is the count-only face of the metrics relay's GET
// /status: the live registrations and, when a managed pool is wired, the
// per-wire pool counts — no identities, no key material by design.
type relayStatusDoc struct {
	LiveRegistrations int                        `json:"live_registrations"`
	Pools             map[string]relayWireCounts `json:"pools"`
}

// relayWireCounts carries the one count the keys face renders: the wire's
// live keys (enabled entries neither dry nor expired).
type relayWireCounts struct {
	Live int `json:"live"`
}

// printStatusKeys renders verbose's keys block: live key counts per wire
// plus the sum from the host relay's /status, the relay-registered worker
// count riding along as context, "no managed keys" when the reply names
// no pools, and a degradation note for the block alone when the relay is
// unreachable — never a command failure.
func printStatusKeys(cfg config.Config) {
	doc, err := fetchRelayStatus(cfg)
	if err != nil {
		fmt.Printf("keys: n/a (relay unreachable at 127.0.0.1:%d)\n", cfg.Metrics.RelayPort)
		return
	}
	if len(doc.Pools) == 0 {
		fmt.Printf("keys: no managed keys (relay: %d workers connected)\n", doc.LiveRegistrations)
		return
	}
	wires := make([]string, 0, len(doc.Pools))
	total := 0
	for wire := range doc.Pools {
		wires = append(wires, wire)
		total += doc.Pools[wire].Live
	}
	sort.Strings(wires)
	parts := make([]string, 0, len(wires))
	for _, wire := range wires {
		parts = append(parts, fmt.Sprintf("%s: %d", wire, doc.Pools[wire].Live))
	}
	fmt.Printf("keys: %d live (%s) — relay: %d workers connected\n", total, strings.Join(parts, ", "), doc.LiveRegistrations)
}

// fetchRelayStatus GETs the host relay's count-only /status.
func fetchRelayStatus(cfg config.Config) (*relayStatusDoc, error) {
	ctx, cancel := context.WithTimeout(context.Background(), statusRelayTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		fmt.Sprintf("http://127.0.0.1:%d/status", cfg.Metrics.RelayPort), nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("http %s", resp.Status)
	}
	var doc relayStatusDoc
	if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
		return nil, err
	}
	return &doc, nil
}
