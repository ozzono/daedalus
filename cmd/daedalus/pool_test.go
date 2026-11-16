package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	workflowservice "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/metricsrelay"
	"github.com/ozzono/daedalus/internal/workflows"
)

// The pool orchestration loop's pins (cmd/daedalus/pool.go): assignment
// maintenance, revival admissions with their admission-shaped wakeups, and
// wedge detection — each driven one pass at a time against a real pool
// store, the loop's own tick pieces, and a stubbed run-visibility client.

// deadTemporalHost is a loopback port nothing listens on: the dial a
// client-less orchestrator degrades on, refused instantly.
const deadTemporalHost = "127.0.0.1:1"

// poolTestKey builds an enabled anthropic-wire entry with explicit caps —
// the shape every orchestration test below mutates from. Explicit caps keep
// the expectations off the tier defaults' spreadsheet.
func poolTestKey(alias string, tier, maxWorkers, maxRuns int) metricsrelay.ManagedKey {
	return metricsrelay.ManagedKey{
		Alias:      alias,
		Wire:       metricsrelay.WireAnthropic,
		URL:        "http://127.0.0.1:9001",
		Key:        "sk-pool-" + alias,
		Enabled:    true,
		Tier:       tier,
		MaxWorkers: maxWorkers,
		MaxRuns:    maxRuns,
	}
}

// mustPutPoolKey enrolls k, failing the test on a validation refusal — the
// enrollments below only ever mean to store valid entries.
func mustPutPoolKey(t *testing.T, s *metricsrelay.Store, k metricsrelay.ManagedKey) {
	t.Helper()
	if err := s.PutKey(k); err != nil {
		t.Fatalf("PutKey(%s): %v", k.Alias, err)
	}
}

// startPoolRelay binds a real relay with the pool wired on a free
// loopback port and returns its root URL — the exported transport a
// dial's seat-hold rides, which the saturation pin below needs because
// Pool's exported face has no hold of its own. The port comes from a
// listener this helper opens and closes (the relay's own is unexported);
// Start fails loudly if the window is stolen.
func startPoolRelay(t *testing.T, p *metricsrelay.Pool) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("pick a loopback port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	if err := ln.Close(); err != nil {
		t.Fatalf("free the picked port: %v", err)
	}
	r, err := metricsrelay.Start(port, &metricsrelay.Ledger{}, metricsrelay.NewRegistry(time.Minute), metricsrelay.WithPool(p))
	if err != nil {
		t.Fatalf("start the pool relay: %v", err)
	}
	t.Cleanup(func() { r.Close() })
	return "http://127.0.0.1:" + strconv.Itoa(port)
}

// waitForInflight polls the pool's snapshot read face until alias's
// in-flight count reaches want — a dial's admit and its deferred release
// land inside the relay's serving goroutine, so the test waits on the
// exported read instead of assuming completion.
func waitForInflight(t *testing.T, p *metricsrelay.Pool, alias string, want int) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		for _, st := range p.Snapshot() {
			if st.Alias == alias && st.Inflight == want {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s inflight never reached %d", alias, want)
		}
	}
}

// openPoolStore opens the pool's store on a fresh file, closed at cleanup.
func openPoolStore(t *testing.T) *metricsrelay.Store {
	t.Helper()
	s, err := metricsrelay.OpenStore(filepath.Join(t.TempDir(), "metrics.db"), 0)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// freshPoolOrchestrator builds the loop's struct with its cross-tick maps
// initialized exactly as runPoolOrchestrator does — the tick pieces are
// driven directly below, one pass per call.
func freshPoolOrchestrator(pool *metricsrelay.Pool, cfg config.Config) poolOrchestrator {
	o := poolOrchestrator{pool: pool, cfg: cfg}
	o.lastReg = map[string]metricsrelay.RegistrationView{}
	o.lastLiveEntry = map[string]bool{}
	o.lastHeadroom = map[string]int{}
	o.lastDry = map[string]bool{}
	o.noWork = map[string]int{}
	o.wedgeDone = map[string]bool{}
	o.dc = converter.GetDefaultDataConverter()
	return o
}

// poolView is one registration view as the registry's Views returns it —
// the loop reads a view's Worker, Queue, Managed, and Priority.
func poolView(worker string, managed map[string]string, priority int) metricsrelay.RegistrationView {
	return metricsrelay.RegistrationView{Worker: worker, Queue: "q7", Managed: managed, Priority: priority}
}

// poolKeys reads the store's entries — the same read the tick makes.
func poolKeys(t *testing.T, s *metricsrelay.Store) []metricsrelay.ManagedKey {
	t.Helper()
	keys, err := s.Keys()
	if err != nil {
		t.Fatalf("store keys: %v", err)
	}
	return keys
}

// poolAssignments reads the store's placement rows — the same read the tick
// hands maintainAssignments, whose releases and budgets work from it.
func poolAssignments(t *testing.T, s *metricsrelay.Store) []metricsrelay.KeyAssignment {
	t.Helper()
	asg, err := s.Assignments()
	if err != nil {
		t.Fatalf("store assignments: %v", err)
	}
	return asg
}

// stubPoolTemporal fakes the run-visibility client: the list call serves
// one canned page of runs to every query, wakeup signals are recorded in
// send order; everything else on client.Client is unreachable for the loop
// and left nil — calling it panics, which is the stub saying so.
type stubPoolTemporal struct {
	client.Client

	runs    []*workflowpb.WorkflowExecutionInfo
	signals []string // "workflow|signal" in send order
	closed  bool
}

func (s *stubPoolTemporal) ListWorkflow(_ context.Context, _ *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	return &workflowservice.ListWorkflowExecutionsResponse{Executions: s.runs}, nil
}

func (s *stubPoolTemporal) SignalWorkflow(_ context.Context, workflowID, _ string, signalName string, _ interface{}) error {
	s.signals = append(s.signals, workflowID+"|"+signalName)
	return nil
}

func (s *stubPoolTemporal) Close() { s.closed = true }

// starvedRun is one listed execution stamped starved at lastAt — the shape
// sleepingRuns' filters read (the DaedalusStatus stamp, the round stamp the
// within-level ordering uses).
func starvedRun(t *testing.T, dc converter.DataConverter, id string, lastAt time.Time) *workflowpb.WorkflowExecutionInfo {
	t.Helper()
	status, err := dc.ToPayload(string(workflows.StatusStarved))
	if err != nil {
		t.Fatal(err)
	}
	last, err := dc.ToPayload(lastAt)
	if err != nil {
		t.Fatal(err)
	}
	return &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: id + "-run"},
		SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
			workflows.DaedalusStatusAttr: status,
			workflows.LastActivityAttr:   last,
		}},
	}
}

// seedLedgerTask files one recent ledger row naming the worker and its
// scrubbed workflow id — the attribution that lets sleepingRuns pair a
// listed run with the worker that dialed it.
func seedLedgerTask(t *testing.T, s *metricsrelay.Store, worker, task string) {
	t.Helper()
	s.Append(metricsrelay.Entry{At: time.Now(), Worker: worker, Task: task, Wire: metricsrelay.WireAnthropic})
}

// writePoolStatus publishes the worker's status file, trusted from a live
// pid within the staleness bound — the work face the placement rules read.
func writePoolStatus(t *testing.T, name string, pid, slotsBusy int, updated time.Time) {
	t.Helper()
	data, err := json.Marshal(workerStatus{PID: pid, Updated: updated, TaskQueue: "q7", SlotsBusy: slotsBusy, SlotsTotal: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(daemonDir, "worker-"+name+".status"), data, 0o644); err != nil {
		t.Fatal(err)
	}
}

// writePoolPidFile publishes the worker's pid file naming pid.
func writePoolPidFile(t *testing.T, name string, pid int) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(daemonDir, "worker-"+name+".pid"), []byte(strconv.Itoa(pid)), 0o644); err != nil {
		t.Fatal(err)
	}
}

// writePoolBootMarker publishes the boot marker naming pid inside its
// retry window — the starting-not-wedged shape.
func writePoolBootMarker(t *testing.T, name string, pid int) {
	t.Helper()
	data, err := json.Marshal(workerBootState{PID: pid, Deadline: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(daemonDir, "worker-"+name+".booting"), data, 0o644); err != nil {
		t.Fatal(err)
	}
}

// poolHelperProc starts a shell that ignores SIGHUP and sleeps, returning
// its pid — the live pid a wedge test's pid file names. The trap keeps the
// loop's drain signal from ending it; cleanup reaps it.
func poolHelperProc(t *testing.T) int {
	t.Helper()
	cmd := exec.Command("sh", "-c", "trap '' HUP; sleep 60")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	})
	return cmd.Process.Pid
}

// poolStopsContain reports whether the FIFO holds a stop for worker.
func poolStopsContain(stops []metricsrelay.PoolStop, worker string) bool {
	for _, st := range stops {
		if st.Worker == worker {
			return true
		}
	}
	return false
}

// TestManagedWireList pins the enrollment export's shape: the config's
// managed wires in the fixed wire order the registration and staging
// vocabulary uses, only the enrolled wires, empty when nothing enrolls.
func TestManagedWireList(t *testing.T) {
	both := config.Config{
		Provider: &config.ProviderConfig{Type: "anthropic", ManagedKey: "pool"},
		OpenAI:   config.OpenAIConfig{ManagedKey: "team-b"},
	}
	if got, want := managedWireList(both), []string{"anthropic", "openai"}; !slices.Equal(got, want) {
		t.Errorf("managedWireList = %v, want the fixed wire order %v", got, want)
	}
	one := config.Config{Anthropic: config.AnthropicConfig{ManagedKey: "pool"}}
	if got, want := managedWireList(one), []string{"anthropic"}; !slices.Equal(got, want) {
		t.Errorf("managedWireList = %v, want only the enrolled wire %v", got, want)
	}
	if got := managedWireList(config.Config{}); len(got) != 0 {
		t.Errorf("managedWireList(unmanaged config) = %v, want empty", got)
	}
}

// TestPoolPlacements pins the D15 placement: the eligible key with the most
// free slots, tier-1 first, strict fill (never a lower tier while a higher
// one has room), the placement budget counting existing rows, beyond every
// cap a soft overflow onto the least-loaded key that round-robins as it
// loads, and no eligible entry placing nowhere. The same inputs always
// derive the same placements — the stable tie-break a dash restart
// re-derives.
func TestPoolPlacements(t *testing.T) {
	eligible := []metricsrelay.ManagedKey{
		{Alias: "a2", Wire: "anthropic", Enabled: true, Tier: 2, MaxWorkers: 2},
		{Alias: "b1", Wire: "anthropic", Enabled: true, Tier: 1, MaxWorkers: 1},
		{Alias: "c2", Wire: "anthropic", Enabled: true, Tier: 2, MaxWorkers: 2},
	}

	t.Run("strict tier fill, most free slots, alias tie-break", func(t *testing.T) {
		got := poolPlacements([]string{"w1", "w2", "w3", "w4"}, eligible, map[string]int{})
		want := map[string]string{"w1": "b1", "w2": "a2", "w3": "c2", "w4": "a2"}
		if len(got) != len(want) {
			t.Fatalf("placements = %v, want %v", got, want)
		}
		for m, alias := range want {
			if got[m] != alias {
				t.Errorf("%s placed on %q, want %q (tier-1 first, then most free; the exhausted pool overflows onto the least loaded)", m, got[m], alias)
			}
		}
	})

	t.Run("the budget counts existing rows", func(t *testing.T) {
		entries := []metricsrelay.ManagedKey{
			{Alias: "full", Wire: "anthropic", Enabled: true, Tier: 1, MaxWorkers: 1},
			{Alias: "open", Wire: "anthropic", Enabled: true, Tier: 2, MaxWorkers: 1},
		}
		got := poolPlacements([]string{"w1"}, entries, map[string]int{"full": 1})
		if got["w1"] != "open" {
			t.Errorf("w1 placed on %q, want open (the full tier-1 seat is spent)", got["w1"])
		}
	})

	t.Run("beyond every cap the overflow round-robins", func(t *testing.T) {
		entries := []metricsrelay.ManagedKey{
			{Alias: "p1", Wire: "anthropic", Enabled: true, Tier: 1, MaxWorkers: 1},
			{Alias: "p2", Wire: "anthropic", Enabled: true, Tier: 1, MaxWorkers: 1},
		}
		got := poolPlacements([]string{"w1", "w2", "w3", "w4"}, entries, map[string]int{})
		want := map[string]string{"w1": "p1", "w2": "p2", "w3": "p1", "w4": "p2"}
		for m, alias := range want {
			if got[m] != alias {
				t.Errorf("%s soft-overflowed onto %q, want %q (least loaded, alias breaks ties, the overflow itself loads)", m, got[m], alias)
			}
		}
	})

	t.Run("ineligible entries never host", func(t *testing.T) {
		past := time.Now().Add(-time.Hour)
		entries := []metricsrelay.ManagedKey{
			{Alias: "off", Wire: "anthropic", Enabled: false, Tier: 1, MaxWorkers: 5},
			{Alias: "dry", Wire: "anthropic", Enabled: true, Tier: 1, MaxWorkers: 5, DryKind: metricsrelay.DryPermanent},
			{Alias: "exp", Wire: "anthropic", Enabled: true, Tier: 1, MaxWorkers: 5, ExpiresAt: &past},
			{Alias: "live", Wire: "anthropic", Enabled: true, Tier: 2, MaxWorkers: 5},
		}
		got := poolPlacements([]string{"w1"}, entries, map[string]int{})
		if got["w1"] != "live" {
			t.Errorf("w1 placed on %q, want live (disabled, dry, and expired entries take no placements)", got["w1"])
		}
	})

	t.Run("no eligible entry places nowhere", func(t *testing.T) {
		if got := poolPlacements([]string{"w1"}, nil, map[string]int{}); len(got) != 0 {
			t.Errorf("placements over an empty wire = %v, want none", got)
		}
	})

	t.Run("the derivation is stable across restarts", func(t *testing.T) {
		first := poolPlacements([]string{"w1", "w2", "w3"}, eligible, map[string]int{"a2": 1})
		second := poolPlacements([]string{"w1", "w2", "w3"}, eligible, map[string]int{"a2": 1})
		if len(first) != len(second) {
			t.Fatalf("two derivations disagreed on shape: %v vs %v", first, second)
		}
		for m, alias := range first {
			if second[m] != alias {
				t.Errorf("%s placed on %q then %q — a dash restart must re-derive the same hint", m, alias, second[m])
			}
		}
	})
}

// TestMaintainAssignments pins the assignment maintenance: a member with
// work and no row places on the strict-tier fill, the placement is sticky
// (re-derived nothing while the work lasts), releases ride the debounce on
// a live wire (a stale status file reads as idle), re-entry places again,
// a dry wire freezes both the debounce and the row (work paused by a dry
// pool is not finished work), a row whose worker left the pool releases at
// once, and seats appear nowhere.
func TestMaintainAssignments(t *testing.T) {
	useDaemonDir(t)
	s := openPoolStore(t)
	mustPutPoolKey(t, s, poolTestKey("k1", 2, 2, 4)) // tier 2: two worker seats
	mustPutPoolKey(t, s, poolTestKey("k2", 1, 1, 4)) // tier 1: one worker seat
	o := freshPoolOrchestrator(metricsrelay.NewPool(s), config.Config{})
	views := []metricsrelay.RegistrationView{poolView("w-a", map[string]string{"anthropic": "pool"}, 2)}

	// A member with work and no row places on the strict-tier fill.
	writePoolStatus(t, "w-a", os.Getpid(), 1, time.Now())
	o.maintainAssignments(views, poolKeys(t, s), poolAssignments(t, s))
	if alias, found, err := s.Assignment("w-a", "anthropic"); err != nil || !found || alias != "k2" {
		t.Fatalf("w-a placement = (%q, %v, %v), want the tier-1 key k2", alias, found, err)
	}

	// Sticky: another tick over the same work rewrites nothing — the
	// placement is the cache-warmth hint, releases are the only removal.
	o.maintainAssignments(views, poolKeys(t, s), poolAssignments(t, s))
	if alias, found, _ := s.Assignment("w-a", "anthropic"); !found || alias != "k2" {
		t.Fatalf("w-a row after a second work tick = (%q, %v), want it sticky on k2", alias, found)
	}
	if o.noWork["w-a"] != 0 {
		t.Fatalf("noWork under work = %d, want the counter held at 0", o.noWork["w-a"])
	}

	// Membership changes release at once — no debounce on them. A row
	// whose worker holds no live registration goes, and a pinned
	// registration leaves the assignment pool as much as a deregistered
	// one.
	if err := s.SetAssignment("w-gone", "anthropic", "k1"); err != nil {
		t.Fatal(err)
	}
	if err := s.SetAssignment("w-pin", "anthropic", "k1"); err != nil {
		t.Fatal(err)
	}
	views = append(views, poolView("w-pin", map[string]string{"anthropic": "team-b"}, 1))
	o.maintainAssignments(views, poolKeys(t, s), poolAssignments(t, s))
	for _, worker := range []string{"w-gone", "w-pin"} {
		if _, found, _ := s.Assignment(worker, "anthropic"); found {
			t.Errorf("%s's row survived its membership change, want it released at once", worker)
		}
		if _, counted := o.noWork[worker]; counted {
			t.Errorf("%s still holds a debounce counter after leaving the pool", worker)
		}
	}

	// Releases on a live member ride the debounce: one idle tick counts
	// and the row stands; the second releases it.
	if err := os.Remove(filepath.Join(daemonDir, "worker-w-a.status")); err != nil {
		t.Fatal(err)
	}
	o.maintainAssignments(views, poolKeys(t, s), poolAssignments(t, s))
	if o.noWork["w-a"] != 1 {
		t.Fatalf("noWork after the first idle tick = %d, want 1", o.noWork["w-a"])
	}
	if _, found, _ := s.Assignment("w-a", "anthropic"); !found {
		t.Fatal("the row was released one tick into the debounce, want it standing")
	}
	o.maintainAssignments(views, poolKeys(t, s), poolAssignments(t, s))
	if o.noWork["w-a"] != 2 {
		t.Fatalf("noWork after the second idle tick = %d, want 2", o.noWork["w-a"])
	}
	if _, found, _ := s.Assignment("w-a", "anthropic"); found {
		t.Fatal("the idle member's row survived the debounce, want it released")
	}

	// A stale status file reads as no work — a dead or crashed worker
	// holds no membership, so its debounce keeps advancing.
	writePoolStatus(t, "w-a", os.Getpid(), 1, time.Now().Add(-time.Minute))
	o.maintainAssignments(views, poolKeys(t, s), poolAssignments(t, s))
	if o.noWork["w-a"] != 3 {
		t.Fatalf("noWork after a stale status file = %d, want it advancing as idle", o.noWork["w-a"])
	}

	// Re-entry: new work places again, by the same rules.
	writePoolStatus(t, "w-a", os.Getpid(), 1, time.Now())
	o.maintainAssignments(views, poolKeys(t, s), poolAssignments(t, s))
	if alias, found, _ := s.Assignment("w-a", "anthropic"); !found || alias != "k2" {
		t.Fatalf("re-entry placement = (%q, %v), want the same strict-tier fill", alias, found)
	}
	if o.noWork["w-a"] != 0 {
		t.Fatalf("noWork after re-entry = %d, want the counter reset by the work", o.noWork["w-a"])
	}

	// A dry wire freezes the counter and never spends a row: work paused
	// by a dry pool is not finished work. Drop every entry and idle out —
	// the row stands however long the dry spell, the debounce unspent.
	for _, alias := range []string{"k1", "k2"} {
		if err := s.DeleteKey(alias); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Remove(filepath.Join(daemonDir, "worker-w-a.status")); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		o.maintainAssignments(views, poolKeys(t, s), poolAssignments(t, s))
	}
	if _, found, _ := s.Assignment("w-a", "anthropic"); !found {
		t.Fatal("the dry spell released the paused member's row, want it standing")
	}
	if o.noWork["w-a"] != 0 {
		t.Fatalf("noWork after three dry ticks = %d, want it frozen while no live wire offers work", o.noWork["w-a"])
	}

	// Seats appear nowhere: a seat holds no registration, so no view, no
	// placement, no row — its binding is static and its traffic rides the
	// relay's per-request path.
	if err := s.PutSeat(metricsrelay.Seat{Name: "s1", BoundAlias: "k2", Priority: 1, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	o.maintainAssignments(views, poolKeys(t, s), poolAssignments(t, s))
	asg, err := s.Assignments()
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range asg {
		if a.Worker == "s1" {
			t.Errorf("a seat entered the assignments: %v", a)
		}
	}
}

// TestAdmitAndWake pins the revival side: admissions order by consumer
// priority first and stop order within a level, the wire's live headroom
// budgets the dispatch (a sleeper beyond capacity stays asleep and wakes as
// slots free), a dry-permanent pool admits nothing, a pinned member is
// served by its pinned entry alone and wakes by its turn, and the revival
// triggers — operator re-enable, expiry edit — run the same gated pass.
// A discovery failure keeps a FIFO member's stop queued: runs unknown are
// not runs absent.
func TestAdmitAndWake(t *testing.T) {
	newCase := func(t *testing.T, k metricsrelay.ManagedKey) (*metricsrelay.Store, *metricsrelay.Pool, poolOrchestrator, *stubPoolTemporal) {
		t.Helper()
		s := openPoolStore(t)
		if k.Alias != "" {
			mustPutPoolKey(t, s, k)
		}
		o := freshPoolOrchestrator(metricsrelay.NewPool(s), config.Config{Temporal: config.TemporalConfig{Host: deadTemporalHost}})
		tp := &stubPoolTemporal{}
		o.c = tp
		return s, o.pool, o, tp
	}

	t.Run("priority orders the revival, the spent budget requeues", func(t *testing.T) {
		s, p, o, tp := newCase(t, poolTestKey("k-live", 2, 1, 1)) // one run seat
		now := time.Now()
		tp.runs = []*workflowpb.WorkflowExecutionInfo{
			starvedRun(t, o.dc, "task-w2-a", now),
			starvedRun(t, o.dc, "task-w1-a", now),
			starvedRun(t, o.dc, "task-foreign", now), // no ledger attribution: never touched
		}
		seedLedgerTask(t, s, "w1", "task-w1-a")
		seedLedgerTask(t, s, "w2", "task-w2-a")
		// w2's stop lands first, but priority 1 admits w1 first.
		p.PushStop(metricsrelay.PoolStop{Wire: "anthropic", Worker: "w2", Priority: 3, At: now})
		p.PushStop(metricsrelay.PoolStop{Wire: "anthropic", Worker: "w1", Priority: 1, At: now.Add(time.Minute)})
		views := []metricsrelay.RegistrationView{
			poolView("w1", map[string]string{"anthropic": "pool"}, 1),
			poolView("w2", map[string]string{"anthropic": "pool"}, 3),
		}

		o.admitAndWake(views, poolKeys(t, s))

		if !slices.Equal(tp.signals, []string{"task-w1-a|wakeup"}) {
			t.Fatalf("wakeups = %v, want the priority-1 member's run only", tp.signals)
		}
		// The spent budget requeues w2's stop; w1's full wake consumed its
		// own.
		stops := p.Stops()
		if len(stops) != 1 || stops[0].Worker != "w2" || stops[0].Priority != 3 {
			t.Fatalf("FIFO after the pass = %v, want w2's stop kept for the next headroom", stops)
		}
		// A full wake flows the worker back: the placement lands before the
		// woken rounds arrive.
		if alias, found, err := s.Assignment("w1", "anthropic"); err != nil || !found || alias != "k-live" {
			t.Errorf("w1 placement = (%q, %v, %v), want it landed with the revival", alias, found, err)
		}
	})

	t.Run("within a level the earliest stop goes first", func(t *testing.T) {
		s, p, o, tp := newCase(t, poolTestKey("k-live", 2, 1, 1))
		now := time.Now()
		tp.runs = []*workflowpb.WorkflowExecutionInfo{
			starvedRun(t, o.dc, "task-w-early", now),
			starvedRun(t, o.dc, "task-w-late", now),
		}
		seedLedgerTask(t, s, "w-early", "task-w-early")
		seedLedgerTask(t, s, "w-late", "task-w-late")
		// Pushed out of stop order; the stop times decide.
		p.PushStop(metricsrelay.PoolStop{Wire: "anthropic", Worker: "w-late", Priority: 2, At: now.Add(time.Minute)})
		p.PushStop(metricsrelay.PoolStop{Wire: "anthropic", Worker: "w-early", Priority: 2, At: now})
		views := []metricsrelay.RegistrationView{
			poolView("w-early", map[string]string{"anthropic": "pool"}, 2),
			poolView("w-late", map[string]string{"anthropic": "pool"}, 2),
		}

		o.admitAndWake(views, poolKeys(t, s))

		if !slices.Equal(tp.signals, []string{"task-w-early|wakeup"}) {
			t.Fatalf("wakeups = %v, want the earlier stop's run", tp.signals)
		}
		stops := p.Stops()
		if len(stops) != 1 || stops[0].Worker != "w-late" {
			t.Fatalf("FIFO after the pass = %v, want w-late's stop kept", stops)
		}
	})

	t.Run("a sleeper beyond capacity stays asleep, wakes as slots free", func(t *testing.T) {
		// The serving entry answers from a blocking upstream: the
		// saturation dial below must still be in flight while the tick
		// runs.
		hold := make(chan struct{})
		// release unblocks the handler exactly once: a failing assertion
		// below must free the still-blocked dial before the deferred
		// up.Close waits for outstanding requests to finish, or the red
		// test deadlocks the whole package until the go-test timeout
		// panics the run.
		release := sync.OnceFunc(func() { close(hold) })
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			<-hold
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte("{}"))
		}))
		defer func() {
			release()
			up.Close()
		}()
		k := poolTestKey("k-live", 2, 1, 1)
		k.URL = up.URL
		s, p, o, tp := newCase(t, k)
		now := time.Now()
		tp.runs = []*workflowpb.WorkflowExecutionInfo{
			starvedRun(t, o.dc, "task-w1-a", now),
			starvedRun(t, o.dc, "task-w1-b", now),
		}
		seedLedgerTask(t, s, "w1", "task-w1-a")
		seedLedgerTask(t, s, "w1", "task-w1-b")
		p.PushStop(metricsrelay.PoolStop{Wire: "anthropic", Worker: "w1", Priority: 2, At: now})
		views := []metricsrelay.RegistrationView{poolView("w1", map[string]string{"anthropic": "pool"}, 2)}

		// Pass 1: one seat — one wake, the stop waits for the rest.
		o.admitAndWake(views, poolKeys(t, s))
		if !slices.Equal(tp.signals, []string{"task-w1-a|wakeup"}) {
			t.Fatalf("first pass wakeups = %v, want the one budgeted wake", tp.signals)
		}
		if stops := p.Stops(); len(stops) != 1 || stops[0].Worker != "w1" {
			t.Fatalf("FIFO after the partial wake = %v, want the stop kept", stops)
		}

		// The woken run dials, for real: a seat bound to the entry takes
		// its run seat through the relay's seat transport — the exported
		// path a dial's hold actually rides, no internal acquire — and
		// the no-headroom tick dispatches nothing.
		root := startPoolRelay(t, p)
		if err := s.PutSeat(metricsrelay.Seat{Name: "s1", BoundAlias: "k-live", Priority: 1, Enabled: true}); err != nil {
			t.Fatal(err)
		}
		dialed := make(chan error, 1)
		go func() {
			resp, err := http.Post(root+"/seat/s1/anthropic/ping", "text/plain", strings.NewReader("x"))
			if err == nil {
				resp.Body.Close()
			}
			dialed <- err
		}()
		waitForInflight(t, p, "k-live", 1)
		o.admitAndWake(views, poolKeys(t, s))
		if len(tp.signals) != 1 {
			t.Fatalf("wakeups after the saturated tick = %v, want nothing further", tp.signals)
		}
		if stops := p.Stops(); len(stops) != 1 {
			t.Fatalf("FIFO after the saturated tick = %d stops, want the stop kept", len(stops))
		}

		// The dial's round trip completes; its deferred release frees the
		// seat.
		release()
		if err := <-dialed; err != nil {
			t.Fatalf("the saturation dial: %v", err)
		}
		waitForInflight(t, p, "k-live", 0)

		// The freed seat is the headroom growth: the rest wakes into it,
		// the stop is spent, the placement lands.
		tp.runs = tp.runs[1:] // the woken run no longer lists as starved
		o.admitAndWake(views, poolKeys(t, s))
		if !slices.Equal(tp.signals, []string{"task-w1-a|wakeup", "task-w1-b|wakeup"}) {
			t.Fatalf("wakeups after the freed seat = %v, want the sleeper woken", tp.signals)
		}
		if stops := p.Stops(); len(stops) != 0 {
			t.Fatalf("FIFO after the full wake = %d stops, want it spent", len(stops))
		}
		if alias, found, _ := s.Assignment("w1", "anthropic"); !found || alias != "k-live" {
			t.Errorf("w1 placement = (%q, %v), want it landed with the full wake", alias, found)
		}
	})

	t.Run("a dry-permanent pool admits nothing", func(t *testing.T) {
		k := poolTestKey("k-perm", 2, 4, 4)
		k.DryKind = metricsrelay.DryPermanent
		s, p, o, tp := newCase(t, k)
		tp.runs = []*workflowpb.WorkflowExecutionInfo{starvedRun(t, o.dc, "task-w1-a", time.Now())}
		seedLedgerTask(t, s, "w1", "task-w1-a")
		p.PushStop(metricsrelay.PoolStop{Wire: "anthropic", Worker: "w1", Priority: 2, At: time.Now()})
		views := []metricsrelay.RegistrationView{poolView("w1", map[string]string{"anthropic": "pool"}, 2)}

		o.admitAndWake(views, poolKeys(t, s))

		if len(tp.signals) != 0 {
			t.Errorf("wakeups = %v, want none into a dry-permanent pool", tp.signals)
		}
		if stops := p.Stops(); len(stops) != 1 || stops[0].Worker != "w1" {
			t.Errorf("FIFO = %v, want the stop kept for the revival", stops)
		}
		if o.lastLiveEntry["k-perm"] {
			t.Error("a dry-permanent entry was remembered live — it would never revive")
		}
	})

	t.Run("a pinned member wakes by its turn into its entry's own free runs", func(t *testing.T) {
		s, p, o, tp := newCase(t, poolTestKey("k-live", 2, 1, 1)) // the pinned entry, one run seat
		mustPutPoolKey(t, s, poolTestKey("k-wide", 2, 1, 5))      // the wire's pool capacity elsewhere
		now := time.Now()
		tp.runs = []*workflowpb.WorkflowExecutionInfo{
			starvedRun(t, o.dc, "task-w-pool", now),
			starvedRun(t, o.dc, "task-w-pin", now),
		}
		seedLedgerTask(t, s, "w-pool", "task-w-pool")
		seedLedgerTask(t, s, "w-pin", "task-w-pin")
		p.PushStop(metricsrelay.PoolStop{Wire: "anthropic", Worker: "w-pool", Priority: 1, At: now})
		views := []metricsrelay.RegistrationView{
			poolView("w-pool", map[string]string{"anthropic": "pool"}, 1),
			poolView("w-pin", map[string]string{"anthropic": "k-live"}, 2),
		}

		o.admitAndWake(views, poolKeys(t, s))

		if !slices.Equal(tp.signals, []string{"task-w-pool|wakeup", "task-w-pin|wakeup"}) {
			t.Fatalf("wakeups = %v, want the pool member first, then the pinned member's turn", tp.signals)
		}
	})

	t.Run("a pinned member stays asleep while its entry is not live", func(t *testing.T) {
		k := poolTestKey("k-live", 2, 1, 1)
		k.Enabled = false
		s, p, o, tp := newCase(t, k)
		mustPutPoolKey(t, s, poolTestKey("k-wide", 2, 1, 5))
		now := time.Now()
		tp.runs = []*workflowpb.WorkflowExecutionInfo{
			starvedRun(t, o.dc, "task-w-pin", now),
			starvedRun(t, o.dc, "task-w-pool", now),
		}
		seedLedgerTask(t, s, "w-pin", "task-w-pin")
		seedLedgerTask(t, s, "w-pool", "task-w-pool")
		p.PushStop(metricsrelay.PoolStop{Wire: "anthropic", Worker: "w-pool", Priority: 3, At: now})
		views := []metricsrelay.RegistrationView{
			poolView("w-pin", map[string]string{"anthropic": "k-live"}, 1),
			poolView("w-pool", map[string]string{"anthropic": "pool"}, 3),
		}

		o.admitAndWake(views, poolKeys(t, s))

		if !slices.Equal(tp.signals, []string{"task-w-pool|wakeup"}) {
			t.Fatalf("wakeups = %v, want only the pool member (the pinned entry is disabled)", tp.signals)
		}
	})

	t.Run("an operator re-enable runs the gated dispatch", func(t *testing.T) {
		k := poolTestKey("k-live", 2, 1, 1)
		k.Enabled = false
		s, p, o, tp := newCase(t, k)
		tp.runs = []*workflowpb.WorkflowExecutionInfo{starvedRun(t, o.dc, "task-w1-a", time.Now())}
		seedLedgerTask(t, s, "w1", "task-w1-a")
		p.PushStop(metricsrelay.PoolStop{Wire: "anthropic", Worker: "w1", Priority: 2, At: time.Now()})
		views := []metricsrelay.RegistrationView{poolView("w1", map[string]string{"anthropic": "pool"}, 2)}

		o.admitAndWake(views, poolKeys(t, s))
		if len(tp.signals) != 0 || len(p.Stops()) != 1 {
			t.Fatalf("the disabled pool dispatched: (%v, %d stops), want nothing and the stop kept", tp.signals, len(p.Stops()))
		}

		// The operator re-enables — the same store write, the same gates.
		k.Enabled = true
		mustPutPoolKey(t, s, k)
		o.admitAndWake(views, poolKeys(t, s))

		if !slices.Equal(tp.signals, []string{"task-w1-a|wakeup"}) {
			t.Fatalf("wakeups after the re-enable = %v, want the sleeper woken", tp.signals)
		}
		if stops := p.Stops(); len(stops) != 0 {
			t.Errorf("FIFO after the revival = %d stops, want it spent", len(stops))
		}
		if alias, found, _ := s.Assignment("w1", "anthropic"); !found || alias != "k-live" {
			t.Errorf("w1 placement = (%q, %v), want it landed with the revival", alias, found)
		}
	})

	t.Run("an expiry edit runs the same gated dispatch", func(t *testing.T) {
		k := poolTestKey("k-live", 2, 1, 1)
		past := time.Now().Add(-time.Hour)
		k.ExpiresAt = &past
		s, p, o, tp := newCase(t, k)
		tp.runs = []*workflowpb.WorkflowExecutionInfo{starvedRun(t, o.dc, "task-w1-a", time.Now())}
		seedLedgerTask(t, s, "w1", "task-w1-a")
		p.PushStop(metricsrelay.PoolStop{Wire: "anthropic", Worker: "w1", Priority: 2, At: time.Now()})
		views := []metricsrelay.RegistrationView{poolView("w1", map[string]string{"anthropic": "pool"}, 2)}

		o.admitAndWake(views, poolKeys(t, s))
		if len(tp.signals) != 0 {
			t.Fatalf("the expired pool dispatched: %v, want nothing", tp.signals)
		}

		k.ExpiresAt = nil // the dash's expiry edit: never expires
		mustPutPoolKey(t, s, k)
		o.admitAndWake(views, poolKeys(t, s))

		if !slices.Equal(tp.signals, []string{"task-w1-a|wakeup"}) {
			t.Fatalf("wakeups after the expiry edit = %v, want the sleeper woken", tp.signals)
		}
		if stops := p.Stops(); len(stops) != 0 {
			t.Errorf("FIFO after the revival = %d stops, want it spent", len(stops))
		}
	})

	t.Run("a discovery failure keeps the stop queued", func(t *testing.T) {
		s, p, o, tp := newCase(t, poolTestKey("k-live", 2, 1, 1))
		o.c = nil // no client, and the dial degrades on the dead host
		seedLedgerTask(t, s, "w1", "task-w1-a")
		p.PushStop(metricsrelay.PoolStop{Wire: "anthropic", Worker: "w1", Priority: 2, At: time.Now()})
		views := []metricsrelay.RegistrationView{poolView("w1", map[string]string{"anthropic": "pool"}, 2)}

		o.admitAndWake(views, poolKeys(t, s))

		// The runs are unknown, not absent — the stop waits for a pass that
		// can see them instead of being spent as paid debt.
		stops := p.Stops()
		if len(stops) != 1 || stops[0].Worker != "w1" {
			t.Fatalf("FIFO after the failed discovery = %v, want the stop kept", stops)
		}
		if len(tp.signals) != 0 {
			t.Errorf("wakeups = %v, want none without a client", tp.signals)
		}
	})
}

// TestDetectWedges pins the dash-side wedge detection: a worker whose
// registration stood last tick and is stale now, on a wire dry at last
// check or now, showing no live round, is the pool-caused wedge — its stop
// enters the FIFO and one SIGHUP schedules its drain restart. A booting
// worker and a live round are not wedges; a dead worker queues the stop and
// skips the signal; a pinned worker restarts but never queues; the
// registration's return re-arms the restart.
func TestDetectWedges(t *testing.T) {
	useDaemonDir(t)
	s := openPoolStore(t)
	p := metricsrelay.NewPool(s)
	trap := poolHelperProc(t) // ignores SIGHUP, sleeps until cleanup

	t.Run("a live pool is not a wedge", func(t *testing.T) {
		mustPutPoolKey(t, s, poolTestKey("k-a", 2, 2, 4))
		writePoolPidFile(t, "w-live", trap)
		writePoolStatus(t, "w-live", os.Getpid(), 0, time.Now())
		o := freshPoolOrchestrator(p, config.Config{})
		o.lastReg["w-live"] = poolView("w-live", map[string]string{"anthropic": "pool"}, 2)

		o.detectWedges(nil, poolKeys(t, s))

		if stops := p.Stops(); len(stops) != 0 {
			t.Errorf("FIFO = %v, want nothing (the wire was live)", stops)
		}
		if o.wedgeDone["w-live"] {
			t.Error("a worker on a live wire was signaled")
		}
		if err := s.DeleteKey("k-a"); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("the pool-caused wedge queues the stop, signals once, re-arms on return", func(t *testing.T) {
		writePoolPidFile(t, "w-wedge", trap)
		writePoolStatus(t, "w-wedge", os.Getpid(), 0, time.Now())
		o := freshPoolOrchestrator(p, config.Config{})
		views := []metricsrelay.RegistrationView{poolView("w-wedge", map[string]string{"anthropic": "pool"}, 2)}
		o.lastReg["w-wedge"] = views[0]

		// The registration standing: alive, nothing to do.
		o.detectWedges(views, poolKeys(t, s))
		if stops := p.Stops(); len(stops) != 0 || o.wedgeDone["w-wedge"] {
			t.Fatalf("a live registration wedged: (%d stops, signaled %v)", len(stops), o.wedgeDone["w-wedge"])
		}

		// Stale on a dry wire with no live round: the stop enters the FIFO
		// and the drain restart is signaled.
		o.detectWedges(nil, poolKeys(t, s))
		stops := p.Stops()
		if len(stops) != 1 || stops[0].Worker != "w-wedge" || stops[0].Wire != "anthropic" ||
			stops[0].Reason != metricsrelay.StopReasonWedge || stops[0].Priority != 2 {
			t.Fatalf("FIFO after the wedge tick = %v, want the pool wire's wedge stop at priority 2", stops)
		}
		if !o.wedgeDone["w-wedge"] {
			t.Fatal("the wedge was not marked signaled")
		}

		// The registration's return re-arms: the worker is alive again, so
		// a later lapse is a fresh wedge.
		o.detectWedges(views, poolKeys(t, s))
		if o.wedgeDone["w-wedge"] {
			t.Fatal("a returning registration left the wedge marked signaled")
		}

		// And the second lapse signals again.
		o.detectWedges(nil, poolKeys(t, s))
		if !o.wedgeDone["w-wedge"] {
			t.Error("the re-armed wedge was not signaled again")
		}
	})

	t.Run("a booting worker is starting, not wedged", func(t *testing.T) {
		writePoolPidFile(t, "w-boot", trap)
		writePoolBootMarker(t, "w-boot", trap)
		o := freshPoolOrchestrator(p, config.Config{})
		o.lastReg["w-boot"] = poolView("w-boot", map[string]string{"anthropic": "pool"}, 3)

		o.detectWedges(nil, poolKeys(t, s))

		if poolStopsContain(p.Stops(), "w-boot") {
			t.Error("a booting worker's stop entered the FIFO")
		}
		if o.wedgeDone["w-boot"] {
			t.Error("a booting worker was signaled")
		}
	})

	t.Run("a live round is not this predicate's wedge", func(t *testing.T) {
		writePoolPidFile(t, "w-busy", trap)
		writePoolStatus(t, "w-busy", os.Getpid(), 1, time.Now())
		o := freshPoolOrchestrator(p, config.Config{})
		o.lastReg["w-busy"] = poolView("w-busy", map[string]string{"anthropic": "pool"}, 3)

		o.detectWedges(nil, poolKeys(t, s))

		if poolStopsContain(p.Stops(), "w-busy") {
			t.Error("a worker with a round in flight entered the FIFO")
		}
		if o.wedgeDone["w-busy"] {
			t.Error("a busy worker was signaled")
		}
	})

	t.Run("a dead worker queues the stop and skips the signal", func(t *testing.T) {
		dead := reapedChild(t)
		writePoolPidFile(t, "w-dead", dead)
		o := freshPoolOrchestrator(p, config.Config{})
		o.lastReg["w-dead"] = poolView("w-dead", map[string]string{"anthropic": "pool"}, 3)

		o.detectWedges(nil, poolKeys(t, s))

		if !poolStopsContain(p.Stops(), "w-dead") {
			t.Error("the dead worker's stop missed the FIFO — its runs may still sleep")
		}
		if o.wedgeDone["w-dead"] {
			t.Error("a dead worker was signaled — nothing to drain")
		}
	})

	t.Run("a pinned worker restarts but never queues", func(t *testing.T) {
		writePoolPidFile(t, "w-pin", trap)
		writePoolStatus(t, "w-pin", os.Getpid(), 0, time.Now())
		o := freshPoolOrchestrator(p, config.Config{})
		o.lastReg["w-pin"] = poolView("w-pin", map[string]string{"anthropic": "team-b"}, 1)

		o.detectWedges(nil, poolKeys(t, s))

		if poolStopsContain(p.Stops(), "w-pin") {
			t.Error("a pinned worker's wedge entered the FIFO (D8)")
		}
		if !o.wedgeDone["w-pin"] {
			t.Error("the pinned worker's wedge restart was not signaled")
		}
	})
}

// TestRunPoolOrchestratorStops pins the loop's lifecycle: the stop channel
// closes the loop at once and closes the temporal client it dialed — one
// goroutine for the daemon's life, stopped with it.
func TestRunPoolOrchestratorStops(t *testing.T) {
	o := freshPoolOrchestrator(metricsrelay.NewPool(openPoolStore(t)), config.Config{})
	tp := &stubPoolTemporal{}
	o.c = tp
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		runPoolOrchestrator(o, stop)
		close(done)
	}()
	close(stop)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the orchestration loop did not stop with its channel")
	}
	if !tp.closed {
		t.Error("the loop left the temporal client open")
	}
}

// TestPoolTickWithoutStoreNoOps pins the memory-mode no-op: a pool with no
// store wires nothing to orchestrate, and the tick returns quietly instead
// of dereferencing the absence.
func TestPoolTickWithoutStoreNoOps(t *testing.T) {
	o := freshPoolOrchestrator(metricsrelay.NewPool(nil), config.Config{})
	o.tick() // must return quietly
}
