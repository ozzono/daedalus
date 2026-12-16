package metricsrelay

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

// Tests for the newest-capture face — GetLatest and its /capture/latest
// endpoint — the `-cot` live face's idle material: scoped to the one task
// and, when a run names one, the one execution (a run prefix matching the
// capture key's run, so two executions of one workflow never leak each
// other's latest), ordered by what the store's own discipline says recency
// is (insertion order in memory, the record's stamp in the table), and
// capture-absent rather than wrong when the key holds no record.

// TestCapturesGetLatestMemory pins the memory mode: the newest-inserted
// record for the key wins regardless of its stamp, replacing a record does
// not buy it a fresh lease, and a task the capture holds none of — or a
// zero-value capture — answers absent.
func TestCapturesGetLatestMemory(t *testing.T) {
	var c Captures

	if _, ok := c.GetLatest("wf-1", ""); ok {
		t.Error("zero-value Captures answered GetLatest, want absent")
	}

	old := time.Unix(1700000000, 0)
	new := time.Unix(1700000600, 0)
	c.Put("wf-1", "dev", "3", "run-3", CapturedRound{At: new, Prompt: "newer prompt", Response: "newer answer"})
	c.Put("wf-1", "test", "4", "run-4", CapturedRound{At: old, Prompt: "older stamp, later round", Response: "later words"})
	c.Put("other", "dev", "1", "run-1", CapturedRound{At: new.Add(time.Hour), Response: "not this task"})

	// Recency is insertion order, not the stamp: the round filed second is
	// the latest for the task even though its stamp is older.
	got, ok := c.GetLatest("wf-1", "")
	if !ok || got.Response != "later words" || got.Prompt != "older stamp, later round" {
		t.Errorf("GetLatest = (%+v, %v), want the later-filed round's record", got, ok)
	}

	// A replacement files into the same slot: the recency order is
	// untouched, so the later-filed round is still the latest.
	c.Put("wf-1", "dev", "3", "run-3", CapturedRound{At: old.Add(time.Hour), Prompt: "replaced", Response: "replaced answer"})
	if got, ok = c.GetLatest("wf-1", ""); !ok || got.Response != "later words" {
		t.Errorf("GetLatest after a replacement = (%+v, %v), want the later-filed round still", got, ok)
	}

	// The task scope is exact: no other task's record answers for this one.
	if _, ok := c.GetLatest("nope", ""); ok {
		t.Error("GetLatest answered for a task with no records, want absent")
	}
}

// TestCapturesGetLatestRunScopeMemory pins the run scoping on the memory
// path: a run prefix narrows the newest-record scan to the rounds whose
// capture key's run carries it — a sibling execution of the same workflow
// (same task, same round activity id) never answers for this one — and the
// empty run keeps the task-wide scope.
func TestCapturesGetLatestRunScopeMemory(t *testing.T) {
	var c Captures
	runA := "0f0e0d0c-1111-2222-3333-444455556666"
	runB := "0f0e0d0c-aaaa-bbbb-cccc-ddddeeeeffff"

	// The sibling's record is the task's newest insert (a later round of
	// the same activity id would file the same way): only an exact run
	// scope may keep it out.
	c.Put("wf-1", "dev", "3", runA, CapturedRound{At: time.Unix(1700000000, 0), Response: "run A words"})
	c.Put("wf-1", "dev", "3", runB, CapturedRound{At: time.Unix(1700000600, 0), Response: "run B words"})

	got, ok := c.GetLatest("wf-1", runA)
	if !ok || got.Response != "run A words" {
		t.Errorf("GetLatest(run A) = (%+v, %v), want run A's own record despite the sibling's newer insert", got, ok)
	}
	if got, ok = c.GetLatest("wf-1", runB); !ok || got.Response != "run B words" {
		t.Errorf("GetLatest(run B) = (%+v, %v), want run B's own record", got, ok)
	}

	// A prefix resolves the same way: the shared head alone is ambiguous
	// task-wide, but the distinguishing characters pick one execution.
	got, ok = c.GetLatest("wf-1", runA[:8])
	if !ok || got.Response != "run B words" {
		t.Errorf("GetLatest(shared prefix) = (%+v, %v), want the newest record under the shared head (both runs match it)", got, ok)
	}
	if got, ok = c.GetLatest("wf-1", runA[:13]); !ok || got.Response != "run A words" {
		t.Errorf("GetLatest(discriminating prefix) = (%+v, %v), want run A's record", got, ok)
	}

	// A prefix no capture key carries answers absent — the leak-free miss.
	if _, ok := c.GetLatest("wf-1", "11111111"); ok {
		t.Error("GetLatest(unknown run prefix) answered, want absent")
	}
}

// TestCapturesGetLatestStore pins the sqlite mode: the table answers for a
// restarted capture by the record's stamp (not insertion order — the two
// orderings disagree here on purpose), a memory write on the restarted
// instance is visible to the same lookup, a run-scoped read narrows the
// query the same way (with the LIKE wildcards escaped, so a hand-typed
// pattern cannot widen the match back across runs), and a task the table
// holds none of — or one behind a dead store — reads capture-absent.
func TestCapturesGetLatestStore(t *testing.T) {
	s := openTempStore(t, 0)
	c := &Captures{store: s}

	older := time.Unix(1700000000, 123456789)
	newer := time.Unix(1700000600, 987654321)
	// Insert the newer-stamped round FIRST: after a restart the memory map
	// is empty and the table orders by stamp, so the newer stamp must win
	// even though it was filed first.
	c.Put("wf-1", "dev", "3", "run-3", CapturedRound{At: newer, Prompt: "stamped newer", Response: "newer answer"})
	c.Put("wf-1", "test", "4", "run-4", CapturedRound{At: older, Prompt: "stamped older", Response: "older answer"})
	c.Put("other", "dev", "1", "run-1", CapturedRound{At: newer.Add(time.Hour), Response: "not this task"})

	fresh := &Captures{store: s}
	got, ok := fresh.GetLatest("wf-1", "")
	if !ok || got.Response != "newer answer" || got.Prompt != "stamped newer" {
		t.Fatalf("restarted GetLatest = (%+v, %v), want the newest-stamped record", got, ok)
	}
	if !got.At.Equal(time.Unix(0, newer.UnixNano())) {
		t.Errorf("restarted At = %v, want the nanosecond stamp %v", got.At, time.Unix(0, newer.UnixNano()))
	}
	if _, ok := fresh.GetLatest("nope", ""); ok {
		t.Error("restarted GetLatest answered for a task with no rows, want absent")
	}

	// A write on the restarted instance files in memory and the table; the
	// memory scan sees it first, and the record is the same either way.
	fresh.Put("wf-1", "dev", "5", "run-5", CapturedRound{At: newer.Add(time.Minute), Response: "freshest"})
	got, ok = fresh.GetLatest("wf-1", "")
	if !ok || got.Response != "freshest" {
		t.Errorf("GetLatest after a fresh write = (%+v, %v), want the new record", got, ok)
	}
	roundTrip := &Captures{store: s}
	if got, ok = roundTrip.GetLatest("wf-1", ""); !ok || got.Response != "freshest" {
		t.Errorf("table read after the fresh write = (%+v, %v), want the new record", got, ok)
	}

	// The run scope rides the table query: only the matching run's rows
	// compete, so another run's fresher stamp cannot answer for it. run-9
	// carries the newest stamp in the table, and the scoped reads must
	// still answer their own runs.
	c.Put("wf-1", "dev", "9", "run-9", CapturedRound{At: newer.Add(2 * time.Hour), Response: "run 9 words"})
	if got, ok = roundTrip.GetLatest("wf-1", "run-4"); !ok || got.Response != "older answer" {
		t.Errorf("restarted GetLatest(run-4) = (%+v, %v), want run-4's own newest stamp", got, ok)
	}
	if got, ok = roundTrip.GetLatest("wf-1", "run-9"); !ok || got.Response != "run 9 words" {
		t.Errorf("restarted GetLatest(run-9) = (%+v, %v), want the run-9 row", got, ok)
	}
	if _, ok := roundTrip.GetLatest("wf-1", "run-7"); ok {
		t.Error("restarted GetLatest(run-7) answered, want absent — no row carries the prefix")
	}

	// A dead store is capture-absent, not an error — the caller degrades.
	s.Close()
	closed := &Captures{store: s}
	if _, ok := closed.GetLatest("wf-1", ""); ok {
		t.Error("GetLatest answered through a closed store, want absent")
	}
}

// TestCapturesGetLatestStoreEscapesRunWildcards pins the LIKE param's
// escaping: the run rides a URL query, so a `%` or `_` inside it must match
// only itself — an unescaped pattern would widen the lookup across runs
// (run_x would read runax) and leak a sibling execution's latest.
func TestCapturesGetLatestStoreEscapesRunWildcards(t *testing.T) {
	s := openTempStore(t, 0)
	c := &Captures{store: s}

	// The underscore run's record is the OLDER one: an unescaped `run_x%`
	// matches `runax%` too, and the stamp order would serve the sibling.
	c.Put("wf-1", "dev", "1", "run_x", CapturedRound{At: time.Unix(1700000000, 0), Response: "underscore run"})
	c.Put("wf-1", "dev", "2", "runax", CapturedRound{At: time.Unix(1700000600, 0), Response: "wildcard would catch this"})
	c.Put("wf-1", "dev", "3", "run%zz", CapturedRound{At: time.Unix(1700000300, 0), Response: "percent run"})

	fresh := &Captures{store: s}
	if got, ok := fresh.GetLatest("wf-1", "run_x"); !ok || got.Response != "underscore run" {
		t.Errorf("GetLatest(run_x) = (%+v, %v), want only the underscore run's record", got, ok)
	}
	if got, ok := fresh.GetLatest("wf-1", "run%"); !ok || got.Response != "percent run" {
		t.Errorf("GetLatest(run%%) = (%+v, %v), want the percent run's record — a literal match, not a wildcard", got, ok)
	}
	if _, ok := fresh.GetLatest("wf-1", `run\`); ok {
		t.Error("GetLatest with a bare backslash answered, want absent (the escape is escaped)")
	}
}

// TestServeLatestCaptureEndpoint pins the live face's endpoint: a key with
// a record answers 200 with the CapturedRound's JSON wire shape (the CLI
// decodes those field names), a key with none answers 404 — the
// capture-absent shape the caller degrades on — a missing task parameter is
// a 400, never a lookup, and the optional run param narrows the answer to
// its own execution.
func TestServeLatestCaptureEndpoint(t *testing.T) {
	r, root := startRelay(t, &Ledger{}, NewRegistry(time.Minute))
	at := time.Date(2026, 10, 22, 10, 0, 0, 0, time.UTC)

	resp, err := http.Get(root + "/capture/latest")
	if err != nil {
		t.Fatalf("GET /capture/latest without a task: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("GET without a task = %d, want 400", resp.StatusCode)
	}

	resp, err = http.Get(root + "/capture/latest?task=wf-1")
	if err != nil {
		t.Fatalf("GET /capture/latest: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("GET a task with no records = %d, want 404", resp.StatusCode)
	}

	// Each round files under its own run id (the per-round face's key); the
	// empty run keeps the task-wide newest-insert scope.
	r.captures.Put("wf-1", "dev", "3", "run-3", CapturedRound{At: at, Prompt: "the prompt", Response: "the answer"})
	r.captures.Put("wf-1", "dev", "4", "run-4", CapturedRound{At: at.Add(time.Minute), Response: "the newest answer"})

	resp, err = http.Get(root + "/capture/latest?task=wf-1")
	if err != nil {
		t.Fatalf("GET /capture/latest: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /capture/latest = %d, want 200", resp.StatusCode)
	}
	var cr CapturedRound
	if err := json.NewDecoder(resp.Body).Decode(&cr); err != nil {
		t.Fatalf("decode capture: %v", err)
	}
	if cr.Response != "the newest answer" || !cr.At.Equal(at.Add(time.Minute)) {
		t.Errorf("capture = %+v, want the newest round's record", cr)
	}

	// The run param narrows the face to one execution: run-3's own record,
	// and a run nothing filed under stays 404.
	resp, err = http.Get(root + "/capture/latest?task=wf-1&run=run-3")
	if err != nil {
		t.Fatalf("GET /capture/latest with a run: %v", err)
	}
	if err := json.NewDecoder(resp.Body).Decode(&cr); err != nil {
		t.Fatalf("decode scoped capture: %v", err)
	}
	resp.Body.Close()
	if cr.Response != "the answer" || !cr.At.Equal(at) {
		t.Errorf("scoped capture = %+v, want run-3's own record", cr)
	}
	if resp, err = http.Get(root + "/capture/latest?task=wf-1&run=run-9"); err != nil {
		t.Fatalf("GET /capture/latest with an unknown run: %v", err)
	}
	code := resp.StatusCode
	resp.Body.Close()
	if code != http.StatusNotFound {
		t.Errorf("GET an unknown run = %d, want 404", code)
	}

	resp, err = http.Get(root + "/capture/latest?task=wf-2")
	if err != nil {
		t.Fatalf("GET /capture/latest: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("GET another task = %d, want 404 — the scope is the one task", resp.StatusCode)
	}
}
