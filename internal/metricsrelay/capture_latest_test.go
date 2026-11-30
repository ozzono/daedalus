package metricsrelay

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

// Tests for the newest-capture face — GetLatest and its /capture/latest
// endpoint — the `-cot` live section's in-flight material: scoped to the
// one task, ordered by what the store's own discipline says recency is
// (insertion order in memory, the record's stamp in the table), and
// capture-absent rather than wrong when the task holds no record.

// TestCapturesGetLatestMemory pins the memory mode: the newest-inserted
// record for the task wins regardless of its stamp, replacing a record
// does not buy it a fresh lease, and a task the capture holds none of —
// or a zero-value capture — answers absent.
func TestCapturesGetLatestMemory(t *testing.T) {
	var c Captures

	if _, ok := c.GetLatest("wf-1"); ok {
		t.Error("zero-value Captures answered GetLatest, want absent")
	}

	old := time.Unix(1700000000, 0)
	new := time.Unix(1700000600, 0)
	c.Put("wf-1", "dev", "3", "run-3", CapturedRound{At: new, Prompt: "newer prompt", Response: "newer answer"})
	c.Put("wf-1", "test", "4", "run-4", CapturedRound{At: old, Prompt: "older stamp, later round", Response: "later words"})
	c.Put("other", "dev", "1", "run-1", CapturedRound{At: new.Add(time.Hour), Response: "not this task"})

	// Recency is insertion order, not the stamp: the round filed second is
	// the latest for the task even though its stamp is older.
	got, ok := c.GetLatest("wf-1")
	if !ok || got.Response != "later words" || got.Prompt != "older stamp, later round" {
		t.Errorf("GetLatest = (%+v, %v), want the later-filed round's record", got, ok)
	}

	// A replacement files into the same slot: the recency order is
	// untouched, so the later-filed round is still the latest.
	c.Put("wf-1", "dev", "3", "run-3", CapturedRound{At: old.Add(time.Hour), Prompt: "replaced", Response: "replaced answer"})
	if got, ok = c.GetLatest("wf-1"); !ok || got.Response != "later words" {
		t.Errorf("GetLatest after a replacement = (%+v, %v), want the later-filed round still", got, ok)
	}

	// The task scope is exact: no other task's record answers for this one.
	if _, ok := c.GetLatest("nope"); ok {
		t.Error("GetLatest answered for a task with no records, want absent")
	}
}

// TestCapturesGetLatestStore pins the sqlite mode: the table answers for a
// restarted capture by the record's stamp (not insertion order — the two
// orderings disagree here on purpose), a memory write on the restarted
// instance is visible to the same lookup, and a task the table holds none
// of — or one behind a dead store — reads capture-absent.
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
	got, ok := fresh.GetLatest("wf-1")
	if !ok || got.Response != "newer answer" || got.Prompt != "stamped newer" {
		t.Fatalf("restarted GetLatest = (%+v, %v), want the newest-stamped record", got, ok)
	}
	if !got.At.Equal(time.Unix(0, newer.UnixNano())) {
		t.Errorf("restarted At = %v, want the nanosecond stamp %v", got.At, time.Unix(0, newer.UnixNano()))
	}
	if _, ok := fresh.GetLatest("nope"); ok {
		t.Error("restarted GetLatest answered for a task with no rows, want absent")
	}

	// A write on the restarted instance files in memory and the table; the
	// memory scan sees it first, and the record is the same either way.
	fresh.Put("wf-1", "dev", "5", "run-5", CapturedRound{At: newer.Add(time.Minute), Response: "freshest"})
	got, ok = fresh.GetLatest("wf-1")
	if !ok || got.Response != "freshest" {
		t.Errorf("GetLatest after a fresh write = (%+v, %v), want the new record", got, ok)
	}
	roundTrip := &Captures{store: s}
	if got, ok = roundTrip.GetLatest("wf-1"); !ok || got.Response != "freshest" {
		t.Errorf("table read after the fresh write = (%+v, %v), want the new record", got, ok)
	}

	// A dead store is capture-absent, not an error — the caller degrades.
	s.Close()
	closed := &Captures{store: s}
	if _, ok := closed.GetLatest("wf-1"); ok {
		t.Error("GetLatest answered through a closed store, want absent")
	}
}

// TestServeLatestCaptureEndpoint pins the live face's endpoint: a task
// with a record answers 200 with the CapturedRound's JSON wire shape (the
// CLI decodes those field names), a task with none answers 404 — the
// capture-absent shape the caller degrades on — and a missing task
// parameter is a 400, never a lookup.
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

	// The live face stays task-scoped: each round files under its own run
	// id (the per-round face's key), and the newest insert for the task is
	// still the one served whatever run filed it.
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

	resp, err = http.Get(root + "/capture/latest?task=wf-2")
	if err != nil {
		t.Fatalf("GET /capture/latest: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("GET another task = %d, want 404 — the scope is the one task", resp.StatusCode)
	}
}
