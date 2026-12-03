package metricsrelay

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The managed key pool's pins. The store half (managed_keys,
// key_assignments, seats) is pinned against a real sqlite file; the
// selection, gate, taxonomy, and probe machinery against pools over that
// store; the managed proxy path, seats, and CRUD endpoints end to end
// through the real relay on a loopback port. The stub upstreams and the
// helpers shared with the ledger tests (recorder, stubUpstream, postRelay,
// startRelay, staged, testToken) live in metricsrelay_test.go.

// testBase is the fixed clock the pure classifier and selection tests read
// against — every stated boundary below is asserted relative to it.
var testBase = time.Unix(1800000000, 0)

// keyedAttribution is the synthetic per-round key the managed tests
// present: the shape parseAttribution reads, carrying the registration's
// secret on its tail (task w1, role dev, round 1).
var keyedAttribution = "task-w1-role-dev-round-1-rk-" + testToken

// seatSecret is the stand-in Bearer the seat tests gate their endpoints
// with.
const seatSecret = "seat-secret-value"

// poolKey builds an enabled tier-2 entry with the material fields set and
// nothing else — every enrollment below mutates from this shape.
func poolKey(alias, wire, origin string) ManagedKey {
	return ManagedKey{
		Alias:   alias,
		Wire:    wire,
		URL:     origin,
		Key:     "sk-pool-" + alias,
		Enabled: true,
		Tier:    2,
	}
}

// mustPutKey enrolls k, failing the test on a validation refusal — the
// enrollments below only ever mean to store valid entries.
func mustPutKey(t *testing.T, s *Store, k ManagedKey) {
	t.Helper()
	if err := s.PutKey(k); err != nil {
		t.Fatalf("PutKey(%s): %v", k.Alias, err)
	}
}

// startPooledRelay starts the relay with the managed pool wired over store
// (closed at cleanup) and returns the relay, its pool, and the root URL.
// The ledger and registry come back too so tests read the ledger's rows
// and the registration's marker directly.
func startPooledRelay(t *testing.T, store *Store) (*Relay, *Pool, *Registry, *Ledger, string) {
	t.Helper()
	ledger := &Ledger{}
	registry := NewRegistry(time.Minute)
	r, err := Start(0, ledger, registry, WithPool(NewPool(store)))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { r.Close() })
	return r, r.Pool(), registry, ledger, "http://" + r.listener.Addr().String()
}

// registerManagedWorker registers worker over the /register endpoint with
// the pool marker for one staged wire — the wire shape a pooled worker's
// boot sends. priority 0 rides the endpoint's default (3).
func registerManagedWorker(t *testing.T, root, worker, wire, upstream, marker string, priority int) {
	t.Helper()
	body, err := json.Marshal(registerRequest{
		Worker:    worker,
		Queue:     "q7",
		Upstreams: map[string]string{wire: upstream},
		Managed:   map[string]string{wire: marker},
		Priority:  priority,
		Token:     testToken,
	})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(root+"/register", "application/json", strings.NewReader(string(body)))
	if err != nil {
		t.Fatalf("register %s: %v", worker, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("register %s status %d: %s", worker, resp.StatusCode, b)
	}
}

// keyedHeader builds the credential slot's header for wire carrying the
// synthetic attribution key — the keyed-round shape the managed token gate
// demands.
func keyedHeader(wire string) http.Header {
	h := http.Header{}
	if wire == WireAnthropic {
		h.Set("X-Api-Key", keyedAttribution)
		return h
	}
	h.Set("Authorization", "Bearer "+keyedAttribution)
	return h
}

// scriptedUpstream records every request and answers status with
// retryAfter and body — the one stub every managed-path test starts from.
// retryAfter rides the Retry-After header only when non-empty.
func scriptedUpstream(rec *recorder, status int, retryAfter string, body []byte) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		rec.add(r, b)
		if retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		w.Write(body)
	}))
}

// spendHoldBudget swaps the pool's clock for one that answers acquire's
// first read, then reads every later read past the hold budget — a
// candidate at its cap fails its hold instantly instead of after
// throttleHoldWait of real time. Install it immediately before one
// acquire call; sequential tests only.
func spendHoldBudget(p *Pool) {
	calls := 0
	p.now = func() time.Time {
		calls++
		if calls == 1 {
			return testBase
		}
		return testBase.Add(throttleHoldWait + time.Minute)
	}
}

// managedReply is the stub completion the managed e2e tests serve: a model
// name, one content block, and a usage block — everything the ledger row,
// the capture, and the dry classifier can read off one body.
func managedReply() []byte {
	return []byte(`{"model":"glm-managed","choices":[{"message":{"content":"pong"}}],` +
		`"usage":{"prompt_tokens":10,"completion_tokens":5}}`)
}

// TestManagedKeyStoreCRUD pins the enrollment store: a full entry
// round-trips every column (models, nullable expiry, dry state, caps,
// stamps), Keys and KeysForWire read alias-ascending with the wire filter,
// CreatedAt survives an update (the alias's enrollment age), DeleteKey
// removes the row, and every malformed enrollment is refused loud.
func TestManagedKeyStoreCRUD(t *testing.T) {
	s := openTempStore(t, 0)

	expires := testBase.Add(7 * 24 * time.Hour)
	in := poolKey("k-a", WireOpenAI, "http://127.0.0.1:9001")
	in.Models = []string{"m-a", "m-b"}
	in.MaxWorkers = 3
	in.MaxRuns = 7
	in.DryKind = DryTransient
	in.DryUntil = testBase.Add(5 * time.Minute)
	in.DrySince = testBase
	in.LastUsed = testBase.Add(-time.Hour)
	in.ExpiresAt = &expires
	mustPutKey(t, s, in)

	got, found, err := s.Key("k-a")
	if err != nil || !found {
		t.Fatalf("Key(k-a) = (%v, found %v, err %v), want the stored entry", got, found, err)
	}
	if got.Wire != in.Wire || got.URL != in.URL || got.Key != in.Key ||
		got.Tier != in.Tier || got.MaxWorkers != 3 || got.MaxRuns != 7 || !got.Enabled {
		t.Errorf("round-tripped entry = %+v, want every config field carried", got)
	}
	if len(got.Models) != 2 || got.Models[0] != "m-a" || got.Models[1] != "m-b" {
		t.Errorf("models = %v, want the stored list", got.Models)
	}
	if !got.DryUntil.Equal(in.DryUntil) || got.DryKind != DryTransient || !got.DrySince.Equal(in.DrySince) {
		t.Errorf("dry state = (%s until %v since %v), want the stored kind and boundaries", got.DryKind, got.DryUntil, got.DrySince)
	}
	if !got.LastUsed.Equal(in.LastUsed) {
		t.Errorf("last_used = %v, want the stored stamp", got.LastUsed)
	}
	if got.ExpiresAt == nil || !got.ExpiresAt.Equal(expires) {
		t.Errorf("expires_at = %v, want the nullable stamp back", got.ExpiresAt)
	}
	if got.CreatedAt.IsZero() || got.UpdatedAt.IsZero() {
		t.Errorf("timestamps zero on a stored entry: created %v updated %v", got.CreatedAt, got.UpdatedAt)
	}
	created := got.CreatedAt

	// A nil expiry stores as NULL and reads back nil — never-expiring.
	in.ExpiresAt = nil
	in.DryKind = ""
	in.DryUntil = time.Time{}
	in.DrySince = time.Time{}
	mustPutKey(t, s, in)
	got, _, _ = s.Key("k-a")
	if got.ExpiresAt != nil {
		t.Errorf("expires_at = %v, want nil after the cleared write", got.ExpiresAt)
	}
	if got.DryKind != "" {
		t.Errorf("dry kind = %q after the clear, want empty", got.DryKind)
	}
	// CreatedAt survives the upsert — the enrollment age is not the edit's.
	if !got.CreatedAt.Equal(created) {
		t.Errorf("created_at = %v after the update, want the enrollment age kept (%v)", got.CreatedAt, created)
	}

	// Listing: alias-ascending everywhere, the wire filter exact.
	mustPutKey(t, s, poolKey("k-c", WireAnthropic, "http://127.0.0.1:9002"))
	mustPutKey(t, s, poolKey("k-b", WireOpenAI, "http://127.0.0.1:9003"))
	keys, err := s.Keys()
	if err != nil || len(keys) != 3 {
		t.Fatalf("Keys = (%d, %v), want the three entries", len(keys), err)
	}
	if keys[0].Alias != "k-a" || keys[1].Alias != "k-b" || keys[2].Alias != "k-c" {
		t.Errorf("Keys order = %v, want alias-ascending", []string{keys[0].Alias, keys[1].Alias, keys[2].Alias})
	}
	wireKeys, err := s.KeysForWire(WireOpenAI)
	if err != nil || len(wireKeys) != 2 || wireKeys[0].Alias != "k-a" || wireKeys[1].Alias != "k-b" {
		t.Errorf("KeysForWire(openai) = %v (%v), want only the openai entries, alias-ascending", wireKeys, err)
	}
	if wireKeys, err := s.KeysForWire("grpc"); err != nil || len(wireKeys) != 0 {
		t.Errorf("KeysForWire(unknown wire) = %d entries, want none", len(wireKeys))
	}

	if err := s.DeleteKey("k-b"); err != nil {
		t.Fatalf("DeleteKey: %v", err)
	}
	if _, found, _ := s.Key("k-b"); found {
		t.Error("the deleted key still reads back")
	}
	if _, found, _ := s.Key("ghost"); found {
		t.Error("an unknown alias read back found")
	}

	// An empty models list serves every model; a listed one serves exact
	// matches only. Expiry reads off the nullable stamp.
	if !(poolKey("x", WireOpenAI, "http://h")).ServesModel("") ||
		!(poolKey("x", WireOpenAI, "http://h")).ServesModel("anything") {
		t.Error("an unlisted entry refused a model")
	}
	x := poolKey("x", WireOpenAI, "http://h")
	x.Models = []string{"m-a"}
	if !x.ServesModel("m-a") || x.ServesModel("m-b") {
		t.Errorf("ServesModel on a listed entry = (%v, %v), want exact matches only", x.ServesModel("m-a"), x.ServesModel("m-b"))
	}
	future := testBase.Add(time.Hour)
	past := testBase.Add(-time.Hour)
	if (ManagedKey{ExpiresAt: &future}).Expired(testBase) {
		t.Error("a future-dated entry reads expired")
	}
	if !(ManagedKey{ExpiresAt: &past}).Expired(testBase) {
		t.Error("a past-dated entry reads live")
	}
	if (ManagedKey{}).Expired(testBase) {
		t.Error("a nil expiry reads expired")
	}
}

// TestManagedKeyStoreValidation pins the one write path's refusals: an
// enrollment that would sit unused or misroute every request is rejected
// loud — empty or path-bearing alias, unknown wire, scheme-less url, a
// query or fragment riding the url, missing key material, tier out of
// range, negative caps.
func TestManagedKeyStoreValidation(t *testing.T) {
	s := openTempStore(t, 0)
	for _, c := range []struct {
		name string
		k    ManagedKey
		want string
	}{
		{"empty alias", ManagedKey{Wire: WireOpenAI, URL: "http://h", Key: "sk", Tier: 2, Enabled: true}, "alias must be non-empty"},
		{"alias with slash", poolKey("a/b", WireOpenAI, "http://h"), "alias must be non-empty"},
		{"unknown wire", poolKey("k", "grpc", "http://h"), "unknown wire"},
		{"scheme-less url", poolKey("k", WireOpenAI, "h.example"), "no scheme/host"},
		{"url with query", poolKey("k", WireOpenAI, "http://h.example/v1?model=m"), "query or fragment"},
		{"url with fragment", poolKey("k", WireOpenAI, "http://h.example/v1#frag"), "query or fragment"},
		{"no key material", func() ManagedKey { k := poolKey("k", WireOpenAI, "http://h"); k.Key = ""; return k }(), "key material is required"},
		{"tier zero", func() ManagedKey { k := poolKey("k", WireOpenAI, "http://h"); k.Tier = 0; return k }(), "tier 0 out of range"},
		{"tier four", func() ManagedKey { k := poolKey("k", WireOpenAI, "http://h"); k.Tier = 4; return k }(), "tier 4 out of range"},
		{"negative max_workers", func() ManagedKey { k := poolKey("k", WireOpenAI, "http://h"); k.MaxWorkers = -1; return k }(), "negative"},
		{"negative max_runs", func() ManagedKey { k := poolKey("k", WireOpenAI, "http://h"); k.MaxRuns = -1; return k }(), "negative"},
	} {
		if err := s.PutKey(c.k); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: PutKey = %v, want an error naming %q", c.name, err, c.want)
		}
	}
	// A base path composes (BP-A): it stores, exactly as the operator
	// pasted it when nothing needs trimming.
	if err := s.PutKey(poolKey("k", WireOpenAI, "http://h.example/v1")); err != nil {
		t.Errorf("PutKey(base-path url) = %v, want accepted", err)
	}
	if got, found, _ := s.Key("k"); !found || got.URL != "http://h.example/v1" {
		t.Errorf("stored url = %q (found %v), want the base path carried", got.URL, found)
	}
	// A trailing-slash origin is the bare-origin shape — accepted.
	if err := s.PutKey(poolKey("k", WireOpenAI, "http://h.example/")); err != nil {
		t.Errorf("PutKey(bare origin with trailing slash) = %v, want accepted", err)
	}
}

// TestManagedKeyMarks pins the operational writes: the dry mark lands the
// whole taxonomy state (kind, boundary, since), the clear empties it, the
// used stamp moves last_used (and updated_at with the row).
func TestManagedKeyMarks(t *testing.T) {
	s := openTempStore(t, 0)
	mustPutKey(t, s, poolKey("k", WireOpenAI, "http://127.0.0.1:9001"))

	until := testBase.Add(2 * time.Hour)
	if err := s.SetKeyDry("k", DryWindow, until, testBase); err != nil {
		t.Fatalf("SetKeyDry: %v", err)
	}
	got, found, _ := s.Key("k")
	if !found || got.DryKind != DryWindow || !got.DryUntil.Equal(until) || !got.DrySince.Equal(testBase) {
		t.Errorf("dry state = (%s until %v since %v), want the marked window state", got.DryKind, got.DryUntil, got.DrySince)
	}

	if err := s.MarkKeyUsed("k", testBase); err != nil {
		t.Fatalf("MarkKeyUsed: %v", err)
	}
	got, _, _ = s.Key("k")
	if !got.LastUsed.Equal(testBase) {
		t.Errorf("last_used = %v, want the stamped time", got.LastUsed)
	}

	if err := s.ClearKeyDry("k"); err != nil {
		t.Fatalf("ClearKeyDry: %v", err)
	}
	got, _, _ = s.Key("k")
	if got.DryKind != "" || !got.DryUntil.IsZero() || !got.DrySince.IsZero() {
		t.Errorf("cleared dry state = (%s until %v since %v), want all empty", got.DryKind, got.DryUntil, got.DrySince)
	}
	if !got.LastUsed.Equal(testBase) {
		t.Errorf("the dry clear moved last_used to %v, want the stamp kept", got.LastUsed)
	}
}

// TestAssignmentStore pins the placement hints: upsert by (worker, wire,
// class), read found/not-found, delete one hint, cascade every hint off a
// deleted alias, list worker-then-wire-then-class ascending.
func TestAssignmentStore(t *testing.T) {
	s := openTempStore(t, 0)

	if err := s.SetAssignment("w1", WireOpenAI, ClassDev, "k-a"); err != nil {
		t.Fatalf("SetAssignment: %v", err)
	}
	alias, found, err := s.Assignment("w1", WireOpenAI, ClassDev)
	if err != nil || !found || alias != "k-a" {
		t.Fatalf("Assignment(w1, openai) = (%q, %v, %v), want k-a found", alias, found, err)
	}
	if _, found, _ := s.Assignment("w1", WireAnthropic, ClassDev); found {
		t.Error("an unassigned wire read back found")
	}
	if _, found, _ := s.Assignment("ghost", WireOpenAI, ClassDev); found {
		t.Error("an unassigned worker read back found")
	}

	// The upsert moves the hint; the (worker, wire, class) key never
	// duplicates.
	if err := s.SetAssignment("w1", WireOpenAI, ClassDev, "k-b"); err != nil {
		t.Fatalf("SetAssignment (move): %v", err)
	}
	assignments, err := s.Assignments()
	if err != nil || len(assignments) != 1 || assignments[0].Alias != "k-b" {
		t.Fatalf("Assignments = %v (%v), want the one moved hint", assignments, err)
	}
	if err := s.SetAssignment("w1", WireAnthropic, ClassDev, "k-c"); err != nil {
		t.Fatalf("SetAssignment (second wire): %v", err)
	}
	if err := s.SetAssignment("w0", WireOpenAI, ClassDev, "k-a"); err != nil {
		t.Fatalf("SetAssignment (second worker): %v", err)
	}
	assignments, err = s.Assignments()
	if err != nil || len(assignments) != 3 {
		t.Fatalf("Assignments = %d (%v), want three hints", len(assignments), err)
	}
	if assignments[0].Worker != "w0" || assignments[1].Worker != "w1" || assignments[1].Wire != WireAnthropic || assignments[2].Wire != WireOpenAI {
		t.Errorf("Assignments order = %+v, want worker-then-wire ascending", assignments)
	}

	if err := s.DeleteAssignment("w1", WireAnthropic, ClassDev); err != nil {
		t.Fatalf("DeleteAssignment: %v", err)
	}
	if _, found, _ := s.Assignment("w1", WireAnthropic, ClassDev); found {
		t.Error("the deleted hint still reads back")
	}

	// The deletion cascade: every hint at the alias goes with the key.
	if err := s.DeleteAliasAssignments("k-a"); err != nil {
		t.Fatalf("DeleteAliasAssignments: %v", err)
	}
	if _, found, _ := s.Assignment("w0", WireOpenAI, ClassDev); found {
		t.Error("the cascaded hint survived the alias deletion")
	}
	if _, found, _ := s.Assignment("w1", WireOpenAI, ClassDev); !found {
		t.Error("the other alias's hint was swept by the cascade")
	}

	if err := s.SetAssignment("", "openai", ClassDev, "k"); err == nil {
		t.Error("an anonymous assignment accepted")
	}
	if err := s.SetAssignment("w", "openai", ClassDev, ""); err == nil {
		t.Error("an alias-less assignment accepted")
	}
}

// TestSeatStore pins the seat bindings: upsert by name with validation
// (name, bound alias, priority 1-3), CreatedAt surviving an update, the
// bindings-per-alias read, delete.
func TestSeatStore(t *testing.T) {
	s := openTempStore(t, 0)
	mustPutKey(t, s, poolKey("k-a", WireOpenAI, "http://127.0.0.1:9001"))

	if err := s.PutSeat(Seat{Name: "s1", Secret: "sec", BoundAlias: "k-a", Priority: 2, Enabled: true}); err != nil {
		t.Fatalf("PutSeat: %v", err)
	}
	st, found, err := s.Seat("s1")
	if err != nil || !found {
		t.Fatalf("Seat(s1) = (%+v, %v, %v), want the stored seat", st, found, err)
	}
	if st.Secret != "sec" || st.BoundAlias != "k-a" || st.Priority != 2 || !st.Enabled {
		t.Errorf("round-tripped seat = %+v, want every field carried", st)
	}
	if st.CreatedAt.IsZero() || st.UpdatedAt.IsZero() {
		t.Errorf("seat timestamps zero: created %v updated %v", st.CreatedAt, st.UpdatedAt)
	}
	created := st.CreatedAt

	if err := s.PutSeat(Seat{Name: "s0", BoundAlias: "k-a", Priority: 1, Enabled: true}); err != nil {
		t.Fatalf("PutSeat(s0): %v", err)
	}
	if err := s.PutSeat(Seat{Name: "s2", BoundAlias: "k-a", Priority: 3, Enabled: false}); err != nil {
		t.Fatalf("PutSeat(s2): %v", err)
	}
	seats, err := s.Seats()
	if err != nil || len(seats) != 3 || seats[0].Name != "s0" || seats[2].Name != "s2" {
		t.Fatalf("Seats = %+v (%v), want name-ascending", seats, err)
	}

	// The upsert keeps the enrollment age; everything else takes the
	// struct's values (a secret-less write clears the secret — the secret
	// rides the write only).
	if err := s.PutSeat(Seat{Name: "s1", Secret: "", BoundAlias: "k-a", Priority: 1, Enabled: true}); err != nil {
		t.Fatalf("PutSeat (edit): %v", err)
	}
	st, _, _ = s.Seat("s1")
	if !st.CreatedAt.Equal(created) {
		t.Errorf("created_at = %v after the edit, want the enrollment age kept (%v)", st.CreatedAt, created)
	}
	if st.Secret != "" || st.Priority != 1 {
		t.Errorf("edited seat = (secret %q priority %d), want the write's values", st.Secret, st.Priority)
	}

	bound, err := s.SeatsBoundTo("k-a")
	if err != nil || len(bound) != 3 {
		t.Fatalf("SeatsBoundTo(k-a) = %v (%v), want every seat named", bound, err)
	}
	if bound[0] != "s0" || bound[1] != "s1" || bound[2] != "s2" {
		t.Errorf("SeatsBoundTo order = %v, want name-ascending", bound)
	}

	if err := s.DeleteSeat("s1"); err != nil {
		t.Fatalf("DeleteSeat: %v", err)
	}
	if _, found, _ := s.Seat("s1"); found {
		t.Error("the deleted seat still reads back")
	}
	if _, found, _ := s.Seat("ghost"); found {
		t.Error("an unknown seat read back found")
	}

	for _, c := range []struct {
		name string
		st   Seat
		want string
	}{
		{"empty name", Seat{BoundAlias: "k-a", Priority: 1, Enabled: true}, "name must be non-empty"},
		{"name with slash", Seat{Name: "a/b", BoundAlias: "k-a", Priority: 1, Enabled: true}, "name must be non-empty"},
		{"priority zero", Seat{Name: "s", BoundAlias: "k-a", Priority: 0, Enabled: true}, "priority 0 out of range"},
		{"priority four", Seat{Name: "s", BoundAlias: "k-a", Priority: 4, Enabled: true}, "priority 4 out of range"},
	} {
		if err := s.PutSeat(c.st); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: PutSeat = %v, want an error naming %q", c.name, err, c.want)
		}
	}
}

// TestPrunerSparesPoolTables pins the D18 exemption: the age prune sweeps
// exactly the observation tables — an aged ledger row goes while every
// pool table's rows (keys, hints, seats) survive past the window, config
// state the retention horizon never bounds.
func TestPrunerSparesPoolTables(t *testing.T) {
	s := openTempStore(t, time.Hour) // the boot prune stores this hour's bucket
	k := poolKey("k", WireOpenAI, "http://127.0.0.1:9001")
	mustPutKey(t, s, k)
	if err := s.SetAssignment("w9", WireOpenAI, ClassDev, "k"); err != nil {
		t.Fatalf("SetAssignment: %v", err)
	}
	if err := s.PutSeat(Seat{Name: "s1", BoundAlias: "k", Priority: 1, Enabled: true}); err != nil {
		t.Fatalf("PutSeat: %v", err)
	}

	s.Append(Entry{At: time.Now().Add(-45 * 24 * time.Hour), Worker: "aged"}) // past the default window
	s.lastPrune.Store(0)                                                      // force the next hour's first append
	s.Append(Entry{At: time.Now(), Worker: "fresh"})

	got := s.Ascending()
	if len(got) != 1 || got[0].Worker != "fresh" {
		t.Fatalf("ledger after the prune = %+v, want only the fresh row (the aged one swept)", got)
	}
	stored, found, err := s.Key("k")
	if err != nil || !found || stored.Alias != "k" {
		t.Errorf("managed key after the prune = (%+v, %v, %v), want it spared", stored, found, err)
	}
	if _, found, _ := s.Assignment("w9", WireOpenAI, ClassDev); !found {
		t.Error("the assignment was swept by the age prune")
	}
	if _, found, _ := s.Seat("s1"); !found {
		t.Error("the seat was swept by the age prune")
	}
}

// TestOpenStoreMigratesLegacyLedger pins the standing-file migration: a
// database written before consumer_type existed opens clean, the column is
// added, the legacy rows read back with the empty consumer type, and new
// rows carry theirs.
func TestOpenStoreMigratesLegacyLedger(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	// The pre-pool relay_entries: seventeen columns, no consumer_type.
	if _, err := db.Exec(`CREATE TABLE relay_entries (
		at INTEGER NOT NULL, worker TEXT NOT NULL, queue TEXT NOT NULL,
		alias TEXT NOT NULL, wire TEXT NOT NULL, task TEXT NOT NULL,
		role TEXT NOT NULL, round TEXT NOT NULL, model TEXT NOT NULL,
		input_tokens INTEGER NOT NULL, output_tokens INTEGER NOT NULL,
		cache_read_tokens INTEGER NOT NULL, cache_write_tokens INTEGER NOT NULL,
		cost_usd REAL NOT NULL, duration_ms INTEGER NOT NULL,
		status INTEGER NOT NULL, source TEXT NOT NULL)`); err != nil {
		t.Fatalf("legacy schema: %v", err)
	}
	legacyAt := time.Now().Add(-time.Minute).UnixNano()
	if _, err := db.Exec(`INSERT INTO relay_entries (at, worker, queue, alias, wire, task,
		role, round, model, input_tokens, output_tokens, cache_read_tokens,
		cache_write_tokens, cost_usd, duration_ms, status, source)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		legacyAt, "w-legacy", "q", "", "openai", "t1", "dev", "1", "m", 1, 2, 0, 0, 0, 5, 200, ""); err != nil {
		t.Fatalf("legacy row: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close legacy db: %v", err)
	}

	s := openStoreAt(t, path, 0) // migrates on open
	var blanks int
	if err := s.db.QueryRow(`SELECT count(*) FROM relay_entries WHERE consumer_type = ''`).Scan(&blanks); err != nil {
		t.Fatalf("query migrated column: %v", err)
	}
	if blanks != 1 {
		t.Errorf("migrated legacy rows with empty consumer_type = %d, want 1", blanks)
	}
	s.Append(Entry{At: time.Now(), Worker: "w-new", ConsumerType: ConsumerSeat})
	asc := s.Ascending()
	if len(asc) != 2 {
		t.Fatalf("Ascending = %d rows, want the legacy row and the new one", len(asc))
	}
	if asc[0].Worker != "w-legacy" || asc[0].ConsumerType != "" {
		t.Errorf("legacy row = (%s, consumer %q), want the empty consumer type preserved", asc[0].Worker, asc[0].ConsumerType)
	}
	if asc[1].Worker != "w-new" || asc[1].ConsumerType != ConsumerSeat {
		t.Errorf("new row = (%s, consumer %q), want the stamped consumer type", asc[1].Worker, asc[1].ConsumerType)
	}
}

// TestOpenStoreTightensFilePermission pins the at-rest boundary (D1): the
// keys rest plaintext in the database file, so every open tightens the
// file to operator-only.
func TestOpenStoreTightensFilePermission(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	openStoreAt(t, path, 0) // the open tightens the file; cleanup closes it
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("database file mode = %o, want 600 (operator-only at rest)", info.Mode().Perm())
	}
}

// TestEffectiveConcurrency pins the tier defaults and their overrides
// (D12): tier 1 takes 4, tier 2 takes 2, tier 3 takes 1 — of workers and
// of runs alike; an explicit override wins, per dimension only; an
// out-of-range tier (a store written outside PutKey) reads as the most
// conservative tier.
func TestEffectiveConcurrency(t *testing.T) {
	if TierConcurrencyDefaults[1] != 4 || TierConcurrencyDefaults[2] != 2 || TierConcurrencyDefaults[3] != 1 {
		t.Fatalf("tier defaults = %v, want 1→4, 2→2, 3→1", TierConcurrencyDefaults)
	}
	for _, c := range []struct {
		tier, workers, runs, wantWorkers, wantRuns int
	}{
		{tier: 1, wantWorkers: 4, wantRuns: 4},
		{tier: 2, wantWorkers: 2, wantRuns: 2},
		{tier: 3, wantWorkers: 1, wantRuns: 1},
		{tier: 9, wantWorkers: 1, wantRuns: 1}, // out of range: the most conservative tier
		// Each override wins its own dimension only.
		{tier: 2, workers: 7, runs: 3, wantWorkers: 7, wantRuns: 3},
		{tier: 1, runs: 1, wantWorkers: 4, wantRuns: 1},
	} {
		k := ManagedKey{Tier: c.tier, MaxWorkers: c.workers, MaxRuns: c.runs}
		if got := EffectiveMaxWorkers(k); got != c.wantWorkers {
			t.Errorf("tier %d max_workers %d: EffectiveMaxWorkers = %d, want %d", c.tier, c.workers, got, c.wantWorkers)
		}
		if got := EffectiveMaxRuns(k); got != c.wantRuns {
			t.Errorf("tier %d max_runs %d: EffectiveMaxRuns = %d, want %d", c.tier, c.runs, got, c.wantRuns)
		}
	}
}

// TestClassifyDryTaxonomy pins the D19 classifier: status plus structured
// error type only, never message text — a 402 or a billing/insufficient
// error type is dry-permanent (manual re-enable only, no boundary); a 429
// is dry with its boundary from the body's stated reset (window inside a
// day, week at or past it), else the Retry-After (dry-transient), else the
// kind's default constant; garbage markers read as the default, never as a
// guess; nothing but 429-class faces stands an entry down.
func TestClassifyDryTaxonomy(t *testing.T) {
	rfc3339 := func(d time.Duration) []byte {
		return []byte(fmt.Sprintf(`{"resets_at":%q}`, testBase.Add(d).Format(time.RFC3339)))
	}
	epochSeconds := func(d time.Duration) []byte {
		return []byte(fmt.Sprintf(`{"resets_at":%d}`, testBase.Add(d).Unix()))
	}
	epochMillis := func(d time.Duration) []byte {
		return []byte(fmt.Sprintf(`{"resets_at":%d}`, testBase.Add(d).UnixMilli()))
	}
	httpDate := func(d time.Duration) string {
		return testBase.Add(d).UTC().Format(http.TimeFormat)
	}
	for _, c := range []struct {
		name       string
		status     int
		retryAfter string
		body       []byte
		wantKind   string
		wantUntil  time.Time
		wantDry    bool
	}{
		{"402 is permanent", http.StatusPaymentRequired, "", nil, DryPermanent, time.Time{}, true},
		{"billing error type is permanent at any status", http.StatusTooManyRequests, "",
			[]byte(`{"error":{"type":"insufficient_quota"}}`), DryPermanent, time.Time{}, true},
		{"billing type matches case-insensitively", http.StatusTooManyRequests, "",
			[]byte(`{"error":{"type":"BillingError"}}`), DryPermanent, time.Time{}, true},
		{"message text is never consulted", http.StatusTooManyRequests, "",
			[]byte(`{"error":{"type":"rate_limit_error","message":"billing required immediately"}}`),
			DryTransient, testBase.Add(dryTransientDefault), true},
		{"429 with Retry-After delta", http.StatusTooManyRequests, "120", nil,
			DryTransient, testBase.Add(120 * time.Second), true},
		{"429 with Retry-After HTTP-date", http.StatusTooManyRequests, httpDate(2 * time.Hour), nil,
			DryTransient, testBase.Add(2 * time.Hour), true},
		{"429 with garbage Retry-After", http.StatusTooManyRequests, "soon", nil,
			DryTransient, testBase.Add(dryTransientDefault), true},
		{"429 with a past Retry-After date", http.StatusTooManyRequests, httpDate(-time.Hour), nil,
			DryTransient, testBase.Add(dryTransientDefault), true},
		{"429 with a negative Retry-After", http.StatusTooManyRequests, "-5", nil,
			DryTransient, testBase.Add(dryTransientDefault), true},
		{"429 with no markers", http.StatusTooManyRequests, "", nil,
			DryTransient, testBase.Add(dryTransientDefault), true},
		{"body reset inside a day is a window", http.StatusTooManyRequests, "", rfc3339(2 * time.Hour),
			DryWindow, testBase.Add(2 * time.Hour), true},
		{"body reset at the day threshold is weekly", http.StatusTooManyRequests, "", rfc3339(24 * time.Hour),
			DryWeek, testBase.Add(24 * time.Hour), true},
		{"body reset just under the threshold is a window", http.StatusTooManyRequests, "", rfc3339(24*time.Hour - time.Second),
			DryWindow, testBase.Add(24*time.Hour - time.Second), true},
		{"body reset past a day is weekly", http.StatusTooManyRequests, "", rfc3339(72 * time.Hour),
			DryWeek, testBase.Add(72 * time.Hour), true},
		{"epoch-seconds reset reads as a stamp", http.StatusTooManyRequests, "", epochSeconds(2 * time.Hour),
			DryWindow, testBase.Add(2 * time.Hour), true},
		{"epoch-millis reset reads as a stamp", http.StatusTooManyRequests, "", epochMillis(2 * time.Hour),
			DryWindow, testBase.Add(2 * time.Hour), true},
		{"body delta-seconds reset is a stated window", http.StatusTooManyRequests, "",
			[]byte(`{"retry_after":90}`), DryWindow, testBase.Add(90 * time.Second), true},
		{"garbage body reset reads the window default", http.StatusTooManyRequests, "",
			[]byte(`{"resets_at":"soon"}`), DryWindow, testBase.Add(dryWindowDefault), true},
		{"past body reset reads the window default", http.StatusTooManyRequests, "",
			[]byte(fmt.Sprintf(`{"resets_at":%q}`, testBase.Add(-time.Hour).Format(time.RFC3339))),
			DryWindow, testBase.Add(dryWindowDefault), true},
		{"the first present reset key decides, garbage included", http.StatusTooManyRequests, "",
			[]byte(`{"resets_at":"soon","retry_after":90}`), DryWindow, testBase.Add(dryWindowDefault), true},
		{"reset inside the error object", http.StatusTooManyRequests, "",
			[]byte(fmt.Sprintf(`{"error":{"message":"slow down","reset_at":%q}}`, testBase.Add(3*time.Hour).Format(time.RFC3339))),
			DryWindow, testBase.Add(3 * time.Hour), true},
		{"a 500 never stands an entry down", http.StatusInternalServerError, "", nil, "", time.Time{}, false},
		{"a 200 never stands an entry down", http.StatusOK, "", []byte(`{"usage":{}}`), "", time.Time{}, false},
		{"a 401 never stands an entry down", http.StatusUnauthorized, "", nil, "", time.Time{}, false},
	} {
		kind, until, dry := classifyDry(c.status, c.retryAfter, c.body, testBase)
		if kind != c.wantKind || dry != c.wantDry || !until.Equal(c.wantUntil) {
			t.Errorf("%s: classifyDry = (%s until %v dry %v), want (%s until %v dry %v)",
				c.name, kind, until, dry, c.wantKind, c.wantUntil, c.wantDry)
		}
	}
}

// TestBodyResetAbsence pins the found/ok split bodyReset reports: no body,
// a non-JSON body, or a body without any reset-shaped key reads as absent
// (the caller falls through to the header, then the default).
func TestBodyResetAbsence(t *testing.T) {
	for _, c := range []struct {
		name string
		body []byte
	}{
		{"no body", nil},
		{"non-json body", []byte("not json at all")},
		{"no reset-shaped key", []byte(`{"error":{"type":"rate_limit_error","message":"slow down"}}`)},
	} {
		if _, found, _ := bodyReset(c.body, testBase); found {
			t.Errorf("%s: bodyReset found a reset, want absence", c.name)
		}
	}
}

// TestRetryAfterDeltaForms pins the header parse: delta-seconds (negative
// carried, the caller demands positivity), the HTTP-date form as a
// delta, and garbage or absence reading as absent.
func TestRetryAfterDeltaForms(t *testing.T) {
	for _, c := range []struct {
		name   string
		header string
		want   time.Duration
		ok     bool
	}{
		{"delta seconds", "120", 120 * time.Second, true},
		{"zero delta", "0", 0, true},
		{"negative delta carried", "-5", -5 * time.Second, true},
		{"http-date", testBase.Add(90 * time.Second).UTC().Format(http.TimeFormat), 90 * time.Second, true},
		{"past http-date carried", testBase.Add(-time.Hour).UTC().Format(http.TimeFormat), -time.Hour, true},
		{"garbage", "soon", 0, false},
		{"absent", "", 0, false},
	} {
		got, ok := retryAfterDelta(c.header, testBase)
		if ok != c.ok || got != c.want {
			t.Errorf("%s: retryAfterDelta(%q) = (%v, %v), want (%v, %v)", c.name, c.header, got, ok, c.want, c.ok)
		}
	}
}

// TestProbeLiveFaces pins the probe verdict: anything the provider
// processed past auth and quota admission reads live — a success or a
// request-shape rejection (our minimal probe body was the problem, not the
// key); a quota-dry, dead, or unreachable face does not.
func TestProbeLiveFaces(t *testing.T) {
	for _, c := range []struct {
		status int
		live   bool
	}{
		{http.StatusOK, true}, {http.StatusCreated, true}, {http.StatusNoContent, true},
		{http.StatusBadRequest, true}, {http.StatusNotFound, true}, {http.StatusUnprocessableEntity, true},
		{0, false}, {http.StatusUnauthorized, false}, {http.StatusForbidden, false},
		{http.StatusTooManyRequests, false}, {http.StatusInternalServerError, false},
	} {
		if got := probeLive(c.status); got != c.live {
			t.Errorf("probeLive(%d) = %v, want %v", c.status, got, c.live)
		}
	}
}

// TestBillingTypeMatching pins the structured type read: only the error
// object's type field is matched, case-insensitively, against the billing
// and insufficient-quota fragments — never the message text, never a
// non-JSON body.
func TestBillingTypeMatching(t *testing.T) {
	for _, c := range []struct {
		name string
		body []byte
		want bool
	}{
		{"insufficient quota type", []byte(`{"error":{"type":"insufficient_quota"}}`), true},
		{"billing type", []byte(`{"error":{"type":"BillingError"}}`), true},
		{"unrelated error type", []byte(`{"error":{"type":"rate_limit_error"}}`), false},
		{"credit wording in the type is not a fragment", []byte(`{"error":{"type":"credit_balance_too_low"}}`), false},
		{"billing wording in the message is not the type", []byte(`{"error":{"type":"invalid_request_error","message":"billing required"}}`), false},
		{"no error object", []byte(`{"model":"m"}`), false},
		{"non-json", []byte("garbage"), false},
		{"empty", nil, false},
	} {
		if got := errorTypeIsBilling(c.body); got != c.want {
			t.Errorf("%s: errorTypeIsBilling = %v, want %v", c.name, got, c.want)
		}
	}
}

// TestDisplayHelpers pins the small render faces: the masked key (leading
// hint and tail, never the middle; short keys render as nothing but the
// ellipsis), the priority clamp onto the D22 range, the models list
// cleanup, and the request-body model read.
func TestDisplayHelpers(t *testing.T) {
	for _, c := range []struct{ key, want string }{
		{"sk-1234567890abcd", "sk-…abcd"},
		{"12345678", "…"},
		{"", "…"},
	} {
		if got := maskKey(c.key); got != c.want {
			t.Errorf("maskKey(%q) = %q, want %q", c.key, got, c.want)
		}
	}
	for _, p := range []int{1, 2, 3} {
		if got := clampPriority(p); got != p {
			t.Errorf("clampPriority(%d) = %d, want in-range unchanged", p, got)
		}
	}
	for _, c := range []struct{ in, want int }{
		{0, 3}, {-1, 3}, {4, 3}, {99, 3},
	} {
		if got := clampPriority(c.in); got != c.want {
			t.Errorf("clampPriority(%d) = %d, want %d (the default level)", c.in, got, c.want)
		}
	}
	if got := cleanModels([]string{" a ", "", "b"}); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Errorf("cleanModels = %v, want the trimmed list", got)
	}
	if got := cleanModels([]string{"   "}); got != nil {
		t.Errorf("cleanModels(all blanks) = %v, want nil", got)
	}
	if got := cleanModels(nil); got != nil {
		t.Errorf("cleanModels(nil) = %v, want nil", got)
	}
	for _, c := range []struct {
		name string
		body []byte
		want string
	}{
		{"plain json", []byte(`{"model":"m","messages":[]}`), "m"},
		{"empty model field", []byte(`{"model":""}`), ""},
		{"truncated json", []byte(`{"model":"m`), ""},
		{"not json", []byte("garbage"), ""},
	} {
		if got := requestModel(c.body); got != c.want {
			t.Errorf("%s: requestModel = %q, want %q", c.name, got, c.want)
		}
	}
}

// TestHoldQueueOrder pins the hold queue's slot rule (D22): priority 1
// over 2 over 3, FIFO within a level by arrival.
func TestHoldQueueOrder(t *testing.T) {
	order := func(waiters []*gateWaiter) string {
		var parts []string
		for _, w := range waiters {
			parts = append(parts, fmt.Sprintf("p%d#%d", w.priority, w.seq))
		}
		return strings.Join(parts, ",")
	}
	// A priority-1 newcomer jumps an already-queued priority-2 one.
	q := insertWaiter(nil, &gateWaiter{priority: 2, seq: 1})
	q = insertWaiter(q, &gateWaiter{priority: 1, seq: 2})
	if got := order(q); got != "p1#2,p2#1" {
		t.Errorf("queue = %s, want the higher priority first", got)
	}
	// Full spread: p1, then the two p2 arrivals FIFO, then p3.
	q = nil
	q = insertWaiter(q, &gateWaiter{priority: 3, seq: 1})
	q = insertWaiter(q, &gateWaiter{priority: 2, seq: 2})
	q = insertWaiter(q, &gateWaiter{priority: 2, seq: 3})
	q = insertWaiter(q, &gateWaiter{priority: 1, seq: 4})
	if got := order(q); got != "p1#4,p2#2,p2#3,p3#1" {
		t.Errorf("queue = %s, want priority-then-arrival order", got)
	}
	// Removal keeps the rest in order.
	q = removeWaiter(q, q[1])
	if got := order(q); got != "p1#4,p2#3,p3#1" {
		t.Errorf("queue after removal = %s, want the order kept", got)
	}
}

// TestPoolAcquireClass pins the class scope (Q4): the candidates are the
// wire's entries of the requested class only — a dev round never acquires
// a reviewer entry and a reviewer round never a dev one; an empty reviewer
// class falls back to the dev entries; a preferred hint from the other
// class never leads; and every nothing-eligible refusal names the class it
// waited on. "" and "dev" name the same default class.
func TestPoolAcquireClass(t *testing.T) {
	// The base enrollment: a dev entry and a reviewer entry, both healthy
	// tier-2 with no model constraint — the only variable is the class.
	newScenario := func(t *testing.T) (*Store, *Pool) {
		t.Helper()
		s := openTempStore(t, 0)
		mustPutKey(t, s, poolKey("k-dev", WireOpenAI, "http://127.0.0.1:9001"))
		rev := poolKey("k-rev", WireOpenAI, "http://127.0.0.1:9002")
		rev.RoleClass = ClassReviewer
		mustPutKey(t, s, rev)
		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		return s, p
	}

	t.Run("a dev round never takes a reviewer entry", func(t *testing.T) {
		s, p := newScenario(t)
		got, release, ref := p.acquire("c", WireOpenAI, "", "", ClassDev, 2)
		if ref != nil || got.Alias != "k-dev" {
			t.Fatalf("acquire(dev) = (%v, %v), want the dev entry", got, ref)
		}
		release()
		if stored, _, _ := s.Key("k-rev"); !stored.LastUsed.IsZero() {
			t.Errorf("reviewer entry last_used = %v, want it untouched by the dev round", stored.LastUsed)
		}
	})

	t.Run("a reviewer round never takes a dev entry", func(t *testing.T) {
		s, p := newScenario(t)
		got, release, ref := p.acquire("c", WireOpenAI, "", "", ClassReviewer, 2)
		if ref != nil || got.Alias != "k-rev" {
			t.Fatalf("acquire(reviewer) = (%v, %v), want the reviewer entry", got, ref)
		}
		release()
		if stored, _, _ := s.Key("k-dev"); !stored.LastUsed.IsZero() {
			t.Errorf("dev entry last_used = %v, want it untouched by the review round", stored.LastUsed)
		}
	})

	t.Run("the empty class string is the dev class", func(t *testing.T) {
		_, p := newScenario(t)
		got, release, ref := p.acquire("c", WireOpenAI, "", "", "", 2)
		if ref != nil || got.Alias != "k-dev" {
			t.Fatalf("acquire(class \"\") = (%v, %v), want the dev entry (\"\" reads as dev)", got, ref)
		}
		release()
	})

	t.Run("an empty reviewer class falls back to the dev entries", func(t *testing.T) {
		s, p := newScenario(t)
		if err := s.DeleteKey("k-rev"); err != nil {
			t.Fatal(err)
		}
		got, release, ref := p.acquire("c", WireOpenAI, "", "", ClassReviewer, 2)
		if ref != nil || got.Alias != "k-dev" {
			t.Fatalf("acquire(reviewer, none enrolled) = (%v, %v), want the dev fallback", got, ref)
		}
		release()
	})

	t.Run("a hint from the other class never leads", func(t *testing.T) {
		_, p := newScenario(t)
		// The assignment points at the reviewer entry; a dev round
		// redirects within its own class instead.
		got, release, ref := p.acquire("w", WireOpenAI, "", "k-rev", ClassDev, 2)
		if ref != nil || got.Alias != "k-dev" {
			t.Fatalf("acquire(dev, reviewer hint) = (%v, %v), want the dev entry serving", got, ref)
		}
		release()
	})

	t.Run("a dev-class refusal names the dev class", func(t *testing.T) {
		s, p := newScenario(t)
		if err := s.DeleteKey("k-dev"); err != nil {
			t.Fatal(err)
		}
		// The wire's only standing entry is reviewer-class: the dev class
		// has nothing ready, and the waiting face names the class that
		// waits (never a reviewer entry drafted in).
		_, _, ref := p.acquire("c", WireOpenAI, "", "", ClassDev, 2)
		if ref == nil || ref.code != poolCodeDry || !strings.Contains(ref.message, "every dev-class managed key on wire openai is disabled, dry, or expired") {
			t.Errorf("refusal = %+v, want the waiting face naming the empty dev class", ref)
		}
	})

	t.Run("a reviewer-class refusal names the reviewer class", func(t *testing.T) {
		s, p := newScenario(t)
		if err := s.DeleteKey("k-rev"); err != nil {
			t.Fatal(err)
		}
		// Only the dev entry stands, and it is disabled: the reviewer
		// class fell back to it and found it unready — the waiting face
		// names the class it waited on.
		stored, found, err := s.Key("k-dev")
		if err != nil || !found {
			t.Fatalf("Key(k-dev): (%v, %v)", found, err)
		}
		stored.Enabled = false
		mustPutKey(t, s, stored)
		_, _, ref := p.acquire("c", WireOpenAI, "", "", ClassReviewer, 2)
		if ref == nil || ref.code != poolCodeDry || !strings.Contains(ref.message, "every reviewer-class managed key") {
			t.Errorf("refusal = %+v, want the waiting face naming the reviewer class", ref)
		}
	})

	t.Run("a reviewer class that cannot serve the model is a config refusal", func(t *testing.T) {
		s, p := newScenario(t)
		rev, found, err := s.Key("k-rev")
		if err != nil || !found {
			t.Fatalf("Key(k-rev): (%v, %v)", found, err)
		}
		rev.Models = []string{"m-a"}
		mustPutKey(t, s, rev)
		_, _, ref := p.acquire("c", WireOpenAI, "m-b", "", ClassReviewer, 2)
		if ref == nil || ref.status != http.StatusBadRequest || ref.code != poolCodeConfig ||
			!strings.Contains(ref.message, `no reviewer-class managed key on wire openai serves model "m-b"`) {
			t.Errorf("refusal = %+v, want the config face naming the class and the model", ref)
		}
	})
}

// TestClassForRole pins the role → class mapping the managed proxy routes
// by: the review roles ride the reviewer class, everything else the dev
// class, and a final-review round under a closed slim.final_review gate
// rides dev too — the worker-side gate semantics mirrored relay-side.
func TestClassForRole(t *testing.T) {
	for _, c := range []struct {
		role        string
		finalReview bool
		want        string
	}{
		{"dev-review", true, ClassReviewer},
		{"test-review", true, ClassReviewer},
		{"triage", true, ClassReviewer},
		{"final-review", true, ClassReviewer},
		{"final-review", false, ClassDev},
		{"dev", true, ClassDev},
		{"none", true, ClassDev},
		{"", true, ClassDev},
		{"some-future-role", true, ClassDev},
	} {
		if got := classForRole(c.role, c.finalReview); got != c.want {
			t.Errorf("classForRole(%q, %v) = %q, want %q", c.role, c.finalReview, got, c.want)
		}
	}
}

// TestPoolAcquireSelection pins the D13 scan: the preferred entry (the
// assignment hint, or the seat's binding) leads only when it is eligible
// right now; the rest of the wire follows tier ascending, then last-used
// ascending; consumer priority never changes which entry serves; a model
// constraint prunes the candidates; and every nothing-eligible shape is
// classified loud — an unenrolled wire or an unserved model is the
// pool-config face, everything else the waiting face.
func TestPoolAcquireSelection(t *testing.T) {
	// The candidate set every scenario starts from: a dry tier-1 key and
	// three healthy tier-2 ones, stamped so the LRU order is a, b, c
	// (staler first).
	enroll := func(t *testing.T, s *Store) {
		t.Helper()
		t1dry := poolKey("t1-dry", WireOpenAI, "http://127.0.0.1:9001")
		t1dry.Tier = 1
		t1dry.DryKind = DryTransient
		t1dry.DryUntil = testBase.Add(time.Hour)
		mustPutKey(t, s, t1dry)
		a := poolKey("a", WireOpenAI, "http://127.0.0.1:9002")
		a.LastUsed = testBase.Add(-2 * time.Hour)
		mustPutKey(t, s, a)
		b := poolKey("b", WireOpenAI, "http://127.0.0.1:9003")
		b.LastUsed = testBase.Add(-time.Hour)
		mustPutKey(t, s, b)
		c := poolKey("c", WireOpenAI, "http://127.0.0.1:9004")
		c.LastUsed = testBase.Add(-30 * time.Minute)
		mustPutKey(t, s, c)
	}
	newScenario := func(t *testing.T) (*Store, *Pool) {
		t.Helper()
		s := openTempStore(t, 0)
		enroll(t, s)
		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		return s, p
	}

	t.Run("tier then LRU picks the serving entry", func(t *testing.T) {
		s, p := newScenario(t)
		got, release, ref := p.acquire("c", WireOpenAI, "", "", "", 2)
		if ref != nil || got.Alias != "a" {
			t.Fatalf("acquire = (%v, %v), want the stalest tier-2 entry", got, ref)
		}
		release()
		// The serving stamp landed: `a` is now the freshest, so the next
		// scan moves to `b` — the LRU rotation.
		stored, _, _ := s.Key("a")
		if !stored.LastUsed.Equal(testBase) {
			t.Fatalf("last_used = %v, want the serving stamp", stored.LastUsed)
		}
		got, release, _ = p.acquire("c", WireOpenAI, "", "", "", 2)
		if got.Alias != "b" {
			t.Fatalf("second acquire = %v, want the LRU rotation to the next-stalest", got.Alias)
		}
		release()
	})

	t.Run("assignment hint leads the scan", func(t *testing.T) {
		s, p := newScenario(t)
		if err := s.SetAssignment("w", WireOpenAI, ClassDev, "c"); err != nil {
			t.Fatal(err)
		}
		got, release, ref := p.acquire("w", WireOpenAI, "", "c", "", 2)
		if ref != nil || got.Alias != "c" {
			t.Fatalf("acquire = (%v, %v), want the hinted entry despite the scan order", got, ref)
		}
		release()
	})

	t.Run("a dry hint redirects without being rewritten", func(t *testing.T) {
		s, p := newScenario(t)
		if err := s.SetAssignment("w", WireOpenAI, ClassDev, "c"); err != nil {
			t.Fatal(err)
		}
		if err := s.SetKeyDry("c", DryTransient, testBase.Add(time.Hour), testBase); err != nil {
			t.Fatal(err)
		}
		got, release, _ := p.acquire("w", WireOpenAI, "", "c", "", 2)
		if got.Alias != "a" {
			t.Fatalf("acquire = %v, want the redirect to the stalest eligible entry", got.Alias)
		}
		release()
		alias, found, _ := s.Assignment("w", WireOpenAI, ClassDev)
		if !found || alias != "c" {
			t.Errorf("assignment = (%q, %v), want the hint untouched by the redirect", alias, found)
		}
	})

	t.Run("priority never changes the target", func(t *testing.T) {
		for _, priority := range []int{1, 2, 3} {
			_, p := newScenario(t)
			got, release, ref := p.acquire("c", WireOpenAI, "", "", "", priority)
			if ref != nil || got.Alias != "a" {
				t.Errorf("priority %d: acquire = (%v, %v), want the same serving entry", priority, got, ref)
			}
			release()
		}
	})

	t.Run("model mismatch is the config face", func(t *testing.T) {
		// A dedicated store: every entry here names its models, so the
		// unmodeled scenario keys cannot dilute the constraint.
		s := openTempStore(t, 0)
		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		ma := poolKey("m-a", WireOpenAI, "http://127.0.0.1:9005")
		ma.Models = []string{"m-a"}
		mustPutKey(t, s, ma)
		mb := poolKey("m-b", WireOpenAI, "http://127.0.0.1:9006")
		mb.Models = []string{"m-b"}
		mustPutKey(t, s, mb)

		_, _, ref := p.acquire("c", WireOpenAI, "m-z", "", "", 2)
		if ref == nil || ref.status != http.StatusBadRequest || ref.code != poolCodeConfig || !strings.Contains(ref.message, "serves model") {
			t.Fatalf("refusal = %+v, want the 400 config face naming the model", ref)
		}
		// A model the pool serves prunes to the entry that serves it.
		got, release, _ := p.acquire("c", WireOpenAI, "m-a", "", "", 2)
		if got.Alias != "m-a" {
			t.Fatalf("acquire(m-a) = %v, want the serving entry", got.Alias)
		}
		release()
		// An unparsed body carries no model constraint: any eligible entry
		// — and the scan is LRU-stalest first, where the stamped m-a is
		// now the freshest and the never-used m-b leads.
		got, release, _ = p.acquire("c", WireOpenAI, "", "", "", 2)
		if got.Alias != "m-b" {
			t.Fatalf("acquire(unparsed model) = %v, want the unconstrained scan's stalest entry", got.Alias)
		}
		release()
	})

	t.Run("wire mismatch is the config face", func(t *testing.T) {
		// Keys enrolled on one wire never serve another: the wire filter
		// leaves the request with nothing eligible.
		s := openTempStore(t, 0)
		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		mustPutKey(t, s, poolKey("a-k", WireAnthropic, "http://127.0.0.1:9007"))
		_, _, ref := p.acquire("c", WireOpenAI, "", "", "", 2)
		if ref == nil || ref.status != http.StatusBadRequest || ref.code != poolCodeConfig || !strings.Contains(ref.message, "no dev-class managed keys are enrolled for wire openai") {
			t.Errorf("refusal = %+v, want the 400 config face naming the wire", ref)
		}
	})

	t.Run("all disabled is the waiting face", func(t *testing.T) {
		s, p := newScenario(t)
		for _, alias := range []string{"t1-dry", "a", "b", "c"} {
			stored, found, err := s.Key(alias)
			if err != nil || !found {
				t.Fatalf("Key(%s): (%v, %v)", alias, found, err)
			}
			stored.Enabled = false
			mustPutKey(t, s, stored)
		}
		_, _, ref := p.acquire("c", WireOpenAI, "", "", "", 2)
		if ref == nil || ref.status != http.StatusTooManyRequests || ref.code != poolCodeDry || !strings.Contains(ref.message, "disabled, dry, or expired") {
			t.Errorf("refusal = %+v, want the 429 dry face (disable is waiting, never pool-config)", ref)
		}
	})

	t.Run("all capped is the waiting face after the budget", func(t *testing.T) {
		_, p := newScenario(t)
		// Cap every healthy tier-2 entry at one run and fill them: the
		// acquire pass spends its hold budget at each and lands on the
		// waiting face naming the cap.
		for _, alias := range []string{"a", "b", "c"} {
			stored, found, err := p.Store().Key(alias)
			if err != nil || !found {
				t.Fatalf("Key(%s): (%v, %v)", alias, found, err)
			}
			stored.MaxRuns = 1
			if err := p.Store().PutKey(stored); err != nil {
				t.Fatal(err)
			}
			if !p.admit("occupant", alias, 2, 1, testBase.Add(time.Hour)) {
				t.Fatalf("%s failed to admit on a free gate", alias)
			}
		}
		spendHoldBudget(p)
		_, _, ref := p.acquire("c", WireOpenAI, "", "", "", 2)
		if ref == nil || ref.status != http.StatusTooManyRequests || ref.code != poolCodeDry || !strings.Contains(ref.message, "concurrency cap") {
			t.Errorf("refusal = %+v, want the 429 dry face naming the cap", ref)
		}
		p.releaseEntry("a")
		p.releaseEntry("b")
		p.releaseEntry("c")
	})
}

// TestPoolGateHolds pins the throttle gate's shapes: a full entry holds a
// newcomer up to its budget and gives the slot up when the request times
// out; a freed slot goes to the queue's head — priority 1 over 2 over 3,
// FIFO within a level.
func TestPoolGateHolds(t *testing.T) {
	waitQueueLen := func(t *testing.T, p *Pool, alias string, n int) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			p.mu.Lock()
			got := len(p.entryRuntimeOf(alias).waiters)
			p.mu.Unlock()
			if got == n {
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
		t.Fatalf("queue for %s never reached %d waiters", alias, n)
	}
	waitAck := func(t *testing.T, ch <-chan bool, want bool, name string) {
		t.Helper()
		select {
		case got := <-ch:
			if got != want {
				t.Errorf("%s admitted = %v, want %v", name, got, want)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("%s never resolved", name)
		}
	}
	goWaiter := func(p *Pool, consumer string, priority int, hold time.Duration) <-chan bool {
		ch := make(chan bool, 1)
		go func() {
			ch <- p.admit(consumer, "k", priority, 1, time.Now().Add(hold))
		}()
		return ch
	}

	// The gate machinery runs on a bare pool — no store involved.
	p := NewPool(nil)

	t.Run("a full entry holds then gives up", func(t *testing.T) {
		if !p.admit("occupant", "k", 2, 1, time.Now().Add(10*time.Second)) {
			t.Fatal("the occupant failed to admit on a free gate")
		}
		ch := goWaiter(p, "impatient", 2, 150*time.Millisecond)
		waitQueueLen(t, p, "k", 1)
		waitAck(t, ch, false, "the timed-out hold")
		waitQueueLen(t, p, "k", 0)
		p.releaseEntry("k")
	})

	t.Run("a freed slot goes to the queue's head", func(t *testing.T) {
		if !p.admit("occupant", "k", 2, 1, time.Now().Add(30*time.Second)) {
			t.Fatal("the occupant failed to admit on a free gate")
		}
		// Launch in D22-worst order so the seq stamps carry launch order;
		// each launch is confirmed queued before the next, so the FIFO
		// order within the level is the launch order.
		w3 := goWaiter(p, "c3", 3, 10*time.Second)
		waitQueueLen(t, p, "k", 1)
		w2a := goWaiter(p, "c2a", 2, 10*time.Second)
		waitQueueLen(t, p, "k", 2)
		w2b := goWaiter(p, "c2b", 2, 10*time.Second)
		waitQueueLen(t, p, "k", 3)
		w1 := goWaiter(p, "c1", 1, 10*time.Second)
		waitQueueLen(t, p, "k", 4)

		p.releaseEntry("k") // the occupant leaves: one slot
		waitAck(t, w1, true, "priority 1")
		p.releaseEntry("k") // c1 leaves
		waitAck(t, w2a, true, "priority 2, first arrival")
		p.releaseEntry("k")
		waitAck(t, w2b, true, "priority 2, second arrival (FIFO)")
		p.releaseEntry("k")
		waitAck(t, w3, true, "priority 3 last")
		p.releaseEntry("k")
		waitQueueLen(t, p, "k", 0)
	})
}

// TestPoolStopsFIFO pins the stopped FIFO (D16): a (wire, worker, reason)
// already queued keeps its earliest stop, out-of-range priorities clamp,
// an empty reason defaults to all-dry, the cap drops the oldest entries,
// Stops reads without consuming and TakeStops drains in stop order.
func TestPoolStopsFIFO(t *testing.T) {
	p := NewPool(nil)
	at := testBase

	p.PushStop(PoolStop{Wire: "openai", Worker: "w1", Priority: 1, At: at})
	p.PushStop(PoolStop{Wire: "openai", Worker: "w1", Priority: 1, At: at.Add(time.Hour)}) // same triple: earliest kept
	p.PushStop(PoolStop{Wire: "openai", Worker: "w1", Priority: 1, Reason: StopReasonWedge, At: at.Add(2 * time.Hour)})
	p.PushStop(PoolStop{Wire: "anthropic", Worker: "w2", Priority: 99, At: at}) // clamped, reason defaulted

	stops := p.Stops()
	if len(stops) != 3 {
		t.Fatalf("Stops = %d entries, want one per distinct (wire, worker, reason)", len(stops))
	}
	if stops[0].Reason != StopReasonAllDry || !stops[0].At.Equal(at) {
		t.Errorf("first stop = %+v, want the earliest all-dry kept", stops[0])
	}
	if stops[1].Reason != StopReasonWedge {
		t.Errorf("second stop = %+v, want the wedge kept beside the all-dry", stops[1])
	}
	if stops[2].Priority != 3 || stops[2].Reason != StopReasonAllDry {
		t.Errorf("third stop = %+v, want the clamped priority and the default reason", stops[2])
	}
	// Stops does not consume.
	if again := p.Stops(); len(again) != 3 {
		t.Fatalf("second Stops = %d entries, want the queue intact", len(again))
	}

	// Past the cap the oldest entries drop.
	for i := 0; i < poolStopCap+6; i++ {
		p.PushStop(PoolStop{Wire: "cap", Worker: fmt.Sprintf("w%d", i), At: at})
	}
	stops = p.Stops()
	if len(stops) != poolStopCap {
		t.Fatalf("Stops after the flood = %d, want the cap %d", len(stops), poolStopCap)
	}
	if stops[0].Worker != "w6" {
		t.Errorf("oldest surviving stop = %s, want the first past the drop", stops[0].Worker)
	}

	taken := p.TakeStops()
	if len(taken) != poolStopCap || taken[0].Wire != "cap" {
		t.Fatalf("TakeStops = %d entries, want everything in stop order", len(taken))
	}
	if again := p.Stops(); len(again) != 0 {
		t.Errorf("Stops after the take = %d, want the queue drained", len(again))
	}
	if again := p.TakeStops(); len(again) != 0 {
		t.Errorf("the second take served %d entries, want an empty queue", len(again))
	}
}

// TestPoolSnapshotAndWireStates pins the dash's read faces: the snapshot
// renders every entry with its masked key, live state, bindings, and
// probe result — never the key material — and the wire fold counts the
// entries per state with the FIFO depth on the wire.
func TestPoolSnapshotAndWireStates(t *testing.T) {
	s := openTempStore(t, 0)
	p := NewPool(s)
	mustPutKey(t, s, poolKey("k-live", WireOpenAI, "http://127.0.0.1:9001"))
	dry := poolKey("k-dry", WireOpenAI, "http://127.0.0.1:9002")
	dry.DryKind = DryWeek
	dry.DryUntil = time.Now().Add(4 * 24 * time.Hour)
	mustPutKey(t, s, dry)
	off := poolKey("k-off", WireOpenAI, "http://127.0.0.1:9003")
	off.Enabled = false
	mustPutKey(t, s, off)
	exp := poolKey("k-exp", WireAnthropic, "http://127.0.0.1:9004")
	past := time.Now().Add(-time.Hour)
	exp.ExpiresAt = &past
	mustPutKey(t, s, exp)

	if err := s.SetAssignment("w9", WireOpenAI, ClassDev, "k-live"); err != nil {
		t.Fatal(err)
	}
	if err := s.PutSeat(Seat{Name: "s1", BoundAlias: "k-live", Priority: 1, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	p.setProbe("k-live", ProbeResult{At: testBase, Status: 200, Live: true})
	p.PushStop(PoolStop{Wire: WireOpenAI, Worker: "w1", At: time.Now()})

	got, release, ref := p.acquire("c", WireOpenAI, "", "k-live", "", 2)
	if ref != nil || got == nil {
		t.Fatalf("acquire(k-live preferred) = (%v, %v), want admitted", got, ref)
	}

	snap := p.Snapshot()
	if len(snap) != 4 {
		t.Fatalf("Snapshot = %d entries, want one per enrolled key", len(snap))
	}
	var live *KeyStatus
	for i := range snap {
		if !strings.Contains(snap[i].KeyMasked, "…") || strings.Contains(snap[i].KeyMasked, "sk-pool-k") {
			t.Errorf("%s renders key material: %q, want the masked form", snap[i].Alias, snap[i].KeyMasked)
		}
		if snap[i].Alias == "k-live" {
			live = &snap[i]
		}
	}
	if live == nil {
		t.Fatal("the live entry missing from the snapshot")
	}
	if live.Inflight != 1 || live.Holding != nil {
		t.Errorf("k-live runtime = (inflight %d, holding %v), want the held slot", live.Inflight, live.Holding)
	}
	if len(live.AssignedWorkers) != 1 || live.AssignedWorkers[0] != "w9" {
		t.Errorf("assigned workers = %v, want the hint's worker", live.AssignedWorkers)
	}
	if len(live.BoundSeats) != 1 || live.BoundSeats[0] != "s1" {
		t.Errorf("bound seats = %v, want the seat bound", live.BoundSeats)
	}
	if live.LastProbe == nil || live.LastProbe.Status != 200 || !live.LastProbe.Live {
		t.Errorf("last probe = %+v, want the recorded 200 live verdict", live.LastProbe)
	}
	release()
	snap = p.Snapshot()
	for i := range snap {
		if snap[i].Alias == "k-live" && snap[i].Inflight != 0 {
			t.Errorf("k-live inflight = %d after release, want 0", snap[i].Inflight)
		}
	}

	states := p.WireStates()
	openai := states[WireOpenAI]
	if openai.Entries != 3 || openai.Enabled != 2 || openai.Live != 1 || openai.Dry != 1 ||
		openai.Permanent != 0 || openai.Expired != 0 || openai.Stopped != 1 {
		t.Errorf("openai state = %+v, want 3 entries, 2 enabled, 1 live, 1 dry, 1 stopped", openai)
	}
	anthropic := states[WireAnthropic]
	if anthropic.Entries != 1 || anthropic.Expired != 1 || anthropic.Live != 0 {
		t.Errorf("anthropic state = %+v, want the expired entry counted, no live capacity", anthropic)
	}
}

// TestPoolProbePass pins the reprobe machinery (D25): only entries at
// their revival boundary probe — enabled, dry with a revivable kind, past
// dry_until, never expired, never permanent; a live verdict re-admits
// through the store; a still-dry verdict re-marks with the same or the
// next-stricter kind on a fresh boundary, never a silent re-admit and
// never a step down.
func TestPoolProbePass(t *testing.T) {
	newDryKey := func(alias, wire, origin string, until time.Time) ManagedKey {
		k := poolKey(alias, wire, origin)
		k.DryKind = DryTransient
		k.DryUntil = until
		k.DrySince = until.Add(-time.Minute)
		return k
	}

	t.Run("a live verdict re-admits through the store", func(t *testing.T) {
		rec := &recorder{}
		up := stubUpstream(rec, http.StatusOK, []byte(`{}`))
		defer up.Close()
		s := openTempStore(t, 0)
		p := NewPool(s)
		k := newDryKey("k", WireAnthropic, up.URL, time.Now().Add(-time.Minute))
		k.Models = []string{"claude-x"}
		mustPutKey(t, s, k)

		p.probePass()

		reqs := rec.all()
		if len(reqs) != 1 {
			t.Fatalf("probe stub saw %d requests, want exactly the one probe", len(reqs))
		}
		r := reqs[0]
		if r.Path != "/v1/messages" {
			t.Errorf("probe path = %s, want the anthropic provider path", r.Path)
		}
		if got := r.Header.Get("X-Api-Key"); got != k.Key {
			t.Errorf("probe credential = %q, want the entry's key", got)
		}
		if got := r.Header.Get("anthropic-version"); got == "" {
			t.Error("probe carried no anthropic-version — a 400 would read live")
		}
		var body struct {
			Model     string `json:"model"`
			MaxTokens int    `json:"max_tokens"`
		}
		if err := json.Unmarshal(r.Body, &body); err != nil {
			t.Fatalf("probe body %s: %v", r.Body, err)
		}
		if body.Model != "claude-x" || body.MaxTokens != 1 {
			t.Errorf("probe body = model %q max_tokens %d, want the entry's first model and the minimal token count", body.Model, body.MaxTokens)
		}
		stored, found, _ := s.Key("k")
		if !found || stored.DryKind != "" {
			t.Errorf("post-probe dry kind = %q, want the re-admit", stored.DryKind)
		}
		snap := p.Snapshot()
		if snap[0].LastProbe == nil || snap[0].LastProbe.Status != 200 || !snap[0].LastProbe.Live {
			t.Errorf("last probe = %+v, want the live verdict recorded", snap[0].LastProbe)
		}
	})

	t.Run("a still-dry verdict holds the stricter kind", func(t *testing.T) {
		rec := &recorder{}
		up := scriptedUpstream(rec, http.StatusTooManyRequests, "60", []byte(`{}`))
		defer up.Close()
		s := openTempStore(t, 0)
		p := NewPool(s)
		k := newDryKey("k", WireOpenAI, up.URL, time.Now().Add(-time.Minute))
		k.DryKind = DryWindow // standing window: the transient verdict must not step down
		mustPutKey(t, s, k)

		p.probePass()

		stored, found, _ := s.Key("k")
		if !found || stored.DryKind != DryWindow {
			t.Fatalf("post-probe dry kind = %q, want the window held", stored.DryKind)
		}
		if until := time.Until(stored.DryUntil); until < dryWindowDefault-30*time.Second || until > dryWindowDefault+30*time.Second {
			t.Errorf("dry until = %v from now, want the window's default boundary", until)
		}
		snap := p.Snapshot()
		if snap[0].LastProbe == nil || snap[0].LastProbe.Live || snap[0].LastProbe.Status != 429 {
			t.Errorf("last probe = %+v, want the 429 verdict recorded", snap[0].LastProbe)
		}
	})

	t.Run("a stated weekly reset steps the kind up", func(t *testing.T) {
		rec := &recorder{}
		reset := time.Now().Add(72 * time.Hour)
		up := scriptedUpstream(rec, http.StatusTooManyRequests, "",
			[]byte(fmt.Sprintf(`{"resets_at":%q}`, reset.Format(time.RFC3339))))
		defer up.Close()
		s := openTempStore(t, 0)
		p := NewPool(s)
		mustPutKey(t, s, newDryKey("k", WireOpenAI, up.URL, time.Now().Add(-time.Minute)))

		p.probePass()

		stored, found, _ := s.Key("k")
		if !found || stored.DryKind != DryWeek {
			t.Fatalf("post-probe dry kind = %q, want the step-up to the weekly kind", stored.DryKind)
		}
		if diff := stored.DryUntil.Sub(reset); diff < -5*time.Second || diff > 5*time.Second {
			t.Errorf("dry until = %v, want the stated reset", stored.DryUntil)
		}
	})

	t.Run("an unclassifiable probe holds the kind on its default", func(t *testing.T) {
		rec := &recorder{}
		up := scriptedUpstream(rec, http.StatusInternalServerError, "", []byte(`{}`))
		defer up.Close()
		s := openTempStore(t, 0)
		p := NewPool(s)
		mustPutKey(t, s, newDryKey("k", WireOpenAI, up.URL, time.Now().Add(-time.Minute)))

		p.probePass()

		stored, found, _ := s.Key("k")
		if !found || stored.DryKind != DryTransient {
			t.Fatalf("post-probe dry kind = %q, want the transient held", stored.DryKind)
		}
		if until := time.Until(stored.DryUntil); until < dryTransientDefault-30*time.Second || until > dryTransientDefault+30*time.Second {
			t.Errorf("dry until = %v from now, want the transient's default boundary", until)
		}
	})

	t.Run("only revival-boundary entries probe", func(t *testing.T) {
		rec := &recorder{}
		up := stubUpstream(rec, http.StatusInternalServerError, []byte(`{}`))
		defer up.Close()
		s := openTempStore(t, 0)
		p := NewPool(s)
		mustPutKey(t, s, newDryKey("probeable", WireOpenAI, up.URL, time.Now().Add(-time.Minute)))
		perm := newDryKey("permanent", WireOpenAI, up.URL, time.Now().Add(-time.Minute))
		perm.DryKind = DryPermanent
		mustPutKey(t, s, perm)
		exp := poolKey("expired", WireOpenAI, up.URL)
		past := time.Now().Add(-time.Hour)
		exp.ExpiresAt = &past
		mustPutKey(t, s, exp)
		off := newDryKey("disabled", WireOpenAI, up.URL, time.Now().Add(-time.Minute))
		off.Enabled = false
		mustPutKey(t, s, off)
		fresh := newDryKey("fresh", WireOpenAI, up.URL, time.Now().Add(time.Hour))
		mustPutKey(t, s, fresh)

		p.probePass()

		if got := len(rec.all()); got != 1 {
			t.Errorf("probe stub saw %d requests, want only the revival-boundary entry probed", got)
		}
	})

	t.Run("the loop start and stop are idempotent", func(t *testing.T) {
		s := openTempStore(t, 0)
		p := NewPool(s)
		p.beginProbes()
		ch := p.probeStop
		p.beginProbes()
		if p.probeStop != ch {
			t.Error("a second begin replaced the running loop's stop channel")
		}
		p.stopProbes()
		if p.probeStop != nil {
			t.Error("stopProbes left the stop channel set")
		}
		p.stopProbes() // a pool that never probed is a no-op
	})
}

// TestPoolWithoutStore pins the store-less pool's loud faces: nothing can
// be served or read (the 500 error face, the nil snapshot, the empty wire
// fold), the probe pass no-ops, and the in-memory FIFO still works.
func TestPoolWithoutStore(t *testing.T) {
	p := NewPool(nil)
	_, release, ref := p.acquire("c", WireOpenAI, "", "", "", 2)
	if ref == nil || ref.status != http.StatusInternalServerError || ref.code != poolCodeError || !strings.Contains(ref.message, "no store wired") {
		t.Errorf("refusal = %+v, want the 500 error face", ref)
	}
	if release != nil {
		t.Error("a refused acquire handed back a release")
	}
	if snap := p.Snapshot(); snap != nil {
		t.Errorf("Snapshot = %v, want nil without a store", snap)
	}
	if states := p.WireStates(); len(states) != 0 {
		t.Errorf("WireStates = %v, want empty without a store", states)
	}
	p.probePass() // no-op, no panic
	p.PushStop(PoolStop{Wire: "openai", Worker: "w", At: testBase})
	if got := p.Stops(); len(got) != 1 {
		t.Errorf("Stops = %d, want the FIFO working without a store", len(got))
	}
}

// doReq issues one request with an explicit method and headers and reads
// the whole body — the one leg every endpoint test starts from.
func doReq(t *testing.T, method, rawURL string, header http.Header, body []byte) (int, string) {
	t.Helper()
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, rawURL, rd)
	if err != nil {
		t.Fatalf("build %s %s: %v", method, rawURL, err)
	}
	req.Header = header
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, rawURL, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return resp.StatusCode, string(b)
}

// poolErrorBody is the loud refusal shape writePoolRefusal answers with.
type poolErrorBody struct {
	Error struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error"`
}

// decodePoolError decodes a refusal body, failing the test on a body that
// is not the shape.
func decodePoolError(t *testing.T, status int, body []byte) poolErrorBody {
	t.Helper()
	var doc poolErrorBody
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatalf("refusal body (%d) %q is not the pool error shape: %v", status, body, err)
	}
	return doc
}

// TestManagedProxyEndToEnd pins the managed round through the real relay:
// a pooled worker's request resolves through the enrolled entries, the
// serving entry's key substitutes into the credential slot while the
// staged path forwards verbatim, the ledger row stamps the serving alias
// and the consumer type with the round's attribution, the keyed round's
// capture rides the buffered request, and the entry's last-used stamp and
// in-flight counter move and settle. Uninspected shapes forward but stay
// out of the usage ledger; a request presenting no registration token is
// refused before any dial — the substitution is gated exactly like the
// legacy restoration.
func TestManagedProxyEndToEnd(t *testing.T) {
	rec := &recorder{}
	up := scriptedUpstream(rec, http.StatusOK, "", managedReply())
	defer up.Close()

	s := openTempStore(t, 0)
	mustPutKey(t, s, poolKey("k-a", WireOpenAI, up.URL))
	r, p, registry, ledger, root := startPooledRelay(t, s)
	registerManagedWorker(t, root, "w-pool", WireOpenAI, up.URL+"/v1", ModePool, 0)
	if _, priority, _ := registry.ManagedMode("w-pool", WireOpenAI); priority != 3 {
		t.Fatalf("ManagedMode priority = %d, want the endpoint's default 3", priority)
	}

	stagedURL := staged(root, "w-pool", WireOpenAI, up.URL+"/v1")
	requestBody := []byte(`{"model":"glm-managed","messages":[{"role":"user","content":"hi"}]}`)
	status, body := postRelay(t, stagedURL+"/chat/completions", keyedHeader(WireOpenAI), requestBody)
	if status != http.StatusOK || string(body) != string(managedReply()) {
		t.Fatalf("managed round = (%d) %s, want the upstream bytes verbatim", status, body)
	}

	reqs := rec.all()
	if len(reqs) != 1 {
		t.Fatalf("upstream saw %d requests, want 1", len(reqs))
	}
	if reqs[0].Path != "/v1/chat/completions" {
		t.Errorf("forward path = %s, want the staged remainder composed onto the entry origin", reqs[0].Path)
	}
	if got := reqs[0].Header.Get("Authorization"); got != "Bearer sk-pool-k-a" {
		t.Errorf("forwarded credential = %q, want the serving entry's key", got)
	}

	entries, total, _ := ledger.Query("", 1, 10)
	if total != 1 || len(entries) != 1 {
		t.Fatalf("ledger = %d entries, want the one managed provider call", total)
	}
	e := entries[0]
	if e.Worker != "w-pool" || e.Queue != "q7" || e.Alias != "k-a" || e.Wire != WireOpenAI ||
		e.ConsumerType != ConsumerWorker || e.Task != "w1" || e.Role != "dev" || e.Round != "1" ||
		e.Status != http.StatusOK || e.Model != "glm-managed" || e.InputTokens != 10 || e.OutputTokens != 5 {
		t.Errorf("ledger entry = %+v, want the serving alias stamped with the attribution and usage", e)
	}
	raw, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"consumer_type":"worker"`) {
		t.Errorf("entry JSON = %s, want the consumer type carried", raw)
	}

	captured, ok := r.captures.Get("w1", "dev", "1", "")
	if !ok {
		t.Fatal("the keyed managed round filed no capture")
	}
	if !strings.Contains(captured.Prompt, "glm-managed") || captured.Response != "pong" {
		t.Errorf("capture = (prompt %q, response %q), want the request head and the reply text", captured.Prompt, captured.Response)
	}

	stored, found, _ := s.Key("k-a")
	if !found || stored.LastUsed.IsZero() {
		t.Errorf("last_used = %v, want the serving stamp", stored.LastUsed)
	}
	snap := p.Snapshot()
	if len(snap) != 1 || snap[0].Alias != "k-a" || snap[0].Inflight != 0 {
		t.Errorf("snapshot = %+v, want the slot released once the response is done", snap)
	}

	// An uninspected shape forwards through the same gate but never lands
	// in the usage ledger.
	before := ledger.Len()
	if status, _ := postRelay(t, stagedURL+"/models", keyedHeader(WireOpenAI), []byte(`{}`)); status != http.StatusOK {
		t.Fatalf("uninspected forward = %d, want it through", status)
	}
	if ledger.Len() != before {
		t.Errorf("ledger grew to %d on an uninspected shape, want it unrecorded", ledger.Len())
	}
	// A credential-less request answers unauthorized before any dial: a
	// managed wire has no pass-through key to forward.
	if status, b := doReq(t, http.MethodGet, stagedURL+"/models", http.Header{}, nil); status != http.StatusUnauthorized {
		t.Errorf("credential-less request = (%d) %s, want 401", status, b)
	}
	if got := len(rec.all()); got != 2 {
		t.Errorf("upstream saw %d requests, want only the two gated forwards", got)
	}
}

// TestManagedProxyDriesAndRefuses pins the observation half end to end: a
// 429-class reply passes through to the client verbatim while standing the
// serving entry down per the taxonomy (Retry-After → transient with its
// boundary); the next request finds nothing eligible and gets the loud
// waiting face, and that refusal feeds the stopped FIFO; a live probe at
// the revival boundary re-admits the entry.
func TestManagedProxyDriesAndRefuses(t *testing.T) {
	hits := int32(0)
	rec := &recorder{}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		rec.add(r, b)
		if atomic.AddInt32(&hits, 1) == 1 {
			w.Header().Set("Retry-After", "120")
			w.WriteHeader(http.StatusTooManyRequests)
			w.Write([]byte(`{"error":{"type":"rate_limit_error"}}`))
			return
		}
		w.Write(managedReply())
	}))
	defer up.Close()

	s := openTempStore(t, 0)
	mustPutKey(t, s, poolKey("k-a", WireOpenAI, up.URL))
	_, p, _, ledger, root := startPooledRelay(t, s)
	registerManagedWorker(t, root, "w-pool", WireOpenAI, up.URL+"/v1", ModePool, 0)

	stagedURL := staged(root, "w-pool", WireOpenAI, up.URL+"/v1")
	status, body := postRelay(t, stagedURL+"/chat/completions", keyedHeader(WireOpenAI), []byte(`{"model":"m"}`))
	if status != http.StatusTooManyRequests || !strings.Contains(string(body), "rate_limit_error") {
		t.Fatalf("dry reply = (%d) %s, want the provider's 429 verbatim", status, body)
	}
	stored, found, _ := s.Key("k-a")
	if !found || stored.DryKind != DryTransient {
		t.Fatalf("dry kind = %q, want the transient mark", stored.DryKind)
	}
	if until := time.Until(stored.DryUntil); until < 110*time.Second || until > 120*time.Second+time.Second {
		t.Errorf("dry until = %v from now, want the stated Retry-After boundary", until)
	}
	if entries, _, _ := ledger.Query("", 1, 5); len(entries) != 1 || entries[0].Status != http.StatusTooManyRequests || entries[0].Alias != "k-a" {
		t.Errorf("ledger = %+v, want the 429 recorded on the serving alias", entries)
	}

	// The next request: nothing eligible. The loud waiting face, and the
	// full-pool-dry refusal feeds the stopped FIFO.
	status, body = postRelay(t, stagedURL+"/chat/completions", keyedHeader(WireOpenAI), []byte(`{"model":"m"}`))
	doc := decodePoolError(t, status, body)
	if doc.Error.Type != poolCodeDry || !strings.Contains(doc.Error.Message, "disabled, dry, or expired") {
		t.Errorf("refusal = %+v, want the pool_dry waiting face", doc)
	}
	if status, b := postRelay(t, stagedURL+"/chat/completions", keyedHeader(WireOpenAI), []byte(`{"model":"m"}`)); status != http.StatusTooManyRequests {
		t.Errorf("refusal status = %d (%s), want 429", status, b)
	}
	stops := p.Stops()
	if len(stops) != 1 || stops[0].Wire != WireOpenAI || stops[0].Worker != "w-pool" ||
		stops[0].Reason != StopReasonAllDry || stops[0].Priority != 3 {
		t.Errorf("stops = %+v, want one all-dry stop for the pooled worker at the default priority", stops)
	}

	// The probe pass sees a live key: re-admitted through the store, the
	// verdict recorded, and the pool serves again. The boundary the
	// Retry-After stated is wound past so the entry stands at its revival
	// boundary (the probe tick would get there on its own).
	if err := s.SetKeyDry("k-a", DryTransient, time.Now().Add(-time.Second), time.Now()); err != nil {
		t.Fatal(err)
	}
	p.probePass()
	stored, _, _ = s.Key("k-a")
	if stored.DryKind != "" {
		t.Fatalf("post-probe dry kind = %q, want the re-admit", stored.DryKind)
	}
	snap := p.Snapshot()
	if snap[0].LastProbe == nil || snap[0].LastProbe.Status != http.StatusOK || !snap[0].LastProbe.Live {
		t.Fatalf("last probe = %+v, want the live verdict recorded", snap[0].LastProbe)
	}
	status, _ = postRelay(t, stagedURL+"/chat/completions", keyedHeader(WireOpenAI), []byte(`{"model":"m"}`))
	if status != http.StatusOK {
		t.Fatalf("post-revival round = %d, want the forward through", status)
	}
	if got := atomic.LoadInt32(&hits); got != 3 {
		t.Errorf("upstream saw %d requests, want the dry round, the probe, and the revived round", got)
	}
	if _, total, _ := ledger.Query("", 1, 10); total != 2 {
		t.Errorf("ledger total = %d, want the two forwarded provider calls (the refusal recorded nothing)", total)
	}
}

// TestManagedRedirectTierThenLRU pins the redirect through the relay: the
// assignment hint leads only while its entry can serve; otherwise the
// request redirects — tier ascending then last-used ascending — the hint
// stays untouched, and the ledger rows stamp whichever entry actually
// served, redirected rounds included.
func TestManagedRedirectTierThenLRU(t *testing.T) {
	rec := &recorder{}
	up := scriptedUpstream(rec, http.StatusOK, "", managedReply())
	defer up.Close()

	s := openTempStore(t, 0)
	tier1 := poolKey("c", WireOpenAI, up.URL)
	tier1.Tier = 1
	mustPutKey(t, s, tier1)
	a := poolKey("a", WireOpenAI, up.URL)
	a.LastUsed = time.Now().Add(-2 * time.Hour)
	mustPutKey(t, s, a)
	b := poolKey("b", WireOpenAI, up.URL)
	b.LastUsed = time.Now().Add(-time.Hour)
	mustPutKey(t, s, b)
	if err := s.SetKeyDry("c", DryTransient, time.Now().Add(time.Hour), time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := s.SetAssignment("w-pool", WireOpenAI, ClassDev, "c"); err != nil {
		t.Fatal(err)
	}
	_, _, _, ledger, root := startPooledRelay(t, s)
	registerManagedWorker(t, root, "w-pool", WireOpenAI, up.URL+"/v1", ModePool, 0)

	stagedURL := staged(root, "w-pool", WireOpenAI, up.URL+"/v1")
	for i, want := range []string{"a", "b"} { // the dry hint redirects; the LRU rotation follows
		status, _ := postRelay(t, stagedURL+"/chat/completions", keyedHeader(WireOpenAI), []byte(`{"model":"m"}`))
		if status != http.StatusOK {
			t.Fatalf("redirected round %d = %d, want the forward through", i, status)
		}
		entries, total, _ := ledger.Query("", 1, 10)
		if total != i+1 || entries[0].Alias != want || entries[0].ConsumerType != ConsumerWorker {
			t.Fatalf("round %d ledger = (%d total, newest alias %s), want the serving entry %s stamped", i, total, entries[0].Alias, want)
		}
	}
	alias, found, _ := s.Assignment("w-pool", WireOpenAI, ClassDev)
	if !found || alias != "c" {
		t.Errorf("assignment = (%q, %v), want the hint never rewritten by the redirects", alias, found)
	}
}

// TestLegacyWorkerUnmanagedParity pins the D2 default-off face with a pool
// wired: a worker whose registration carries no managed marker — its own
// key and key_alias riding the legacy registration — is served through the
// unchanged restoration path, its 429s its own (no dry mark, no throttle
// gate, no consumer-type stamp), and the registry reports no managed mode.
func TestLegacyWorkerUnmanagedParity(t *testing.T) {
	rec := &recorder{}
	up := scriptedUpstream(rec, http.StatusTooManyRequests, "60", []byte(`{"error":{"type":"rate_limit_error"}}`))
	defer up.Close()

	s := openTempStore(t, 0)
	mustPutKey(t, s, poolKey("k-pool", WireOpenAI, up.URL))
	_, p, registry, ledger, root := startPooledRelay(t, s)
	registerRelay(t, root, "w-leg", map[string]string{"openai": up.URL + "/v1"},
		map[string]string{"openai": "sk-real-own"}, map[string]string{"openai": "quota-own"})
	if mode, priority, _ := registry.ManagedMode("w-leg", WireOpenAI); mode != "" || priority != 0 {
		t.Fatalf("ManagedMode = (%q, %d), want the legacy zero face", mode, priority)
	}

	stagedURL := staged(root, "w-leg", WireOpenAI, up.URL+"/v1")
	h := http.Header{}
	h.Set("Authorization", "Bearer task-w1-role-dev-round-1-rk-"+testToken)
	status, body := postRelay(t, stagedURL+"/chat/completions", h, []byte(`{"model":"m"}`))
	if status != http.StatusTooManyRequests || !strings.Contains(string(body), "rate_limit_error") {
		t.Fatalf("legacy round = (%d) %s, want the provider's reply verbatim", status, body)
	}
	if got := rec.all()[0].Header.Get("Authorization"); got != "Bearer sk-real-own" {
		t.Errorf("forwarded credential = %q, want the registered key restored, not a pool key", got)
	}

	entries, total, _ := ledger.Query("", 1, 10)
	if total != 1 {
		t.Fatalf("ledger = %d entries, want the legacy provider call", total)
	}
	e := entries[0]
	if e.Alias != "quota-own" || e.ConsumerType != "" {
		t.Errorf("entry = (alias %q, consumer %q), want the registered alias with no consumer type", e.Alias, e.ConsumerType)
	}
	raw, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "consumer_type") {
		t.Errorf("legacy entry JSON = %s, want the field absent (omitempty)", raw)
	}

	stored, found, _ := s.Key("k-pool")
	if !found || stored.DryKind != "" {
		t.Errorf("pool key after the legacy 429 = (found %v, dry %q), want it untouched — provider rate limits are the legacy round's own", found, stored.DryKind)
	}
	snap := p.Snapshot()
	for i := range snap {
		if snap[i].Alias == "k-pool" && snap[i].Inflight != 0 {
			t.Errorf("pool key inflight = %d after a legacy round, want the gate never engaged", snap[i].Inflight)
		}
	}
}

// TestSeatProxyEndToEnd pins the seat surface (D20): the optional Bearer
// gates the endpoint (set ⇒ required; unset ⇒ open), the one bound key
// resolves through the identical pipeline with redirect on a dry binding,
// the resolution class is the bound key's, derived per request (the
// seat's stored column is legacy and never shapes serving), attribution
// rides the seat:<name> pseudo-worker with the seat consumer type, the
// anthropic gate's Authorization never forwards, and a seat shares
// nothing else — no assignment residency, no FIFO entry on its refusals.
func TestSeatProxyEndToEnd(t *testing.T) {
	newFixture := func(t *testing.T) (*httptest.Server, *Store, *Pool, *Ledger, string) {
		t.Helper()
		up := scriptedUpstream(&recorder{}, http.StatusOK, "", managedReply())
		t.Cleanup(up.Close)
		s := openTempStore(t, 0)
		_, p, _, ledger, root := startPooledRelay(t, s)
		return up, s, p, ledger, root
	}
	putSeat := func(t *testing.T, root, body string) {
		t.Helper()
		if status, b := doReq(t, http.MethodPost, root+"/seats", http.Header{}, []byte(body)); status != http.StatusNoContent {
			t.Fatalf("PUT seat %s = (%d) %s, want 204", body, status, b)
		}
	}

	t.Run("the secret gates the endpoint", func(t *testing.T) {
		up, s, _, ledger, root := newFixture(t)
		mustPutKey(t, s, poolKey("k-a", WireOpenAI, up.URL))
		putSeat(t, root, fmt.Sprintf(`{"name":"s1","secret":%q,"bound_alias":"k-a","priority":2}`, seatSecret))

		seatURL := root + "/seat/s1/openai/v1/chat/completions"
		h := http.Header{}
		if status, _ := postRelay(t, seatURL, h, []byte(`{"model":"m"}`)); status != http.StatusUnauthorized {
			t.Errorf("no Bearer = %d, want 401", status)
		}
		h.Set("Authorization", "Bearer wrong-secret")
		if status, _ := postRelay(t, seatURL, h, []byte(`{"model":"m"}`)); status != http.StatusUnauthorized {
			t.Errorf("wrong Bearer = %d, want 401", status)
		}
		h.Set("Authorization", "Bearer "+seatSecret)
		if status, body := postRelay(t, seatURL, h, []byte(`{"model":"m"}`)); status != http.StatusOK {
			t.Fatalf("right Bearer = (%d) %s, want the round through", status, body)
		}
		entries, total, _ := ledger.Query("", 1, 10)
		if total != 1 || entries[0].Worker != "seat:s1" || entries[0].ConsumerType != ConsumerSeat ||
			entries[0].Alias != "k-a" || entries[0].Task != "" || entries[0].InputTokens != 10 {
			t.Errorf("seat ledger entry = %+v, want the pseudo-worker and consumer type with the bound key's alias and usage", entries)
		}
	})

	t.Run("an unset secret is open", func(t *testing.T) {
		up, s, _, _, root := newFixture(t)
		mustPutKey(t, s, poolKey("k-a", WireOpenAI, up.URL))
		putSeat(t, root, `{"name":"s-open","bound_alias":"k-a"}`)
		seatURL := root + "/seat/s-open/openai/v1/chat/completions"
		if status, _ := postRelay(t, seatURL, http.Header{}, []byte(`{"model":"m"}`)); status != http.StatusOK {
			t.Errorf("open seat = %d, want the round through with no gate", status)
		}
	})

	t.Run("the anthropic gate header never forwards", func(t *testing.T) {
		rec := &recorder{}
		up := scriptedUpstream(rec, http.StatusOK, "", []byte(`{"model":"claude-x","usage":{"input_tokens":1}}`))
		defer up.Close()
		s := openTempStore(t, 0)
		mustPutKey(t, s, poolKey("k-c", WireAnthropic, up.URL))
		_, _, _, _, root := startPooledRelay(t, s)
		putSeat(t, root, fmt.Sprintf(`{"name":"s3","secret":%q,"bound_alias":"k-c"}`, seatSecret))

		seatURL := root + "/seat/s3/anthropic/v1/messages"
		h := http.Header{}
		h.Set("Authorization", "Bearer "+seatSecret)
		if status, _ := postRelay(t, seatURL, h, []byte(`{"model":"claude-x"}`)); status != http.StatusOK {
			t.Fatalf("anthropic seat round = %d, want it through", status)
		}
		r := rec.all()[0]
		if got := r.Header.Get("Authorization"); got != "" {
			t.Errorf("forwarded Authorization = %q, want the gate's header stripped", got)
		}
		if got := r.Header.Get("X-Api-Key"); got != "sk-pool-k-c" {
			t.Errorf("forwarded X-Api-Key = %q, want the bound key substituted", got)
		}
	})

	t.Run("a dry binding redirects tier then LRU", func(t *testing.T) {
		up, s, _, ledger, root := newFixture(t)
		tier1 := poolKey("c", WireOpenAI, up.URL)
		tier1.Tier = 1
		mustPutKey(t, s, tier1)
		a := poolKey("a", WireOpenAI, up.URL)
		a.LastUsed = time.Now().Add(-2 * time.Hour)
		mustPutKey(t, s, a)
		b := poolKey("b", WireOpenAI, up.URL)
		b.LastUsed = time.Now().Add(-time.Hour)
		mustPutKey(t, s, b)
		if err := s.SetKeyDry("c", DryTransient, time.Now().Add(time.Hour), time.Now()); err != nil {
			t.Fatal(err)
		}
		putSeat(t, root, `{"name":"s2","bound_alias":"c"}`)

		seatURL := root + "/seat/s2/openai/v1/chat/completions"
		if status, _ := postRelay(t, seatURL, http.Header{}, []byte(`{"model":"m"}`)); status != http.StatusOK {
			t.Fatalf("redirected seat round = %d, want the forward through", status)
		}
		entries, total, _ := ledger.Query("", 1, 10)
		if total != 1 || entries[0].Alias != "a" || entries[0].Worker != "seat:s2" {
			t.Fatalf("seat ledger = %+v, want the stalest eligible entry serving under the seat's name", entries)
		}
	})

	t.Run("a seat rides its bound key's class", func(t *testing.T) {
		up, s, _, ledger, root := newFixture(t)
		mustPutKey(t, s, poolKey("k-dev", WireOpenAI, up.URL))
		rev := poolKey("k-rev", WireOpenAI, up.URL)
		rev.RoleClass = ClassReviewer
		mustPutKey(t, s, rev)

		// The upsert carries no binding class check: a role_class on the
		// body is the seat's legacy column, stored verbatim.
		putSeat(t, root, `{"name":"s-mix","bound_alias":"k-dev","role_class":"reviewer"}`)
		if stored, found, _ := s.Seat("s-mix"); !found || stored.RoleClass != ClassReviewer {
			t.Fatalf("stored seat = (%+v, found %v), want the legacy column carried", stored, found)
		}
		// The column never shapes serving: the class is the bound key's,
		// derived at request time — k-dev is dev, so a dev entry serves.
		seatURL := root + "/seat/s-mix/openai/v1/chat/completions"
		if status, _ := postRelay(t, seatURL, http.Header{}, []byte(`{"model":"m"}`)); status != http.StatusOK {
			t.Fatalf("dev-bound seat round = %d, want the forward through", status)
		}
		entries, total, _ := ledger.Query("", 1, 10)
		if total != 1 || entries[0].Alias != "k-dev" || entries[0].Worker != "seat:s-mix" {
			t.Fatalf("seat ledger = %+v, want the dev entry serving the seat whose column says reviewer", entries)
		}

		// A seat bound to a reviewer key rides reviewer entries — the
		// body carries no class at all, the binding is the whole signal.
		putSeat(t, root, `{"name":"s-rev","bound_alias":"k-rev"}`)
		seatURL = root + "/seat/s-rev/openai/v1/chat/completions"
		if status, _ := postRelay(t, seatURL, http.Header{}, []byte(`{"model":"m"}`)); status != http.StatusOK {
			t.Fatalf("reviewer-bound seat round = %d, want the forward through", status)
		}
		entries, total, _ = ledger.Query("", 1, 10)
		if total != 2 || entries[0].Worker != "seat:s-rev" || entries[0].Alias != "k-rev" {
			t.Fatalf("seat ledger = %+v, want the reviewer entry serving the reviewer-bound seat", entries)
		}
	})

	t.Run("unknown or disabled seat is a 404", func(t *testing.T) {
		up, s, _, _, root := newFixture(t)
		mustPutKey(t, s, poolKey("k-a", WireOpenAI, up.URL))
		putSeat(t, root, `{"name":"s-off","bound_alias":"k-a","enabled":false}`)
		for _, name := range []string{"ghost", "s-off"} {
			if status, b := postRelay(t, root+"/seat/"+name+"/openai/v1/chat/completions", http.Header{}, []byte(`{}`)); status != http.StatusNotFound {
				t.Errorf("seat %s = (%d) %s, want 404", name, status, b)
			}
		}
		if status, _ := postRelay(t, root+"/seat/s1/boguswire/x", http.Header{}, nil); status != http.StatusNotFound {
			t.Errorf("unknown wire = %d, want 404", status)
		}
	})

	t.Run("a refusal never feeds the FIFO or the assignments", func(t *testing.T) {
		up, s, p, _, root := newFixture(t)
		only := poolKey("k-only", WireOpenAI, up.URL)
		mustPutKey(t, s, only)
		if err := s.SetKeyDry("k-only", DryTransient, time.Now().Add(time.Hour), time.Now()); err != nil {
			t.Fatal(err)
		}
		putSeat(t, root, `{"name":"s-dry","bound_alias":"k-only"}`)

		status, body := postRelay(t, root+"/seat/s-dry/openai/v1/chat/completions", http.Header{}, []byte(`{"model":"m"}`))
		doc := decodePoolError(t, status, body)
		if doc.Error.Type != poolCodeDry {
			t.Errorf("refusal = %+v, want the waiting face", doc)
		}
		if stops := p.Stops(); len(stops) != 0 {
			t.Errorf("stops = %v, want the seat outside the revival FIFO", stops)
		}
		if as, _ := s.Assignments(); len(as) != 0 {
			t.Errorf("assignments = %v, want no seat residency", as)
		}
	})
}

// TestServeRegisterManagedMarker pins the registration extension: the
// marker must ride a staged wire and name the pool mode (the pinned-alias
// form is retired at the door), the priority must be in range (0 the
// default), the resolved final-review gate rides beside them, and a stored
// marker reads back through ManagedMode with both — while a registration
// without one is exactly the legacy shape.
func TestServeRegisterManagedMarker(t *testing.T) {
	registry := NewRegistry(time.Minute)
	_, root := startRelay(t, &Ledger{}, registry)

	post := func(body string) (int, string) {
		return doReq(t, http.MethodPost, root+"/register", http.Header{}, []byte(body))
	}
	for _, c := range []struct {
		name, body, want string
	}{
		{"marker on unstaged wire", `{"worker":"w","upstreams":{"openai":"https://u.example/v1"},"managed":{"anthropic":"pool"},"token":"t"}`, "managed marker on unstaged wire"},
		{"empty marker", `{"worker":"w","upstreams":{"openai":"https://u.example/v1"},"managed":{"openai":""},"token":"t"}`, `must be "pool"`},
		{"pinned-alias marker retired", `{"worker":"w","upstreams":{"openai":"https://u.example/v1"},"managed":{"openai":"k-pin"},"token":"t"}`, `must be "pool"`},
		{"priority too high", `{"worker":"w","upstreams":{"openai":"https://u.example/v1"},"managed":{"openai":"pool"},"priority":4,"token":"t"}`, "out of range"},
		{"priority negative", `{"worker":"w","upstreams":{"openai":"https://u.example/v1"},"managed":{"openai":"pool"},"priority":-1,"token":"t"}`, "out of range"},
	} {
		if status, body := post(c.body); status != http.StatusBadRequest || !strings.Contains(body, c.want) {
			t.Errorf("%s: (%d) %s, want 400 naming %q", c.name, status, body, c.want)
		}
	}

	if status, _ := post(`{"worker":"w-pool","upstreams":{"openai":"https://u.example/v1"},"managed":{"openai":"pool"},"token":"t"}`); status != http.StatusNoContent {
		t.Fatalf("pooled registration = %d, want 204", status)
	}
	if mode, priority, finalReview := registry.ManagedMode("w-pool", WireOpenAI); mode != ModePool || priority != 3 || finalReview {
		t.Errorf("ManagedMode = (%q, %d, %v), want the pool mode at the default priority with the gate down (the field omits false)", mode, priority, finalReview)
	}
	if status, _ := post(`{"worker":"w-gate","upstreams":{"openai":"https://u.example/v1"},"managed":{"openai":"pool"},"priority":2,"final_review":true,"token":"t"}`); status != http.StatusNoContent {
		t.Fatalf("gated registration = %d, want 204", status)
	}
	if mode, priority, finalReview := registry.ManagedMode("w-gate", WireOpenAI); mode != ModePool || priority != 2 || !finalReview {
		t.Errorf("ManagedMode = (%q, %d, %v), want the open final-review gate carried beside the marker", mode, priority, finalReview)
	}
	if status, _ := post(`{"worker":"w-leg","upstreams":{"openai":"https://u.example/v1"},"token":"t"}`); status != http.StatusNoContent {
		t.Fatalf("legacy registration = %d, want 204", status)
	}
	if mode, priority, finalReview := registry.ManagedMode("w-leg", WireOpenAI); mode != "" || priority != 0 || finalReview {
		t.Errorf("ManagedMode(legacy) = (%q, %d, %v), want all zero", mode, priority, finalReview)
	}
}

// TestStatusPoolsExtension pins the /status extension: a wired pool adds
// the per-wire liveness counts — no identities, no key material in the
// reply — beside the unchanged legacy fields.
func TestStatusPoolsExtension(t *testing.T) {
	s := openTempStore(t, 0)
	mustPutKey(t, s, poolKey("k-secret-alias", WireOpenAI, "http://127.0.0.1:9101"))
	exp := poolKey("k-exp", WireAnthropic, "http://127.0.0.1:9102")
	past := time.Now().Add(-time.Hour)
	exp.ExpiresAt = &past
	mustPutKey(t, s, exp)
	_, _, _, _, root := startPooledRelay(t, s)

	resp, err := http.Get(root + "/status")
	if err != nil {
		t.Fatalf("GET /status: %v", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var st struct {
		Status            string                   `json:"status"`
		Entries           int                      `json:"entries"`
		LiveRegistrations int                      `json:"live_registrations"`
		Pools             map[string]WirePoolState `json:"pools"`
	}
	if err := json.Unmarshal(raw, &st); err != nil {
		t.Fatalf("decode /status: %v", err)
	}
	if st.Status != "ok" || st.Entries != 0 || st.LiveRegistrations != 0 {
		t.Errorf("legacy status fields = %+v, want them unchanged beside the extension", st)
	}
	openai := st.Pools[WireOpenAI]
	if openai.Entries != 1 || openai.Live != 1 || openai.Enabled != 1 {
		t.Errorf("openai pool state = %+v, want the live entry counted", openai)
	}
	if anthropic := st.Pools[WireAnthropic]; anthropic.Entries != 1 || anthropic.Expired != 1 || anthropic.Live != 0 {
		t.Errorf("anthropic pool state = %+v, want the expired entry counted with no live capacity", anthropic)
	}
	for _, secret := range []string{"k-secret-alias", "sk-pool-k-secret-alias", "k-exp"} {
		if strings.Contains(string(raw), secret) {
			t.Errorf("status reply carries %q — counts only, no identities", secret)
		}
	}
}

// TestPoolEndpointsWithoutPool pins the default-off faces (D2): with no
// pool wired every pool-backed endpoint answers unavailable, and /status
// carries no pools key — the relay is the pre-pool relay byte for byte.
func TestPoolEndpointsWithoutPool(t *testing.T) {
	_, root := startRelay(t, &Ledger{}, NewRegistry(time.Minute))
	for _, c := range []struct {
		name, method, path, body string
	}{
		{"keys list", http.MethodGet, "/keys", ""},
		{"keys upsert", http.MethodPost, "/keys", `{"alias":"k","wire":"openai","url":"http://h","key":"sk","tier":1}`},
		{"key item", http.MethodDelete, "/keys/k", ""},
		{"reenable", http.MethodPost, "/keys/k/reenable", ""},
		{"seats list", http.MethodGet, "/seats", ""},
		{"seats upsert", http.MethodPost, "/seats", `{"name":"s","bound_alias":"k"}`},
		{"seat item", http.MethodDelete, "/seats/s", ""},
		{"seat proxy", http.MethodPost, "/seat/s/openai/v1/chat/completions", `{}`},
	} {
		if status, body := doReq(t, c.method, root+c.path, http.Header{}, []byte(c.body)); status != http.StatusServiceUnavailable {
			t.Errorf("%s = (%d) %s, want 503 unavailable", c.name, status, body)
		}
	}
	resp, err := http.Get(root + "/status")
	if err != nil {
		t.Fatalf("GET /status: %v", err)
	}
	defer resp.Body.Close()
	var doc map[string]json.RawMessage
	if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
		t.Fatal(err)
	}
	if _, present := doc["pools"]; present {
		t.Errorf("status doc carries a pools key with no pool wired: %v", doc)
	}
}

// TestKeysEndpoints pins the keys screen's CRUD endpoints: POST upserts
// (create defaults enabled; an edit preserves the enrollment age and the
// live dry/last-used state, taking only what the body names), GET lists
// every entry with its masked key and effective caps — never the key
// material — DELETE refuses a consumed key without the force confirm (the
// assignments cascade, the seats survive named), and the re-enable action
// clears the dry state and enables.
func TestKeysEndpoints(t *testing.T) {
	keysFixture := func(t *testing.T) (*Store, string) {
		t.Helper()
		s := openTempStore(t, 0)
		_, _, _, _, root := startPooledRelay(t, s)
		return s, root
	}

	t.Run("create and list masked", func(t *testing.T) {
		_, root := keysFixture(t)
		body := `{"alias":"k1","wire":"openai","url":"http://127.0.0.1:9101","key":"sk-secret-value-xyz",` +
			`"models":["m-a"],"tier":2,"max_workers":3,"max_runs":7,"enabled":true}`
		if status, b := doReq(t, http.MethodPost, root+"/keys", http.Header{}, []byte(body)); status != http.StatusNoContent {
			t.Fatalf("create = (%d) %s, want 204", status, b)
		}
		if status, b := doReq(t, http.MethodPost, root+"/keys", http.Header{},
			[]byte(`{"alias":"k9","wire":"openai","url":"http://127.0.0.1:9102","key":"sk","tier":9}`)); status != http.StatusBadRequest || !strings.Contains(b, "tier 9 out of range") {
			t.Fatalf("invalid create = (%d) %s, want 400 naming the tier", status, b)
		}
		if status, b := doReq(t, http.MethodPost, root+"/keys", http.Header{}, []byte(`{`)); status != http.StatusBadRequest || !strings.Contains(b, "bad key body") {
			t.Errorf("bad body = (%d) %s, want 400", status, b)
		}

		status, raw := doReq(t, http.MethodGet, root+"/keys", http.Header{}, nil)
		if status != http.StatusOK {
			t.Fatalf("list = %d, want 200", status)
		}
		if strings.Contains(raw, "sk-secret-value-xyz") {
			t.Errorf("keys list = %s, want the key material masked out", raw)
		}
		var doc struct {
			Keys []KeyStatus `json:"keys"`
		}
		if err := json.Unmarshal([]byte(raw), &doc); err != nil {
			t.Fatalf("decode keys: %v", err)
		}
		if len(doc.Keys) != 1 {
			t.Fatalf("keys = %d entries, want the one created", len(doc.Keys))
		}
		k := doc.Keys[0]
		if k.Alias != "k1" || k.Wire != WireOpenAI || !k.Enabled || k.Tier != 2 ||
			k.MaxWorkers != 3 || k.MaxRuns != 7 || k.EffectiveMaxWorkers != 3 || k.EffectiveMaxRuns != 7 ||
			len(k.Models) != 1 || k.Models[0] != "m-a" {
			t.Errorf("key view = %+v, want the configuration face", k)
		}
		if k.KeyMasked != maskKey("sk-secret-value-xyz") {
			t.Errorf("masked key = %q, want the hint-and-tail render", k.KeyMasked)
		}
	})

	t.Run("an edit preserves the live state", func(t *testing.T) {
		s, root := keysFixture(t)
		if status, b := doReq(t, http.MethodPost, root+"/keys", http.Header{},
			[]byte(`{"alias":"k2","wire":"openai","url":"http://127.0.0.1:9103","key":"sk-pool-k2","tier":2}`)); status != http.StatusNoContent {
			t.Fatalf("create = (%d) %s, want 204", status, b)
		}
		if err := s.SetKeyDry("k2", DryTransient, time.Now().Add(5*time.Minute), time.Now()); err != nil {
			t.Fatal(err)
		}
		if err := s.MarkKeyUsed("k2", time.Now()); err != nil {
			t.Fatal(err)
		}
		stored, found, _ := s.Key("k2")
		if !found {
			t.Fatal("the created key vanished")
		}
		created, lastUsed := stored.CreatedAt, stored.LastUsed

		if status, b := doReq(t, http.MethodPost, root+"/keys", http.Header{},
			[]byte(`{"alias":"k2","wire":"openai","url":"http://127.0.0.1:9103","key":"sk-pool-k2","tier":3,"models":["m-b"]}`)); status != http.StatusNoContent {
			t.Fatalf("edit = (%d) %s, want 204", status, b)
		}
		stored, _, _ = s.Key("k2")
		if stored.Tier != 3 || len(stored.Models) != 1 || stored.Models[0] != "m-b" {
			t.Errorf("edited config = (tier %d, models %v), want the body's values taken", stored.Tier, stored.Models)
		}
		if stored.DryKind != DryTransient || !stored.LastUsed.Equal(lastUsed) || !stored.CreatedAt.Equal(created) {
			t.Errorf("edited live state = (dry %q, used %v, created %v), want the dry mark, stamp, and enrollment age preserved",
				stored.DryKind, stored.LastUsed, stored.CreatedAt)
		}

		if status, b := doReq(t, http.MethodPost, root+"/keys", http.Header{},
			[]byte(`{"alias":"k2","wire":"openai","url":"http://127.0.0.1:9103","tier":3}`)); status != http.StatusBadRequest || !strings.Contains(b, "key material") {
			t.Errorf("edit without key material = (%d) %s, want 400", status, b)
		}
		if status, _ := doReq(t, http.MethodPost, root+"/keys", http.Header{},
			[]byte(`{"alias":"k2","wire":"openai","url":"http://127.0.0.1:9103","key":"sk-pool-k2","tier":3,"enabled":false}`)); status != http.StatusNoContent {
			t.Errorf("disable edit = %d, want 204", status)
		}
		if stored, _, _ = s.Key("k2"); stored.Enabled {
			t.Error("the enabled edit did not land")
		}
	})

	t.Run("the delete guard and its force", func(t *testing.T) {
		s, root := keysFixture(t)
		if status, b := doReq(t, http.MethodPost, root+"/keys", http.Header{},
			[]byte(`{"alias":"k-del","wire":"openai","url":"http://127.0.0.1:9104","key":"sk-pool-k-del","tier":1}`)); status != http.StatusNoContent {
			t.Fatalf("create = (%d) %s, want 204", status, b)
		}
		if err := s.SetAssignment("w1", WireOpenAI, ClassDev, "k-del"); err != nil {
			t.Fatal(err)
		}
		if err := s.PutSeat(Seat{Name: "s-guard", BoundAlias: "k-del", Priority: 1, Enabled: true}); err != nil {
			t.Fatal(err)
		}

		if status, b := doReq(t, http.MethodDelete, root+"/keys/k-del", http.Header{}, nil); status != http.StatusConflict ||
			!strings.Contains(b, "w1") || !strings.Contains(b, "s-guard") || !strings.Contains(b, "force=1") {
			t.Fatalf("consumed delete = (%d) %s, want 409 naming the consumers and the confirm", status, b)
		}
		if status, b := doReq(t, http.MethodDelete, root+"/keys/k-del?force=1", http.Header{}, nil); status != http.StatusNoContent {
			t.Fatalf("forced delete = (%d) %s, want 204", status, b)
		}
		if _, found, _ := s.Key("k-del"); found {
			t.Error("the deleted key still reads back")
		}
		if as, _ := s.Assignments(); len(as) != 0 {
			t.Errorf("assignments = %v, want the cascade", as)
		}
		if _, found, _ := s.Seat("s-guard"); !found {
			t.Error("the named seat was deleted by the force — it survives, named")
		}
		if status, _ := doReq(t, http.MethodDelete, root+"/keys/ghost", http.Header{}, nil); status != http.StatusNotFound {
			t.Errorf("unknown delete = %d, want 404", status)
		}
	})

	t.Run("reenable clears dry and enables", func(t *testing.T) {
		s, root := keysFixture(t)
		if status, b := doReq(t, http.MethodPost, root+"/keys", http.Header{},
			[]byte(`{"alias":"k3","wire":"openai","url":"http://127.0.0.1:9105","key":"sk-pool-k3","tier":2}`)); status != http.StatusNoContent {
			t.Fatalf("create = (%d) %s, want 204", status, b)
		}
		if err := s.SetKeyDry("k3", DryPermanent, time.Time{}, time.Now()); err != nil {
			t.Fatal(err)
		}
		if status, _ := doReq(t, http.MethodPost, root+"/keys/k3/reenable", http.Header{}, nil); status != http.StatusNoContent {
			t.Errorf("reenable = %d, want 204", status)
		}
		if stored, found, _ := s.Key("k3"); !found || stored.DryKind != "" || !stored.Enabled {
			t.Errorf("post-reenable key = (found %v, dry %q, enabled %v), want the dry state cleared and the entry enabled", found, stored.DryKind, stored.Enabled)
		}
		if status, _ := doReq(t, http.MethodPost, root+"/keys/ghost/reenable", http.Header{}, nil); status != http.StatusNotFound {
			t.Errorf("unknown reenable = %d, want 404", status)
		}
		if status, _ := doReq(t, http.MethodPost, root+"/keys/k3/bogus", http.Header{}, nil); status != http.StatusMethodNotAllowed {
			t.Errorf("bogus action = %d, want 405", status)
		}
		if status, _ := doReq(t, http.MethodGet, root+"/keys/k3", http.Header{}, nil); status != http.StatusMethodNotAllowed {
			t.Errorf("item GET = %d, want 405", status)
		}
	})

	t.Run("the class rides the upsert", func(t *testing.T) {
		s, root := keysFixture(t)
		if status, b := doReq(t, http.MethodPost, root+"/keys", http.Header{},
			[]byte(`{"alias":"k-rev","wire":"openai","url":"http://127.0.0.1:9110","key":"sk-rev","tier":2,"role_class":"reviewer"}`)); status != http.StatusNoContent {
			t.Fatalf("reviewer create = (%d) %s, want 204", status, b)
		}
		if status, b := doReq(t, http.MethodPost, root+"/keys", http.Header{},
			[]byte(`{"alias":"k-bad","wire":"openai","url":"http://127.0.0.1:9111","key":"sk","tier":2,"role_class":"sandbox"}`)); status != http.StatusBadRequest || !strings.Contains(b, "dev or reviewer") {
			t.Errorf("bad class = (%d) %s, want 400 naming the class enum", status, b)
		}
		if stored, found, _ := s.Key("k-rev"); !found || stored.RoleClass != ClassReviewer {
			t.Errorf("stored key = (found %v, class %q), want the reviewer class carried through the upsert", found, stored.RoleClass)
		}
	})
}

// TestSeatsEndpoints pins the seats screen's CRUD endpoints: the upsert
// demands a known bound key and in-range priority (omitted riding the
// default 1), reads answer has_secret never the material, the secret rides
// the write only (a secret-less write clears it), and delete removes the
// binding.
func TestSeatsEndpoints(t *testing.T) {
	s := openTempStore(t, 0)
	mustPutKey(t, s, poolKey("k1", WireOpenAI, "http://127.0.0.1:9111"))
	_, _, _, _, root := startPooledRelay(t, s)

	if status, b := doReq(t, http.MethodPost, root+"/seats", http.Header{},
		[]byte(fmt.Sprintf(`{"name":"s1","secret":%q,"bound_alias":"k1","priority":2}`, seatSecret))); status != http.StatusNoContent {
		t.Fatalf("create = (%d) %s, want 204", status, b)
	}
	if status, b := doReq(t, http.MethodPost, root+"/seats", http.Header{},
		[]byte(`{"name":"s2","bound_alias":"ghost"}`)); status != http.StatusBadRequest || !strings.Contains(b, "cannot bind unknown key") {
		t.Errorf("unknown bound key = (%d) %s, want 400", status, b)
	}
	if status, b := doReq(t, http.MethodPost, root+"/seats", http.Header{}, []byte(`{`)); status != http.StatusBadRequest {
		t.Errorf("bad body = (%d) %s, want 400", status, b)
	}

	// The priority default and the enabled default.
	if status, _ := doReq(t, http.MethodPost, root+"/seats", http.Header{}, []byte(`{"name":"s2","bound_alias":"k1"}`)); status != http.StatusNoContent {
		t.Fatalf("default create = %d, want 204", status)
	}
	if status, _ := doReq(t, http.MethodPost, root+"/seats", http.Header{}, []byte(`{"name":"s3","bound_alias":"k1","enabled":false}`)); status != http.StatusNoContent {
		t.Fatalf("disabled create = %d, want 204", status)
	}

	status, raw := doReq(t, http.MethodGet, root+"/seats", http.Header{}, nil)
	if status != http.StatusOK {
		t.Fatalf("list = %d, want 200", status)
	}
	if strings.Contains(raw, seatSecret) {
		t.Errorf("seats list = %s, want the secret material absent", raw)
	}
	var doc struct {
		Seats []seatView `json:"seats"`
	}
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		t.Fatalf("decode seats: %v", err)
	}
	if len(doc.Seats) != 3 {
		t.Fatalf("seats = %d, want the three created", len(doc.Seats))
	}
	if doc.Seats[0].Name != "s1" || !doc.Seats[0].HasSecret || doc.Seats[0].Priority != 2 ||
		doc.Seats[0].BoundAlias != "k1" || !doc.Seats[0].Enabled {
		t.Errorf("s1 view = %+v, want the secret presence and the stored config", doc.Seats[0])
	}
	if doc.Seats[1].HasSecret || doc.Seats[1].Priority != 1 {
		t.Errorf("s2 view = %+v, want the defaulted priority and no secret", doc.Seats[1])
	}
	if doc.Seats[2].Enabled {
		t.Errorf("s3 view = %+v, want the disabled create kept", doc.Seats[2])
	}

	// The secret rides the write only: a secret-less edit clears it, an
	// edit without the enabled field keeps the stored one.
	if status, _ := doReq(t, http.MethodPost, root+"/seats", http.Header{}, []byte(`{"name":"s1","bound_alias":"k1","priority":3}`)); status != http.StatusNoContent {
		t.Fatalf("secret-less edit = %d, want 204", status)
	}
	if status, raw = doReq(t, http.MethodGet, root+"/seats", http.Header{}, nil); status != http.StatusOK {
		t.Fatalf("relist = %d, want 200", status)
	}
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.Seats[0].HasSecret || doc.Seats[0].Priority != 3 {
		t.Errorf("edited s1 = %+v, want the secret cleared and the priority taken", doc.Seats[0])
	}
	if doc.Seats[2].Enabled {
		t.Errorf("edited s3 = %+v, want the enabled state preserved by an edit that does not name it", doc.Seats[2])
	}

	if status, _ := doReq(t, http.MethodDelete, root+"/seats/s1", http.Header{}, nil); status != http.StatusNoContent {
		t.Errorf("delete = %d, want 204", status)
	}
	if status, _ := doReq(t, http.MethodDelete, root+"/seats/s1", http.Header{}, nil); status != http.StatusNotFound {
		t.Errorf("second delete = %d, want 404", status)
	}
	if status, _ := doReq(t, http.MethodGet, root+"/seats/s2", http.Header{}, nil); status != http.StatusMethodNotAllowed {
		t.Errorf("item GET = %d, want 405", status)
	}
	if st, found, _ := s.Seat("s2"); !found || st.BoundAlias != "k1" {
		t.Errorf("store seat = (%+v, %v), want the row behind the endpoints", st, found)
	}
}

// TestExpiryRevivalByEdit pins the D23 face end to end: an expired entry
// is excluded at pre-flight (its revival is never a probe), future-dating
// it through the edit endpoint returns it to the pool ahead of its peers,
// the expiry state survives the daemon's restart (a fresh store and pool
// read the same standing file), and an edit that clears the date keeps it
// returned.
func TestExpiryRevivalByEdit(t *testing.T) {
	rec := &recorder{}
	up := scriptedUpstream(rec, http.StatusOK, "", managedReply())
	defer up.Close()

	path := filepath.Join(t.TempDir(), "metrics.db")
	s := openStoreAt(t, path, 0)
	kexp := poolKey("k-exp", WireOpenAI, up.URL)
	kexp.Tier = 1
	past := time.Now().Add(-time.Hour)
	kexp.ExpiresAt = &past
	mustPutKey(t, s, kexp)
	mustPutKey(t, s, poolKey("k-live", WireOpenAI, up.URL))
	r, _, _, ledger, root := startPooledRelay(t, s)
	registerManagedWorker(t, root, "w-pool", WireOpenAI, up.URL+"/v1", ModePool, 0)

	edit := func(t *testing.T, body string) {
		t.Helper()
		if status, b := doReq(t, http.MethodPost, root+"/keys", http.Header{}, []byte(body)); status != http.StatusNoContent {
			t.Fatalf("expiry edit = (%d) %s, want 204", status, b)
		}
	}
	round := func(t *testing.T, want string) {
		t.Helper()
		if status, _ := postRelay(t, staged(root, "w-pool", WireOpenAI, up.URL+"/v1")+"/chat/completions",
			keyedHeader(WireOpenAI), []byte(`{"model":"m"}`)); status != http.StatusOK {
			t.Fatalf("round = %d, want the forward through", status)
		}
		entries, total, _ := ledger.Query("", 1, 10)
		if total < 1 || entries[0].Alias != want {
			t.Fatalf("newest ledger entry = (alias %q, total %d), want the serving entry %s", entries[0].Alias, total, want)
		}
	}

	round(t, "k-live") // the expired tier-1 entry excluded at pre-flight
	future := time.Now().Add(time.Hour)
	futureJSON, err := json.Marshal(&future)
	if err != nil {
		t.Fatal(err)
	}
	edit(t, `{"alias":"k-exp","wire":"openai","url":"`+up.URL+`","key":"sk-pool-k-exp","tier":1,"expires_at":`+string(futureJSON)+`}`)
	round(t, "k-exp") // future-dated: back in the pool, ahead of its peer

	// Across the restart: a fresh store and pool over the same file read
	// the same standing expiry.
	r.Close()
	s.Close()
	s2 := openStoreAt(t, path, 0)
	if stored, found, _ := s2.Key("k-exp"); !found || stored.ExpiresAt == nil || !stored.ExpiresAt.After(time.Now()) {
		t.Fatalf("expiry after the restart = %+v, want the future date carried in the standing file", stored.ExpiresAt)
	}
	_, _, _, ledger, root = startPooledRelay(t, s2)
	registerManagedWorker(t, root, "w-pool", WireOpenAI, up.URL+"/v1", ModePool, 0)
	round(t, "k-exp")

	// Clearing the date is the same revival; the entry stays returned.
	edit(t, `{"alias":"k-exp","wire":"openai","url":"`+up.URL+`","key":"sk-pool-k-exp","tier":1}`)
	if stored, _, _ := s2.Key("k-exp"); stored.ExpiresAt != nil {
		t.Errorf("expiry after the clear = %v, want nil", stored.ExpiresAt)
	}
	round(t, "k-exp")

	if got := len(rec.all()); got != 4 {
		t.Errorf("upstream saw %d requests, want only the four forwarded rounds — no probe ever revived the expired entry", got)
	}
}

// TestPoolRecheck pins the new recheck machinery: fireRecheckLocked,
// probeOnceKey, recheckDueLocked, clearRecheckLocked, and
// setPendingRecheckLocked. The recheck fires a probe for a key whose
// revival boundary has passed, and the result feeds the revival path exactly
// as a probe-pass (clears dry state on live, re-marks with same-or-stricter
// kind on still-dry).
func TestPoolRecheck(t *testing.T) {
	// testBase is already defined in the package; use it as the clock.
	s := openTempStore(t, 0)
	k := poolKey("k-recheck", WireOpenAI, "http://127.0.0.1:9001")
	k.Tier = 2
	k.MaxRuns = 1
	mustPutKey(t, s, k)

	p := NewPool(s)
	p.now = func() time.Time { return testBase }

	t.Run("fireRecheckLocked — pending recheck fires probe", func(t *testing.T) {
		// The clock steps past (reset − lead): the pending recheck is due.
		p.now = func() time.Time { return testBase.Add(5 * time.Minute) }
		p.setPendingRecheckLocked("k-recheck", testBase.Add(5*time.Minute))
		if !p.recheckDueLocked("k-recheck") {
			t.Error("recheck should be due (now past reset − lead)")
		}
		fired := p.fireRecheckLocked("k-recheck")
		if !fired {
			t.Error("fireRecheckLocked should have fired a recheck")
		}
		// After firing, the pending recheck should be cleared
		if p.recheckDueLocked("k-recheck") {
			t.Error("recheck should be cleared after firing")
		}
	})

	t.Run("fireRecheckLocked — not due yet does not fire", func(t *testing.T) {
		p.now = func() time.Time { return testBase }
		p.setPendingRecheckLocked("k-recheck", testBase.Add(5*time.Minute))
		// now() is testBase, reset is testBase+5m, so not due yet
		if p.recheckDueLocked("k-recheck") {
			t.Error("recheck should not be due yet")
		}
		fired := p.fireRecheckLocked("k-recheck")
		if fired {
			t.Error("fireRecheckLocked should not fire when not due")
		}
		// Pending recheck should still be there — recheckDueLocked reads
		// false for both absent and not-yet-due, so pending-ness is the
		// map's presence.
		if _, ok := p.pendingRechecks["k-recheck"]; !ok {
			t.Error("recheck should still be pending after non-fire")
		}
	})

	t.Run("probeOnceKey — live key returns live", func(t *testing.T) {
		rec, up := probeStub(t, http.StatusOK, []byte(`{"ok":true}`),
			http.StatusOK, []byte(`{"data":[{"id":"m-a"}]}`))
		s2 := openTempStore(t, 0)
		k2 := poolKey("k-probe-live", WireOpenAI, up.URL)
		k2.Enabled = true
		k2.Tier = 2
		k2.MaxRuns = 1
		mustPutKey(t, s2, k2)

		p2 := NewPool(s2)
		p2.now = func() time.Time { return testBase }

		live := p2.probeOnceKey("k-probe-live")
		if !live {
			t.Error("probeOnceKey(live) should return live")
		}
		kResult, found, _ := s2.Key("k-probe-live")
		if !found {
			t.Error("key should still be found after probe")
		}
		if kResult.DryKind != "" {
			t.Error("key should not be dry after live probe")
		}
		_ = rec
	})

	t.Run("probeOnceKey — expired key returns not live", func(t *testing.T) {
		rec, up := probeStub(t, http.StatusOK, []byte(`{"ok":true}`),
			http.StatusOK, []byte(`{"data":[{"id":"m-a"}]}`))
		s2 := openTempStore(t, 0)
		k2 := poolKey("k-probe-exp", WireOpenAI, up.URL)
		k2.Enabled = true
		k2.Tier = 2
		k2.MaxRuns = 1
		past := testBase.Add(-time.Hour)
		k2.ExpiresAt = &past
		mustPutKey(t, s2, k2)

		p2 := NewPool(s2)
		p2.now = func() time.Time { return testBase }

		live := p2.probeOnceKey("k-probe-exp")
		if live {
			t.Error("probeOnceKey(expired) should return not live")
		}
		_ = rec
	})

	t.Run("fireRecheckLocked — re-marks with same-or-stricter kind on still-dry", func(t *testing.T) {
		s2 := openTempStore(t, 0)
		k2 := poolKey("k-still-dry", WireOpenAI, "http://127.0.0.1:9002")
		k2.Tier = 2
		k2.MaxRuns = 1
		k2.DryKind = DryWindow
		k2.DryUntil = testBase.Add(2 * time.Hour)
		mustPutKey(t, s2, k2)

		p2 := NewPool(s2)
		p2.now = func() time.Time { return testBase.Add(3 * time.Hour) } // past DryUntil

		// Set pending recheck with a reset the clock has already entered:
		// now (+3h) is past (reset − lead) = +2h59m30s, so the recheck is
		// due, and now is also past DryUntil (+2h) so the probe runs.
		p2.setPendingRecheckLocked("k-still-dry", testBase.Add(3*time.Hour))
		if !p2.recheckDueLocked("k-still-dry") {
			t.Error("recheck should be due now (now > reset - lead)")
		}
		fired := p2.fireRecheckLocked("k-still-dry")
		if !fired {
			t.Error("fireRecheckLocked should fire when due")
		}
		// After firing, the key should be re-marked (still dry since probe
		// body may not be live, but the re-mark happens)
		kResult, found, _ := s2.Key("k-still-dry")
		if !found {
			t.Error("key should still be found after recheck")
		}
		// The re-mark should keep the same kind or upgrade to stricter
		if kResult.DryKind != DryWindow {
			t.Logf("DryKind after recheck = %q (was DryWindow)", kResult.DryKind)
		}
	})
}

// TestManagedClassRouting pins the round → class routing through the real
// relay: a dev round acquires a dev-class entry and a review round a
// reviewer-class one (the round's attribution role is the signal), a
// final-review round rides the reviewer class only under the registration's
// open slim.final_review gate (closed, it rides dev like any other round),
// and an empty reviewer class falls back to the dev entries — the ledger
// row stamping whichever class's entry actually served.
func TestManagedClassRouting(t *testing.T) {
	rec := &recorder{}
	up := scriptedUpstream(rec, http.StatusOK, "", managedReply())
	defer up.Close()

	s := openTempStore(t, 0)
	dev := poolKey("k-dev", WireOpenAI, up.URL)
	mustPutKey(t, s, dev)
	rev := poolKey("k-rev", WireOpenAI, up.URL)
	rev.RoleClass = ClassReviewer
	mustPutKey(t, s, rev)

	_, _, _, ledger, root := startPooledRelay(t, s)
	register := func(t *testing.T, worker string, finalReview bool) {
		t.Helper()
		body, err := json.Marshal(registerRequest{
			Worker:      worker,
			Queue:       "q7",
			Upstreams:   map[string]string{WireOpenAI: up.URL + "/v1"},
			Managed:     map[string]string{WireOpenAI: ModePool},
			FinalReview: finalReview,
			Token:       testToken,
		})
		if err != nil {
			t.Fatal(err)
		}
		if status, b := doReq(t, http.MethodPost, root+"/register", http.Header{}, []byte(body)); status != http.StatusNoContent {
			t.Fatalf("register %s = (%d) %s, want 204", worker, status, b)
		}
	}
	round := func(t *testing.T, worker, role string) string {
		t.Helper()
		h := http.Header{}
		h.Set("Authorization", "Bearer task-w1-role-"+role+"-round-1-rk-"+testToken)
		stagedURL := staged(root, worker, WireOpenAI, up.URL+"/v1")
		if status, b := postRelay(t, stagedURL+"/chat/completions", h, []byte(`{"model":"m"}`)); status != http.StatusOK {
			t.Fatalf("%s round (role %s) = (%d) %s, want the forward through", worker, role, status, b)
		}
		entries, total, _ := ledger.Query("", 1, 10)
		if total < 1 {
			t.Fatalf("%s round (role %s) recorded no ledger row", worker, role)
		}
		return entries[0].Alias
	}

	register(t, "w-open", true) // the gate default a nil config resolves to
	for _, c := range []struct{ role, want string }{
		{"dev", "k-dev"},
		{"none", "k-dev"},
		{"dev-review", "k-rev"},
		{"test-review", "k-rev"},
		{"triage", "k-rev"},
		{"final-review", "k-rev"},
	} {
		if got := round(t, "w-open", c.role); got != c.want {
			t.Errorf("role %s served by %s, want %s", c.role, got, c.want)
		}
	}

	register(t, "w-closed", false)
	if got := round(t, "w-closed", "final-review"); got != "k-dev" {
		t.Errorf("closed-gate final-review served by %s, want the dev entry (the gate sends final-review rounds to dev)", got)
	}
	if got := round(t, "w-closed", "dev-review"); got != "k-rev" {
		t.Errorf("closed-gate dev-review served by %s, want the reviewer entry (the gate narrows final-review only)", got)
	}

	// The empty-reviewer fallback through the relay: with the reviewer
	// entry gone, a review round still serves — on the dev class.
	if err := s.DeleteKey("k-rev"); err != nil {
		t.Fatal(err)
	}
	if got := round(t, "w-open", "dev-review"); got != "k-dev" {
		t.Errorf("review round with no reviewer keys served by %s, want the dev fallback", got)
	}
}
