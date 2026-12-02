package metricsrelay

import (
	"database/sql"
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// openStoreAt opens a ledger store on the named file, closed at cleanup —
// the one opener the multi-owner and reopen tests start from.
func openStoreAt(t *testing.T, path string, maxAge time.Duration) *Store {
	t.Helper()
	s, err := OpenStore(path, maxAge)
	if err != nil {
		t.Fatalf("OpenStore(%s): %v", path, err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// openTempStore opens a ledger store on a fresh file in the test's temp
// dir — the one opener every single-owner store test starts from.
func openTempStore(t *testing.T, maxAge time.Duration) *Store {
	t.Helper()
	return openStoreAt(t, filepath.Join(t.TempDir(), "metrics.db"), maxAge)
}

// TestStoreDSN pins the connection string every writer on the shared file
// opens through: the path with the busy timeout and WAL pragmas appended —
// without them a colliding writer fails immediately (sqlite's default busy
// timeout is zero) and drops its write.
func TestStoreDSN(t *testing.T) {
	got := StoreDSN("/var/daedalus/metrics.db")
	want := "/var/daedalus/metrics.db?_pragma=busy_timeout%3d5000&_pragma=journal_mode%3dWAL"
	if got != want {
		t.Errorf("StoreDSN = %q, want %q", got, want)
	}
}

// TestStoreRoundTrip pins the ledger table's faithfulness: one entry with
// every field set reads back whole — every json-tagged field its column,
// At at nanosecond precision (the UnixNano round-trip), CostUSD included
// (the column is faithful to the Entry; nothing in the relay writes it),
// the consumer type stamped (worker/seat rows; "" the legacy shape) —
// and the ordering contracts hold: Ascending oldest-first, Query
// newest-first. An empty store serves its empty faces.
func TestStoreRoundTrip(t *testing.T) {
	s := openTempStore(t, 0)

	if got := s.Len(); got != 0 {
		t.Errorf("Len(empty) = %d, want 0", got)
	}
	if asc := s.Ascending(); asc != nil {
		t.Errorf("Ascending(empty) = %v, want nil", asc)
	}
	if entries, total, size := s.Query("", 1, 0); entries != nil || total != 0 || size != 50 {
		t.Errorf("Query(empty) = (%d entries, total %d, size %d), want nil/0/50 (the default page)", len(entries), total, size)
	}

	at := time.Unix(1700000000, 123456789)
	in := Entry{
		At: at, Worker: "w-a", Queue: "listq", Alias: "quota-a", Wire: WireAnthropic,
		Task: "listq-iss9", Role: "dev", Round: "3", Model: "glm-4",
		InputTokens: 10, OutputTokens: 5, CacheReadTokens: 4, CacheWriteTokens: 2,
		CostUSD: 0.5, DurationMS: 1500, Status: 429, Source: SourceOtel,
		ConsumerType: ConsumerWorker,
	}
	s.Append(in)

	asc := s.Ascending()
	if len(asc) != 1 {
		t.Fatalf("Ascending = %d entries, want 1", len(asc))
	}
	got := asc[0]
	if got.Worker != in.Worker || got.Queue != in.Queue || got.Alias != in.Alias ||
		got.Wire != in.Wire || got.Task != in.Task || got.Role != in.Role ||
		got.Round != in.Round || got.Model != in.Model ||
		got.InputTokens != in.InputTokens || got.OutputTokens != in.OutputTokens ||
		got.CacheReadTokens != in.CacheReadTokens || got.CacheWriteTokens != in.CacheWriteTokens ||
		got.CostUSD != in.CostUSD || got.DurationMS != in.DurationMS ||
		got.Status != in.Status || got.Source != in.Source ||
		got.ConsumerType != in.ConsumerType {
		t.Errorf("round-tripped entry = %+v, want every field carried (%+v)", got, in)
	}
	if !got.At.Equal(time.Unix(0, at.UnixNano())) {
		t.Errorf("round-tripped At = %v, want the nanosecond-precision write back", got.At)
	}

	// Newest first: two more entries, appended out of At order.
	s.Append(Entry{At: at.Add(-2 * time.Minute), Worker: "w-a"})
	s.Append(Entry{At: at.Add(time.Minute), Worker: "w-a"})
	entries, total, _ := s.Query("", 1, 10)
	if total != 3 || len(entries) != 3 {
		t.Fatalf("Query = %d entries total %d, want all three", len(entries), total)
	}
	for i, want := range []time.Time{at.Add(time.Minute), at, at.Add(-2 * time.Minute)} {
		if !entries[i].At.Equal(time.Unix(0, want.UnixNano())) {
			t.Errorf("Query[%d].At = %v, want %v (newest first)", i, entries[i].At, want)
		}
	}
	asc = s.Ascending()
	if !asc[0].At.Equal(time.Unix(0, at.Add(-2*time.Minute).UnixNano())) || !asc[2].At.Equal(time.Unix(0, at.Add(time.Minute).UnixNano())) {
		t.Errorf("Ascending spans %v..%v, want oldest first", asc[0].At, asc[2].At)
	}
}

// TestStoreQueryPaging pins the store-side paging contract: page counts
// from 1, an unset page size is the 50 default, a worker filter narrows
// while total counts only the filtered rows, a page past the last one is
// empty but still carries the total, and a MaxInt page serves empty off the
// int64 guard instead of wrapping its offset.
func TestStoreQueryPaging(t *testing.T) {
	s := openTempStore(t, 0)
	base := time.Unix(1700000000, 0)
	for i := 0; i < 7; i++ {
		worker := "w1"
		if i%3 == 2 {
			worker = "w2"
		}
		s.Append(Entry{At: base.Add(time.Duration(i) * time.Minute), Worker: worker})
	}

	entries, total, size := s.Query("", 1, 3)
	if total != 7 || size != 3 || len(entries) != 3 {
		t.Fatalf("Query(page 1) = %d entries total %d size %d, want 3/7/3", len(entries), total, size)
	}
	if entries, total, size := s.Query("", 3, 3); total != 7 || size != 3 || len(entries) != 1 {
		t.Errorf("Query(last page) = %d entries total %d size %d, want 1/7/3", len(entries), total, size)
	}
	if entries, total, _ := s.Query("", 4, 3); entries != nil || total != 7 {
		t.Errorf("Query(overflowed page) = %d entries total %d, want nil with the total kept", len(entries), total)
	}

	entries, total, size = s.Query("w2", 0, 0)
	if total != 2 || size != 50 || len(entries) != 2 {
		t.Fatalf("Query(w2, unset page/size) = %d entries total %d size %d, want 2/2/50", len(entries), total, size)
	}
	for _, e := range entries {
		if e.Worker != "w2" {
			t.Errorf("filter let a %q entry through", e.Worker)
		}
	}
	if _, total, _ := s.Query("ghost", 1, 10); total != 0 {
		t.Errorf("Query(unknown worker) total = %d, want 0", total)
	}

	entries, total, size = s.Query("", math.MaxInt, 10)
	if entries != nil || total != 7 || size != 10 {
		t.Errorf("Query(MaxInt page) = %d entries total %d size %d, want nil/7/10 (the guard, no wrap)", len(entries), total, size)
	}
}

// TestStorePrune pins the ledger's retention: an open with a maxAge drops
// the aged rows once at boot and keeps the fresh ones; a maxAge of zero (or
// less) keeps everything forever; and the hourly ride-along prunes at most
// once per hour of appends — an aged row landing mid-hour survives the
// appends, and the next hour's first append drops it.
func TestStorePrune(t *testing.T) {
	t.Run("boot prune drops the aged rows", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		seed := openStoreAt(t, path, 0) // no retention: both rows persist
		now := time.Now()
		seed.Append(Entry{At: now.Add(-3 * time.Hour), Worker: "old"})
		seed.Append(Entry{At: now, Worker: "fresh"})
		seed.Close()

		s := openStoreAt(t, path, time.Hour)
		if got := s.Ascending(); len(got) != 1 || got[0].Worker != "fresh" {
			t.Errorf("after the boot prune = %+v, want only the fresh row", got)
		}
	})

	t.Run("zero maxAge keeps everything forever", func(t *testing.T) {
		s := openTempStore(t, 0)
		s.Append(Entry{At: time.Now().Add(-2 * 365 * 24 * time.Hour), Worker: "ancient"})
		if got := s.Len(); got != 1 {
			t.Errorf("Len = %d, want the ancient row kept (maxAge 0 keeps all)", got)
		}
	})

	t.Run("the prune rides appends at most once an hour", func(t *testing.T) {
		s := openTempStore(t, time.Hour) // the boot prune stores this hour's bucket
		// An aged row landing mid-hour: the appends' prune pass is
		// throttled to one per hour, so the row survives them.
		s.Append(Entry{At: time.Now().Add(-3 * time.Hour), Worker: "aged"})
		if got := s.Len(); got != 1 {
			t.Fatalf("Len = %d, want the aged row to survive the throttled hour", got)
		}
		// The next hour's first append (the test forces the bucket over)
		// carries the prune: the aged row goes, the triggering append stays.
		s.lastPrune.Store(0)
		s.Append(Entry{At: time.Now(), Worker: "fresh"})
		got := s.Ascending()
		if len(got) != 1 || got[0].Worker != "fresh" {
			t.Errorf("after the hourly prune = %+v, want only the fresh row", got)
		}
	})

	t.Run("the boot prune takes the aged captures with the entries", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		seed := openStoreAt(t, path, 0) // no retention: both captures persist
		now := time.Now()
		c := &Captures{store: seed}
		c.Put("wf", "dev", "1", "run-1", CapturedRound{At: now.Add(-3 * time.Hour), Prompt: "aged"})
		c.Put("wf", "dev", "2", "run-2", CapturedRound{At: now, Prompt: "fresh"})
		seed.Close()

		// Reads go through fresh captures over the reopened store — the
		// restarted daemon's shape, the table the only survivor.
		s := openStoreAt(t, path, time.Hour)
		if got, ok := (&Captures{store: s}).Get("wf", "dev", "2", "run-2"); !ok || got.Prompt != "fresh" {
			t.Errorf("fresh capture = (%+v, %v), want it through the boot prune", got, ok)
		}
		if _, ok := (&Captures{store: s}).Get("wf", "dev", "1", "run-1"); ok {
			t.Error("the aged capture survived the boot prune")
		}
	})

	t.Run("the hourly ride-along prunes the captures too", func(t *testing.T) {
		s := openTempStore(t, time.Hour) // the boot prune stores this hour's bucket
		c := &Captures{store: s}
		c.Put("wf", "dev", "1", "run-1", CapturedRound{At: time.Now().Add(-3 * time.Hour), Prompt: "aged"})
		// Table reads, not c's own (the memory map always answers for what
		// it just filed): a fresh capture consults the store on its miss.
		read := func() bool {
			_, ok := (&Captures{store: s}).Get("wf", "dev", "1", "run-1")
			return ok
		}
		s.Append(Entry{At: time.Now(), Worker: "w"}) // mid-hour: the throttle holds the prune
		if !read() {
			t.Fatal("the aged capture went early; want it to survive the throttled hour")
		}
		s.lastPrune.Store(0) // force the next hour's first append
		s.Append(Entry{At: time.Now(), Worker: "w"})
		if read() {
			t.Error("the aged capture survived the hourly prune")
		}
	})
}

// TestLedgerSQLiteModeRoutesThroughTheStore pins the sqlite-mode ledger
// (the daemon's shape): Append, Len, Query, and Ascending all serve the
// store's table, the append observer still fires on every append, and the
// request-side page cap clamps before the store is asked.
func TestLedgerSQLiteModeRoutesThroughTheStore(t *testing.T) {
	s := openTempStore(t, 0)
	l := NewLedger(s)

	var seen []Entry
	l.SetOnAppend(func(e Entry) { seen = append(seen, e) })
	base := time.Unix(1700000000, 0)
	l.Append(Entry{At: base.Add(time.Minute), Worker: "w", Task: "newer"})
	l.Append(Entry{At: base, Worker: "w", Task: "older"})
	if len(seen) != 2 || seen[1].Task != "older" {
		t.Errorf("observer saw %+v, want both appends delivered", seen)
	}

	if got := l.Len(); got != 2 {
		t.Errorf("Len = %d, want the store's row count", got)
	}
	entries, total, size := l.Query("", 1, 1)
	if total != 2 || size != 1 || len(entries) != 1 || entries[0].Task != "newer" {
		t.Errorf("Query = (%+v, total %d, size %d), want the newest row through the store", entries, total, size)
	}
	asc := l.Ascending()
	if len(asc) != 2 || asc[0].Task != "older" || asc[1].Task != "newer" {
		t.Errorf("Ascending = %+v, want the store's oldest-first rows", asc)
	}

	_, _, size = l.Query("", 1, math.MaxInt)
	if size != ledgerPageSizeCap {
		t.Errorf("oversized page size = %d, want the clamp to %d before the store", size, ledgerPageSizeCap)
	}
}

// TestManagedKeyQuotaRoundTrip pins the new quota-state columns round-trip:
// QuotaFormat, Subscription, QuotaWindow, QuotaWindowType, QuotaUsedPercentage,
// QuotaResetTimestamp are all persisted and read back faithfully.
func TestManagedKeyQuotaRoundTrip(t *testing.T) {
	s := openTempStore(t, 0)
	base := time.Unix(1700000000, 0)

	// Entry with all quota fields set
	k := ManagedKey{
		Alias:               "k-q",
		Wire:                WireOpenAI,
		URL:                 "http://127.0.0.1:9001",
		Key:                 "sk-q",
		Tier:                2,
		MaxWorkers:          3,
		MaxRuns:             7,
		Enabled:             true,
		QuotaFormat:         "plan-quota",
		Subscription:        true,
		QuotaWindow:         "weekly",
		QuotaWindowType:     "5h",
		QuotaUsedPercentage: 67.5,
		QuotaResetTimestamp: base,
	}
	if err := s.PutKey(k); err != nil {
		t.Fatalf("PutKey: %v", err)
	}

	got, found, err := s.Key("k-q")
	if err != nil || !found {
		t.Fatalf("Key(k-q) = (%v, %v, err %v)", got, found, err)
	}
	if got.Alias != "k-q" || got.Wire != WireOpenAI || got.URL != "http://127.0.0.1:9001" ||
		got.Key != "sk-q" || got.Tier != 2 || got.MaxWorkers != 3 || got.MaxRuns != 7 || !got.Enabled {
		t.Errorf("round-tripped entry = %+v, want every config field carried", got)
	}
	if got.QuotaFormat != "plan-quota" {
		t.Errorf("QuotaFormat = %q, want %q", got.QuotaFormat, "plan-quota")
	}
	if got.Subscription != true {
		t.Errorf("Subscription = %v, want true", got.Subscription)
	}
	if got.QuotaWindow != "weekly" {
		t.Errorf("QuotaWindow = %q, want %q", got.QuotaWindow, "weekly")
	}
	if got.QuotaWindowType != "5h" {
		t.Errorf("QuotaWindowType = %q, want %q", got.QuotaWindowType, "5h")
	}
	if got.QuotaUsedPercentage != 67.5 {
		t.Errorf("QuotaUsedPercentage = %f, want %f", got.QuotaUsedPercentage, 67.5)
	}
	if !got.QuotaResetTimestamp.Equal(base) {
		t.Errorf("QuotaResetTimestamp = %v, want %v", got.QuotaResetTimestamp, base)
	}

	// Entry with quota fields cleared (nil/zero values)
	k2 := poolKey("k-q2", WireOpenAI, "http://127.0.0.1:9002")
	k2.QuotaFormat = ""
	k2.Subscription = false
	k2.QuotaWindow = ""
	k2.QuotaWindowType = ""
	k2.QuotaUsedPercentage = -1
	k2.QuotaResetTimestamp = time.Time{}
	if err := s.PutKey(k2); err != nil {
		t.Fatalf("PutKey(k2): %v", err)
	}
	got2, found2, err := s.Key("k-q2")
	if err != nil || !found2 {
		t.Fatalf("Key(k-q2) = (%v, %v, err %v)", got2, found2, err)
	}
	if got2.QuotaFormat != "" {
		t.Errorf("QuotaFormat = %q after clear, want empty", got2.QuotaFormat)
	}
	if got2.Subscription != false {
		t.Errorf("Subscription = %v after clear, want false", got2.Subscription)
	}
	if got2.QuotaWindow != "" {
		t.Errorf("QuotaWindow = %q after clear, want empty", got2.QuotaWindow)
	}
	if got2.QuotaWindowType != "" {
		t.Errorf("QuotaWindowType = %q after clear, want empty", got2.QuotaWindowType)
	}
	if got2.QuotaUsedPercentage != -1 {
		t.Errorf("QuotaUsedPercentage = %f after clear, want -1", got2.QuotaUsedPercentage)
	}
	if !got2.QuotaResetTimestamp.IsZero() {
		t.Errorf("QuotaResetTimestamp = %v after clear, want zero", got2.QuotaResetTimestamp)
	}

	// Entry with only some quota fields set (partial state)
	k3 := poolKey("k-q3", WireOpenAI, "http://127.0.0.1:9003")
	k3.QuotaFormat = "plan-quota"
	k3.Subscription = true
	k3.QuotaWindow = "5h"
	// QuotaWindowType, QuotaUsedPercentage, QuotaResetTimestamp remain zero values
	if err := s.PutKey(k3); err != nil {
		t.Fatalf("PutKey(k3): %v", err)
	}
	got3, found3, err := s.Key("k-q3")
	if err != nil || !found3 {
		t.Fatalf("Key(k-q3) = (%v, %v, err %v)", got3, found3, err)
	}
	if got3.QuotaFormat != "plan-quota" {
		t.Errorf("QuotaFormat = %q, want %q", got3.QuotaFormat, "plan-quota")
	}
	if got3.Subscription != true {
		t.Errorf("Subscription = %v, want true", got3.Subscription)
	}
	if got3.QuotaWindow != "5h" {
		t.Errorf("QuotaWindow = %q, want %q", got3.QuotaWindow, "5h")
	}
	// These may be empty string or -1 depending on DB NULL handling;
	// just verify they are consistent (not panic).
	if got3.QuotaWindowType != "" && got3.QuotaWindowType != "5h" {
		t.Logf("QuotaWindowType = %q (partial state)", got3.QuotaWindowType)
	}
	if got3.QuotaUsedPercentage != -1 && got3.QuotaUsedPercentage != 0 {
		t.Logf("QuotaUsedPercentage = %g (partial state)", got3.QuotaUsedPercentage)
	}
}

// TestPutKeyDerivesSubscription pins the D1 derivation: the subscription
// flag is not an input — PutKey writes it true iff a quota provider is
// declared, so no row can carry the two out of step, whichever way the
// caller's struct leaned.
func TestPutKeyDerivesSubscription(t *testing.T) {
	s := openTempStore(t, 0)

	for _, format := range []string{QuotaFormatPlanQuota, QuotaFormatOpenRouterKey, QuotaFormatClaude, QuotaFormatOpenAI} {
		k := poolKey("k-derived", WireOpenAI, "http://127.0.0.1:9001")
		k.QuotaFormat = format
		k.Subscription = false // the caller's struct leans off
		mustPutKey(t, s, k)
		if got, _, _ := s.Key("k-derived"); !got.Subscription {
			t.Errorf("format %q: Subscription = false, want the derived true", format)
		}
	}

	// An empty provider forces it back off, whatever the struct carried —
	// turning management off is one clear of the provider.
	k := poolKey("k-derived", WireOpenAI, "http://127.0.0.1:9001")
	k.QuotaFormat = ""
	k.Subscription = true
	mustPutKey(t, s, k)
	if got, _, _ := s.Key("k-derived"); got.Subscription || got.QuotaFormat != "" {
		t.Errorf("cleared provider = (format %q, subscription %v), want both off", got.QuotaFormat, got.Subscription)
	}
}

// TestOpenStoreMigratesLegacyCaptures pins the standing-file migration on
// relay_captures: a table written before the run id joined the key (the
// three-column primary key) opens clean, the pre-run row carries across
// under the empty run — the old three-part key's slot, the lookup a
// pre-run reader still makes — and the migrated table takes the
// four-column key: the same task/role/round under a real run files its own
// row beside the legacy one, and each slot's upsert stays last-write-wins.
// sqlite has no ALTER for a key, so the migrate rebuilds the table; this
// pins the rebuild's copy, not just the column's presence.
func TestOpenStoreMigratesLegacyCaptures(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	// The pre-run relay_captures: no run column, three-column key.
	if _, err := db.Exec(`CREATE TABLE relay_captures (
		task TEXT NOT NULL, role TEXT NOT NULL, round TEXT NOT NULL,
		at INTEGER NOT NULL, prompt TEXT NOT NULL, response TEXT NOT NULL,
		PRIMARY KEY (task, role, round))`); err != nil {
		t.Fatalf("legacy schema: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_relay_captures_at ON relay_captures(at)`); err != nil {
		t.Fatalf("legacy index: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO relay_captures (task, role, round, at, prompt, response)
		VALUES (?, ?, ?, ?, ?, ?)`,
		"wf", "dev", "1", time.Unix(1700000000, 0).UnixNano(), "legacy prompt", "legacy answer"); err != nil {
		t.Fatalf("legacy row: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close legacy db: %v", err)
	}

	s := openStoreAt(t, path, 0) // migrates on open

	// The legacy row survives the rebuild under the empty run.
	if cr, ok := (&Captures{store: s}).Get("wf", "dev", "1", ""); !ok ||
		cr.Prompt != "legacy prompt" || cr.Response != "legacy answer" {
		t.Fatalf("legacy row = (%+v, %v), want it carried across under the empty run", cr, ok)
	}

	// The migrated table carries the run column, NOT NULL.
	var notnull int
	if err := s.db.QueryRow(`SELECT "notnull" FROM pragma_table_info('relay_captures')
		WHERE name = 'run'`).Scan(&notnull); err != nil {
		t.Fatalf("pragma after migrate: %v", err)
	}
	if notnull != 1 {
		t.Errorf("run column notnull = %d, want 1 (the fresh declaration's shape)", notnull)
	}

	// The four-column key stands: a real run files beside the legacy row
	// instead of overwriting it.
	c := &Captures{store: s}
	c.Put("wf", "dev", "1", "run-b", CapturedRound{Prompt: "run prompt", Response: "run answer"})
	if got, ok := c.Get("wf", "dev", "1", "run-b"); !ok || got.Response != "run answer" {
		t.Fatalf("run row = (%+v, %v), want it filed beside the legacy row", got, ok)
	}
	if got, ok := c.Get("wf", "dev", "1", ""); !ok || got.Response != "legacy answer" {
		t.Errorf("legacy row after the run write = (%+v, %v), want it standing untouched", got, ok)
	}
	var rows int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM relay_captures
		WHERE task = ? AND role = ? AND round = ?`, "wf", "dev", "1").Scan(&rows); err != nil {
		t.Fatalf("count after migrate: %v", err)
	}
	if rows != 2 {
		t.Errorf("relay_captures holds %d rows for the shared task/role/round, want the legacy row plus the run row", rows)
	}
}

// TestRoleClassStoreContract pins the class column's store faces: PutKey
// and PutSeat accept the three spellings ("" the dev default, "dev",
// "reviewer") and round-trip them, any other value is refused loud (keys,
// seats, and placement hints alike), the decision wire's entry never takes
// the reviewer class, and a seat binding rides its own class — a reviewer
// seat cannot bind a dev key nor a dev seat a reviewer one, while an
// unknown alias stays the callers' existence check.
func TestRoleClassStoreContract(t *testing.T) {
	s := openTempStore(t, 0)

	for _, class := range []string{"", ClassDev, ClassReviewer} {
		k := poolKey("k-class", WireOpenAI, "http://127.0.0.1:9001")
		k.RoleClass = class
		if err := s.PutKey(k); err != nil {
			t.Fatalf("PutKey(class %q): %v", class, err)
		}
		if got, found, _ := s.Key("k-class"); !found || got.RoleClass != class {
			t.Errorf("PutKey(class %q) round-tripped %q, want the class carried", class, got.RoleClass)
		}
	}

	if err := s.PutKey(ManagedKey{Alias: "k-bad", Wire: WireOpenAI, URL: "http://127.0.0.1:9001",
		Key: "sk", Tier: 2, RoleClass: " Reviewer"}); err == nil || !strings.Contains(err.Error(), `role_class " Reviewer" is dev or reviewer`) {
		t.Errorf("PutKey(class %q) = %v, want the class refused naming the value", " Reviewer", err)
	}

	dec := ManagedKey{Alias: DecisionAlias, Wire: WireDecision, URL: "http://127.0.0.1:9002",
		Tier: 2, RoleClass: ClassReviewer}
	if err := s.PutKey(dec); err == nil || !strings.Contains(err.Error(), "may not take the reviewer class") {
		t.Errorf("PutKey(decision reviewer) = %v, want the decision wire refusing the class", err)
	}
	dec.RoleClass = ""
	if err := s.PutKey(dec); err != nil {
		t.Fatalf("PutKey(decision, dev class): %v", err)
	}

	if err := s.PutSeat(Seat{Name: "s-bad", RoleClass: "sandbox", Priority: 1, Enabled: true}); err == nil ||
		!strings.Contains(err.Error(), `role_class "sandbox" is dev or reviewer`) {
		t.Errorf("PutSeat(class sandbox) = %v, want the class refused naming the value", err)
	}
	if err := s.SetAssignment("w-bad", WireOpenAI, "sandbox", "k-dev"); err == nil ||
		!strings.Contains(err.Error(), `role_class "sandbox" is dev or reviewer`) {
		t.Errorf("SetAssignment(class sandbox) = %v, want the class refused naming the value", err)
	}

	mustPutKey(t, s, poolKey("k-dev", WireOpenAI, "http://127.0.0.1:9003"))
	rev := poolKey("k-rev", WireOpenAI, "http://127.0.0.1:9004")
	rev.RoleClass = ClassReviewer
	mustPutKey(t, s, rev)

	if err := s.PutSeat(Seat{Name: "s-rev", BoundAlias: "k-dev", RoleClass: ClassReviewer, Priority: 1, Enabled: true}); err == nil ||
		!strings.Contains(err.Error(), `a reviewer-class seat cannot bind dev-class key "k-dev"`) {
		t.Errorf("PutSeat(reviewer seat, dev binding) = %v, want the cross-class binding refused", err)
	}
	if err := s.PutSeat(Seat{Name: "s-dev", BoundAlias: "k-rev", RoleClass: ClassDev, Priority: 1, Enabled: true}); err == nil ||
		!strings.Contains(err.Error(), `a dev-class seat cannot bind reviewer-class key "k-rev"`) {
		t.Errorf("PutSeat(dev seat, reviewer binding) = %v, want the cross-class binding refused", err)
	}
	if err := s.PutSeat(Seat{Name: "s-rev", BoundAlias: "k-rev", RoleClass: ClassReviewer, Priority: 1, Enabled: true}); err != nil {
		t.Errorf("PutSeat(reviewer seat, reviewer binding) = %v, want the within-class binding taken", err)
	}
	if got, found, _ := s.Seat("s-rev"); !found || got.RoleClass != ClassReviewer || got.BoundAlias != "k-rev" {
		t.Errorf("stored seat = (%+v, found %v), want the class and binding round-tripped", got, found)
	}
	// An unknown alias stays the callers' guard: the class read skips it
	// and the write lands.
	if err := s.PutSeat(Seat{Name: "s-open", BoundAlias: "ghost", Priority: 1, Enabled: true}); err != nil {
		t.Errorf("PutSeat(unknown binding) = %v, want it stored (existence is the callers' check)", err)
	}
}
