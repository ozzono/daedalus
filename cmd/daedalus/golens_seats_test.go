package main

import (
	"net/http"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/metricsrelay"
)

// The seat telemetry's pins (D20) and the managed bands' layout pins
// (D10): the per-append feed records per-seat and per-seat-model children
// for seat rows only, and the layout sync places the Managed keys and Seats
// bands from the pool's store — purely additive beside the non-pooled
// vocabulary, with the D18 alias collision placing its panel once.

// TestFeedGolensEntrySlicesSeatMetrics pins the feed's seat faces: a seat
// row's five per-seat counters and its per-seat-model counters fold per
// append; a model-less seat call (the failure) moves the seat's counters
// but feeds no per-seat-model slice; and the unmanaged and worker shapes
// never grow seat slices, even when an unmanaged row carries a seat-shaped
// worker name.
func TestFeedGolensEntrySlicesSeatMetrics(t *testing.T) {
	useDaemonDir(t)
	reg, err := startGolens(golensMemoryConfig())
	if err != nil {
		t.Fatalf("startGolens: %v", err)
	}
	defer reg.Close()
	srv := newUIServer(config.Config{}, &metricsrelay.Ledger{}, reg, nil)

	srv.feedGolensEntry(metricsrelay.Entry{
		Worker: "seat:ci", ConsumerType: metricsrelay.ConsumerSeat, Wire: metricsrelay.WireOpenAI, Model: "mA",
		InputTokens: 1000, OutputTokens: 200, CacheReadTokens: 300, CacheWriteTokens: 40, DurationMS: 1500, Status: 200,
	})
	srv.feedGolensEntry(metricsrelay.Entry{
		Worker: "seat:ci", ConsumerType: metricsrelay.ConsumerSeat, Wire: metricsrelay.WireAnthropic,
		InputTokens: 10, OutputTokens: 5, Status: 401, // model-less: the failure
	})

	// The per-seat slices fold both calls.
	awaitCounter(t, reg, seatMetricName(golensKIn, "ci"), 1010)
	awaitCounter(t, reg, seatMetricName(golensKOut, "ci"), 205)
	awaitCounter(t, reg, seatMetricName(golensKRead, "ci"), 300)
	awaitCounter(t, reg, seatMetricName(golensKWrite, "ci"), 40)
	awaitCounter(t, reg, seatMetricName(golensKRequests, "ci"), 2)

	// The per-seat-model slices fold the named model's call alone.
	awaitCounter(t, reg, seatModelMetricName(golensKIn, "ci", "mA"), 1000)
	awaitCounter(t, reg, seatModelMetricName(golensKOut, "ci", "mA"), 200)
	awaitCounter(t, reg, seatModelMetricName(golensKRequests, "ci", "mA"), 1)
	// The model-less call fed no per-seat-model slice — nothing to break
	// down (its second feed call is converged above, so this absence is a
	// decision, not a race).
	awaitMetricAbsent(t, reg, seatModelMetricName(golensKRequests, "ci", modelUnknown))

	// The unmanaged shape never grows seat slices, even with a seat-shaped
	// worker name; the worker shape neither.
	srv.feedGolensEntry(metricsrelay.Entry{Worker: "seat:ghost", Wire: metricsrelay.WireAnthropic,
		InputTokens: 7, Status: 200})
	srv.feedGolensEntry(metricsrelay.Entry{Worker: "w-a", ConsumerType: metricsrelay.ConsumerWorker,
		Wire: metricsrelay.WireAnthropic, InputTokens: 9, Status: 200})
	// Both calls are over once their request counters fold; the absences
	// below are decisions, not races.
	awaitCounter(t, reg, workerMetricName(golensKRequests, "seat:ghost"), 1)
	awaitCounter(t, reg, workerMetricName(golensKRequests, "w-a"), 1)
	awaitMetricAbsent(t, reg, seatMetricName(golensKRequests, "ghost"))
}

// TestGolensSyncLayoutPlacesTheManagedBands pins the layout sync's pool
// vocabulary: the Managed keys band places the enrolled entries' per-alias
// panels, the Seats band places the seats' panels plus the (seat, model)
// pairs the ledger's seat rows actually carried, the D18 alias collision
// places its panel once — in the config alias band it reached first — and
// the shapes that must never pair (an unmanaged seat-shaped worker, a
// model-less seat call) place nothing.
func TestGolensSyncLayoutPlacesTheManagedBands(t *testing.T) {
	dir := useDaemonDir(t)
	reg, err := startGolens(golensMemoryConfig())
	if err != nil {
		t.Fatalf("startGolens: %v", err)
	}
	defer reg.Close()
	store, err := metricsrelay.OpenStore(filepath.Join(dir, "metrics.db"), 0)
	if err != nil {
		t.Fatalf("open the pool store: %v", err)
	}
	defer store.Close()

	cfg := config.Config{WorkerID: "w-a"}
	cfg.Provider = &config.ProviderConfig{KeyAlias: "k1"}
	led := &metricsrelay.Ledger{}
	srv := newUIServer(cfg, led, reg, nil)
	srv.mstore = store // the daemon's own wiring order: the store precedes the sync

	// The pool's vocabulary: k1 (colliding with the config's key_alias)
	// and k2, plus one seat bound to k2.
	for _, alias := range []string{"k1", "k2"} {
		k := metricsrelay.ManagedKey{Alias: alias, Wire: metricsrelay.WireAnthropic,
			URL: "http://u.example", Key: "sk-" + alias, Tier: 2, Enabled: true}
		if err := store.PutKey(k); err != nil {
			t.Fatalf("PutKey(%s): %v", alias, err)
		}
	}
	st := metricsrelay.Seat{Name: "ci", BoundAlias: "k2", Priority: 1, Enabled: true}
	if err := store.PutSeat(st); err != nil {
		t.Fatalf("PutSeat: %v", err)
	}

	// The seat traffic naming the one (seat, model) pair, beside the
	// shapes that must never pair: an unmanaged row with a seat-shaped
	// worker name, and a model-less seat call.
	now := time.Now()
	led.Append(metricsrelay.Entry{At: now, Worker: "seat:ci", ConsumerType: metricsrelay.ConsumerSeat,
		Wire: metricsrelay.WireAnthropic, Model: "m-b", InputTokens: 10, Status: 200})
	led.Append(metricsrelay.Entry{At: now, Worker: "seat:fake",
		Wire: metricsrelay.WireAnthropic, Model: "m-fake", InputTokens: 10, Status: 200})
	led.Append(metricsrelay.Entry{At: now, Worker: "seat:ci", ConsumerType: metricsrelay.ConsumerSeat,
		Wire: metricsrelay.WireAnthropic, Status: 401})

	srv.golensSyncLayout()

	doc, err := golensConfigDoc(reg, http.MethodGet, nil)
	if err != nil {
		t.Fatalf("read the layout document: %v", err)
	}

	// The non-pooled alias band is exactly as the config vocabulary lays
	// it — the pool's bands are purely additive beside it (D10).
	aliases, ok := sectionByID(doc.Sections, golensSectionAliases)
	if !ok {
		t.Fatal("the config alias band is missing")
	}
	wantAlias := make([]string, 0, len(golensSlices)-1)
	for _, sl := range golensSlices[:len(golensSlices)-1] {
		wantAlias = append(wantAlias, aliasMetricName(sl.kind, "k1"))
	}
	if !slices.Equal(aliases.Items, wantAlias) {
		t.Errorf("alias band items = %v, want %v", aliases.Items, wantAlias)
	}

	// The managed keys band places the pool's own vocabulary; the k1
	// collision places once — in the alias band it reached first.
	managed, ok := sectionByID(doc.Sections, golensSectionManaged)
	if !ok {
		t.Fatal("the managed keys band is missing")
	}
	wantManaged := make([]string, 0, len(golensSlices)-1)
	for _, sl := range golensSlices[:len(golensSlices)-1] {
		wantManaged = append(wantManaged, aliasMetricName(sl.kind, "k2"))
	}
	if !slices.Equal(managed.Items, wantManaged) {
		t.Errorf("managed keys band items = %v, want only k2's slices %v (k1 placed in the alias band)", managed.Items, wantManaged)
	}

	// The seats band: the seat's slices, then the traffic's pair — the
	// model vocabulary is the ledger's, not the config's.
	seats, ok := sectionByID(doc.Sections, golensSectionSeats)
	if !ok {
		t.Fatal("the seats band is missing")
	}
	wantSeats := make([]string, 0, 2*(len(golensSlices)-1))
	for _, sl := range golensSlices[:len(golensSlices)-1] {
		wantSeats = append(wantSeats, seatMetricName(sl.kind, "ci"))
	}
	for _, sl := range golensSlices[:len(golensSlices)-1] {
		wantSeats = append(wantSeats, seatModelMetricName(sl.kind, "ci", "m-b"))
	}
	if !slices.Equal(seats.Items, wantSeats) {
		t.Errorf("seats band items = %v, want the seat's slices then the traffic's pair %v", seats.Items, wantSeats)
	}

	// The band's children registered as counters, ready for the feed.
	for _, name := range []string{
		seatMetricName(golensKRequests, "ci"),
		seatModelMetricName(golensKIn, "ci", "m-b"),
		aliasMetricName(golensKRequests, "k2"),
	} {
		if _, ok := reg.Snapshot(name); !ok {
			t.Errorf("the metric %s is not registered", name)
		}
	}

	// One place each: the module's PUT validator refuses a panel in two
	// bands, so the merged document must never carry a duplicate.
	sectionRefsOnce(t, doc.Sections)
}

// TestGolensSyncLayoutSkipsTheManagedBandsWithoutAPool pins the additive
// bands' absence faces: without a store wired (memory mode) and with a
// wired store holding nothing enrolled, the sync places neither band.
func TestGolensSyncLayoutSkipsTheManagedBandsWithoutAPool(t *testing.T) {
	t.Run("no store wired places nothing", func(t *testing.T) {
		useDaemonDir(t)
		reg, err := startGolens(golensMemoryConfig())
		if err != nil {
			t.Fatalf("startGolens: %v", err)
		}
		defer reg.Close()
		srv := newUIServer(config.Config{}, &metricsrelay.Ledger{}, reg, nil)
		srv.golensSyncLayout()

		doc, err := golensConfigDoc(reg, http.MethodGet, nil)
		if err != nil {
			t.Fatalf("read the layout document: %v", err)
		}
		for _, id := range []string{golensSectionManaged, golensSectionSeats} {
			if _, ok := sectionByID(doc.Sections, id); ok {
				t.Errorf("the %s band placed without a store", id)
			}
		}
	})

	t.Run("an empty store places nothing", func(t *testing.T) {
		dir := useDaemonDir(t)
		reg, err := startGolens(golensMemoryConfig())
		if err != nil {
			t.Fatalf("startGolens: %v", err)
		}
		defer reg.Close()
		store, err := metricsrelay.OpenStore(filepath.Join(dir, "metrics.db"), 0)
		if err != nil {
			t.Fatalf("open the pool store: %v", err)
		}
		defer store.Close()
		srv := newUIServer(config.Config{}, &metricsrelay.Ledger{}, reg, nil)
		srv.mstore = store
		srv.golensSyncLayout()

		doc, err := golensConfigDoc(reg, http.MethodGet, nil)
		if err != nil {
			t.Fatalf("read the layout document: %v", err)
		}
		for _, id := range []string{golensSectionManaged, golensSectionSeats} {
			if _, ok := sectionByID(doc.Sections, id); ok {
				t.Errorf("the %s band placed with nothing enrolled", id)
			}
		}
	})
}
