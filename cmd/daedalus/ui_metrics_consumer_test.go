package main

import (
	"strings"
	"testing"
	"time"

	"github.com/ozzono/daedalus/internal/activities"
	"github.com/ozzono/daedalus/internal/metricsrelay"
)

// The consumer dimension's pins (D20/D18): the usage folds split by the
// consumer era the rows rode (a seat's rows never merge into a worker's),
// the derived tiles keep seat traffic out of the worker tile while the
// per-worker denominator counts distinct workers, the run-detail usage
// table names the serving pool entry per round, and the relay totals carry
// the consumer beside the worker name.

// TestFoldUsageSplitsConsumerEras pins the fold's consumer dimension: the
// same model folded from the unmanaged shape, a managed worker, and a seat
// lands as three rows — never summed into one — each stamped with the
// consumer era its calls rode.
func TestFoldUsageSplitsConsumerEras(t *testing.T) {
	now := time.Now()
	entries := []metricsrelay.Entry{
		{At: now.Add(-3 * time.Minute), Worker: "w", Model: "mA", InputTokens: 100, Status: 200},
		{At: now.Add(-2 * time.Minute), Worker: "w", ConsumerType: metricsrelay.ConsumerWorker, Alias: "k1",
			Model: "mA", InputTokens: 200, Status: 200},
		{At: now.Add(-time.Minute), Worker: "seat:ci", ConsumerType: metricsrelay.ConsumerSeat,
			Model: "mA", InputTokens: 300, Status: 200},
	}

	rows := foldUsage(entries, now, nil, usageModelKey)
	if len(rows) != 3 {
		t.Fatalf("model fold = %d rows, want the consumer eras separate", len(rows))
	}
	for i, want := range []string{"", metricsrelay.ConsumerSeat, metricsrelay.ConsumerWorker} {
		if rows[i].Key != "mA" || rows[i].Consumer != want {
			t.Errorf("row %d = (%q, consumer %q), want mA in consumer-ascending order with %q", i, rows[i].Key, rows[i].Consumer, want)
		}
	}
	if rows[0].In != 100 || rows[1].In != 300 || rows[2].In != 200 {
		t.Errorf("rows' inputs = %d/%d/%d, want each era's own tokens", rows[0].In, rows[1].In, rows[2].In)
	}

	// The worker fold splits the same way — a seat's rows sit under the
	// seat:ci pseudo-worker, never folded into a worker's row.
	wrows := foldUsage(entries, now, nil, usageWorkerKey)
	if len(wrows) != 3 || wrows[0].Key != "seat:ci" || wrows[1].Key != "w" || wrows[2].Key != "w" {
		t.Fatalf("worker fold = %+v, want the seat row beside the worker's two eras", wrows)
	}
	if wrows[0].Consumer != metricsrelay.ConsumerSeat || wrows[1].Consumer != "" || wrows[2].Consumer != metricsrelay.ConsumerWorker {
		t.Errorf("worker consumers = %q/%q/%q, want seat, unmanaged, worker", wrows[0].Consumer, wrows[1].Consumer, wrows[2].Consumer)
	}

	// The relay totals carry the consumer beside the worker name — the
	// dash's per-worker table renders the column.
	st := foldRelayTotals(entries, now)
	for _, r := range st.Worker {
		want := ""
		switch {
		case r.Worker == "seat:ci":
			want = metricsrelay.ConsumerSeat
		case r.Worker == "w" && r.In == 200: // the managed-era row
			want = metricsrelay.ConsumerWorker
		}
		if r.Consumer != want {
			t.Errorf("relay totals row %s (in %d) = consumer %q, want %q", r.Worker, r.In, r.Consumer, want)
		}
	}
}

// TestBuildTilesKeepSeatsOutOfTheWorkerTile pins the derived tiles'
// consumer split: seat traffic stays out of TokensPerWorker on both sides —
// not in the numerator, not in the distinct-worker denominator — while
// TokensPerRun stays all-source; and the denominator counts distinct relay
// workers, not rows, so one worker's unmanaged-era and managed-era rows are
// one worker.
func TestBuildTilesKeepSeatsOutOfTheWorkerTile(t *testing.T) {
	base := time.Now()
	entries := []metricsrelay.Entry{
		{At: base, Worker: "w-1", ConsumerType: metricsrelay.ConsumerWorker, Task: "t1",
			InputTokens: 60, OutputTokens: 40, Status: 200},
		{At: base, Worker: "seat:ci", ConsumerType: metricsrelay.ConsumerSeat,
			InputTokens: 900, OutputTokens: 100, Status: 200},
	}
	workers := foldUsage(entries, base, nil, usageWorkerKey)
	tiles := buildTiles(entries, workers)
	if tiles.TokensPerWorker != "100" {
		t.Errorf("TokensPerWorker = %q, want 100 (the worker's own traffic alone)", tiles.TokensPerWorker)
	}
	if tiles.TokensPerRun != "1.1k" {
		t.Errorf("TokensPerRun = %q, want 1.1k (all-source over the one keyed run)", tiles.TokensPerRun)
	}

	// The denominator is distinct workers: two era rows, one worker.
	eras := []metricsrelay.Entry{
		{At: base, Worker: "w", InputTokens: 100, Status: 200},
		{At: base, Worker: "w", ConsumerType: metricsrelay.ConsumerWorker, InputTokens: 200, Status: 200},
	}
	workerRows := foldUsage(eras, base, nil, usageWorkerKey)
	if len(workerRows) != 2 {
		t.Fatalf("worker fold = %d rows, want the eras separate", len(workerRows))
	}
	tiles = buildTiles(eras, workerRows)
	if tiles.TokensPerWorker != "300" {
		t.Errorf("TokensPerWorker = %q, want 300 (two rows, one worker)", tiles.TokensPerWorker)
	}
}

// TestRoundLedgerAliasesPinsThePerRoundFold pins the serving-entry column's
// fold: entries match the run by its scrubbed Task and fold per Round (the
// scheduled activity id), the ascending walk's last stamp wins (a round
// redirected mid-flight names the key that served it last), unattributed
// calls and another run's calls contribute nothing.
func TestRoundLedgerAliasesPinsThePerRoundFold(t *testing.T) {
	entries := []metricsrelay.Entry{
		{Task: "t1", Round: "4", Alias: "k1"},
		{Task: "t1", Round: "4", Alias: "k2"}, // the newest stamp wins
		{Task: "t1", Round: "5", Alias: ""},   // unattributed: no cell
		{Task: "t2", Round: "4", Alias: "k9"}, // another run's call
	}
	got := roundLedgerAliases(entries, "t1")
	if len(got) != 1 || got["4"] != "k2" {
		t.Errorf("roundLedgerAliases = %v, want only round 4 named by its last serving key", got)
	}
	if got := roundLedgerAliases(nil, "t1"); len(got) != 0 {
		t.Errorf("roundLedgerAliases(empty) = %v, want none", got)
	}
}

// TestUIRunDetailServingAliasColumn pins the run-detail usage table's Key
// column end to end (D18): a round's row names the pool entry its calls
// rode, a mid-flight redirect names the last one, an unattributed round
// renders the dash — the "why did this round use key X" answer.
func TestUIRunDetailServingAliasColumn(t *testing.T) {
	h := newUIHarness(t)
	const wid = "listq-iss9"
	setDetailRun(t, h, wid)
	at := time.Now().Add(-time.Hour)
	h.fake.wfHistory["run-"+wid] = append(h.fake.wfHistory["run-"+wid],
		uiScheduled(t, 4, at, "RunJailedClaudeActivity", activities.AgentRunInput{Agent: "pi", Role: activities.RoleDev}),
		completedEvent(t, 4, at.Add(time.Minute), activities.AgentRunResult{}),
		uiScheduled(t, 6, at.Add(2*time.Minute), "RunJailedClaudeActivity", activities.AgentRunInput{Agent: "pi", Role: activities.RoleDev}),
		completedEvent(t, 6, at.Add(3*time.Minute), activities.AgentRunResult{}),
		uiScheduled(t, 8, at.Add(4*time.Minute), "RunJailedClaudeActivity", activities.AgentRunInput{Agent: "pi", Role: activities.RoleDev}),
		completedEvent(t, 8, at.Add(5*time.Minute), activities.AgentRunResult{}),
	)

	base := time.Now().Add(-30 * time.Minute)
	task := wid
	h.led.Append(metricsrelay.Entry{At: base, Worker: "w", Wire: metricsrelay.WireAnthropic, Task: task,
		Round: "4", Alias: "k1", Model: "mA", InputTokens: 10, Status: 200})
	// Round 6 redirected mid-flight: k-a served first, k-b last — the row
	// names the key that served it last.
	h.led.Append(metricsrelay.Entry{At: base.Add(time.Minute), Worker: "w", Wire: metricsrelay.WireAnthropic, Task: task,
		Round: "6", Alias: "k-a", Model: "mA", InputTokens: 10, Status: 200})
	h.led.Append(metricsrelay.Entry{At: base.Add(2 * time.Minute), Worker: "w", Wire: metricsrelay.WireAnthropic, Task: task,
		Round: "6", Alias: "k-b", Model: "mA", InputTokens: 10, Status: 200})
	// Round 8 never rode the pool: no alias, the dash.

	out := h.get(t, "/runs/"+wid+"/run-"+wid)
	k1At, k2At := strings.Index(out, `data-th="Key">k1</td>`), strings.Index(out, `data-th="Key">k-b</td>`)
	dashAt := strings.Index(out, `data-th="Key">-</td>`)
	if k1At < 0 || k2At < 0 || dashAt < 0 {
		t.Fatalf("the usage table lost its serving-entry cells (k1@%d k-b@%d dash@%d):\n%s", k1At, k2At, dashAt, out)
	}
	// Round order 1..3: k1 (round 1), k-b (round 2, the redirect's last
	// stamp), then the dash (round 3).
	if !(k1At < k2At && k2At < dashAt) {
		t.Errorf("the serving-entry cells are out of round order (k1@%d k-b@%d dash@%d):\n%s", k1At, k2At, dashAt, out)
	}
	if strings.Contains(out, `data-th="Key">k-a</td>`) {
		t.Errorf("the redirected round named its first server, want the last:\n%s", out)
	}
	if !strings.Contains(out, `title="the serving pool entry the round's calls rode (D18) — the ledger fold's newest stamp">Key</th>`) {
		t.Errorf("the usage table lost its Key header:\n%s", out)
	}
	// The empty table's note row and the total row span the widened table.
	if !strings.Contains(out, `<td class="mcell p-3" colspan="7">Total cost</td>`) {
		t.Errorf("the usage table's total row lost its span:\n%s", out)
	}
}

// TestUIUsageTableRendersTheConsumerColumn pins the replicated usage
// table's consumer column: a seat's row renders "seat", a managed worker's
// "worker", the unmanaged shape the em-dash — the column the models page
// and the worker fold both carry.
func TestUIUsageTableRendersTheConsumerColumn(t *testing.T) {
	h := newUIHarness(t)
	now := time.Now()
	h.led.Append(metricsrelay.Entry{At: now.Add(-3 * time.Minute), Worker: "w", Model: "mA", InputTokens: 100, Status: 200})
	h.led.Append(metricsrelay.Entry{At: now.Add(-2 * time.Minute), Worker: "w", ConsumerType: metricsrelay.ConsumerWorker,
		Model: "mA", InputTokens: 200, Status: 200})
	h.led.Append(metricsrelay.Entry{At: now.Add(-time.Minute), Worker: "seat:ci", ConsumerType: metricsrelay.ConsumerSeat,
		Model: "mA", InputTokens: 300, Status: 200})

	out := h.get(t, "/models")
	for _, want := range []string{
		`<td class="mcell" data-th="Consumer">—</td>`,
		`<td class="mcell" data-th="Consumer">worker</td>`,
		`<td class="mcell" data-th="Consumer">seat</td>`,
		`<th scope="col">Consumer</th>`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("the usage table lost %q:\n%s", want, out)
		}
	}
}

// TestUIRelayTotalsRenderTheConsumerColumn pins the dash's per-worker
// table: the seat's row carries its consumer beside the pseudo-worker, the
// workers' rows the em-dash — seats listed beside, never merged into, the
// worker bands (D20).
func TestUIRelayTotalsRenderTheConsumerColumn(t *testing.T) {
	h := newUIHarness(t)
	now := time.Now()
	h.led.Append(metricsrelay.Entry{At: now.Add(-time.Minute), Worker: "w-a", InputTokens: 10, OutputTokens: 20, Status: 200})
	h.led.Append(metricsrelay.Entry{At: now.Add(-30 * time.Second), Worker: "seat:ci", ConsumerType: metricsrelay.ConsumerSeat,
		InputTokens: 7, OutputTokens: 8, Status: 200})

	out := h.get(t, "/metrics")
	if !strings.Contains(out, `<td class="py-1 mono">seat:ci</td><td class="text-xs">seat</td>`) {
		t.Errorf("the relay totals lost the seat's consumer row:\n%s", out)
	}
	if !strings.Contains(out, `<td class="py-1 mono">w-a</td><td class="text-xs">—</td>`) {
		t.Errorf("the relay totals lost the worker's dash consumer:\n%s", out)
	}
	if !strings.Contains(out, `Seats list beside the workers with their consumer type, never merged into them.`) {
		t.Errorf("the relay totals card lost its seats note:\n%s", out)
	}
}
