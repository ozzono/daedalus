// The managed key pool's dash-side orchestration loop (P3): assignment
// maintenance (D15), membership (D16), revival admissions and
// asleep-worker wakeup (D11/D16/D22/D25), and wedge detection feeding the
// relay-held stopped FIFO (D25). One goroutine in the dash process,
// ticked — the relay owns the dry state and the probing (D25), and this
// loop only reads it, in-process (D21), beside the worker registrations'
// dash-readable faces, the workers' published status files, and the run
// visibility attributes. Everything here is a locality hint, a wakeup, or
// a restart signal: assignments are never reservations (the relay's
// ephemeral redirect serves a hint-missing worker), runs are never
// resumed (the wake only ends a quota-heartbeat sleep — the retry then
// rides the relay's own gates), and seats appear in no path (a seat has
// no registration, no assignment, and no FIFO entry to find).
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"syscall"
	"time"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/ozzono/daedalus/internal/activities"
	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/metricsrelay"
)

// poolOrchTick is the loop's cadence. It sits well inside a worker's
// heartbeat (15s) so a registration lapse is seen within a few ticks, and
// well inside the shortest dry-kind default (5m) so a revival dispatch
// lags its boundary by seconds, not minutes.
const poolOrchTick = 15 * time.Second

// poolReleaseDebounce is how many consecutive no-work ticks a member
// shows before its assignment is released: one between-rounds gap must
// not churn a placement (the assignment is the cache-warmth hint D15
// keeps).
const poolReleaseDebounce = 2

// poolOrchestrator holds the loop's dependencies and its small cross-tick
// memory — the "at last check" faces the wedge predicate and the revival
// transitions diff against. All state is dash-local and re-derived from
// the store and the registry after a restart; nothing here persists.
type poolOrchestrator struct {
	pool     *metricsrelay.Pool
	registry *metricsrelay.Registry
	cfg      config.Config

	c  client.Client // dialed lazily; nil until the first success
	dc converter.DataConverter

	// lastReg remembers each managed worker's registration view from the
	// previous tick — the wedge predicate reads the "was registered, now
	// stale" transition and needs the wires, markers, and priority the
	// lapsed registration carried.
	lastReg map[string]metricsrelay.RegistrationView
	// lastLiveEntry remembers each entry's live face from the previous
	// tick — a false→true transition is the revival trigger (probe-pass,
	// operator re-enable, expiry edit all land here, since all three are
	// store-state changes the relay's own eligibility reads).
	lastLiveEntry map[string]bool
	// lastHeadroom remembers each wire's serving headroom from the
	// previous tick — growth wakes sleepers that beyond-capacity ticks
	// left asleep.
	lastHeadroom map[string]int
	// lastDry remembers each wire's all-dry face from the previous tick —
	// the "dry at last check" half of the wedge predicate.
	lastDry map[string]bool
	// noWork counts a member's consecutive no-work ticks (the release
	// debounce).
	noWork map[string]int
	// wedgeDone marks a worker already restarted for its current wedge,
	// cleared when its registration returns.
	wedgeDone map[string]bool
}

// runPoolOrchestrator ticks the loop until stop closes. Every tick is
// self-contained: a failed piece logs and the next tick retries, so no
// error can wedge the loop.
func runPoolOrchestrator(o poolOrchestrator, stop <-chan struct{}) {
	o.lastReg = map[string]metricsrelay.RegistrationView{}
	o.lastLiveEntry = map[string]bool{}
	o.lastHeadroom = map[string]int{}
	o.lastDry = map[string]bool{}
	o.noWork = map[string]int{}
	o.wedgeDone = map[string]bool{}
	o.dc = converter.GetDefaultDataConverter()
	ticker := time.NewTicker(poolOrchTick)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			if o.c != nil {
				o.c.Close()
			}
			return
		case <-ticker.C:
			o.tick()
		}
	}
}

// tick runs one orchestration pass: assignment maintenance, revival
// admissions with their admission-shaped wakeups, and wedge detection.
func (o *poolOrchestrator) tick() {
	store := o.pool.Store()
	if store == nil {
		return
	}
	views := o.registry.Views()
	keys, err := store.Keys()
	if err != nil {
		log.Printf("pool orchestration: read keys: %v", err)
		return
	}
	asg, err := store.Assignments()
	if err != nil {
		// A failed read is a skipped pass, never an empty one: maintaining
		// against no rows would re-place every working member and ignore the
		// standing budgets. Revival admissions and wedge detection are
		// assignments-blind and still run.
		log.Printf("pool orchestration: read assignments: %v", err)
	} else {
		o.maintainAssignments(views, keys, asg)
	}
	o.admitAndWake(views, keys)
	o.detectWedges(views, keys)
}

// poolWorkerStatus reads one worker's published status file, trusted only
// from a live pid within the staleness bound (collectWorkerRows' rule).
func poolWorkerStatus(name string) (st workerStatus, trusted bool) {
	data, err := os.ReadFile(filepath.Join(daemonDir, "worker-"+name+".status"))
	if err != nil {
		return workerStatus{}, false
	}
	if json.Unmarshal(data, &st) != nil {
		return workerStatus{}, false
	}
	if st.PID <= 0 || !pidAlive(st.PID) || time.Since(st.Updated) >= statusStaleAfter {
		return workerStatus{}, false
	}
	return st, true
}

// poolWorkerHasWork reports whether the worker's own status file shows
// work: a busy slot (a round in flight) or a round waiting for one. A
// stale file or a dead pid reads as no work — a dead worker holds no
// membership.
func poolWorkerHasWork(name string) bool {
	st, trusted := poolWorkerStatus(name)
	return trusted && (st.SlotsBusy > 0 || st.RoundsWaiting > 0)
}

// managedWireList returns the config's managed-key-pool wires in the fixed
// wire order the registration and staging vocabulary uses.
func managedWireList(cfg config.Config) []string {
	managed := cfg.ManagedWires()
	wires := make([]string, 0, len(managed))
	for _, w := range []string{metricsrelay.WireAnthropic, metricsrelay.WireOpenAI} {
		if _, ok := managed[w]; ok {
			wires = append(wires, w)
		}
	}
	return wires
}

// maintainAssignments keeps key_assignments aligned with the pool
// membership (D15/D16): a registered pool-mode worker with work is placed
// on the eligible key with the most free slots, tier-1 first, strict
// fill; beyond every cap the placement soft-overflows onto the
// least-loaded key (the hint is never a reservation); equal free slots
// and equal loads break on alias order, so a dash restart re-derives the
// same placement. A placement is sticky: a member keeps the row it has —
// re-deriving it against the live counts would chase whichever key has
// room and rewrite placements every tick — so only a worker with work
// and no row on the wire places, releases are the only removal path, and
// reassignment happens through that release and re-placement on a
// membership change, never mid-flight. Failures never rewrite anything —
// a dry key's assignments stand through the dry spell, its workers'
// traffic sheds via ephemeral redirects, and the stopped workers flow
// back onto their hints at revival. Releases ride membership only: a
// deregistered worker's rows go at once, a member gone idle goes after
// the debounce (and never while its wire is dry — work paused by a dry
// pool is not finished work). Every rule runs per class on the same
// machinery: dev and reviewer classes balance separately, each row a
// hint its own class's rounds read. Seats appear nowhere: they hold no
// registration and no assignment row.
func (o *poolOrchestrator) maintainAssignments(views []metricsrelay.RegistrationView, keys []metricsrelay.ManagedKey, asg []metricsrelay.KeyAssignment) {
	store := o.pool.Store()
	rows := map[string]map[string]map[string]string{} // worker → wire → class → current alias
	for _, a := range asg {
		if rows[a.Worker] == nil {
			rows[a.Worker] = map[string]map[string]string{}
		}
		if rows[a.Worker][a.Wire] == nil {
			rows[a.Worker][a.Wire] = map[string]string{}
		}
		rows[a.Worker][a.Wire][a.Class] = a.Alias
	}
	byWire := keysByWire(keys)
	dry := map[string]bool{}
	for _, wire := range []string{metricsrelay.WireAnthropic, metricsrelay.WireOpenAI} {
		dry[wire] = wireDry(byWire[wire])
	}
	// The work face is the worker's own — one status file per worker, not
	// one per wire — so it is read once per member per tick and the
	// debounce advances one step per tick however many wires the member
	// sits on. A member whose every pool wire is dry freezes instead:
	// work paused by a dry pool is not finished work, and counting those
	// ticks would spend placements the dry spell never finished with.
	hasWork := map[string]bool{}
	for _, v := range views {
		pool, live := false, false
		for wire, marker := range v.Managed {
			if marker != metricsrelay.ModePool {
				continue
			}
			pool = true
			live = live || !dry[wire]
		}
		if !pool {
			continue
		}
		work := poolWorkerHasWork(v.Worker)
		hasWork[v.Worker] = work
		if work {
			o.noWork[v.Worker] = 0
			continue
		}
		if live {
			o.noWork[v.Worker]++
		}
	}
	for wire, entries := range byWire {
		for _, class := range []string{metricsrelay.ClassDev, metricsrelay.ClassReviewer} {
			// A placement is a hint for its class only — the relay reads
			// it under the round's mapped class and acquire's filter
			// ignores any cross-class alias.
			classed := classedEntries(entries, class)
			var placing []string
			for _, v := range views {
				if v.Managed[wire] != metricsrelay.ModePool {
					continue // pinned workers never enter assignments (D8)
				}
				if hasWork[v.Worker] {
					// Sticky: only a member without a row places — an
					// idle one would place, debounce out, and place
					// again forever.
					if rows[v.Worker][wire][class] == "" {
						placing = append(placing, v.Worker)
					}
					continue
				}
			}
			sort.Strings(placing)
			// The placement budget counts every row of the class: a
			// stopped worker's hint holds its slot — its revival
			// admission lands exactly there.
			assigned := map[string]int{}
			for _, a := range asg {
				if a.Wire == wire && a.Class == class {
					assigned[a.Alias]++
				}
			}
			// Releases first, so a placement never lands on the stale
			// budget of rows this same pass is about to free: a member
			// idle past the debounce, and any row whose worker no longer
			// holds a live pool-mode registration on this wire
			// (deregistered, or re-registered pinned/unmanaged — leaving
			// the assignment pool is a membership change).
			for _, a := range asg {
				if a.Wire != wire || a.Class != class {
					continue
				}
				idle := o.noWork[a.Worker] >= poolReleaseDebounce
				gone := registrationMarker(a.Worker, wire, views) != metricsrelay.ModePool
				// The dry gate is the row's own, not the counter's: a
				// member idle while a live wire offers work counts toward
				// the debounce, and that count must never spend a dry
				// wire's row.
				if gone || (idle && !dry[wire]) {
					if err := store.DeleteAssignment(a.Worker, wire, class); err != nil {
						log.Printf("pool orchestration: release %s from %s/%s: %v", a.Worker, wire, class, err)
						continue
					}
					assigned[a.Alias]--
					if gone {
						delete(o.noWork, a.Worker)
					}
				}
			}
			desired := poolPlacements(placing, classed, assigned)
			for _, m := range placing {
				if alias, ok := desired[m]; ok {
					if err := store.SetAssignment(m, wire, class, alias); err != nil {
						log.Printf("pool orchestration: place %s on %s/%s/%s: %v", m, wire, class, alias, err)
					}
				}
			}
		}
	}
}

// registrationMarker returns one worker's pool marker for a wire from the
// live registration views ("" when the worker is not registered or not
// managed on that wire).
func registrationMarker(worker, wire string, views []metricsrelay.RegistrationView) string {
	for _, v := range views {
		if v.Worker == worker {
			return v.Managed[wire]
		}
	}
	return ""
}

// viewOf returns one worker's registration view, or nil.
func viewOf(worker string, views []metricsrelay.RegistrationView) *metricsrelay.RegistrationView {
	for i := range views {
		if views[i].Worker == worker {
			return &views[i]
		}
	}
	return nil
}

// keysByWire groups entries per wire, alias-ascending (the store's order).
func keysByWire(keys []metricsrelay.ManagedKey) map[string][]metricsrelay.ManagedKey {
	by := map[string][]metricsrelay.ManagedKey{}
	for _, k := range keys {
		by[k.Wire] = append(by[k.Wire], k)
	}
	return by
}

// entryPlacementEligible is the placement-side eligibility face: enabled,
// not dry, not expired — the relay's own per-request eligibility minus the
// model dimension, which a placement cannot know. A dry key takes no new
// placements but never loses the ones it has.
func entryPlacementEligible(k *metricsrelay.ManagedKey, now time.Time) bool {
	return k.Enabled && k.DryKind == "" && !k.Expired(now)
}

// wireDry reports whether the wire has no live capacity — every entry
// disabled, dry, or expired.
func wireDry(entries []metricsrelay.ManagedKey) bool {
	now := time.Now()
	for i := range entries {
		if entryPlacementEligible(&entries[i], now) {
			return false
		}
	}
	return true
}

// poolPlacements computes the D15 placement for one wire's members: for
// each member (stable name order) the eligible key with the most free
// slots, tier-1 first, strict fill (never a lower tier while a higher one
// has room); members beyond every cap soft-overflow onto the least-loaded
// key, round-robining as the overflow itself loads it. Equal free slots
// and equal loads break on alias order — the stable tie-break a dash
// restart re-derives. The caller passes only members without a row —
// placements are sticky (D15's cache-warmth hint) and releases are the
// only removal path — so a member with no eligible entry to sit on places
// nowhere and simply stays unplaced until one appears.
func poolPlacements(members []string, entries []metricsrelay.ManagedKey, assigned map[string]int) map[string]string {
	now := time.Now()
	type cand struct {
		alias    string
		tier     int
		cap      int
		assigned int
	}
	var cands []cand
	for i := range entries {
		k := &entries[i]
		if !entryPlacementEligible(k, now) {
			continue
		}
		cands = append(cands, cand{k.Alias, k.Tier, metricsrelay.EffectiveMaxWorkers(*k), assigned[k.Alias]})
	}
	desired := map[string]string{}
	for _, m := range members {
		// Strict fill: the first candidate in (tier, most-free, alias)
		// order with room — the placement budget is max workers (the
		// override or the tier default, D12).
		best := -1
		bestFree := 0
		for i, c := range cands {
			free := c.cap - c.assigned
			if free <= 0 {
				continue
			}
			if best < 0 || c.tier < cands[best].tier ||
				(c.tier == cands[best].tier && free > bestFree) ||
				(c.tier == cands[best].tier && free == bestFree && c.alias < cands[best].alias) {
				best = i
				bestFree = free
			}
		}
		if best < 0 {
			// Soft overflow: the least-loaded key (any tier — under
			// saturation the hint spreads load, it does not reserve),
			// alias breaking ties. The overflow's own placement loads the
			// key, so the next unplaceable member rotates onward.
			for i, c := range cands {
				if best < 0 || c.assigned < cands[best].assigned ||
					(c.assigned == cands[best].assigned && c.alias < cands[best].alias) {
					best = i
				}
			}
		}
		if best < 0 {
			continue // no eligible entry on this wire at all
		}
		cands[best].assigned++
		desired[m] = cands[best].alias
	}
	return desired
}

// admitAndWake runs the revival side: every wire with stopped workers
// queued, an entry that just came back live (probe-pass, operator
// re-enable, expiry edit), or headroom that just grew gets an admission
// pass. The pass is admission-shaped, never a broadcast: the relay-held
// FIFO is consumed in D22 priority-then-stop order, merged with the
// wire's registered sleepers (heartbeat-starved runs), each dispatch
// gated on live (probe-passed) keys and free serving headroom —
// dry-permanent and expired entries never dispatch, and a sleeper beyond
// current capacity stays asleep, waking as slots free on a later tick.
func (o *poolOrchestrator) admitAndWake(views []metricsrelay.RegistrationView, keys []metricsrelay.ManagedKey) {
	now := time.Now()
	byWire := keysByWire(keys)
	revived := map[string]bool{}
	for i := range keys {
		k := &keys[i]
		live := entryPlacementEligible(k, now)
		if live && !o.lastLiveEntry[k.Alias] {
			revived[k.Wire] = true
		}
		o.lastLiveEntry[k.Alias] = live
	}
	inflight := map[string]int{}
	for _, s := range o.pool.Snapshot() {
		inflight[s.Alias] = s.Inflight
	}
	headroom := map[string]int{}
	for wire, entries := range byWire {
		h := 0
		for i := range entries {
			k := &entries[i]
			if !entryPlacementEligible(k, now) {
				continue
			}
			if f := metricsrelay.EffectiveMaxRuns(*k) - inflight[k.Alias]; f > 0 {
				h += f
			}
		}
		headroom[wire] = h
	}

	stops := o.pool.TakeStops()
	byStopWire := map[string][]metricsrelay.PoolStop{}
	for _, st := range stops {
		byStopWire[st.Wire] = append(byStopWire[st.Wire], st)
	}
	passWires := map[string]bool{}
	for wire := range byStopWire {
		passWires[wire] = true
	}
	for wire := range revived {
		passWires[wire] = true
	}
	for wire, h := range headroom {
		if prev, seen := o.lastHeadroom[wire]; seen && h > prev {
			passWires[wire] = true
		}
	}
	o.lastHeadroom = headroom

	for wire := range passWires {
		o.admitWire(wire, byStopWire[wire], views, byWire[wire], headroom[wire])
	}
}

// admitWire dispatches one wire's revival. The queued stops and the
// registered sleepers merge into one candidate list ordered by D22
// consumer priority — FIFO members ahead of plain sleepers within a
// level, stop order then oldest starvation breaking ties — and each
// candidate wakes only while the wire's live headroom lasts, one unit per
// woken run.
func (o *poolOrchestrator) admitWire(wire string, stops []metricsrelay.PoolStop, views []metricsrelay.RegistrationView, entries []metricsrelay.ManagedKey, headroom int) {
	store := o.pool.Store()
	// Nothing live (or nothing free): everything stays queued or asleep —
	// a dispatch here would burn a heartbeat strike on a still-dry retry.
	if wireDry(entries) || headroom <= 0 {
		o.requeueStops(stops)
		return
	}
	type candidate struct {
		worker   string
		priority int
		queue    string
		marker   string
		stop     *metricsrelay.PoolStop
		lastAct  time.Time
		runs     []string
		discErr  error // run discovery failed — the runs are unknown, not absent
	}
	var cands []*candidate
	byWorker := map[string]*candidate{}
	// FIFO members first: their runs are discovered like any sleeper's,
	// their stop order carried for the within-level ordering.
	for i := range stops {
		st := &stops[i]
		v := viewOf(st.Worker, views)
		if v == nil || v.Managed[wire] == "" {
			// The worker's registration lapsed (the wedge path owns it) or
			// it left the wire: the stop waits in the queue — its runs may
			// still sleep, and a returning worker must find its place.
			o.requeueStops([]metricsrelay.PoolStop{*st})
			continue
		}
		if _, seen := byWorker[st.Worker]; seen {
			// A second stop for an already-candidated worker (the wedge
			// and the all-dry faces of one outage): keep the earliest.
			c := byWorker[st.Worker]
			if c.stop == nil || st.At.Before(c.stop.At) {
				c.stop = st
			}
			continue
		}
		c := &candidate{worker: st.Worker, priority: clampPoolPriority(st.Priority),
			queue: v.Queue, marker: v.Managed[wire], stop: st}
		c.runs, c.lastAct, c.discErr = o.sleepingRuns(v.Queue, v.Worker)
		cands = append(cands, c)
		byWorker[st.Worker] = c
	}
	for _, v := range views {
		if v.Managed[wire] == "" {
			continue
		}
		if _, seen := byWorker[v.Worker]; seen {
			continue
		}
		c := &candidate{worker: v.Worker, priority: clampPoolPriority(v.Priority),
			queue: v.Queue, marker: v.Managed[wire]}
		c.runs, c.lastAct, c.discErr = o.sleepingRuns(v.Queue, v.Worker)
		cands = append(cands, c)
		byWorker[v.Worker] = c
	}
	sort.Slice(cands, func(a, b int) bool {
		x, y := cands[a], cands[b]
		if x.priority != y.priority {
			return x.priority < y.priority
		}
		// FIFO members ahead of plain sleepers within a level; stop order,
		// then the sleeper's oldest starvation; worker name last.
		if (x.stop != nil) != (y.stop != nil) {
			return x.stop != nil
		}
		if x.stop != nil && y.stop != nil && !x.stop.At.Equal(y.stop.At) {
			return x.stop.At.Before(y.stop.At)
		}
		if !x.lastAct.Equal(y.lastAct) {
			return x.lastAct.Before(y.lastAct)
		}
		return x.worker < y.worker
	})

	used := 0
	var requeue []metricsrelay.PoolStop
	for _, c := range cands {
		budget := headroom - used
		if budget <= 0 {
			if c.stop != nil {
				requeue = append(requeue, *c.stop)
			}
			continue
		}
		if len(c.runs) == 0 {
			if c.discErr != nil {
				// Discovery failed (no Temporal client, a failed listing):
				// the runs are unknown, not absent — a FIFO member's stop
				// waits for a pass that can see them instead of being spent
				// as paid debt while its runs still sleep.
				if c.stop != nil {
					requeue = append(requeue, *c.stop)
				}
				continue
			}
			// Nothing sleeping: a running worker's stop is served debt
			// already paid — consumed (a new run re-enters through the
			// membership rules, not the FIFO).
			continue
		}
		wake := c.runs
		if len(wake) > budget {
			wake = wake[:budget]
		}
		for _, id := range wake {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := o.temporal().SignalWorkflow(ctx, id, "", "wakeup", "")
			cancel()
			if err != nil {
				log.Printf("pool orchestration: wake %s (worker %s, wire %s): %v", id, c.worker, wire, err)
			}
		}
		log.Printf("pool orchestration: wire %s revival — woke %d/%d sleeping run(s) on worker %s (priority %d)",
			wire, len(wake), len(c.runs), c.worker, c.priority)
		used += len(wake)
		// Flow the worker back on a full wake: pool-mode admissions place
		// immediately (most free slots, stable tie-break), so the woken
		// rounds arrive to a landed assignment instead of riding
		// redirects. A partial wake leaves the stop queued; the next
		// pass finishes the wake and lands the placement with it.
		if c.marker == metricsrelay.ModePool && len(wake) == len(c.runs) {
			// Per class, the tick's rules: each class without a row
			// places on its own entries and budget, so the woken rounds
			// arrive to a landed hint of their own class.
			for _, class := range []string{metricsrelay.ClassDev, metricsrelay.ClassReviewer} {
				if !rowsMissing(c.worker, wire, class, store) {
					continue
				}
				assigned := map[string]int{}
				if asg, err := store.Assignments(); err == nil {
					for _, a := range asg {
						if a.Wire == wire && a.Class == class {
							assigned[a.Alias]++
						}
					}
				}
				if alias, ok := poolPlacements([]string{c.worker}, classedEntries(entries, class), assigned)[c.worker]; ok {
					if err := store.SetAssignment(c.worker, wire, class, alias); err != nil {
						log.Printf("pool orchestration: place %s on %s/%s/%s: %v", c.worker, wire, class, alias, err)
					}
				}
			}
		}
		if len(wake) < len(c.runs) && c.stop != nil {
			requeue = append(requeue, *c.stop)
		}
	}
	o.requeueStops(requeue)
}

// rowsMissing reports whether the worker holds no assignment row for the
// class on the wire — the placement-on-revival condition.
func rowsMissing(worker, wire, class string, store *metricsrelay.Store) bool {
	_, found, err := store.Assignment(worker, wire, class)
	return err == nil && !found
}

// classedEntries filters one wire's entries to the hint class: reviewer
// rows for the reviewer class, everything else for dev — the placement
// face of the relay's own class scope (a placement is a hint for its
// class only).
func classedEntries(entries []metricsrelay.ManagedKey, class string) []metricsrelay.ManagedKey {
	out := make([]metricsrelay.ManagedKey, 0, len(entries))
	for _, k := range entries {
		if (k.RoleClass == metricsrelay.ClassReviewer) == (class == metricsrelay.ClassReviewer) {
			out = append(out, k)
		}
	}
	return out
}

// requeueStops pushes stops back into the relay-held FIFO (the pass
// consumed the whole queue; what it could not dispatch waits in stop
// order — PushStop keeps each (wire, worker, reason) entry's earliest
// stop, so the original order survives the round trip).
func (o *poolOrchestrator) requeueStops(stops []metricsrelay.PoolStop) {
	for _, st := range stops {
		o.pool.PushStop(st)
	}
}

// clampPoolPriority folds an out-of-range consumer priority onto the D22
// default, matching the relay's own clamp.
func clampPoolPriority(p int) int {
	if p < 1 || p > 3 {
		return 3
	}
	return p
}

// detectWedges pushes dash-side wedge detection into the relay-held FIFO
// (D25) and restarts the wedged worker through the existing idle-swap /
// drain semantics: a worker whose registration stood last tick and is
// stale now, on a wire dry at last check (or dry now), showing no live
// round, is a pool-caused wedge — its stop enters the FIFO (pool-mode
// wires) and a SIGHUP
// schedules the worker's own drain restart (idle workers re-exec on the
// spot; busy ones drain first — their own armed handler decides). A dead
// pid queues the stop and skips the signal: nothing to drain. Runs are
// never resumed by any of this, and there are no restarts on assignment
// change.
func (o *poolOrchestrator) detectWedges(views []metricsrelay.RegistrationView, keys []metricsrelay.ManagedKey) {
	nowDry := map[string]bool{}
	byWire := keysByWire(keys)
	// Both fixed wires, entry-less included: a wire with no store entries
	// is dry (wireDry is vacuously true on none) — an empty pool wedges
	// like a spent one.
	for _, wire := range []string{metricsrelay.WireAnthropic, metricsrelay.WireOpenAI} {
		nowDry[wire] = wireDry(byWire[wire])
	}
	anyDry := func(wires map[string]string) bool {
		for w := range wires {
			if o.lastDry[w] || nowDry[w] {
				return true
			}
		}
		return false
	}
	// Re-arm the wedge latch from this pass's registrations, not from
	// lastReg's membership: a lapse empties lastReg (the tracker rebuild
	// below keeps only live views), so a return tick must still clear the
	// latch even though the returned worker stands in no previous pass —
	// a latch left set across the return would drop the second lapse's
	// drain restart. Any current view re-arms, matching the "still" rule
	// in the loop below.
	for _, v := range views {
		o.wedgeDone[v.Worker] = false
	}
	for worker, prev := range o.lastReg {
		// "Still" is any live registration: a worker that re-registered
		// even unmanaged is alive and heartbeating — never a wedge.
		if viewOf(worker, views) != nil {
			continue
		}
		// Stale registration on a dry wire: the pool-caused wedge shape.
		if !anyDry(prev.Managed) {
			continue
		}
		// A worker inside its boot window (the registration retry belt) is
		// starting, not wedged — signaling it would turn its delayed boot
		// into a restart loop.
		if _, _, booting := workerBootingPhase(worker); booting {
			continue
		}
		pidFile, _, _ := daemonPaths(worker)
		pid, alive := readLivePid(pidFile)
		if st, trusted := poolWorkerStatus(worker); trusted && st.SlotsBusy > 0 {
			continue // a live round in flight — not this predicate's wedge
		}
		for wire := range prev.Managed {
			o.pool.PushStop(metricsrelay.PoolStop{
				Wire: wire, Worker: worker, Priority: clampPoolPriority(prev.Priority),
				Reason: metricsrelay.StopReasonWedge, At: time.Now(),
			})
		}
		if !alive || o.wedgeDone[worker] {
			continue // nothing to drain; the latch is belt-and-suspenders — lastReg's per-tick rebuild makes each lapse a single pass
		}
		if err := syscall.Kill(pid, syscall.SIGHUP); err != nil {
			log.Printf("pool orchestration: wedge restart signal for worker %s (pid %d): %v", worker, pid, err)
			continue
		}
		o.wedgeDone[worker] = true
		log.Printf("pool orchestration: worker %s wedged (pool dry, no live round, registration stale) — drain restart signaled (pid %d)", worker, pid)
	}
	// Advance the trackers: this tick's faces are the next tick's "at
	// last check".
	o.lastReg = map[string]metricsrelay.RegistrationView{}
	for _, v := range views {
		if len(v.Managed) > 0 {
			o.lastReg[v.Worker] = v
		}
	}
	o.lastDry = nowDry
}

// sleepingRuns lists the worker's provider-starved runs: the running
// workflows on its queue stamped DaedalusStatus=starved (the quota
// heartbeat's wait) whose scrubbed workflow id appears in the worker's
// recent ledger rows — the ledger is what attributes a queue's runs to
// the worker that dialed them. The oldest starvation stamp rides along
// as the within-level ordering. A discovery failure (no Temporal client,
// a failed listing) returns the error — an empty list with a nil error
// alone means "nothing sleeping"; the caller must not spend a stop on
// runs it could not see. Unstamped or foreign runs are never touched:
// waking one would only shorten a wait it did not need shortened.
func (o *poolOrchestrator) sleepingRuns(queue, worker string) (ids []string, oldest time.Time, err error) {
	c := o.temporal()
	if c == nil {
		return nil, time.Time{}, fmt.Errorf("temporal client unavailable")
	}
	if queue == "" {
		return nil, time.Time{}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	resp, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
		Namespace: "default",
		PageSize:  100,
		Query:     fmt.Sprintf("TaskQueue = '%s' AND ExecutionStatus = 'Running'", queue),
	})
	cancel()
	if err != nil {
		log.Printf("pool orchestration: list runs on %s: %v", queue, err)
		return nil, time.Time{}, err
	}
	tasks := o.recentTasks(worker)
	for _, info := range resp.GetExecutions() {
		vis := decodeRunVisibility(info.GetSearchAttributes(), o.dc)
		if vis.Status != "starved" {
			continue
		}
		id := info.GetExecution().GetWorkflowId()
		if tasks[activities.AttributionScrub.Replace(id)] {
			ids = append(ids, id)
			if at := vis.LastAt; oldest.IsZero() || at.Before(oldest) {
				oldest = at
			}
		}
	}
	return ids, oldest, nil
}

// recentTasks folds the worker's recent ledger rows into the set of
// scrubbed workflow ids it has dialed. Bounded to the newest page —
// a starved run older than that is a crawl the hourly heartbeat still
// serves.
func (o *poolOrchestrator) recentTasks(worker string) map[string]bool {
	store := o.pool.Store()
	if store == nil {
		return nil
	}
	entries, _, _ := store.Query(worker, 1, 200)
	tasks := map[string]bool{}
	for _, e := range entries {
		if e.Task != "" {
			tasks[e.Task] = true
		}
	}
	return tasks
}

// temporal dials the run-visibility client once and reuses it; a failed
// dial returns nil and the pass degrades (no wakeups this tick), the
// next tick retrying.
func (o *poolOrchestrator) temporal() client.Client {
	if o.c == nil {
		c, err := newClient(o.cfg)
		if err != nil {
			log.Printf("pool orchestration: temporal client: %v", err)
			return nil
		}
		o.c = c
	}
	return o.c
}
