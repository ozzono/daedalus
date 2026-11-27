package metricsrelay

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The post-429 protocol's pins (D3): any serving-path 429 schedules its
// quota-status probe one minute out — riding the pendingRechecks machinery
// under the pending429Probes mark; the billing faces and every non-dry
// response schedule nothing; the scheduled probe fires forced, through the
// standing dry boundary the 429 set (re-classifying it), while a disabled
// or dry-permanent entry still never probes; and a quota check landing
// before the probe fires replaces the schedule — the provider-stated
// stamp ruling again until the next 429.

// TestPost429ServingPath pins the protocol's end-to-end face through the
// relay: a served round that comes back 429 stands the entry down, stamps
// the minute-out recheck under the 429 mark, refreshes the quota triple
// off the 429's own headers (the reactive provider's only quota source),
// and the fired probe — forced — re-admits the entry once the upstream
// answers live again.
func TestPost429ServingPath(t *testing.T) {
	resetAt := time.Now().Add(4 * time.Hour).UTC().Format(time.RFC3339)
	var hits int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&hits, 1) == 1 {
			h := w.Header()
			h.Set("Retry-After", "120")
			h.Set("anthropic-ratelimit-tokens-remaining", "2.5")
			h.Set("anthropic-ratelimit-tokens-limit", "10")
			h.Set("anthropic-ratelimit-tokens-reset", resetAt)
			w.WriteHeader(http.StatusTooManyRequests)
			w.Write([]byte(`{"error":{"type":"rate_limit_error"}}`))
			return
		}
		w.Write(managedReply())
	}))
	defer up.Close()

	s := openTempStore(t, 0)
	k := poolKey("k-429", WireOpenAI, up.URL)
	k.QuotaFormat = QuotaFormatOpenAI
	mustPutKey(t, s, k)
	_, p, _, _, root := startPooledRelay(t, s)
	// The clock override below races the live probe loop's reads of p.now,
	// and once it lands a tick could consume the minute-out recheck before
	// this test fires it — stop the loop (Close's stopProbes is idempotent
	// with this one).
	p.stopProbes()
	registerManagedWorker(t, root, "w-429", WireOpenAI, up.URL+"/v1", ModePool, 0)

	stagedURL := staged(root, "w-429", WireOpenAI, up.URL+"/v1")
	before := time.Now()
	status, body := postRelay(t, stagedURL+"/chat/completions", keyedHeader(WireOpenAI), []byte(`{"model":"m"}`))
	after := time.Now()
	if status != http.StatusTooManyRequests || !strings.Contains(string(body), "rate_limit_error") {
		t.Fatalf("dry reply = (%d) %s, want the provider's 429 verbatim", status, body)
	}

	stored, found, _ := s.Key("k-429")
	if !found || stored.DryKind != DryTransient {
		t.Fatalf("dry kind = %q (found %v), want the transient mark the 429 classifies", stored.DryKind, found)
	}
	if pending, ok := p.pendingRechecks["k-429"]; !ok ||
		pending.Before(before.Add(55*time.Second)) || pending.After(after.Add(65*time.Second)) {
		t.Errorf("pending recheck = %v, want the minute-out stamp (%v…%v)", pending, before.Add(time.Minute), after.Add(time.Minute))
	}
	if !p.pending429Probes["k-429"] {
		t.Error("the pending429Probes mark is missing — the probe would wait the dry boundary out instead of re-classifying it")
	}
	if stored.QuotaUsedPercentage != 75 {
		t.Errorf("percentage = %g, want 75 observed off the 429's own headers", stored.QuotaUsedPercentage)
	}
	wantReset, err := time.Parse(time.RFC3339, resetAt)
	if err != nil || !stored.QuotaResetTimestamp.Equal(wantReset) {
		t.Errorf("reset = %v (%v), want the header-stated stamp %v", stored.QuotaResetTimestamp, err, wantReset)
	}

	// The minute-out probe: due past its lead, still inside the dry
	// boundary the Retry-After set — only the 429 mark carries it through.
	p.now = func() time.Time { return time.Now().Add(45 * time.Second) }
	if !p.fireRecheckLocked("k-429") {
		t.Fatal("the post-429 probe did not fire when due")
	}
	if _, ok := p.pendingRechecks["k-429"]; ok {
		t.Error("the pending recheck survived its own firing")
	}
	if p.pending429Probes["k-429"] {
		t.Error("the 429 mark survived its firing — every later probe would now force through any boundary")
	}
	stored, _, _ = s.Key("k-429")
	if stored.DryKind != "" {
		t.Errorf("post-probe dry kind = %q, want the re-admit (the live probe re-classified the mark)", stored.DryKind)
	}
	// The verdict's trigger (UQ6) rides the probe too: for the reactive
	// format the quota check dials its own minimal probe — the documented
	// double-probe ponytail — so the stub sees the 429 round, the forced
	// probe, and the check's refresh.
	if got := atomic.LoadInt32(&hits); got != 3 {
		t.Errorf("upstream saw %d requests, want the 429 round, the forced probe, and the check's refresh probe", got)
	}
}

// TestPost429ScheduleFaces pins the schedule gate through the serving
// path's observer: a 429 is the one status that schedules — the billing
// faces (a 402 payment, a 403 carrying a limit_source marker) mark
// without a 429 and never poll again, the in-flight-budget 402 rides its
// own Retry-After, and a live answer schedules nothing.
func TestPost429ScheduleFaces(t *testing.T) {
	s := openTempStore(t, 0)
	r, p, _, _, _ := startPooledRelay(t, s)

	enrolled := func(t *testing.T, alias string) ManagedKey {
		t.Helper()
		k := poolKey(alias, WireOpenAI, "http://127.0.0.1:9001")
		mustPutKey(t, s, k)
		stored, found, err := s.Key(alias)
		if err != nil || !found {
			t.Fatalf("Key(%s) = (%v, %v, %v)", alias, stored, found, err)
		}
		return stored
	}
	observe := func(k *ManagedKey, fr forwardResult) {
		t.Helper()
		r.observeManaged(WireOpenAI, k, managedRecord{consumer: ConsumerWorker}, time.Now(), fr)
	}
	noSchedule := func(t *testing.T, alias string) {
		t.Helper()
		if _, ok := p.pendingRechecks[alias]; ok {
			t.Errorf("%s: a pending recheck was scheduled", alias)
		}
		if p.pending429Probes[alias] {
			t.Errorf("%s: the 429 mark was set", alias)
		}
	}

	k := enrolled(t, "k-billing")
	observe(&k, forwardResult{status: http.StatusPaymentRequired,
		body: []byte(`{"error":{"type":"insufficient_credits"}}`)})
	stored, _, _ := s.Key("k-billing")
	if stored.DryKind != DryPermanent || stored.Enabled {
		t.Errorf("billing face = (kind %q, enabled %v), want the permanent mark with the disable",
			stored.DryKind, stored.Enabled)
	}
	noSchedule(t, "k-billing")

	k = enrolled(t, "k-inflight")
	observe(&k, forwardResult{status: http.StatusPaymentRequired, retryAfter: "30",
		body: []byte(`{"error":{"metadata":{"limit_source":"openrouter_in_flight_budget"}}}`)})
	stored, _, _ = s.Key("k-inflight")
	if stored.DryKind != DryTransient || !stored.Enabled {
		t.Errorf("in-flight face = (kind %q, enabled %v), want the transient hold it self-clears",
			stored.DryKind, stored.Enabled)
	}
	noSchedule(t, "k-inflight")

	k = enrolled(t, "k-budget")
	observe(&k, forwardResult{status: http.StatusForbidden,
		body: []byte(`{"error":{"metadata":{"limit_source":"openrouter_daily_budget"}}}`)})
	stored, _, _ = s.Key("k-budget")
	if stored.DryKind != DryPermanent || stored.Enabled {
		t.Errorf("budget face = (kind %q, enabled %v), want the permanent mark with the disable",
			stored.DryKind, stored.Enabled)
	}
	noSchedule(t, "k-budget")

	k = enrolled(t, "k-live")
	observe(&k, forwardResult{status: http.StatusOK, body: managedReply()})
	stored, _, _ = s.Key("k-live")
	if stored.DryKind != "" {
		t.Errorf("live face = kind %q, want no mark at all", stored.DryKind)
	}
	noSchedule(t, "k-live")
}

// TestPost429ProbeForcing pins the firing arm's faces on probeOnceKey:
// without the mark a still-dry entry inside its boundary waits it out;
// the marked probe fires through that boundary — once, the mark dying
// with its firing — while a disabled or dry-permanent entry still never
// probes.
func TestPost429ProbeForcing(t *testing.T) {
	hits := int32(0)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Write(managedReply())
	}))
	defer up.Close()

	s := openTempStore(t, 0)
	p := NewPool(s)
	p.now = func() time.Time { return testBase }
	k := poolKey("k-forced", WireOpenAI, up.URL)
	k.DryKind = DryWindow
	k.DryUntil = testBase.Add(2 * time.Hour)
	mustPutKey(t, s, k)

	if p.probeOnceKey("k-forced") {
		t.Error("probeOnceKey inside the boundary = true, want the wait-it-out false")
	}
	if got := atomic.LoadInt32(&hits); got != 0 {
		t.Fatalf("the stub saw %d requests, want the boundary holding the probe", got)
	}

	// The marked probe forces through the boundary, and its firing
	// consumes the mark: the re-dried entry waits its new boundary out
	// again — only a fresh 429 forces once more.
	p.schedule429Recheck("k-forced", testBase)
	if !p.pending429Probes["k-forced"] {
		t.Fatal("seed: the schedule left no 429 mark")
	}
	if !p.probeOnceKey("k-forced") {
		t.Error("the post-429 probe did not fire through the standing dry boundary")
	}
	if stored, _, _ := s.Key("k-forced"); stored.DryKind != "" {
		t.Errorf("post-probe dry kind = %q, want the live probe's re-admit", stored.DryKind)
	}
	if err := s.SetKeyDry("k-forced", DryWindow, testBase.Add(2*time.Hour), testBase); err != nil {
		t.Fatalf("re-dry: %v", err)
	}
	if p.probeOnceKey("k-forced") {
		t.Error("probeOnceKey after the mark was consumed = true, want the boundary ruling again")
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Errorf("the stub saw %d requests, want exactly the one forced probe", got)
	}

	// A disabled entry never probes, the mark notwithstanding — the Q4
	// billing-face disable keeps it out of every polling path.
	if err := s.SetKeyEnabled("k-forced", false); err != nil {
		t.Fatalf("disable: %v", err)
	}
	p.schedule429Recheck("k-forced", testBase)
	if p.probeOnceKey("k-forced") {
		t.Error("a disabled entry probed through its 429 mark")
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Errorf("the stub saw %d requests, want the disable holding", got)
	}

	// So does a dry-permanent one (D19: never auto-revive).
	if err := s.SetKeyEnabled("k-forced", true); err != nil {
		t.Fatalf("re-enable: %v", err)
	}
	if err := s.SetKeyDry("k-forced", DryPermanent, time.Time{}, testBase); err != nil {
		t.Fatalf("permanent mark: %v", err)
	}
	p.schedule429Recheck("k-forced", testBase)
	if p.probeOnceKey("k-forced") {
		t.Error("a dry-permanent entry probed through its 429 mark")
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Errorf("the stub saw %d requests, want the permanent kind holding", got)
	}
}

// TestPost429MarkDiesWithTheSchedule pins setPendingRecheckLocked's
// replacement face: a quota check landing before the minute-out probe
// fires — here openRouterKeyCheck stamping the provider-stated reset —
// kills the 429 mark with the schedule it rode, so the refill-anchored
// recheck waits its boundary out like any other.
func TestPost429MarkDiesWithTheSchedule(t *testing.T) {
	var hits int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/v1/key" {
			w.Write([]byte(`{"data":{"limit":10,"limit_remaining":5,
				"budgets":[{"resets_at":"` + testBase.Add(6*time.Hour).Format(time.RFC3339) + `"}]}}`))
			return
		}
		w.WriteHeader(http.StatusTooManyRequests)
		w.Write([]byte(`{"error":{"type":"rate_limit_error"}}`))
	}))
	defer up.Close()

	s := openTempStore(t, 0)
	p := NewPool(s)
	p.now = func() time.Time { return testBase }
	k := poolKey("k-or", WireOpenAI, up.URL)
	k.DryKind = DryTransient
	k.DryUntil = testBase.Add(5 * time.Minute)
	k.Subscription = true
	k.QuotaFormat = QuotaFormatOpenRouterKey
	mustPutKey(t, s, k)

	p.schedule429Recheck("k-or", testBase)
	stated := testBase.Add(6 * time.Hour)
	if err := p.openRouterKeyCheck(&k); err != nil {
		t.Fatalf("openRouterKeyCheck: %v", err)
	}
	if pending := p.pendingRechecks["k-or"]; !pending.Equal(stated) {
		t.Errorf("pending recheck = %v, want the provider-stated reset %v", pending, stated)
	}
	if p.pending429Probes["k-or"] {
		t.Error("the 429 mark survived the check's schedule — the minute-out probe would still force")
	}
	// The refill recheck the check stamped waits the boundary out like any
	// other: without the 429 mark, a probe inside the boundary does not
	// fire — the standing dry-until rules until it passes.
	if p.probeOnceKey("k-or") {
		t.Error("probeOnceKey inside the boundary fired, want the wait-it-out false once the mark died")
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Errorf("the stub saw %d requests, want only the key face", got)
	}
}
