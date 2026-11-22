package metricsrelay

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// The Q4 billing faces and the quota-check dispatch's pins: a 403 with a
// limit_source marker classifies permanent and OpenRouter's in-flight-
// budget 402 is the one transient carve-out; every permanent mark also
// disables (and a disabled entry generates no probe and no quota traffic);
// the check dispatch routes each declared format to its own endpoint with
// the openrouter-key mapping's faces; and the refill-anchored recheck
// rides the anchor's boundary on both checks.

// TestClassifyDryBillingFaces pins the Q4 classifier faces: a 402, a
// structured billing type, and a 403 carrying a limit_source marker are
// all permanent (markDry disables them); OpenRouter's in-flight-budget
// 402 is the carve-out — it rides the transient path from its own markers,
// never disables. The OpenRouter error shape also states its resets one
// level deeper (error.metadata), and the first present reset key still
// decides.
func TestClassifyDryBillingFaces(t *testing.T) {
	metadata := func(limitSource, resetsAt string) []byte {
		fields := ""
		if limitSource != "" {
			fields += fmt.Sprintf(`"limit_source":%q`, limitSource)
		}
		if resetsAt != "" {
			if fields != "" {
				fields += ","
			}
			fields += fmt.Sprintf(`"resets_at":%q`, resetsAt)
		}
		return []byte(fmt.Sprintf(`{"error":{"type":"rate_limit_error","metadata":{%s}}}`, fields))
	}
	future := testBase.Add(2 * time.Hour).Format(time.RFC3339)
	for _, c := range []struct {
		name      string
		status    int
		retry     string
		body      []byte
		wantKind  string
		wantUntil time.Time
		wantDry   bool
	}{
		{"403 with a budget marker is permanent", http.StatusForbidden, "",
			metadata("openrouter_credits_insufficient", ""), DryPermanent, time.Time{}, true},
		{"an empty marker is no marker at all", http.StatusForbidden, "",
			metadata("", ""), "", time.Time{}, false},
		{"in-flight 402 rides its Retry-After", http.StatusPaymentRequired, "300",
			metadata("openrouter_in_flight_budget", ""), DryTransient, testBase.Add(300 * time.Second), true},
		{"in-flight 402 rides a metadata-stated reset", http.StatusPaymentRequired, "",
			metadata("openrouter_in_flight_budget", future), DryWindow, testBase.Add(2 * time.Hour), true},
		{"in-flight 402 without markers reads the default", http.StatusPaymentRequired, "",
			metadata("openrouter_in_flight_budget", ""), DryTransient, testBase.Add(dryTransientDefault), true},
		{"a 402 with any other marker stays permanent", http.StatusPaymentRequired, "",
			metadata("openrouter_credits_insufficient", ""), DryPermanent, time.Time{}, true},
		{"429 reads resets from the error metadata", http.StatusTooManyRequests, "",
			metadata("", future), DryWindow, testBase.Add(2 * time.Hour), true},
		{"the error-level reset decides before metadata", http.StatusTooManyRequests, "",
			[]byte(fmt.Sprintf(`{"error":{"resets_at":"garbage","metadata":{"resets_at":%q}}}`, future)),
			DryWindow, testBase.Add(dryWindowDefault), true},
		{"a 429 marker without a reset is no billing face", http.StatusTooManyRequests, "",
			metadata("openrouter_credits_insufficient", ""), DryTransient, testBase.Add(dryTransientDefault), true},
	} {
		kind, until, dry := classifyDry(c.status, c.retry, c.body, testBase)
		if kind != c.wantKind || dry != c.wantDry || !until.Equal(c.wantUntil) {
			t.Errorf("%s: classifyDry = (%s until %v dry %v), want (%s until %v dry %v)",
				c.name, kind, until, dry, c.wantKind, c.wantUntil, c.wantDry)
		}
	}
}

// TestMarkDryDisablesBillingFaces pins the Q4 disable: every permanent
// mark also flips the row's enabled flag off — the entry drops out of the
// pool beside its dry mark — while any other mark leaves the flag alone.
func TestMarkDryDisablesBillingFaces(t *testing.T) {
	s := openTempStore(t, 0)
	p := NewPool(s)
	mustPutKey(t, s, poolKey("k-perm", WireOpenAI, "http://127.0.0.1:9001"))
	mustPutKey(t, s, poolKey("k-win", WireOpenAI, "http://127.0.0.1:9002"))

	p.markDry("k-perm", DryPermanent, time.Time{}, testBase)
	got, found, _ := s.Key("k-perm")
	if !found || got.DryKind != DryPermanent {
		t.Fatalf("permanent mark = (found %v, kind %q), want the mark stored", found, got.DryKind)
	}
	if got.Enabled {
		t.Error("the billing-face disable did not land — the entry must sit on both faces")
	}

	until := testBase.Add(5 * time.Hour)
	p.markDry("k-win", DryWindow, until, testBase)
	if got, found, _ = s.Key("k-win"); !found || got.DryKind != DryWindow || !got.Enabled {
		t.Errorf("window mark = (found %v, kind %q, enabled %v), want the mark without a disable",
			found, got.DryKind, got.Enabled)
	}

	// The carve-out through the whole probe path: the in-flight-budget 402
	// re-marks transient at its own boundary and never disables, and the
	// face itself never enters the refill-anchored scheduler.
	t.Run("the in-flight 402 never disables and never schedules", func(t *testing.T) {
		rec := &recorder{}
		up := scriptedUpstream(rec, http.StatusPaymentRequired, "300",
			[]byte(`{"error":{"metadata":{"limit_source":"openrouter_in_flight_budget"}}}`))
		defer up.Close()
		s2 := openTempStore(t, 0)
		p2 := NewPool(s2)
		k := poolKey("k-inflight", WireOpenAI, up.URL)
		k.DryKind = DryTransient
		k.DryUntil = time.Now().Add(-time.Minute) // at its revival boundary
		mustPutKey(t, s2, k)

		p2.probePass()

		stored, found, _ := s2.Key("k-inflight")
		if !found || stored.DryKind != DryTransient || !stored.Enabled {
			t.Errorf("post-probe = (found %v, kind %q, enabled %v), want the transient re-mark without a disable",
				found, stored.DryKind, stored.Enabled)
		}
		if until := time.Until(stored.DryUntil); until < 290*time.Second || until > 300*time.Second {
			t.Errorf("dry until = %v from now, want the in-flight face's own Retry-After boundary", until)
		}
		if pending := p2.pendingRechecks["k-inflight"]; !pending.IsZero() {
			t.Errorf("pending recheck = %v, want none (the transient face never schedules)", pending)
		}
	})
}

// TestSetKeyEnabledTargetedWrite pins the disable write's targeting: the
// flip touches only the enabled column — the dry state, the quota triple,
// and the LRU stamp a concurrent writer may have just set all survive —
// and the manual flip is the path back.
func TestSetKeyEnabledTargetedWrite(t *testing.T) {
	s := openTempStore(t, 0)
	k := poolKey("k", WireOpenAI, "http://127.0.0.1:9001")
	mustPutKey(t, s, k)
	reset := testBase.Add(time.Hour)
	if err := s.SetKeyDry("k", DryWeek, testBase.Add(48*time.Hour), testBase); err != nil {
		t.Fatalf("SetKeyDry: %v", err)
	}
	if err := s.SetKeyQuotaState("k", "5h", 42.5, reset); err != nil {
		t.Fatalf("SetKeyQuotaState: %v", err)
	}
	if err := s.MarkKeyUsed("k", testBase); err != nil {
		t.Fatalf("MarkKeyUsed: %v", err)
	}

	if err := s.SetKeyEnabled("k", false); err != nil {
		t.Fatalf("SetKeyEnabled(false): %v", err)
	}
	got, found, _ := s.Key("k")
	if !found || got.Enabled {
		t.Fatalf("post-flip = (found %v, enabled %v), want the entry disabled", found, got.Enabled)
	}
	if got.DryKind != DryWeek || got.QuotaUsedPercentage != 42.5 ||
		got.QuotaWindowType != "5h" || !got.QuotaResetTimestamp.Equal(reset) || !got.LastUsed.Equal(testBase) {
		t.Errorf("post-flip row = %+v, want the dry state, quota triple, and stamp all untouched", got)
	}

	if err := s.SetKeyEnabled("k", true); err != nil {
		t.Fatalf("SetKeyEnabled(true): %v", err)
	}
	if got, _, _ = s.Key("k"); !got.Enabled {
		t.Error("the manual re-enable did not land")
	}
}

// TestDisabledEntryNeverPolls pins the exclusion half of the Q4 disable:
// a disabled entry never probes (the on-demand recheck and the operator's
// check-now alike) and never generates quota traffic — the fresh row's
// enabled flag gates, not the caller's copy the probe may just have
// disabled.
func TestDisabledEntryNeverPolls(t *testing.T) {
	t.Run("probeOnceKey refuses a disabled entry before any dial", func(t *testing.T) {
		rec := &recorder{}
		up := stubUpstream(rec, http.StatusOK, []byte(`{}`))
		defer up.Close()
		s := openTempStore(t, 0)
		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		off := poolKey("k-off", WireOpenAI, up.URL)
		off.Enabled = false
		off.DryKind = DryTransient
		off.DryUntil = testBase.Add(-time.Minute) // past its revival boundary
		mustPutKey(t, s, off)

		if p.probeOnceKey("k-off") {
			t.Error("probeOnceKey(disabled) = true, want the exclusion")
		}
		if got := len(rec.all()); got != 0 {
			t.Errorf("the stub saw %d requests, want none for the disabled entry", got)
		}
	})

	t.Run("check-now skips the disabled entry", func(t *testing.T) {
		rec := &recorder{}
		up := scriptedUpstream(rec, http.StatusTooManyRequests, "60", []byte(`{}`))
		defer up.Close()
		s := openTempStore(t, 0)
		off := poolKey("k-off", WireOpenAI, up.URL)
		off.Enabled = false
		off.DryKind = DryTransient
		off.DryUntil = time.Now().Add(-time.Minute)
		mustPutKey(t, s, off)
		on := poolKey("k-on", WireOpenAI, up.URL)
		on.DryKind = DryTransient
		on.DryUntil = time.Now().Add(-time.Minute)
		mustPutKey(t, s, on)
		_, _, _, _, root := startPooledRelay(t, s)

		status, body := doReq(t, http.MethodGet, root+"/pool/check", http.Header{}, nil)
		if status != http.StatusOK {
			t.Fatalf("check-now = %d (%s), want 200", status, body)
		}
		var doc struct {
			Checked  int `json:"checked"`
			StillDry int `json:"still-dry"`
			Revived  int `json:"revived"`
		}
		if err := json.Unmarshal([]byte(body), &doc); err != nil {
			t.Fatalf("decode check-now %s: %v", body, err)
		}
		if doc.Checked != 1 || doc.StillDry != 1 || doc.Revived != 0 {
			t.Errorf("check-now = %+v, want only the enabled entry checked and still dry", doc)
		}
		if got := len(rec.all()); got != 1 {
			t.Errorf("the stub saw %d requests, want exactly the enabled entry's probe", got)
		}
	})

	t.Run("the quota check gates on the fresh row's enabled flag", func(t *testing.T) {
		rec := &recorder{}
		up := stubUpstream(rec, http.StatusOK,
			[]byte(`{"limits":[{"type":"TOKENS_LIMIT","percentage":10}]}`))
		defer up.Close()
		s := openTempStore(t, 0)
		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		off := poolKey("k-gate", WireOpenAI, up.URL)
		off.Subscription = true
		off.QuotaFormat = QuotaFormatPlanQuota
		off.Enabled = false          // the stored row: disabled after its billing face
		off.QuotaUsedPercentage = -1 // the row's last-known triple: the unknown face
		mustPutKey(t, s, off)

		// The caller's copy still says enabled — the probe may have just
		// read it before the disable landed. The fresh row decides.
		callerCopy := off
		callerCopy.Enabled = true
		p.quotaCheckIfGated(&callerCopy)
		if got := len(rec.all()); got != 0 {
			t.Errorf("the stub saw %d requests, want no quota traffic for a disabled row", got)
		}
		if stored, _, _ := s.Key("k-gate"); stored.QuotaUsedPercentage != -1 {
			t.Errorf("stored percentage = %g, want the seeded unknown face kept untouched", stored.QuotaUsedPercentage)
		}

		// Contrast: an enabled row with the same gate generates the check.
		if err := s.SetKeyEnabled("k-gate", true); err != nil {
			t.Fatalf("re-enable: %v", err)
		}
		p.quotaCheckIfGated(&callerCopy)
		if got := len(rec.all()); got != 1 {
			t.Errorf("the stub saw %d requests, want the enabled row's endpoint check", got)
		}
	})
}

// quotaStubUpstream records every request and answers each declared
// format's endpoint with its own shape — the one stub the dispatch and
// mapping tests read.
func quotaStubUpstream(t *testing.T, rec *recorder, keyBody []byte) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		rec.add(r, b)
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/v1/key" {
			w.Write(keyBody)
			return
		}
		w.Write([]byte(`{"limits":[{"type":"TOKENS_LIMIT","percentage":42},` +
			`{"type":"CREDIT_LIMIT","resets_at":"` + testBase.Add(6*time.Hour).Format(time.RFC3339) + `"}]}`))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestQuotaCheckDispatch pins the Scope 4 item 3 table: each declared
// format routes to its own endpoint — plan-quota's monitor read with the
// raw token, openrouter-key's key face with the Bearer — a format-less
// entry is gated off (no traffic, no error), an unknown member errors loud
// naming the format, and the relay's own trigger dispatches through the
// same table.
func TestQuotaCheckDispatch(t *testing.T) {
	rec := &recorder{}
	up := quotaStubUpstream(t, rec, []byte(`{"data":{"limit":10,"limit_remaining":5}}`))
	s := openTempStore(t, 0)
	p := NewPool(s)
	p.now = func() time.Time { return testBase }

	planKey := poolKey("k-plan", WireOpenAI, up.URL)
	planKey.Subscription = true
	planKey.QuotaFormat = QuotaFormatPlanQuota
	mustPutKey(t, s, planKey)
	orKey := poolKey("k-or", WireOpenAI, up.URL)
	orKey.Subscription = true
	orKey.QuotaFormat = QuotaFormatOpenRouterKey
	mustPutKey(t, s, orKey)

	if err := p.QuotaCheck(&planKey); err != nil {
		t.Fatalf("QuotaCheck(plan-quota): %v", err)
	}
	if err := p.QuotaCheck(&orKey); err != nil {
		t.Fatalf("QuotaCheck(openrouter-key): %v", err)
	}
	reqs := rec.all()
	if len(reqs) != 2 {
		t.Fatalf("the stub saw %d requests, want one per declared format", len(reqs))
	}
	if reqs[0].Path != "/api/monitor/usage/quota/limit" {
		t.Errorf("plan-quota dialed %q, want the monitor endpoint", reqs[0].Path)
	}
	if got := reqs[0].Header.Get("Authorization"); got != "sk-pool-k-plan" {
		t.Errorf("plan-quota credential = %q, want the raw token", got)
	}
	if reqs[1].Path != "/api/v1/key" {
		t.Errorf("openrouter-key dialed %q, want the key face", reqs[1].Path)
	}
	if got := reqs[1].Header.Get("Authorization"); got != "Bearer sk-pool-k-or" {
		t.Errorf("openrouter-key credential = %q, want the Bearer form", got)
	}

	// A format-less entry is gated off, not unknown: no traffic, no error.
	offKey := poolKey("k-off-fmt", WireOpenAI, up.URL)
	offKey.Subscription = true
	if err := p.QuotaCheck(&offKey); err != nil {
		t.Errorf("QuotaCheck(no format) = %v, want the gated-off nil", err)
	}
	// An unknown member errors loud naming the format.
	weird := poolKey("k-weird", WireOpenAI, up.URL)
	weird.Subscription = true
	weird.QuotaFormat = "bogus-quota"
	if err := p.QuotaCheck(&weird); err == nil || !strings.Contains(err.Error(), `unknown quota format "bogus-quota"`) {
		t.Errorf("QuotaCheck(unknown format) = %v, want the loud config error", err)
	}
	if got := len(rec.all()); got != 2 {
		t.Errorf("the gated and unknown entries dialed %d extra requests, want none", got-2)
	}

	// The relay face rides the same table: the openrouter-key entry's
	// trigger lands on the key face, not the monitor endpoint.
	r, _, _, _, _ := startPooledRelay(t, s)
	if err := r.planQuotaCheck(&orKey); err != nil {
		t.Fatalf("relay planQuotaCheck(openrouter-key): %v", err)
	}
	reqs = rec.all()
	if len(reqs) != 3 || reqs[2].Path != "/api/v1/key" {
		t.Errorf("the relay trigger dialed %v paths, want the key face once more", pathsOf(reqs))
	}
}

// pathsOf renders the recorded requests' paths — the dispatch assertions'
// failure face.
func pathsOf(reqs []recordedRequest) []string {
	out := make([]string, len(reqs))
	for i, r := range reqs {
		out[i] = r.Path
	}
	return out
}

// TestOpenRouterKeyCheckFaces pins the key-face mapping (Scope 4 item 3):
// window_type from limit_reset (else the binding budget's reset_interval
// off a whole effective_budget — a string names nothing and stays absent),
// used_percentage only when both faces state their numbers, the reset from
// the earliest future resets_at across budgets[], the triple persisted
// through the targeted write, and the stated reset stamping the pending
// recheck (the declared anchor's boundary ruling instead, per Q3). A
// non-200 or an undecodable body is a refresh miss — an error, the stored
// triple untouched.
func TestOpenRouterKeyCheckFaces(t *testing.T) {
	newPool := func(t *testing.T, keyBody []byte) (*Pool, *Store, *recorder, *httptest.Server) {
		t.Helper()
		rec := &recorder{}
		up := quotaStubUpstream(t, rec, keyBody)
		s := openTempStore(t, 0)
		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		return p, s, rec, up
	}
	enrolled := func(t *testing.T, s *Store, up *httptest.Server, mutate func(*ManagedKey)) ManagedKey {
		t.Helper()
		k := poolKey("k-or", WireOpenAI, up.URL)
		k.Subscription = true
		k.QuotaFormat = QuotaFormatOpenRouterKey
		if mutate != nil {
			mutate(&k)
		}
		mustPutKey(t, s, k)
		return k
	}

	t.Run("the full mapping", func(t *testing.T) {
		body := fmt.Sprintf(`{"data":{"limit":10,"limit_remaining":2.5,"limit_reset":"monthly",
			"budgets":[{"resets_at":%q},{"resets_at":%q},{"resets_at":%q}],
			"effective_budget":{"reset_interval":"weekly"}}}`,
			testBase.Add(4*time.Hour).Format(time.RFC3339), // later future
			testBase.Add(-time.Hour).Format(time.RFC3339),  // past: never chosen
			testBase.Add(2*time.Hour).Format(time.RFC3339)) // earliest future: the reset
		p, s, rec, up := newPool(t, []byte(body))
		k := enrolled(t, s, up, nil)

		if err := p.openRouterKeyCheck(&k); err != nil {
			t.Fatalf("openRouterKeyCheck: %v", err)
		}
		if k.QuotaUsedPercentage != 75 {
			t.Errorf("percentage = %g, want 75 ((10 − 2.5)/10)", k.QuotaUsedPercentage)
		}
		if k.QuotaWindowType != "monthly" {
			t.Errorf("window type = %q, want the provider's limit_reset word", k.QuotaWindowType)
		}
		wantReset := testBase.Add(2 * time.Hour)
		if !k.QuotaResetTimestamp.Equal(wantReset) {
			t.Errorf("reset = %v, want the earliest future resets_at (%v)", k.QuotaResetTimestamp, wantReset)
		}
		if pending := p.pendingRechecks[k.Alias]; !pending.Equal(wantReset) {
			t.Errorf("pending recheck = %v, want the stated reset %v", pending, wantReset)
		}
		stored, found, _ := s.Key("k-or")
		if !found || stored.QuotaUsedPercentage != 75 || stored.QuotaWindowType != "monthly" ||
			!stored.QuotaResetTimestamp.Equal(wantReset) {
			t.Errorf("stored triple = (%g, %q, %v), want the mapping persisted",
				stored.QuotaUsedPercentage, stored.QuotaWindowType, stored.QuotaResetTimestamp)
		}
		if got := rec.all()[0].Header.Get("Authorization"); got != "Bearer sk-pool-k-or" {
			t.Errorf("credential = %q, want the Bearer form", got)
		}
	})

	t.Run("window_type falls back to the binding budget's interval", func(t *testing.T) {
		p, s, _, up := newPool(t, []byte(`{"data":{"limit":null,"limit_remaining":null,
			"effective_budget":{"reset_interval":"daily"}}}`))
		k := enrolled(t, s, up, nil)

		if err := p.openRouterKeyCheck(&k); err != nil {
			t.Fatalf("openRouterKeyCheck: %v", err)
		}
		if k.QuotaWindowType != "daily" {
			t.Errorf("window type = %q, want the budget's reset_interval", k.QuotaWindowType)
		}
		if k.QuotaUsedPercentage != -1 {
			t.Errorf("percentage = %g, want the unknown face (a free key states no cap)", k.QuotaUsedPercentage)
		}
		if pending := p.pendingRechecks[k.Alias]; !pending.IsZero() {
			t.Errorf("pending recheck = %v, want it cleared (no stated reset)", pending)
		}
	})

	t.Run("a string effective_budget names nothing", func(t *testing.T) {
		p, s, _, up := newPool(t, []byte(`{"data":{"limit":10,"limit_remaining":0,"effective_budget":"weekly"}}`))
		k := enrolled(t, s, up, nil)

		if err := p.openRouterKeyCheck(&k); err != nil {
			t.Fatalf("openRouterKeyCheck: %v", err)
		}
		if k.QuotaWindowType != "" {
			t.Errorf("window type = %q, want it absent (never guessed)", k.QuotaWindowType)
		}
		if k.QuotaUsedPercentage != 100 {
			t.Errorf("percentage = %g, want the stated faces' derivation", k.QuotaUsedPercentage)
		}
	})

	t.Run("a zero limit states no percentage", func(t *testing.T) {
		p, s, _, up := newPool(t, []byte(`{"data":{"limit":0,"limit_remaining":0,"limit_reset":"weekly"}}`))
		k := enrolled(t, s, up, nil)

		if err := p.openRouterKeyCheck(&k); err != nil {
			t.Fatalf("openRouterKeyCheck: %v", err)
		}
		if k.QuotaUsedPercentage != -1 {
			t.Errorf("percentage = %g, want the unknown face", k.QuotaUsedPercentage)
		}
	})

	t.Run("the declared anchor rules the recheck", func(t *testing.T) {
		body := fmt.Sprintf(`{"data":{"limit":10,"limit_remaining":5,"limit_reset":"monthly",
			"budgets":[{"resets_at":%q}]}}`, testBase.Add(3*time.Hour).Format(time.RFC3339))
		p, s, _, up := newPool(t, []byte(body))
		k := enrolled(t, s, up, func(k *ManagedKey) {
			k.QuotaWindow = "24h"
			k.QuotaWindowAnchor = "03:30"
		})

		if err := p.openRouterKeyCheck(&k); err != nil {
			t.Fatalf("openRouterKeyCheck: %v", err)
		}
		wantBoundary, ok := NextQuotaBoundary("24h", "03:30", testBase)
		if !ok {
			t.Fatal("seed: the anchor derived nothing")
		}
		if pending := p.pendingRechecks[k.Alias]; !pending.Equal(wantBoundary) {
			t.Errorf("pending recheck = %v, want the anchor's boundary %v", pending, wantBoundary)
		}
		// The stated reset keeps its display post in the triple.
		if !k.QuotaResetTimestamp.Equal(testBase.Add(3 * time.Hour)) {
			t.Errorf("triple reset = %v, want the provider-stated stamp kept", k.QuotaResetTimestamp)
		}
	})

	t.Run("a non-200 is a refresh miss, never a verdict", func(t *testing.T) {
		rec := &recorder{}
		up := scriptedUpstream(rec, http.StatusUnauthorized, "", []byte(`{"error":{}}`))
		defer up.Close()
		s := openTempStore(t, 0)
		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		k := poolKey("k-or", WireOpenAI, up.URL)
		k.Subscription = true
		k.QuotaFormat = QuotaFormatOpenRouterKey
		mustPutKey(t, s, k)
		if err := s.SetKeyQuotaState("k-or", "5h", 42, testBase.Add(time.Hour)); err != nil {
			t.Fatalf("seed the stored triple: %v", err)
		}

		err := p.openRouterKeyCheck(&k)
		if err == nil || !strings.Contains(err.Error(), "status 401") {
			t.Errorf("openRouterKeyCheck = %v, want the status face", err)
		}
		if stored, _, _ := s.Key("k-or"); stored.QuotaUsedPercentage != 42 || stored.QuotaWindowType != "5h" {
			t.Errorf("stored triple = (%g, %q), want the refresh miss to leave it untouched",
				stored.QuotaUsedPercentage, stored.QuotaWindowType)
		}
	})

	t.Run("the loud refusals", func(t *testing.T) {
		// A non-http(s) scheme is a misconfigured entry, refused before any
		// dial (PutKey only demands a scheme and host — the check's own
		// rule is the stricter one).
		rec := &recorder{}
		quotaStubUpstream(t, rec, []byte(`{}`))
		s := openTempStore(t, 0)
		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		k := poolKey("k-scheme", WireOpenAI, "httx://invalid")
		k.Subscription = true
		k.QuotaFormat = QuotaFormatOpenRouterKey
		mustPutKey(t, s, k)
		if err := p.openRouterKeyCheck(&k); err == nil || !strings.Contains(err.Error(), "invalid key URL") {
			t.Errorf("openRouterKeyCheck(bad scheme) = %v, want the invalid-URL refusal", err)
		}
		if got := len(rec.all()); got != 0 {
			t.Errorf("the stub saw %d requests, want the refusal before any dial", got)
		}

		// An undecodable body is a refresh miss the next trigger retries.
		rec2 := &recorder{}
		up2 := quotaStubUpstream(t, rec2, []byte(`not json`))
		s2 := openTempStore(t, 0)
		p2 := NewPool(s2)
		p2.now = func() time.Time { return testBase }
		k2 := poolKey("k-decode", WireOpenAI, up2.URL)
		k2.Subscription = true
		k2.QuotaFormat = QuotaFormatOpenRouterKey
		mustPutKey(t, s2, k2)
		if err := p2.openRouterKeyCheck(&k2); err == nil || !strings.Contains(err.Error(), "decode response") {
			t.Errorf("openRouterKeyCheck(garbage body) = %v, want the decode refusal", err)
		}
	})

	t.Run("an ungated entry generates no traffic", func(t *testing.T) {
		p, s, rec, up := newPool(t, []byte(`{"data":{}}`))
		k := poolKey("k-nosub", WireOpenAI, up.URL)
		k.QuotaFormat = QuotaFormatOpenRouterKey // no subscription: gated off
		mustPutKey(t, s, k)

		if err := p.openRouterKeyCheck(&k); err != nil {
			t.Fatalf("openRouterKeyCheck = %v, want the gated-off nil", err)
		}
		if k.QuotaUsedPercentage != -1 {
			t.Errorf("percentage = %g, want the unknown face", k.QuotaUsedPercentage)
		}
		if got := len(rec.all()); got != 0 {
			t.Errorf("the stub saw %d requests, want none for the ungated entry", got)
		}
	})
}

// TestPlanQuotaCheckAnchorSchedules pins the plan-quota half of the Q3
// ruling: a declared anchor schedules the pending recheck on the anchor's
// next boundary while the provider-stated reset keeps its display-only
// post in the triple; without an anchor the stated reset stamps the
// recheck exactly as before.
func TestPlanQuotaCheckAnchorSchedules(t *testing.T) {
	rec := &recorder{}
	up := quotaStubUpstream(t, rec, []byte(`{"data":{}}`))
	s := openTempStore(t, 0)
	p := NewPool(s)

	stated := testBase.Add(6 * time.Hour) // the stub's CREDIT_LIMIT resets_at

	anchored := poolKey("k-anchor", WireOpenAI, up.URL)
	anchored.Subscription = true
	anchored.QuotaFormat = QuotaFormatPlanQuota
	anchored.QuotaWindow = "5h"
	anchored.QuotaWindowAnchor = "08:00"
	mustPutKey(t, s, anchored)
	// PlanQuotaCheck derives at the real clock; the boundary is whatever
	// that clock stepped to across the call — either read accepts.
	before, _ := NextQuotaBoundary("5h", "08:00", time.Now())
	if err := p.PlanQuotaCheck(&anchored); err != nil {
		t.Fatalf("PlanQuotaCheck(anchored): %v", err)
	}
	after, _ := NextQuotaBoundary("5h", "08:00", time.Now())
	if pending := p.pendingRechecks[anchored.Alias]; !pending.Equal(before) && !pending.Equal(after) {
		t.Errorf("anchored pending recheck = %v, want the anchor's boundary (%v or %v)", pending, before, after)
	}
	if !anchored.QuotaResetTimestamp.Equal(stated) {
		t.Errorf("triple reset = %v, want the provider-stated stamp kept", anchored.QuotaResetTimestamp)
	}

	plain := poolKey("k-plain", WireOpenAI, up.URL)
	plain.Subscription = true
	plain.QuotaFormat = QuotaFormatPlanQuota
	mustPutKey(t, s, plain)
	if err := p.PlanQuotaCheck(&plain); err != nil {
		t.Fatalf("PlanQuotaCheck(unanchored): %v", err)
	}
	if pending := p.pendingRechecks[plain.Alias]; !pending.Equal(stated) {
		t.Errorf("unanchored pending recheck = %v, want the stated reset %v", pending, stated)
	}
}
