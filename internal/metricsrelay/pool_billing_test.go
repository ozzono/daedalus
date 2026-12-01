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

// TestQuotaCheckDispatch pins the D1 provider table: each declared
// provider routes to its own fetch — plan-quota's monitor read with the
// raw token, openrouter-key's key face with the Bearer, and the
// reactive-only subscription providers (claude, openai) whose minimal
// probe is the status fetch — a format-less entry is gated off (no
// traffic, no error), an unknown member errors loud naming the format,
// and the relay's own trigger dispatches through the same table.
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
	claudeKey := poolKey("k-claude", WireAnthropic, up.URL)
	claudeKey.Subscription = true
	claudeKey.QuotaFormat = QuotaFormatClaude
	mustPutKey(t, s, claudeKey)
	openaiKey := poolKey("k-openai", WireOpenAI, up.URL)
	openaiKey.Subscription = true
	openaiKey.QuotaFormat = QuotaFormatOpenAI
	mustPutKey(t, s, openaiKey)

	if err := p.QuotaCheck(&planKey); err != nil {
		t.Fatalf("QuotaCheck(plan-quota): %v", err)
	}
	if err := p.QuotaCheck(&orKey); err != nil {
		t.Fatalf("QuotaCheck(openrouter-key): %v", err)
	}
	if err := p.QuotaCheck(&claudeKey); err != nil {
		t.Fatalf("QuotaCheck(claude): %v", err)
	}
	if err := p.QuotaCheck(&openaiKey); err != nil {
		t.Fatalf("QuotaCheck(openai): %v", err)
	}
	reqs := rec.all()
	if len(reqs) != 4 {
		t.Fatalf("the stub saw %d requests, want one fetch per declared provider", len(reqs))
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
	if reqs[2].Path != "/v1/messages" {
		t.Errorf("claude dialed %q, want the minimal probe", reqs[2].Path)
	}
	if got := reqs[2].Header.Get("X-Api-Key"); got != "sk-pool-k-claude" {
		t.Errorf("claude credential = %q, want the wire's own slot", got)
	}
	if reqs[3].Path != "/v1/chat/completions" {
		t.Errorf("openai dialed %q, want the minimal probe on the served path", reqs[3].Path)
	}
	if got := reqs[3].Header.Get("Authorization"); got != "Bearer sk-pool-k-openai" {
		t.Errorf("openai credential = %q, want the Bearer form", got)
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
	if got := len(rec.all()); got != 4 {
		t.Errorf("the gated and unknown entries dialed %d extra requests, want none", got-4)
	}

	// The relay face rides the same table: the openrouter-key entry's
	// trigger lands on the key face, not the monitor endpoint.
	r, _, _, _, _ := startPooledRelay(t, s)
	if err := r.planQuotaCheck(&orKey); err != nil {
		t.Fatalf("relay planQuotaCheck(openrouter-key): %v", err)
	}
	reqs = rec.all()
	if len(reqs) != 5 || reqs[4].Path != "/api/v1/key" {
		t.Errorf("the relay trigger dialed %v paths, want the key face once more", pathsOf(reqs))
	}
}

// TestReactiveQuotaCheck pins the subscription providers' status fetch
// (D3): the minimal probe is the whole check — its quota headers refresh
// the triple (the used percentage from a remaining+limit pair, the reset
// from the reset family) and persist through the targeted write; a 429
// probe answer still supplies the refresh (a check is a refresh, never a
// verdict); an unreachable upstream is a refresh miss the next trigger
// retries — an error, the stored triple untouched; and an entry not
// gated for management generates no traffic.
func TestReactiveQuotaCheck(t *testing.T) {
	resetAt := testBase.Add(4 * time.Hour).UTC().Format(time.RFC3339)
	newStub := func(t *testing.T, rec *recorder, status int) *httptest.Server {
		t.Helper()
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			rec.add(r, b)
			h := w.Header()
			h.Set("anthropic-ratelimit-tokens-remaining", "2.5")
			h.Set("anthropic-ratelimit-tokens-limit", "10")
			h.Set("anthropic-ratelimit-tokens-reset", resetAt)
			w.WriteHeader(status)
			w.Write([]byte(`{"id":"probe-answer"}`))
		}))
		t.Cleanup(up.Close)
		return up
	}
	enroll := func(t *testing.T, s *Store, alias, wire, origin, format string) ManagedKey {
		t.Helper()
		k := poolKey(alias, wire, origin)
		k.QuotaFormat = format
		mustPutKey(t, s, k)
		stored, found, err := s.Key(alias)
		if err != nil || !found {
			t.Fatalf("Key(%s) = (%v, %v, %v)", alias, stored, found, err)
		}
		return stored // the store-read shape: Subscription derived by PutKey (D1)
	}

	t.Run("claude: the probe is the check and the headers are the triple", func(t *testing.T) {
		rec := &recorder{}
		up := newStub(t, rec, http.StatusOK)
		s := openTempStore(t, 0)
		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		k := enroll(t, s, "k-claude", WireAnthropic, up.URL, QuotaFormatClaude)

		if err := p.QuotaCheck(&k); err != nil {
			t.Fatalf("QuotaCheck(claude): %v", err)
		}
		reqs := rec.all()
		if len(reqs) != 1 || reqs[0].Path != "/v1/messages" {
			t.Fatalf("the stub saw %v, want exactly one minimal probe", pathsOf(reqs))
		}
		if k.QuotaUsedPercentage != 75 {
			t.Errorf("percentage = %g, want 75 ((10 − 2.5)/10)", k.QuotaUsedPercentage)
		}
		wantReset, _ := time.Parse(time.RFC3339, resetAt)
		if !k.QuotaResetTimestamp.Equal(wantReset) {
			t.Errorf("reset = %v, want the stated stamp %v", k.QuotaResetTimestamp, wantReset)
		}
		stored, found, _ := s.Key("k-claude")
		if !found || stored.QuotaUsedPercentage != 75 || !stored.QuotaResetTimestamp.Equal(wantReset) {
			t.Errorf("stored triple = (%g, %v), want the refresh persisted",
				stored.QuotaUsedPercentage, stored.QuotaResetTimestamp)
		}
	})

	t.Run("openai: the same fetch on its own wire", func(t *testing.T) {
		rec := &recorder{}
		up := newStub(t, rec, http.StatusOK)
		s := openTempStore(t, 0)
		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		k := enroll(t, s, "k-openai", WireOpenAI, up.URL, QuotaFormatOpenAI)

		if err := p.QuotaCheck(&k); err != nil {
			t.Fatalf("QuotaCheck(openai): %v", err)
		}
		reqs := rec.all()
		if len(reqs) != 1 || reqs[0].Path != "/v1/chat/completions" {
			t.Fatalf("the stub saw %v, want exactly one minimal probe on the served path", pathsOf(reqs))
		}
		if got := reqs[0].Header.Get("Authorization"); got != "Bearer sk-pool-k-openai" {
			t.Errorf("credential = %q, want the wire's Bearer form", got)
		}
		if k.QuotaUsedPercentage != 75 {
			t.Errorf("percentage = %g, want the headers' derivation", k.QuotaUsedPercentage)
		}
	})

	t.Run("a 429 probe answer still supplies the refresh", func(t *testing.T) {
		rec := &recorder{}
		up := newStub(t, rec, http.StatusTooManyRequests)
		s := openTempStore(t, 0)
		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		k := enroll(t, s, "k-claude-429", WireAnthropic, up.URL, QuotaFormatClaude)

		if err := p.QuotaCheck(&k); err != nil {
			t.Fatalf("QuotaCheck over a 429 probe = %v, want the refresh-miss-free nil (a check is never a verdict)", err)
		}
		if k.QuotaUsedPercentage != 75 {
			t.Errorf("percentage = %g, want the headers read off the 429 answer", k.QuotaUsedPercentage)
		}
	})

	t.Run("an unreachable upstream is a refresh miss", func(t *testing.T) {
		s := openTempStore(t, 0)
		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		k := enroll(t, s, "k-claude-dead", WireAnthropic, "http://127.0.0.1:9001", QuotaFormatClaude)
		if err := s.SetKeyQuotaState("k-claude-dead", "5h", 42, testBase.Add(time.Hour)); err != nil {
			t.Fatalf("seed the stored triple: %v", err)
		}

		if err := p.QuotaCheck(&k); err == nil {
			t.Error("QuotaCheck(dead upstream) = nil, want the refresh miss surfaced")
		}
		if k.QuotaUsedPercentage != -1 {
			t.Errorf("percentage = %g, want the unknown face", k.QuotaUsedPercentage)
		}
		if stored, _, _ := s.Key("k-claude-dead"); stored.QuotaUsedPercentage != 42 {
			t.Errorf("stored triple = %g, want the refresh miss to leave it untouched", stored.QuotaUsedPercentage)
		}
	})

	t.Run("an ungated entry generates no traffic", func(t *testing.T) {
		rec := &recorder{}
		up := newStub(t, rec, http.StatusOK)
		s := openTempStore(t, 0)
		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		k := poolKey("k-nosub", WireAnthropic, up.URL)
		k.QuotaFormat = QuotaFormatClaude
		k.Subscription = false // the direct-struct ungated shape

		if err := p.QuotaCheck(&k); err != nil {
			t.Fatalf("QuotaCheck = %v, want the gated-off nil", err)
		}
		if k.QuotaUsedPercentage != -1 {
			t.Errorf("percentage = %g, want the unknown face", k.QuotaUsedPercentage)
		}
		if got := len(rec.all()); got != 0 {
			t.Errorf("the stub saw %d requests, want none for the ungated entry", got)
		}
	})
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
// recheck (D2 — the declared anchor's boundary is only the default when
// the response states none). A non-200 or an undecodable body is a
// refresh miss — an error, the stored triple untouched.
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

	t.Run("the provider-stated reset rules the recheck (D2)", func(t *testing.T) {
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
		wantStated := testBase.Add(3 * time.Hour)
		if pending := p.pendingRechecks[k.Alias]; !pending.Equal(wantStated) {
			t.Errorf("pending recheck = %v, want the provider-stated reset %v (not the anchor's boundary)", pending, wantStated)
		}
		// The stated reset keeps its display post in the triple.
		if !k.QuotaResetTimestamp.Equal(wantStated) {
			t.Errorf("triple reset = %v, want the provider-stated stamp kept", k.QuotaResetTimestamp)
		}
	})

	t.Run("no stated reset: the declared anchor is the default", func(t *testing.T) {
		p, s, _, up := newPool(t, []byte(`{"data":{"limit":10,"limit_remaining":5}}`))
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
		if !k.QuotaResetTimestamp.IsZero() {
			t.Errorf("triple reset = %v, want it untouched (the response stated none)", k.QuotaResetTimestamp)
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

// TestPlanQuotaCheckAnchorSchedules pins the plan-quota half of the D2
// ruling: a provider-stated reset rules — the recheck rides the stated
// reset even on an anchored entry, which keeps its display-only post in
// the triple; when the response states none, the declared anchor's next
// boundary is the default; without either the pending recheck clears.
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
	if err := p.PlanQuotaCheck(&anchored); err != nil {
		t.Fatalf("PlanQuotaCheck(anchored): %v", err)
	}
	if pending := p.pendingRechecks[anchored.Alias]; !pending.Equal(stated) {
		t.Errorf("anchored pending recheck = %v, want the stated reset %v (the provider's word rules, D2)", pending, stated)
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

// TestPlanQuotaCheckAnchorIsTheDefault pins the anchor's demoted face
// (D2): a plan-quota response that states no reset leaves the recheck to
// the declared anchor's next boundary; with no anchor either, the pending
// recheck clears (setPendingRecheckLocked's zero face).
func TestPlanQuotaCheckAnchorIsTheDefault(t *testing.T) {
	rec := &recorder{}
	// The stub states only the tokens member — no resets_at anywhere.
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		rec.add(r, b)
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"limits":[{"type":"TOKENS_LIMIT","percentage":42}]}`))
	}))
	defer up.Close()
	s := openTempStore(t, 0)
	p := NewPool(s)

	anchored := poolKey("k-anchor-default", WireOpenAI, up.URL)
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
	if !anchored.QuotaResetTimestamp.IsZero() {
		t.Errorf("triple reset = %v, want it untouched (the response stated none)", anchored.QuotaResetTimestamp)
	}

	bare := poolKey("k-bare", WireOpenAI, up.URL)
	bare.Subscription = true
	bare.QuotaFormat = QuotaFormatPlanQuota
	mustPutKey(t, s, bare)
	if err := p.PlanQuotaCheck(&bare); err != nil {
		t.Fatalf("PlanQuotaCheck(no anchor): %v", err)
	}
	if pending := p.pendingRechecks[bare.Alias]; !pending.IsZero() {
		t.Errorf("bare pending recheck = %v, want it cleared (no stated reset, no anchor)", pending)
	}
}
