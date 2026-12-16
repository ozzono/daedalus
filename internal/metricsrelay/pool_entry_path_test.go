package metricsrelay

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

// The base-path entry's pins (BP-A…BP-D) and the ad-hoc check's (CK-A…CK-D):
// PutKey stores scheme://host plus an optional base path, normalizing the
// pasted endpoint tails away (the wire's generation suffix and a trailing
// slash — never the version slot, never a non-generation tail) and refusing
// a query or fragment loud; the composition replaces the staged path's
// leading v1 slot with the entry's base path so serving, the probe, and the
// models listing all land on the provider's real endpoint; the quota reads
// behind the standing checks map the triple and write nothing; and the
// dash's ad-hoc check runs the pasted fields' legs with the request budget
// the format owns, mirroring the quota face into the struct alone.

func TestPutKeyNormalizesEntryURL(t *testing.T) {
	s := openTempStore(t, 0)
	for _, c := range []struct {
		name, wire, raw, want string
	}{
		{"the openai generation tail trims", WireOpenAI,
			"https://api.z.ai/api/paas/v4/chat/completions", "https://api.z.ai/api/paas/v4"},
		{"the anthropic generation tail trims", WireAnthropic,
			"https://relay.example/v1/messages", "https://relay.example/v1"},
		{"one trailing slash strips", WireOpenAI,
			"https://api.openai.com/v1/", "https://api.openai.com/v1"},
		{"the version slot itself never trims", WireOpenAI,
			"https://api.openai.com/v1", "https://api.openai.com/v1"},
		{"a non-generation tail never trims", WireOpenAI,
			"https://api.openai.com/v1/models", "https://api.openai.com/v1/models"},
		{"the other wire's tail is no tail at all", WireOpenAI,
			"https://relay.example/api/v1/messages", "https://relay.example/api/v1/messages"},
		{"the other wire's tail is no tail at all on anthropic", WireAnthropic,
			"https://api.openai.com/v1/chat/completions", "https://api.openai.com/v1/chat/completions"},
		{"a bare origin rides through", WireAnthropic,
			"http://127.0.0.1:9001", "http://127.0.0.1:9001"},
	} {
		k := poolKey("k-norm", c.wire, c.raw)
		if err := s.PutKey(k); err != nil {
			t.Fatalf("%s: PutKey(%q) = %v", c.name, c.raw, err)
		}
		got, found, err := s.Key("k-norm")
		if err != nil || !found {
			t.Fatalf("%s: Key(k-norm) = (%v, %v, %v)", c.name, got, found, err)
		}
		if got.URL != c.want {
			t.Errorf("%s: stored url = %q, want %q", c.name, got.URL, c.want)
		}
	}
}

// TestEntryUpstreamPathVersionSlot pins the composition's version-slot rule
// (BP-B): a path-bearing entry's base path replaces the staged remainder's
// leading v1 slot, a bare origin keeps the default, and a remainder without
// the slot prefixes verbatim.
func TestEntryUpstreamPathVersionSlot(t *testing.T) {
	mustParse := func(t *testing.T, raw string) *url.URL {
		t.Helper()
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatalf("url.Parse(%q): %v", raw, err)
		}
		return u
	}
	for _, c := range []struct {
		name, entry, remainder, want string
	}{
		{"a bare origin keeps the default slot", "http://h.example", "v1/chat/completions", "/v1/chat/completions"},
		{"the root path is the bare shape", "http://h.example/", "v1/messages", "/v1/messages"},
		{"a provider prefix replaces the openai slot", "http://h.example/api/paas/v4", "v1/chat/completions", "/api/paas/v4/chat/completions"},
		{"a provider prefix replaces the anthropic slot", "http://h.example/api/anthropic/v1", "v1/messages", "/api/anthropic/v1/messages"},
		{"a staged base request lands on the base alone", "http://h.example/api/paas/v4", "v1", "/api/paas/v4"},
		{"a bare origin stages the plain slot", "http://h.example", "v1", "/v1"},
		{"a remainder without the slot prefixes verbatim", "http://h.example/compatibility/v1", "chat/completions", "/compatibility/v1/chat/completions"},
		{"a bare origin prefixes verbatim too", "http://h.example", "models", "/models"},
	} {
		got := entryUpstreamPath(mustParse(t, c.entry), c.remainder)
		if got != c.want {
			t.Errorf("%s: entryUpstreamPath(%q, %q) = %q, want %q", c.name, c.entry, c.remainder, got, c.want)
		}
	}
}

// TestEntryBasePathServesAndProbes pins the composition end to end (BP-B):
// a base-path entry serves the staged generation call on its real endpoint,
// and the probe plus models listing dial the exact composed paths — a probe
// certifies the path serving dials.
func TestEntryBasePathServesAndProbes(t *testing.T) {
	rec := &recorder{}
	up := scriptedUpstream(rec, http.StatusOK, "", managedReply())
	defer up.Close()

	s := openTempStore(t, 0)
	mustPutKey(t, s, poolKey("k-base", WireOpenAI, up.URL+"/api/paas/v4"))
	_, p, _, _, root := startPooledRelay(t, s)
	registerManagedWorker(t, root, "w-pool", WireOpenAI, up.URL+"/v1", ModePool, 0)

	stagedURL := staged(root, "w-pool", WireOpenAI, up.URL+"/v1")
	status, _ := postRelay(t, stagedURL+"/chat/completions", keyedHeader(WireOpenAI), []byte(`{"model":"m"}`))
	if status != http.StatusOK {
		t.Fatalf("managed round = %d, want the upstream answer through the base path", status)
	}
	if _, err := p.ProbeKey("k-base"); err != nil {
		t.Fatalf("ProbeKey: %v", err)
	}

	want := []string{
		"/api/paas/v4/chat/completions", // the serving forward
		"/api/paas/v4/chat/completions", // the probe
		"/api/paas/v4/models",           // the models listing
	}
	got := rec.all()
	if len(got) != len(want) {
		t.Fatalf("upstream saw %v, want %v", pathsOf(got), want)
	}
	for i, path := range want {
		if got[i].Path != path {
			t.Errorf("request %d = %q, want %q", i, got[i].Path, path)
		}
	}
}

// TestQuotaReadsWriteNothing pins the read/persist split the ad-hoc check
// needed: planQuotaRead and openRouterKeyRead map the response into the
// caller's triple and return the stated reset — no store write, no pending
// recheck. Persistence and scheduling stay with the standing checks.
func TestQuotaReadsWriteNothing(t *testing.T) {
	t.Run("plan-quota: the read maps the triple and writes nothing", func(t *testing.T) {
		rec := &recorder{}
		up := quotaStubUpstream(t, rec, []byte(`{}`))
		s := openTempStore(t, 0)
		p := NewPool(s)
		k := poolKey("k-pq", WireOpenAI, up.URL)
		k.Subscription = true
		k.QuotaFormat = QuotaFormatPlanQuota
		mustPutKey(t, s, k)
		if err := s.SetKeyQuotaState("k-pq", "24h", 11, testBase.Add(2*time.Hour)); err != nil {
			t.Fatalf("seed the stored triple: %v", err)
		}

		stated, err := p.planQuotaRead(&k)
		if err != nil {
			t.Fatalf("planQuotaRead: %v", err)
		}
		if !stated.Equal(testBase.Add(6 * time.Hour)) {
			t.Errorf("stated reset = %v, want the CREDIT_LIMIT's stamp", stated)
		}
		if k.QuotaUsedPercentage != 42 || k.QuotaWindowType != "5h" || !k.QuotaResetTimestamp.Equal(testBase.Add(6*time.Hour)) {
			t.Errorf("triple = (%q, %g, %v), want the response's mapping", k.QuotaWindowType, k.QuotaUsedPercentage, k.QuotaResetTimestamp)
		}
		if stored, found, _ := s.Key("k-pq"); !found || stored.QuotaUsedPercentage != 11 || stored.QuotaWindowType != "24h" {
			t.Errorf("stored triple = (%q, %g), want the seeded values untouched", stored.QuotaWindowType, stored.QuotaUsedPercentage)
		}
		if pending := p.pendingRechecks["k-pq"]; !pending.IsZero() {
			t.Errorf("pending recheck = %v, want none — the read schedules nothing", pending)
		}
	})

	t.Run("openrouter-key: the read maps the triple and writes nothing", func(t *testing.T) {
		stated := testBase.Add(4 * time.Hour).UTC().Format(time.RFC3339)
		rec := &recorder{}
		up := quotaStubUpstream(t, rec, []byte(`{"data":{"limit":10,"limit_remaining":5,"budgets":[{"resets_at":"`+stated+`"}]}}`))
		s := openTempStore(t, 0)
		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		k := poolKey("k-or", WireOpenAI, up.URL)
		k.Subscription = true
		k.QuotaFormat = QuotaFormatOpenRouterKey
		mustPutKey(t, s, k)
		if err := s.SetKeyQuotaState("k-or", "24h", 11, testBase.Add(2*time.Hour)); err != nil {
			t.Fatalf("seed the stored triple: %v", err)
		}

		got, err := p.openRouterKeyRead(&k)
		if err != nil {
			t.Fatalf("openRouterKeyRead: %v", err)
		}
		if want := testBase.Add(4 * time.Hour).UTC(); !got.Equal(want) {
			t.Errorf("stated reset = %v, want the budget's earliest future resets_at %v", got, want)
		}
		if k.QuotaUsedPercentage != 50 || k.QuotaWindowType != "" {
			t.Errorf("triple = (%q, %g), want the key face's mapping with the window unknown", k.QuotaWindowType, k.QuotaUsedPercentage)
		}
		if stored, found, _ := s.Key("k-or"); !found || stored.QuotaUsedPercentage != 11 || stored.QuotaWindowType != "24h" {
			t.Errorf("stored triple = (%q, %g), want the seeded values untouched", stored.QuotaWindowType, stored.QuotaUsedPercentage)
		}
		if pending := p.pendingRechecks["k-or"]; !pending.IsZero() {
			t.Errorf("pending recheck = %v, want none — the read schedules nothing", pending)
		}
	})
}

// adHocStub records every request and answers each with status, the
// anthropic quota header family stating 2.5 of 10, and the monitor
// endpoint's limits shape — the one stub the ad-hoc faces read: a probe
// POST sees the headers, a plan-quota read sees the body.
func adHocStub(t *testing.T, rec *recorder, probeStatus int) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		rec.add(r, b)
		h := w.Header()
		if r.URL.Path == "/api/monitor/usage/quota/limit" {
			h.Set("Content-Type", "application/json")
			w.Write([]byte(`{"limits":[{"type":"TOKENS_LIMIT","percentage":42},` +
				`{"type":"CREDIT_LIMIT","resets_at":"` + testBase.Add(6*time.Hour).Format(time.RFC3339) + `"}]}`))
			return
		}
		h.Set("anthropic-ratelimit-tokens-remaining", "2.5")
		h.Set("anthropic-ratelimit-tokens-limit", "10")
		h.Set("anthropic-ratelimit-tokens-reset", testBase.Add(4*time.Hour).UTC().Format(time.RFC3339))
		w.WriteHeader(probeStatus)
		w.Write([]byte(`{"id":"probe-answer"}`))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestCheckAdHoc(t *testing.T) {
	statedReset := testBase.Add(4 * time.Hour).UTC()

	t.Run("a format-less entry's probe is its quota read", func(t *testing.T) {
		rec := &recorder{}
		up := adHocStub(t, rec, http.StatusOK)
		p := NewPool(nil)
		p.now = func() time.Time { return testBase }
		k := poolKey("k-ad", WireAnthropic, up.URL)

		out := p.CheckAdHoc(&k, false)
		reqs := rec.all()
		if len(reqs) != 1 || reqs[0].Path != "/v1/messages" {
			t.Fatalf("the stub saw %v, want exactly the one minimal probe", pathsOf(reqs))
		}
		if out.Status != http.StatusOK || !out.Live || out.Err != "" || out.QuotaRan {
			t.Errorf("verdict = (status %d, live %v, err %q, quotaRan %v), want the accepted probe face",
				out.Status, out.Live, out.Err, out.QuotaRan)
		}
		if out.QuotaUsedPercentage != 75 || !out.QuotaResetTimestamp.Equal(statedReset) || out.QuotaWindowType != "" {
			t.Errorf("quota face = (%q, %g, %v), want the probe headers' derivation",
				out.QuotaWindowType, out.QuotaUsedPercentage, out.QuotaResetTimestamp)
		}
	})

	t.Run("a header-less 2xx keeps the unknown face, never a struct-zero 0%", func(t *testing.T) {
		// The "" seed's face: with no headers to observe, the format-less
		// probe's quota read answers the unknown face — never the fresh
		// struct's 0 — and a stated-but-pairless reset rides alone (the
		// "— · refill in" idiom's pool-side source).
		for _, c := range []struct {
			name        string
			resetHeader bool
			wantReset   time.Time
		}{
			{"no quota headers at all", false, time.Time{}},
			{"the reset stated alone", true, testBase.Add(4 * time.Hour).UTC()},
		} {
			rec := &recorder{}
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				rec.add(r, b)
				if c.resetHeader {
					w.Header().Set("anthropic-ratelimit-tokens-reset", testBase.Add(4*time.Hour).UTC().Format(time.RFC3339))
				}
				w.WriteHeader(http.StatusOK)
				w.Write([]byte(`{"id":"probe-answer"}`))
			}))
			p := NewPool(nil)
			p.now = func() time.Time { return testBase }
			k := poolKey("k-bare", WireAnthropic, up.URL)

			out := p.CheckAdHoc(&k, false)
			if reqs := rec.all(); len(reqs) != 1 {
				t.Fatalf("%s: the stub saw %v, want exactly the one probe", c.name, pathsOf(reqs))
			}
			if out.Status != http.StatusOK || !out.Live || out.Err != "" || out.QuotaRan {
				t.Errorf("%s: verdict = (status %d, live %v, err %q, quotaRan %v), want the accepted probe face",
					c.name, out.Status, out.Live, out.Err, out.QuotaRan)
			}
			if out.QuotaUsedPercentage != -1 {
				t.Errorf("%s: pct = %g, want the unknown face — the headers state no pair to overwrite it", c.name, out.QuotaUsedPercentage)
			}
			if out.QuotaWindowType != "" || !out.QuotaResetTimestamp.Equal(c.wantReset) {
				t.Errorf("%s: (window %q, reset %v), want (%q, %v)",
					c.name, out.QuotaWindowType, out.QuotaResetTimestamp, "", c.wantReset)
			}
			up.Close()
		}
	})

	t.Run("skipLive runs the probe-only faces on nothing", func(t *testing.T) {
		for _, format := range []string{"", QuotaFormatClaude, QuotaFormatOpenAI} {
			rec := &recorder{}
			up := adHocStub(t, rec, http.StatusOK)
			p := NewPool(nil)
			p.now = func() time.Time { return testBase }
			k := poolKey("k-skip", WireOpenAI, up.URL)
			k.QuotaFormat = format

			out := p.CheckAdHoc(&k, true)
			if got := rec.all(); len(got) != 0 {
				t.Errorf("format %q: the stub saw %v, want the skipped check to dial nothing", format, pathsOf(got))
			}
			if out != (AdHocCheck{}) {
				t.Errorf("format %q: out = %+v, want the unchanged-fields face", format, out)
			}
		}
	})

	t.Run("the endpoint formats run their quota read alone under the skip", func(t *testing.T) {
		rec := &recorder{}
		up := adHocStub(t, rec, http.StatusOK)
		p := NewPool(nil)
		p.now = func() time.Time { return testBase }

		k := poolKey("k-pq-skip", WireOpenAI, up.URL)
		k.QuotaFormat = QuotaFormatPlanQuota
		out := p.CheckAdHoc(&k, true)
		reqs := rec.all()
		if len(reqs) != 1 || reqs[0].Path != "/api/monitor/usage/quota/limit" {
			t.Fatalf("plan-quota saw %v, want the monitor read alone", pathsOf(reqs))
		}
		if !out.QuotaRan || out.Status != 0 || out.Live || out.Err != "" {
			t.Errorf("plan-quota verdict = (quotaRan %v, status %d, live %v, err %q), want the quota-refresh face",
				out.QuotaRan, out.Status, out.Live, out.Err)
		}
		if out.QuotaUsedPercentage != 42 || out.QuotaWindowType != "5h" || !out.QuotaResetTimestamp.Equal(testBase.Add(6*time.Hour)) {
			t.Errorf("plan-quota face = (%q, %g, %v), want the endpoint's mapping",
				out.QuotaWindowType, out.QuotaUsedPercentage, out.QuotaResetTimestamp)
		}

		k2 := poolKey("k-or-skip", WireOpenAI, up.URL)
		k2.QuotaFormat = QuotaFormatOpenRouterKey
		out2 := p.CheckAdHoc(&k2, true)
		reqs = rec.all()
		if len(reqs) != 2 || reqs[1].Path != "/api/v1/key" {
			t.Fatalf("openrouter-key saw %v, want the key face alone after plan-quota's read", pathsOf(reqs))
		}
		if !out2.QuotaRan || out2.Status != 0 || out2.Live || out2.Err != "" {
			t.Errorf("openrouter-key verdict = (quotaRan %v, status %d, live %v, err %q), want the quota-refresh face",
				out2.QuotaRan, out2.Status, out2.Live, out2.Err)
		}
		if got := reqs[1].Header.Get("Authorization"); got != "Bearer sk-pool-k-or-skip" {
			t.Errorf("openrouter-key credential = %q, want the Bearer form", got)
		}
	})

	t.Run("without the skip an endpoint format probes too, the endpoint owning the quota value", func(t *testing.T) {
		rec := &recorder{}
		up := adHocStub(t, rec, http.StatusOK)
		p := NewPool(nil)
		p.now = func() time.Time { return testBase }
		k := poolKey("k-pq-live", WireOpenAI, up.URL)
		k.QuotaFormat = QuotaFormatPlanQuota

		out := p.CheckAdHoc(&k, false)
		want := []string{"/api/monitor/usage/quota/limit", "/v1/chat/completions"}
		if got := pathsOf(rec.all()); len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
			t.Fatalf("the stub saw %v, want the monitor read then the probe", got)
		}
		if out.Status != http.StatusOK || !out.Live || out.Err != "" {
			t.Errorf("verdict = (status %d, live %v, err %q), want the live probe verdict", out.Status, out.Live, out.Err)
		}
		// The probe's headers state 75% — the endpoint read's 42% owns the
		// value for a declared endpoint format, never the probe's pair.
		if out.QuotaUsedPercentage != 42 || !out.QuotaResetTimestamp.Equal(testBase.Add(6*time.Hour)) {
			t.Errorf("quota face = (%g, %v), want the endpoint read's word, not the probe headers'",
				out.QuotaUsedPercentage, out.QuotaResetTimestamp)
		}
	})

	t.Run("a quota-leg failure is the QuotaErr face, the live leg unharmed", func(t *testing.T) {
		rec := &recorder{}
		// The key face serves garbage — the quota read's decode refusal —
		// while the probe POST answers live.
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			rec.add(r, b)
			if r.Method == http.MethodGet && r.URL.Path == "/api/v1/key" {
				w.Write([]byte(`not json`))
				return
			}
			w.Write([]byte(`{"id":"probe-answer"}`))
		}))
		defer up.Close()
		p := NewPool(nil)
		p.now = func() time.Time { return testBase }

		k := poolKey("k-or-bad", WireOpenAI, up.URL)
		k.QuotaFormat = QuotaFormatOpenRouterKey

		out := p.CheckAdHoc(&k, false)
		if out.QuotaErr == "" || !strings.Contains(out.QuotaErr, "decode response") {
			t.Errorf("QuotaErr = %q, want the decode refusal", out.QuotaErr)
		}
		if out.Status != http.StatusOK || !out.Live || out.Err != "" {
			t.Errorf("verdict = (status %d, live %v, err %q), want the live leg's face unharmed", out.Status, out.Live, out.Err)
		}
		if got := pathsOf(rec.all()); len(got) != 2 || got[0] != "/api/v1/key" || got[1] != "/v1/chat/completions" {
			t.Errorf("the stub saw %v, want the key face then the probe", got)
		}
	})

	t.Run("the ad-hoc check persists nothing", func(t *testing.T) {
		stated := testBase.Add(4 * time.Hour).UTC().Format(time.RFC3339)
		rec := &recorder{}
		up := quotaStubUpstream(t, rec, []byte(`{"data":{"limit":10,"limit_remaining":5,"budgets":[{"resets_at":"`+stated+`"}]}}`))
		s := openTempStore(t, 0)
		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		mustPutKey(t, s, poolKey("k-adhoc", WireOpenAI, up.URL))
		if err := s.SetKeyQuotaState("k-adhoc", "24h", 11, testBase.Add(2*time.Hour)); err != nil {
			t.Fatalf("seed the stored triple: %v", err)
		}

		k := poolKey("k-adhoc", WireOpenAI, up.URL)
		k.QuotaFormat = QuotaFormatOpenRouterKey
		out := p.CheckAdHoc(&k, false)
		if !out.QuotaRan || out.QuotaResetTimestamp.IsZero() {
			t.Fatalf("out = %+v, want the stated reset carried for the assertion to bite", out)
		}
		if stored, found, _ := s.Key("k-adhoc"); !found || stored.QuotaUsedPercentage != 11 || stored.QuotaWindowType != "24h" || !stored.QuotaResetTimestamp.Equal(testBase.Add(2*time.Hour)) {
			t.Errorf("stored triple = (%q, %g, %v), want the seeded values untouched (CK-D)",
				stored.QuotaWindowType, stored.QuotaUsedPercentage, stored.QuotaResetTimestamp)
		}
		if pending := p.pendingRechecks["k-adhoc"]; !pending.IsZero() {
			t.Errorf("pending recheck = %v, want none — the stated reset schedules nothing (CK-D)", pending)
		}
		if snap := p.Snapshot(); len(snap) != 1 || snap[0].LastProbe != nil {
			t.Errorf("Snapshot = %+v, want no journaled probe (CK-D)", snap)
		}
	})
}
