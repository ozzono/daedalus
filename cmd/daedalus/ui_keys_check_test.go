package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ozzono/daedalus/internal/metricsrelay"
)

// The keys screen's Check faces' pins (CK-A…CK-G): the create form's Check
// button verifies the pasted fields through the pool's ad-hoc check — the
// loud form gates first, the inline verdict faces after — while the row's
// Check Now runs the standing quota check with persistence intended, the
// refreshed triple flashed. The quota triple's shared plain-text formatter
// pins last.

// checkStub records its hits and answers every path with 200 and the
// anthropic quota header family stating 2.5 of 10 — the reactive probe's
// face; the plan-quota monitor read gets the limits shape instead.
func checkStub(t *testing.T, hits *int32) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(hits, 1)
		h := w.Header()
		if r.URL.Path == "/api/monitor/usage/quota/limit" {
			h.Set("Content-Type", "application/json")
			w.Write([]byte(`{"limits":[{"type":"TOKENS_LIMIT","percentage":42}]}`))
			return
		}
		h.Set("anthropic-ratelimit-tokens-remaining", "2.5")
		h.Set("anthropic-ratelimit-tokens-limit", "10")
		h.Set("anthropic-ratelimit-tokens-reset", time.Now().Add(4*time.Hour).UTC().Format(time.RFC3339))
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"id":"probe-answer"}`))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestKeysCheckFormFaces(t *testing.T) {
	t.Run("memory mode is the not-wired face", func(t *testing.T) {
		h := bareKeysHarness(t)
		code, _, body := h.postForm(t, "/keys/check", url.Values{"wire": {"anthropic"}, "url": {"http://u.example"}, "key": {"sk"}})
		if code != http.StatusOK || !strings.Contains(body, "the managed pool is not wired") {
			t.Errorf("POST /keys/check in memory mode = (%d, %q), want the refusal", code, body)
		}
		if strings.Contains(body, "data-check-flash") {
			t.Errorf("verdict = %q, want no data-check-flash — the marker is the row flash's alone", body)
		}
	})

	h := newKeysHarness(t)
	var hits int32
	up := checkStub(t, &hits)

	t.Run("the loud form gates speak before any dial", func(t *testing.T) {
		for _, c := range []struct {
			name string
			form url.Values
			want string
		}{
			{"no wire", url.Values{}, "pick a wire."},
			{"no url", url.Values{"wire": {"anthropic"}, "key": {"sk"}}, "the upstream url needs a scheme and a host."},
			{"no key material", url.Values{"wire": {"anthropic"}, "url": {up.URL}}, "paste the key material to check."},
			// The provider enum's gate: an unknown quota_format member
			// refuses loud before any dial — never a silently invented
			// quota face beside the verdict.
			{"unknown quota format", url.Values{"wire": {"anthropic"}, "url": {up.URL}, "key": {"sk"}, "quota_format": {"junk"}},
				"the quota provider is plan-quota, openrouter-key, claude, openai, or empty for off."},
		} {
			_, _, body := h.postForm(t, "/keys/check", c.form)
			if !strings.Contains(body, c.want) {
				t.Errorf("%s: verdict = %q, want %q", c.name, body, c.want)
			}
		}
		if got := atomic.LoadInt32(&hits); got != 0 {
			t.Errorf("the stub saw %d rounds through the gates, want none", got)
		}
	})

	t.Run("a live key answers the green face with the quota beside it", func(t *testing.T) {
		form := url.Values{"wire": {"anthropic"}, "url": {up.URL}, "key": {"sk-live-material"}}
		_, _, body := h.postForm(t, "/keys/check", form)
		if !strings.Contains(body, "key live — status") || !strings.Contains(body, `data-live="1"`) || !strings.Contains(body, "200") {
			t.Errorf("verdict = %q, want the live face carrying the 2xx stamp and the once-only marker", body)
		}
		// The reactive probe IS the quota read: the headers' derivation rides.
		if !strings.Contains(body, "75%") {
			t.Errorf("verdict = %q, want the headers' percentage beside the verdict", body)
		}
		if got := atomic.LoadInt32(&hits); got != 1 {
			t.Errorf("the stub saw %d rounds, want exactly the one probe", got)
		}
	})

	t.Run("a shape-rejection live face carries no data-live", func(t *testing.T) {
		// probeLive reads 400/404/422 as live — the key passed auth, the
		// request shape was the problem — but the once-only fingerprint
		// arms on the 2xx face alone (CK-C): the verdict says live and
		// names the status, yet renders no data-live, so a re-click
		// re-probes instead of posting skip_live=1.
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte(`{"error":{"type":"invalid_request_error"}}`))
		}))
		defer up.Close()
		form := url.Values{"wire": {"anthropic"}, "url": {up.URL}, "key": {"sk-shape-material"}}
		_, _, body := h.postForm(t, "/keys/check", form)
		if !strings.Contains(body, "key live — status") || !strings.Contains(body, "400") {
			t.Errorf("verdict = %q, want the live face naming the shape-rejection status", body)
		}
		if strings.Contains(body, "data-live") {
			t.Errorf("verdict = %q, want no data-live — a non-2xx live face never arms the skip", body)
		}
	})

	t.Run("a header-less live key renders no quota face at all", func(t *testing.T) {
		// The probe answers 2xx but states nothing: the format-less
		// face's quota read must answer the unknown face, and the
		// fully-unstated triple renders no quota text beside the verdict
		// — never the fresh struct's 0%.
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(`{"id":"probe-answer"}`))
		}))
		defer up.Close()
		form := url.Values{"wire": {"anthropic"}, "url": {up.URL}, "key": {"sk-bare-material"}}
		_, _, body := h.postForm(t, "/keys/check", form)
		if !strings.Contains(body, "key live — status") {
			t.Errorf("verdict = %q, want the live face", body)
		}
		if strings.Contains(body, "0%") || strings.Contains(body, " · ") {
			t.Errorf("verdict = %q, want no quota text — nothing stated renders nothing, never a 0%%", body)
		}

		// The reset stated alone is the pairless observation: pct −1
		// renders the "—" unknown face, the humanized refill beside it.
		up = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("anthropic-ratelimit-tokens-reset", time.Now().Add(3*time.Hour).UTC().Format(time.RFC3339))
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(`{"id":"probe-answer"}`))
		}))
		defer up.Close()
		form = url.Values{"wire": {"anthropic"}, "url": {up.URL}, "key": {"sk-reset-only-material"}}
		_, _, body = h.postForm(t, "/keys/check", form)
		if !strings.Contains(body, "key live — status") || !strings.Contains(body, "— · refill in") || strings.Contains(body, "0%") {
			t.Errorf("verdict = %q, want the live face carrying the unknown-pct refill idiom alone", body)
		}
	})

	t.Run("a refusal answers the red face", func(t *testing.T) {
		var refused int32
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(&refused, 1)
			w.WriteHeader(http.StatusUnauthorized)
			w.Write([]byte(`{"error":{}}`))
		}))
		defer up.Close()
		form := url.Values{"wire": {"openai"}, "url": {up.URL}, "key": {"sk-refused-material"}}
		_, _, body := h.postForm(t, "/keys/check", form)
		if !strings.Contains(body, "key refused") || !strings.Contains(body, "401") {
			t.Errorf("verdict = %q, want the refusal naming the status", body)
		}
	})

	t.Run("skip_live is the once-only rule's server half", func(t *testing.T) {
		form := url.Values{"wire": {"anthropic"}, "url": {up.URL}, "key": {"sk-live-material"},
			"quota_format": {"claude"}, "skip_live": {"1"}}
		_, _, body := h.postForm(t, "/keys/check", form)
		if !strings.Contains(body, "live verified — fields unchanged") {
			t.Errorf("verdict = %q, want the unchanged-fields face", body)
		}
		if got := atomic.LoadInt32(&hits); got != 1 {
			t.Errorf("the stub saw %d rounds after the skip, want the live leg's dial count held", got)
		}
	})

	t.Run("an endpoint format runs its quota read under the skip", func(t *testing.T) {
		before := atomic.LoadInt32(&hits)
		form := url.Values{"wire": {"openai"}, "url": {up.URL}, "key": {"sk-pq-material"},
			"quota_format": {"plan-quota"}, "skip_live": {"1"}}
		_, _, body := h.postForm(t, "/keys/check", form)
		if !strings.Contains(body, "quota refreshed") || !strings.Contains(body, "42%") {
			t.Errorf("verdict = %q, want the quota-refresh face with the endpoint's percentage", body)
		}
		if got := atomic.LoadInt32(&hits); got != before+1 {
			t.Errorf("the stub saw %d rounds after the skipped check, want the quota read alone (+1 from %d)", got, before)
		}
	})

	t.Run("no form verdict face carries the row flash's marker", func(t *testing.T) {
		// The form's inline verdict renders the compact frag_key_check
		// beside the submit — never the row flash's marked card. The
		// data-check-flash marker is the fade's handle on the #keys-flash
		// card alone, so sweeping every face the form answers — each loud
		// gate, the green live, the refused red, the failed check, the
		// failed quota read, the skip, and the quota refresh — pins the
		// whole fragment to the marker-free verdict. The not-wired face
		// (pool nil) is pinned in the memory-mode run above.
		bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
			w.Write([]byte(`{"error":{}}`))
		}))
		defer bad.Close()
		for _, c := range []struct {
			name string
			want string
			form url.Values
		}{
			{"wire gate", "pick a wire.", url.Values{}},
			{"url gate", "the upstream url needs a scheme and a host.", url.Values{"wire": {"anthropic"}, "key": {"sk"}}},
			{"key gate", "paste the key material to check.", url.Values{"wire": {"anthropic"}, "url": {up.URL}}},
			{"quota format gate", "the quota provider is plan-quota, openrouter-key, claude, openai, or empty for off.",
				url.Values{"wire": {"anthropic"}, "url": {up.URL}, "key": {"sk"}, "quota_format": {"junk"}}},
			{"live green", "key live — status", url.Values{"wire": {"anthropic"}, "url": {up.URL}, "key": {"sk-live-material"}}},
			{"refused red", "key refused", url.Values{"wire": {"openai"}, "url": {bad.URL}, "key": {"sk-refused-material"}}},
			{"check failed", "check failed", url.Values{"wire": {"anthropic"}, "url": {"http://127.0.0.1:1"}, "key": {"sk-dead-material"}}},
			{"skipped", "live verified — fields unchanged", url.Values{"wire": {"anthropic"}, "url": {up.URL}, "key": {"sk-live-material"},
				"quota_format": {"claude"}, "skip_live": {"1"}}},
			{"quota refreshed", "quota refreshed", url.Values{"wire": {"openai"}, "url": {up.URL}, "key": {"sk-pq-material"},
				"quota_format": {"plan-quota"}, "skip_live": {"1"}}},
			{"quota read failed", "quota read failed", url.Values{"wire": {"openai"}, "url": {"http://127.0.0.1:1"}, "key": {"sk-dead-material"},
				"quota_format": {"plan-quota"}, "skip_live": {"1"}}},
		} {
			_, _, body := h.postForm(t, "/keys/check", c.form)
			if !strings.Contains(body, c.want) {
				t.Errorf("%s verdict = %q, want the %s face", c.name, body, c.name)
			}
			if strings.Contains(body, "data-check-flash") {
				t.Errorf("%s verdict = %q, want no data-check-flash — the marker is the row flash's alone", c.name, body)
			}
		}
	})
}

func TestKeysCheckRowFaces(t *testing.T) {
	t.Run("memory mode is the not-wired face", func(t *testing.T) {
		h := bareKeysHarness(t)
		_, _, body := h.postForm(t, "/keys/ghost/check", url.Values{})
		if !strings.Contains(body, "the managed pool is not wired") {
			t.Errorf("flash = %q, want the not-wired refusal", body)
		}
	})

	h := newKeysHarness(t)
	var hits int32
	up := checkStub(t, &hits)

	t.Run("an unknown alias is the row family's loud answer", func(t *testing.T) {
		_, _, body := h.postForm(t, "/keys/ghost/check", url.Values{})
		if !strings.Contains(body, "no such key ghost") {
			t.Errorf("flash = %q, want the unknown-alias answer", body)
		}
	})

	t.Run("no declared provider refuses loud", func(t *testing.T) {
		enrollKey(t, h, "k-plain", nil)
		_, _, body := h.postForm(t, "/keys/k-plain/check", url.Values{})
		if !strings.Contains(body, "no quota provider declared for k-plain") {
			t.Errorf("flash = %q, want the no-provider refusal", body)
		}
		if got := atomic.LoadInt32(&hits); got != 0 {
			t.Errorf("the stub saw %d rounds, want the refusal to dial nothing", got)
		}
	})

	t.Run("the standing check refreshes and persists", func(t *testing.T) {
		enrollKey(t, h, "k-claude", func(k *metricsrelay.ManagedKey) {
			k.URL = up.URL
			k.QuotaFormat = metricsrelay.QuotaFormatClaude
		})
		_, _, body := h.postForm(t, "/keys/k-claude/check", url.Values{})
		if !strings.Contains(body, "quota checked k-claude") || !strings.Contains(body, "75%") || !strings.Contains(body, "refill in") {
			t.Errorf("flash = %q, want the checked face with the refreshed triple", body)
		}
		stored, found, err := h.store.Key("k-claude")
		if err != nil || !found {
			t.Fatalf("read k-claude: found %v, err %v", found, err)
		}
		if stored.QuotaUsedPercentage != 75 || stored.QuotaResetTimestamp.IsZero() {
			t.Errorf("stored triple = (%g, %v), want the check persisted (the row's Check Now persists, CK-G)",
				stored.QuotaUsedPercentage, stored.QuotaResetTimestamp)
		}
	})

	t.Run("every check flash is the marked card the fade retires", func(t *testing.T) {
		// The page's round-anchored fade keys off data-check-flash: the
		// row check renders the marked variant on every face it answers —
		// the refreshed triple and the loud refusals alike — so the card
		// retires after two refresh rounds, whatever the check said.
		_, _, body := h.postForm(t, "/keys/k-claude/check", url.Values{})
		if !strings.Contains(body, `class="card p-3 text-sm" data-check-flash="1"`) {
			t.Errorf("checked flash = %q, want the marked card", body)
		}
		_, _, body = h.postForm(t, "/keys/ghost/check", url.Values{})
		if !strings.Contains(body, `class="card p-3 text-sm" data-check-flash="1"`) {
			t.Errorf("refused flash = %q, want the loud answer on the same marked card", body)
		}
	})

	t.Run("a failed check is the loud flash", func(t *testing.T) {
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Write([]byte(`not json`))
		}))
		defer up.Close()
		enrollKey(t, h, "k-or", func(k *metricsrelay.ManagedKey) {
			k.Wire = metricsrelay.WireOpenAI
			k.URL = up.URL
			k.QuotaFormat = metricsrelay.QuotaFormatOpenRouterKey
		})
		_, _, body := h.postForm(t, "/keys/k-or/check", url.Values{})
		if !strings.Contains(body, "quota check k-or failed") || !strings.Contains(body, "decode response") {
			t.Errorf("flash = %q, want the failure naming the read's face", body)
		}
	})
}

// TestKeysActionFlashStaysUnmarked pins the fade's exclusivity: the
// action family's other flashes — delete, re-enable, seat delete — render
// the plain frag_flash with no data-check-flash, so the page's
// round-anchored fade never retires them; only the row check's flash is
// marked for the fade.
func TestKeysActionFlashStaysUnmarked(t *testing.T) {
	h := newKeysHarness(t)
	enrollKey(t, h, "k-act", nil)
	if err := h.store.SetKeyDry("k-act", metricsrelay.DryTransient, time.Now().Add(5*time.Minute), time.Now().Add(-time.Hour)); err != nil {
		t.Fatalf("SetKeyDry: %v", err)
	}
	if err := h.store.PutSeat(metricsrelay.Seat{Name: "ci", BoundAlias: "k-act", Priority: 1, Enabled: true}); err != nil {
		t.Fatalf("PutSeat: %v", err)
	}
	for _, c := range []struct {
		name string
		path string
		want string
	}{
		{"re-enable", "/keys/k-act/reenable", "re-enabled k-act"},
		{"delete", "/keys/k-act/delete", "deleted k-act"},
		{"seat delete", "/seats/ci/delete", "deleted seat ci"},
	} {
		_, _, body := h.postForm(t, c.path, url.Values{})
		if !strings.Contains(body, c.want) {
			t.Errorf("%s flash = %q, want the action's answer", c.name, body)
		}
		if strings.Contains(body, "data-check-flash") {
			t.Errorf("%s flash = %q, want the plain card — the fade never touches this family", c.name, body)
		}
	}
}

// TestKeysCheckFadeScript pins the keys page's round-anchored fade as the
// shells ship it (the TestUIPolledPageFaces posture): the script keys off
// the #keys-flash slot and the /keys/body poll region — the poll's
// after-swap is the round boundary — arms on the check-only
// data-check-flash marker, and retires the card once two rounds complete.
// The scripts ship inside the shell; this pin holds the fade's decision
// lines so a template refactor cannot silently drop them.
func TestKeysCheckFadeScript(t *testing.T) {
	h := newKeysHarness(t)
	page := h.get(t, "/keys")
	for _, want := range []string{
		`document.getElementById('keys-flash')`,
		`document.querySelector('div[hx-get="/keys/body"]')`,
		`poll.addEventListener('htmx:afterSwap', function(){`,
		`flash.querySelector('[data-check-flash]')`,
		`if (++rounds < 2) return;`,
	} {
		if !strings.Contains(page, want) {
			t.Errorf("the keys page lacks the check fade's %q:\n%s", want, page)
		}
	}
}

// TestKeysSaveNormalizesEntryURL pins the save-side face of BP-A/BP-D: a
// pasted endpoint tail stores trimmed with the loud flash, a base path
// typed verbatim stores as typed with no flash, and a query riding the url
// is the store's loud refusal rendered as the form error.
func TestKeysSaveNormalizesEntryURL(t *testing.T) {
	h := newKeysHarness(t)

	t.Run("a pasted generation tail trims and says so", func(t *testing.T) {
		form := keyUpsertForm("k-tail", "openai", "https://api.z.ai/api/paas/v4/chat/completions", "sk-tail-material", "", "2", "", "", "", true)
		code, hdr, _ := h.postForm(t, "/keys", form)
		if code != http.StatusSeeOther {
			t.Fatalf("save = %d, want the 303", code)
		}
		if loc := hdr.Get("Location"); !strings.Contains(loc, "saved=k-tail") || !strings.Contains(loc, "trimmed=1") {
			t.Errorf("Location = %q, want the saved flash carrying the trim notice", loc)
		}
		stored, found, err := h.store.Key("k-tail")
		if err != nil || !found {
			t.Fatalf("read k-tail: found %v, err %v", found, err)
		}
		if stored.URL != "https://api.z.ai/api/paas/v4" {
			t.Errorf("stored url = %q, want the trimmed provider base", stored.URL)
		}
		page := h.get(t, hdr.Get("Location"))
		if !strings.Contains(page, "Trimmed the endpoint tail") {
			t.Errorf("the keys page lost the trim flash:\n%s", page)
		}
	})

	t.Run("a base path typed verbatim stores as typed", func(t *testing.T) {
		form := keyUpsertForm("k-path", "anthropic", "https://api.anthropic.com/v1", "sk-path-material", "", "2", "", "", "", true)
		code, hdr, _ := h.postForm(t, "/keys", form)
		if code != http.StatusSeeOther {
			t.Fatalf("save = %d, want the 303", code)
		}
		if loc := hdr.Get("Location"); strings.Contains(loc, "trimmed=1") {
			t.Errorf("Location = %q, want no trim notice for a url stored as typed", loc)
		}
		if stored, found, _ := h.store.Key("k-path"); !found || stored.URL != "https://api.anthropic.com/v1" {
			t.Errorf("stored url = %q, want the base path carried verbatim", stored.URL)
		}
	})

	t.Run("a query or fragment riding the url is the store's loud refusal", func(t *testing.T) {
		form := keyUpsertForm("k-query", "openai", "https://u.example/v1?model=m", "sk-query-material", "", "2", "", "", "", true)
		code, _, body := h.postForm(t, "/keys", form)
		if code != http.StatusOK || !strings.Contains(body, "query or fragment") {
			t.Errorf("save = (%d, %q), want the refusal rendered on the form", code, body)
		}
		if _, found, _ := h.store.Key("k-query"); found {
			t.Error("the refused entry stored anyway")
		}
	})
}

// TestQuotaFaceText pins the check verdicts' shared formatter: the window
// prefix, the "—" unknown faces, and the empty triple that renders nothing
// at all. The reset humanizes against the formatter's own clock, so the
// stated boundaries ride a margin past the hour edge.
func TestQuotaFaceText(t *testing.T) {
	now := time.Now()
	if got := quotaFaceText("5h", 42.5, now.Add(6*time.Hour+30*time.Second)); got != "5h · 42% · refill in 6h" {
		t.Errorf("quotaFaceText(known) = %q", got)
	}
	if got := quotaFaceText("", 75, time.Time{}); got != "75% · —" {
		t.Errorf("quotaFaceText(no window, no reset) = %q", got)
	}
	if got := quotaFaceText("", -1, now.Add(2*time.Hour+30*time.Second)); got != "— · refill in 2h" {
		t.Errorf("quotaFaceText(unknown pct) = %q", got)
	}
	if got := quotaFaceText("", -1, time.Time{}); got != "" {
		t.Errorf("quotaFaceText(nothing stated) = %q, want the empty face", got)
	}
}
