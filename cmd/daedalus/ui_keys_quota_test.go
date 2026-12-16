package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ozzono/daedalus/internal/metricsrelay"
)

// The quota provider entry surface's dashboard pins (D1, QA1): the form
// carries the provider enum (claude and openai beside plan-quota and
// openrouter-key) and the monthly window member, the subscription flag is
// derived at save — never a form field — so an unknown provider can never
// silently turn management on, and a save that newly picks a provider
// fires the initial quota check while an unchanged pick fires nothing.

// TestKeyFromFormProvider pins the provider/window enum and the derived
// subscription flag on the form's builder.
func TestKeyFromFormProvider(t *testing.T) {
	valid := uiKeyForm{Alias: "k", Wire: metricsrelay.WireOpenAI, URL: "http://u.example",
		Tier: 2, Enabled: true, Errors: map[string]string{}}

	t.Run("every declared provider is accepted and derives the flag", func(t *testing.T) {
		for _, format := range []string{
			metricsrelay.QuotaFormatPlanQuota, metricsrelay.QuotaFormatOpenRouterKey,
			metricsrelay.QuotaFormatClaude, metricsrelay.QuotaFormatOpenAI,
		} {
			f := valid
			f.QuotaFormat = format
			k, errs := keyFromForm(f, "sk-material", "2", metricsrelay.ManagedKey{}, false)
			if len(errs) != 0 {
				t.Errorf("provider %q: errors = %v, want none", format, errs)
				continue
			}
			if k.QuotaFormat != format || !k.Subscription {
				t.Errorf("provider %q: entry = (format %q, subscription %v), want the pick carried with the flag derived on",
					format, k.QuotaFormat, k.Subscription)
			}
		}
	})

	t.Run("no provider leaves the flag off", func(t *testing.T) {
		k, errs := keyFromForm(valid, "sk-material", "2", metricsrelay.ManagedKey{}, false)
		if len(errs) != 0 {
			t.Fatalf("errors = %v, want none", errs)
		}
		if k.QuotaFormat != "" || k.Subscription {
			t.Errorf("entry = (format %q, subscription %v), want quota management off", k.QuotaFormat, k.Subscription)
		}
	})

	t.Run("an unknown provider is a loud form error, never a silent on", func(t *testing.T) {
		f := valid
		f.QuotaFormat = "bogus-quota"
		_, errs := keyFromForm(f, "sk-material", "2", metricsrelay.ManagedKey{}, false)
		if errs["quota_format"] == "" {
			t.Errorf("errors = %v, want the quota_format field named", errs)
		}
	})

	t.Run("the window enum takes monthly beside the rest", func(t *testing.T) {
		for _, window := range []string{"5h", "weekly", "24h", "monthly"} {
			f := valid
			f.QuotaWindow = window
			_, errs := keyFromForm(f, "sk-material", "2", metricsrelay.ManagedKey{}, false)
			if len(errs) != 0 {
				t.Errorf("window %q: errors = %v, want none", window, errs)
			}
		}
		f := valid
		f.QuotaWindow = "6h"
		_, errs := keyFromForm(f, "sk-material", "2", metricsrelay.ManagedKey{}, false)
		if errs["quota_window"] == "" {
			t.Errorf("errors = %v, want the quota_window field named", errs)
		}
	})
}

// TestKeysSaveFiresInitialCheck pins the QA1 gate through the dashboard:
// a save that newly picks a provider — on a create or an edit — fires the
// initial quota check (the stub counts the round and the triple lands), an
// unchanged pick fires nothing, and clearing the provider fires nothing —
// the count holding at one across both quiet saves.
func TestKeysSaveFiresInitialCheck(t *testing.T) {
	h := newKeysHarness(t)
	var hits int32
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		h := w.Header()
		h.Set("anthropic-ratelimit-tokens-remaining", "2.5")
		h.Set("anthropic-ratelimit-tokens-limit", "10")
		w.Write([]byte(`{"id":"probe-answer"}`))
	}))
	defer stub.Close()

	// A create that picks a provider fires the first check.
	form := keyUpsertForm("k-claude", "anthropic", stub.URL, "sk-k-claude-material", "", "2", "", "", "", true)
	form.Set("quota_format", "claude")
	if code, _, _ := h.postForm(t, "/keys", form); code != http.StatusSeeOther {
		t.Fatalf("provider create = %d, want the 303", code)
	}
	stored, found, err := h.store.Key("k-claude")
	if err != nil || !found {
		t.Fatalf("read k-claude: found %v, err %v", found, err)
	}
	if !stored.Subscription || stored.QuotaFormat != "claude" {
		t.Errorf("stored = (format %q, subscription %v), want the pick with the derived flag",
			stored.QuotaFormat, stored.Subscription)
	}
	if stored.QuotaUsedPercentage != 75 {
		t.Errorf("stored percentage = %g, want the initial check's 75 from the probe headers", stored.QuotaUsedPercentage)
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Errorf("the stub saw %d rounds after the create, want exactly the initial check's one", got)
	}

	// An edit that keeps the pick fires nothing.
	form = keyUpsertForm("k-claude", "anthropic", stub.URL, "", "", "2", "", "", "", true)
	form.Set("quota_format", "claude")
	if code, _, _ := h.postForm(t, "/keys", form); code != http.StatusSeeOther {
		t.Fatalf("unchanged edit = %d, want the 303", code)
	}
	if got, _, _ := h.store.Key("k-claude"); got.QuotaUsedPercentage != 75 {
		t.Errorf("percentage = %g after the unchanged edit, want it untouched", got.QuotaUsedPercentage)
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Errorf("the stub saw %d rounds after the unchanged edit, want the gate quiet", got)
	}

	// So does clearing the provider.
	form = keyUpsertForm("k-claude", "anthropic", stub.URL, "", "", "2", "", "", "", true)
	if code, _, _ := h.postForm(t, "/keys", form); code != http.StatusSeeOther {
		t.Fatalf("clearing edit = %d, want the 303", code)
	}
	if got, _, _ := h.store.Key("k-claude"); got.QuotaFormat != "" || got.Subscription {
		t.Errorf("cleared = (format %q, subscription %v), want quota management off",
			got.QuotaFormat, got.Subscription)
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Errorf("the stub saw %d rounds after the clearing edit, want the gate quiet", got)
	}

	// A newly picked provider on an edit fires the check.
	form = keyUpsertForm("k-claude", "anthropic", stub.URL, "", "", "2", "", "", "", true)
	form.Set("quota_format", "openai")
	if code, _, _ := h.postForm(t, "/keys", form); code != http.StatusSeeOther {
		t.Fatalf("new-provider edit = %d, want the 303", code)
	}
	if got, _, _ := h.store.Key("k-claude"); got.QuotaUsedPercentage != 75 {
		t.Errorf("percentage = %g after the new-provider edit, want the initial check's refresh", got.QuotaUsedPercentage)
	}
	if got := atomic.LoadInt32(&hits); got != 2 {
		t.Errorf("the stub saw %d rounds after the new-provider edit, want exactly the second check", got)
	}
}

// TestQuotaProviderDropdownFaces guards the rendered selects: every D1
// provider member is an option the operator can pick, with the none pick
// turning quota management off, and the window select still carries the
// monthly member — the only way to pick the month's window through the UI.
func TestQuotaProviderDropdownFaces(t *testing.T) {
	h := newKeysHarness(t)
	page := h.get(t, "/keys")
	for _, member := range []string{
		`value="" `, `value="plan-quota"`, `value="openrouter-key"`, `value="claude"`, `value="openai"`,
		`value="monthly"`,
	} {
		if !strings.Contains(page, member) {
			t.Errorf("the quota dropdowns lost %s:\n%s", member, page)
		}
	}
}
