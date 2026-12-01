package main

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ozzono/daedalus/internal/metricsrelay"
)

// The window anchor's dashboard pins (p6, Q1/Q2): the keys row's
// anchor-derived next-refill cell with its degradation idiom, the form's
// anchor validation (the derivation is the validation, server-local, only
// beside a window kind), the anchor input's conditional rendering, and the
// save round-trip that lands a declared anchor in the store.

// TestQuotaNextCellFaces pins the row cell: "—" without a declared anchor
// (no window, no anchor, or a stale pair the store would refuse today) and
// the boundary's local wall clock plus the humanized wait when one
// derives.
func TestQuotaNextCellFaces(t *testing.T) {
	// A fixed local mid-morning stamp: the 24h anchor derived from now+2h
	// keeps the whole expectation inside the same day.
	now := time.Date(2026, time.November, 22, 10, 30, 0, 0, time.Local)
	anchor := now.Add(2 * time.Hour).Format("15:04")

	for _, c := range []struct {
		name            string
		window, anchorV string
		want            string
	}{
		{"no window", "", "", "—"},
		{"no anchor", "5h", "", "—"},
		{"a stale malformed pair degrades", "5h", "9900", "—"},
	} {
		if got := quotaNextCell(&metricsrelay.ManagedKey{QuotaWindow: c.window, QuotaWindowAnchor: c.anchorV}, now); got != c.want {
			t.Errorf("%s: quotaNextCell = %q, want %q", c.name, got, c.want)
		}
	}

	want := "anchor " + now.Add(2*time.Hour).Format("Mon 15:04") + " · " + humanizeIn(2*time.Hour)
	if got := quotaNextCell(&metricsrelay.ManagedKey{QuotaWindow: "24h", QuotaWindowAnchor: anchor}, now); got != want {
		t.Errorf("quotaNextCell(anchored) = %q, want %q", got, want)
	}
	if got := quotaNextCell(&metricsrelay.ManagedKey{QuotaWindow: "weekly", QuotaWindowAnchor: "sat@09:00"}, now); !strings.HasPrefix(got, "anchor ") {
		t.Errorf("quotaNextCell(weekly) = %q, want the anchored face", got)
	}
}

// TestKeyFromFormAnchor pins the form's anchor validation: captured only
// beside a window kind, judged by the same derivation the engine
// schedules through, and taken verbatim when it parses.
func TestKeyFromFormAnchor(t *testing.T) {
	valid := uiKeyForm{Alias: "k", Wire: metricsrelay.WireAnthropic, URL: "http://u.example",
		Tier: 2, Enabled: true, Errors: map[string]string{}}

	t.Run("an anchor without a window kind is refused", func(t *testing.T) {
		f := valid
		f.QuotaWindowAnchor = "03:30"
		_, errs := keyFromForm(f, "sk-material", "2", metricsrelay.ManagedKey{}, false)
		if errs["quota_window_anchor"] == "" {
			t.Errorf("errors = %v, want the anchor field named", errs)
		}
	})

	t.Run("a malformed clock is refused", func(t *testing.T) {
		for _, anchor := range []string{"25:00", "10:60", "soon", "weekly-ish"} {
			f := valid
			f.QuotaWindow = "5h"
			f.QuotaWindowAnchor = anchor
			_, errs := keyFromForm(f, "sk-material", "2", metricsrelay.ManagedKey{}, false)
			if errs["quota_window_anchor"] == "" {
				t.Errorf("anchor %q: errors = %v, want the anchor field named", anchor, errs)
			}
		}
	})

	t.Run("a weekly anchor without its day is refused", func(t *testing.T) {
		f := valid
		f.QuotaWindow = "weekly"
		f.QuotaWindowAnchor = "09:00"
		_, errs := keyFromForm(f, "sk-material", "2", metricsrelay.ManagedKey{}, false)
		if errs["quota_window_anchor"] == "" {
			t.Errorf("errors = %v, want the anchor field named", errs)
		}
	})

	t.Run("a monthly anchor needs its day in range", func(t *testing.T) {
		for _, anchor := range []string{"09:00", "0@09:00", "32@09:00", "end@09:00"} {
			f := valid
			f.QuotaWindow = "monthly"
			f.QuotaWindowAnchor = anchor
			_, errs := keyFromForm(f, "sk-material", "2", metricsrelay.ManagedKey{}, false)
			if errs["quota_window_anchor"] == "" {
				t.Errorf("anchor %q: errors = %v, want the anchor field named", anchor, errs)
			}
		}
	})

	t.Run("declared anchors are taken verbatim", func(t *testing.T) {
		for _, c := range []struct{ window, anchor string }{
			{"5h", "03:30"},
			{"24h", "9:05"},
			{"weekly", "sat@09:00"},
			{"weekly", "Saturday@09:00"},
			{"weekly", "7@09:00"}, // the stored number, Sunday=1 (Q3)
			{"weekly", "sat"},     // the time omitted — the store fills the 12:00 default
			{"monthly", "15@09:00"},
			{"monthly", "31@09:00"},
			{"monthly", "15"}, // day alone — the time optional (Q1)
		} {
			f := valid
			f.QuotaWindow = c.window
			f.QuotaWindowAnchor = c.anchor
			k, errs := keyFromForm(f, "sk-material", "2", metricsrelay.ManagedKey{}, false)
			if len(errs) != 0 {
				t.Errorf("anchor %q: errors = %v, want none", c.anchor, errs)
				continue
			}
			if k.QuotaWindow != c.window || k.QuotaWindowAnchor != c.anchor {
				t.Errorf("entry = (window %q, anchor %q), want (%q, %q) carried",
					k.QuotaWindow, k.QuotaWindowAnchor, c.window, c.anchor)
			}
		}
	})

	t.Run("an empty anchor stays empty", func(t *testing.T) {
		f := valid
		f.QuotaWindow = "5h"
		k, errs := keyFromForm(f, "sk-material", "2", metricsrelay.ManagedKey{}, false)
		if len(errs) != 0 {
			t.Fatalf("errors = %v, want none", errs)
		}
		if k.QuotaWindowAnchor != "" {
			t.Errorf("anchor = %q, want empty", k.QuotaWindowAnchor)
		}
	})
}

// TestKeysTabAnchorFaces pins the anchor's rendered faces end to end: the
// input renders only beside a declared window (hidden on the create form),
// the edit form carries the stored anchor back, a declared row renders the
// anchored next-refill cell while an anchor-less row renders none, a save
// lands the anchor in the store, and the failed submits re-render with the
// inline errors and store nothing.
func TestKeysTabAnchorFaces(t *testing.T) {
	h := newKeysHarness(t)

	page := h.get(t, "/keys")
	if !strings.Contains(page, `name="quota_window_anchor"`) {
		t.Errorf("the create form lost the anchor input:\n%s", page)
	}
	if !strings.Contains(page, `<div id="kf-qanchor-wrap" style="display:none">`) {
		t.Errorf("the anchor input should start hidden without a declared window:\n%s", page)
	}

	// A save with a declared anchor lands it in the store.
	form := keyUpsertForm("k-anch", "anthropic", "http://u.example", "sk-k-anch-material", "", "2", "", "", "", true)
	form.Set("quota_window", "24h")
	form.Set("quota_window_anchor", "03:30")
	if code, hdr, _ := h.postForm(t, "/keys", form); code != http.StatusSeeOther {
		t.Fatalf("anchored create = %d, want the 303 (hdr %v)", code, hdr)
	}
	stored, found, err := h.store.Key("k-anch")
	if err != nil || !found {
		t.Fatalf("read k-anch: found %v, err %v", found, err)
	}
	if stored.QuotaWindow != "24h" || stored.QuotaWindowAnchor != "03:30" {
		t.Errorf("stored = (window %q, anchor %q), want the declared pair carried",
			stored.QuotaWindow, stored.QuotaWindowAnchor)
	}

	// A weekly anchor declares its day the same way.
	wform := keyUpsertForm("k-week", "anthropic", "http://u.example", "sk-k-week-material", "", "2", "", "", "", true)
	wform.Set("quota_window", "weekly")
	wform.Set("quota_window_anchor", "sat@09:00")
	if code, _, _ := h.postForm(t, "/keys", wform); code != http.StatusSeeOther {
		t.Fatalf("weekly anchored create = %d, want the 303", code)
	}
	if k, _, _ := h.store.Key("k-week"); k.QuotaWindowAnchor != "sat@09:00" {
		t.Errorf("weekly anchor stored = %q, want sat@09:00", k.QuotaWindowAnchor)
	}

	// So does a monthly one, riding its day-of-month.
	mform := keyUpsertForm("k-month", "anthropic", "http://u.example", "sk-k-month-material", "", "2", "", "", "", true)
	mform.Set("quota_window", "monthly")
	mform.Set("quota_window_anchor", "15@09:00")
	if code, _, _ := h.postForm(t, "/keys", mform); code != http.StatusSeeOther {
		t.Fatalf("monthly anchored create = %d, want the 303", code)
	}
	if k, _, _ := h.store.Key("k-month"); k.QuotaWindow != "monthly" || k.QuotaWindowAnchor != "15@09:00" {
		t.Errorf("monthly anchor stored = (window %q, anchor %q), want the pair carried",
			k.QuotaWindow, k.QuotaWindowAnchor)
	}

	// The anchored rows render the next-refill cell; the anchor-less row
	// renders none. The form always names the field, so the row's middot
	// prefix is the distinguishing face.
	enrollKey(t, h, "k-plain", nil)
	page = h.get(t, "/keys")
	if got := strings.Count(page, "· anchor "); got != 3 {
		t.Errorf("the page rendered %d anchored cells, want one per declared row (3):\n%s", got, page)
	}

	// The edit form carries the stored anchor and shows the input.
	edit := h.get(t, "/keys?edit=k-anch")
	if !strings.Contains(edit, `value="03:30"`) {
		t.Errorf("the edit form lost the stored anchor:\n%s", edit)
	}
	if strings.Contains(edit, `<div id="kf-qanchor-wrap" style="display:none">`) {
		t.Errorf("the anchor input should be visible beside the declared window:\n%s", edit)
	}

	// A malformed anchor is a loud inline error, nothing stored.
	bad := keyUpsertForm("k-bad", "anthropic", "http://u.example", "sk-k-bad-material", "", "2", "", "", "", true)
	bad.Set("quota_window", "5h")
	bad.Set("quota_window_anchor", "9900")
	code, _, body := h.postHX(t, "/keys", bad)
	if code != http.StatusOK || !strings.Contains(body, "the refresh time is HH:MM") {
		t.Errorf("malformed anchor = (%d, %q), want the re-render naming the clock rule", code, body)
	}
	if _, found, _ = h.store.Key("k-bad"); found {
		t.Error("the refused submit stored an entry")
	}

	// So is an anchor offered without a window kind.
	floating := keyUpsertForm("k-float", "anthropic", "http://u.example", "sk-k-float-material", "", "2", "", "", "", true)
	floating.Set("quota_window_anchor", "03:30")
	code, _, body = h.postHX(t, "/keys", floating)
	if code != http.StatusOK || !strings.Contains(body, "the refresh time rides a window kind") {
		t.Errorf("floating anchor = (%d, %q), want the re-render naming the window rule", code, body)
	}
	if _, found, _ = h.store.Key("k-float"); found {
		t.Error("the refused submit stored an entry")
	}
}
