package main

import (
	"net/http"
	"strings"
	"testing"

	"github.com/ozzono/daedalus/internal/metricsrelay"
)

// The second window's dashboard pins (Q2): offered only beside a 5h
// primary — the form drops a stale pick when the primary moves off 5h —
// with the member judged weekly/monthly, the anchor judged by the same
// derivation the engine schedules through (the day required, the time
// optional), and the save round-trip that lands the pair in the store
// with the edit form carrying it back.

// TestKeyFromFormSecondWindow pins the form's Q2 validation: a pick
// beside a non-5h primary drops silently (the stale pick the form no
// longer shows), a member outside weekly/monthly refuses loud, an anchor
// rides a declared second window only, the anchor parses like the
// primary's, and a valid pair rides into the entry verbatim.
func TestKeyFromFormSecondWindow(t *testing.T) {
	valid := uiKeyForm{Alias: "k", Wire: metricsrelay.WireAnthropic, URL: "http://u.example",
		Tier: 2, Enabled: true, Errors: map[string]string{}}

	t.Run("a pick beside a non-5h primary drops silently", func(t *testing.T) {
		f := valid
		f.QuotaWindow = "weekly"
		f.QuotaWindowAnchor = "sat@09:00"
		f.QuotaWindow2 = "monthly"
		f.QuotaWindowAnchor2 = "20@09:00"
		k, errs := keyFromForm(f, "sk-material", "2", metricsrelay.ManagedKey{}, false)
		if len(errs) != 0 {
			t.Fatalf("errors = %v, want none — the stale pick just drops", errs)
		}
		if k.QuotaWindow2 != "" || k.QuotaWindowAnchor2 != "" {
			t.Errorf("entry = (window2 %q, anchor2 %q), want the stale pair dropped",
				k.QuotaWindow2, k.QuotaWindowAnchor2)
		}
	})

	t.Run("a member outside weekly/monthly is refused", func(t *testing.T) {
		for _, member := range []string{"5h", "24h", "daily"} {
			f := valid
			f.QuotaWindow = "5h"
			f.QuotaWindow2 = member
			_, errs := keyFromForm(f, "sk-material", "2", metricsrelay.ManagedKey{}, false)
			if errs["quota_window_2"] == "" {
				t.Errorf("member %q: errors = %v, want the quota_window_2 field named", member, errs)
			}
		}
	})

	t.Run("an anchor without a second window is refused", func(t *testing.T) {
		f := valid
		f.QuotaWindow = "5h"
		f.QuotaWindowAnchor2 = "sat@09:00"
		_, errs := keyFromForm(f, "sk-material", "2", metricsrelay.ManagedKey{}, false)
		if errs["quota_window_anchor_2"] == "" {
			t.Errorf("errors = %v, want the quota_window_anchor_2 field named", errs)
		}
	})

	t.Run("a second anchor rides the same parse as the primary's", func(t *testing.T) {
		for _, c := range []struct{ member, anchor string }{
			{"weekly", "09:00"},   // the day is required
			{"weekly", "8@09:00"}, // the number rides 1..7, Sunday=1
			{"monthly", "0@09:00"},
			{"monthly", "32@09:00"},
			{"weekly", "sat@25:00"},
		} {
			f := valid
			f.QuotaWindow = "5h"
			f.QuotaWindow2 = c.member
			f.QuotaWindowAnchor2 = c.anchor
			_, errs := keyFromForm(f, "sk-material", "2", metricsrelay.ManagedKey{}, false)
			if errs["quota_window_anchor_2"] == "" {
				t.Errorf("%s anchor %q: errors = %v, want the quota_window_anchor_2 field named",
					c.member, c.anchor, errs)
			}
		}
	})

	t.Run("a declared pair rides into the entry verbatim", func(t *testing.T) {
		for _, c := range []struct{ member, anchor string }{
			{"weekly", "sat@09:00"},
			{"weekly", "1"}, // the number stores as typed — the 12:00 default is the store's face
			{"monthly", "15"},
		} {
			f := valid
			f.QuotaWindow = "5h"
			f.QuotaWindowAnchor = "03:30"
			f.QuotaWindow2 = c.member
			f.QuotaWindowAnchor2 = c.anchor
			k, errs := keyFromForm(f, "sk-material", "2", metricsrelay.ManagedKey{}, false)
			if len(errs) != 0 {
				t.Errorf("anchor2 %q: errors = %v, want none", c.anchor, errs)
				continue
			}
			if k.QuotaWindow != "5h" || k.QuotaWindowAnchor != "03:30" ||
				k.QuotaWindow2 != c.member || k.QuotaWindowAnchor2 != c.anchor {
				t.Errorf("entry = (window %q, anchor %q, window2 %q, anchor2 %q), want the 5h pair with (%q, %q) carried",
					k.QuotaWindow, k.QuotaWindowAnchor, k.QuotaWindow2, k.QuotaWindowAnchor2, c.member, c.anchor)
			}
		}
	})
}

// TestKeysTabSecondWindowFaces pins the Q2 faces end to end: the create
// form renders the second-window select with its wraps hidden, a 5h save
// lands the pair in the store (the time-omitted anchor through the 12:00
// canonical default), a stale pick beside a non-5h primary stores none,
// the refused submits re-render with the inline errors and store nothing,
// and the edit form carries the pair back with the wraps shown beside a
// 5h primary and hidden beside any other.
func TestKeysTabSecondWindowFaces(t *testing.T) {
	h := newKeysHarness(t)

	page := h.get(t, "/keys")
	if !strings.Contains(page, `name="quota_window_2"`) {
		t.Errorf("the create form lost the second-window select:\n%s", page)
	}
	if !strings.Contains(page, `<div id="kf-qwin2-wrap" style="display:none">`) {
		t.Errorf("the second window should start hidden without a 5h primary:\n%s", page)
	}
	if !strings.Contains(page, `<div id="kf-qanchor2-wrap" style="display:none">`) {
		t.Errorf("the second anchor input should start hidden without a second window:\n%s", page)
	}

	// A 5h save lands the Q2 pair in the store.
	form := keyUpsertForm("k-q2", "anthropic", "http://u.example", "sk-k-q2-material", "", "2", "", "", "", true)
	form.Set("quota_window", "5h")
	form.Set("quota_window_2", "weekly")
	form.Set("quota_window_anchor_2", "sat@09:00")
	if code, hdr, _ := h.postForm(t, "/keys", form); code != http.StatusSeeOther {
		t.Fatalf("Q2 create = %d, want the 303 (hdr %v)", code, hdr)
	}
	stored, found, err := h.store.Key("k-q2")
	if err != nil || !found {
		t.Fatalf("read k-q2: found %v, err %v", found, err)
	}
	if stored.QuotaWindow != "5h" || stored.QuotaWindow2 != "weekly" || stored.QuotaWindowAnchor2 != "sat@09:00" {
		t.Errorf("stored = (window %q, window2 %q, anchor2 %q), want the 5h pair carried",
			stored.QuotaWindow, stored.QuotaWindow2, stored.QuotaWindowAnchor2)
	}

	// The time-omitted second anchor stores through the 12:00 canonical
	// default (Q1) — the store's normalization, not the form's.
	dform := keyUpsertForm("k-q2d", "anthropic", "http://u.example", "sk-k-q2d-material", "", "2", "", "", "", true)
	dform.Set("quota_window", "5h")
	dform.Set("quota_window_2", "monthly")
	dform.Set("quota_window_anchor_2", "15")
	if code, _, _ := h.postForm(t, "/keys", dform); code != http.StatusSeeOther {
		t.Fatalf("time-omitted Q2 create = %d, want the 303", code)
	}
	if k, _, _ := h.store.Key("k-q2d"); k.QuotaWindow2 != "monthly" || k.QuotaWindowAnchor2 != "15@12:00" {
		t.Errorf("time-omitted Q2 stored = (window2 %q, anchor2 %q), want monthly with the 12:00 default",
			k.QuotaWindow2, k.QuotaWindowAnchor2)
	}

	// A stale pick beside a non-5h primary drops: the pair stores empty
	// while the primary rides.
	sform := keyUpsertForm("k-q2stale", "anthropic", "http://u.example", "sk-k-q2stale-material", "", "2", "", "", "", true)
	sform.Set("quota_window", "weekly")
	sform.Set("quota_window_anchor", "sat@09:00")
	sform.Set("quota_window_2", "monthly")
	sform.Set("quota_window_anchor_2", "20@09:00")
	if code, _, _ := h.postForm(t, "/keys", sform); code != http.StatusSeeOther {
		t.Fatalf("stale-pick create = %d, want the 303", code)
	}
	if k, _, _ := h.store.Key("k-q2stale"); k.QuotaWindow != "weekly" || k.QuotaWindow2 != "" || k.QuotaWindowAnchor2 != "" {
		t.Errorf("stale pick stored = (window %q, window2 %q, anchor2 %q), want the pair dropped and the primary kept",
			k.QuotaWindow, k.QuotaWindow2, k.QuotaWindowAnchor2)
	}

	// A member outside weekly/monthly is a loud inline error, nothing stored.
	bad := keyUpsertForm("k-q2bad", "anthropic", "http://u.example", "sk-k-q2bad-material", "", "2", "", "", "", true)
	bad.Set("quota_window", "5h")
	bad.Set("quota_window_2", "daily")
	code, _, body := h.postHX(t, "/keys", bad)
	if code != http.StatusOK || !strings.Contains(body, "weekly or monthly") {
		t.Errorf("bad member = (%d, %q), want the re-render naming the member rule", code, body)
	}
	if _, found, _ = h.store.Key("k-q2bad"); found {
		t.Error("the refused submit stored an entry")
	}

	// So is a second anchor offered without a second window.
	floating := keyUpsertForm("k-q2float", "anthropic", "http://u.example", "sk-k-q2float-material", "", "2", "", "", "", true)
	floating.Set("quota_window", "5h")
	floating.Set("quota_window_anchor_2", "sat@09:00")
	code, _, body = h.postHX(t, "/keys", floating)
	if code != http.StatusOK || !strings.Contains(body, "the second refresh time rides a second window") {
		t.Errorf("floating anchor2 = (%d, %q), want the re-render naming the window rule", code, body)
	}
	if _, found, _ = h.store.Key("k-q2float"); found {
		t.Error("the refused submit stored an entry")
	}

	// And a second anchor the derivation cannot parse — the day missing.
	dayless := keyUpsertForm("k-q2day", "anthropic", "http://u.example", "sk-k-q2day-material", "", "2", "", "", "", true)
	dayless.Set("quota_window", "5h")
	dayless.Set("quota_window_2", "weekly")
	dayless.Set("quota_window_anchor_2", "09:00")
	code, _, body = h.postHX(t, "/keys", dayless)
	if code != http.StatusOK || !strings.Contains(body, "the second refresh time is day@HH:MM") {
		t.Errorf("dayless anchor2 = (%d, %q), want the re-render naming the day rule", code, body)
	}
	if _, found, _ = h.store.Key("k-q2day"); found {
		t.Error("the refused submit stored an entry")
	}

	// The edit form carries the stored pair back, the second-window wrap
	// shown beside its 5h primary.
	edit := h.get(t, "/keys?edit=k-q2")
	if !strings.Contains(edit, `<option value="weekly" selected>`) {
		t.Errorf("the edit form lost the stored second window:\n%s", edit)
	}
	if !strings.Contains(edit, `name="quota_window_anchor_2"`) || !strings.Contains(edit, `value="sat@09:00"`) {
		t.Errorf("the edit form lost the stored second anchor:\n%s", edit)
	}
	if strings.Contains(edit, `<div id="kf-qwin2-wrap" style="display:none">`) {
		t.Errorf("the second window should show beside the 5h primary:\n%s", edit)
	}

	// A non-5h edit hides the second-window wrap again — the form only
	// offers Q2 beside a 5h primary.
	enrollKey(t, h, "k-q2nopf", func(k *metricsrelay.ManagedKey) {
		k.QuotaWindow = "monthly"
		k.QuotaWindowAnchor = "15@09:00"
	})
	edit = h.get(t, "/keys?edit=k-q2nopf")
	if !strings.Contains(edit, `<div id="kf-qwin2-wrap" style="display:none">`) {
		t.Errorf("the second window should hide beside the monthly primary:\n%s", edit)
	}
}
