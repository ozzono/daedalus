package metricsrelay

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The window anchor's pins (p6, Q1/Q2/Q3): the boundary derivation the
// whole feature schedules through, the anchored dry-mark rules it feeds
// (the anchor's boundary rules; a stated reset keeps its display-only
// quota-triple post; a marker-less blip rides the anchor), the recheck
// stamp's anchor-first resolution, the store column's round-trip and its
// PutKey validation (the derivation is the validation), and the standing-
// file migration that adds the anchor column beside the quota fields.

// localAt builds a wall-clock stamp in server-local time — the zone the
// anchor derivation reads, so every expectation below composes from the
// same zone the code uses.
func localAt(y int, mo time.Month, d, h, mi int) time.Time {
	return time.Date(y, mo, d, h, mi, 0, 0, time.Local)
}

// TestNextQuotaBoundary pins the anchor derivation: 5h windows ride the
// anchor+5h·k chain through today's earlier slots; 24h and weekly step
// whole days from the declared wall clock; the boundary is at-or-after
// now; a malformed anchor or an unknown window member derives nothing
// (ok=false — the derivation never guesses).
func TestNextQuotaBoundary(t *testing.T) {
	// 2026-11-22 is a Sunday; the weekly cases lean on that.
	now := localAt(2026, time.November, 22, 10, 30)
	for _, c := range []struct {
		name           string
		window, anchor string
		now            time.Time
		want           time.Time
		wantOK         bool
	}{
		{"5h: today's slot still ahead", "5h", "12:00", now, localAt(2026, time.November, 22, 12, 0), true},
		{"5h: next slot past today's", "5h", "08:00", now, localAt(2026, time.November, 22, 13, 0), true},
		{"5h: a boundary at now stands", "5h", "08:00", localAt(2026, time.November, 22, 13, 0), localAt(2026, time.November, 22, 13, 0), true},
		{"5h: an exact earlier slot chain", "5h", "08:00", localAt(2026, time.November, 22, 3, 0), localAt(2026, time.November, 22, 3, 0), true},
		{"5h: the chain reaches earlier slots", "5h", "08:00", localAt(2026, time.November, 22, 2, 59), localAt(2026, time.November, 22, 3, 0), true},
		{"24h: today's slot ahead", "24h", "12:00", now, localAt(2026, time.November, 22, 12, 0), true},
		{"24h: past the slot is tomorrow", "24h", "03:30", now, localAt(2026, time.November, 23, 3, 30), true},
		{"24h: at the slot stands", "24h", "10:30", now, localAt(2026, time.November, 22, 10, 30), true},
		{"weekly: the declared day that week", "weekly", "sat@09:00", now, localAt(2026, time.November, 28, 9, 0), true},
		{"weekly: full weekday word", "weekly", "Saturday@09:00", now, localAt(2026, time.November, 28, 9, 0), true},
		{"weekly: today's slot past rolls a week", "weekly", "Sun@09:00", now, localAt(2026, time.November, 29, 9, 0), true},
		{"weekly: at the slot stands", "weekly", "sat@09:00", localAt(2026, time.November, 28, 9, 0), localAt(2026, time.November, 28, 9, 0), true},
		{"5h: unpadded clock tolerated", "5h", "9:05", now, localAt(2026, time.November, 22, 14, 5), true},
		{"anchor whitespace trimmed", "5h", " 12:00 ", now, localAt(2026, time.November, 22, 12, 0), true},
		{"weekly needs the @day", "weekly", "09:00", now, time.Time{}, false},
		{"weekly rejects an unknown day", "weekly", "funday@09:00", now, time.Time{}, false},
		{"hour 24 is no clock", "5h", "24:00", now, time.Time{}, false},
		{"minute 60 is no clock", "24h", "10:60", now, time.Time{}, false},
		{"garbage hour", "5h", "abc:10", now, time.Time{}, false},
		{"no colon", "5h", "1000", now, time.Time{}, false},
		{"three-digit hour", "5h", "009:00", now, time.Time{}, false},
		{"seconds form is no clock", "5h", "09:00:00", now, time.Time{}, false},
		{"empty anchor", "5h", "", now, time.Time{}, false},
		{"unknown window member", "daily", "09:00", now, time.Time{}, false},
		{"no window at all", "", "09:00", now, time.Time{}, false},
	} {
		got, ok := NextQuotaBoundary(c.window, c.anchor, c.now)
		if ok != c.wantOK || !got.Equal(c.want) {
			t.Errorf("%s: NextQuotaBoundary(%q, %q) = (%v, %v), want (%v, %v)",
				c.name, c.window, c.anchor, got, ok, c.want, c.wantOK)
		}
	}
}

// TestDeclaredWindowAnchorRules pins the anchored mark semantics (Q3): an
// anchored entry's dry boundary is the anchor's next refill boundary — the
// classifier's stated reset never moves dry_until (it keeps the display
// triple), a declared window's shape rules the kind, and a marker-less
// transient (the OpenRouter free-model 429's face) rides the anchor while
// a blip with its own Retry-After keeps its word. Without an anchor the
// stated reset wins, exactly as before.
func TestDeclaredWindowAnchorRules(t *testing.T) {
	now := localAt(2026, time.November, 22, 10, 30)
	dayBoundary := localAt(2026, time.November, 23, 3, 30) // the 03:30 anchor's next boundary at now
	stated := now.Add(3 * time.Hour)
	for _, c := range []struct {
		name           string
		window, anchor string
		kind           string
		until          time.Time
		wantKind       string
		wantUntil      time.Time
	}{
		{"anchored window: the boundary rules over the stated reset", "24h", "03:30", DryWindow, stated, DryWindow, dayBoundary},
		{"anchored weekly: its day boundary", "weekly", "sat@09:00", DryWeek, stated, DryWeek, localAt(2026, time.November, 28, 9, 0)},
		{"a week-kind mark on a 24h entry takes the declared shape", "24h", "03:30", DryWeek, stated, DryWindow, dayBoundary},
		{"anchored: no stated reset still lands the boundary", "24h", "03:30", DryWindow, time.Time{}, DryWindow, dayBoundary},
		{"marker-less transient rides the anchor as transient", "24h", "03:30", DryTransient, now.Add(dryTransientDefault), DryTransient, dayBoundary},
		{"a transient with its own word keeps it", "24h", "03:30", DryTransient, now.Add(2 * time.Hour), DryTransient, now.Add(2 * time.Hour)},
		{"permanent is never rewritten", "24h", "03:30", DryPermanent, time.Time{}, DryPermanent, time.Time{}},
		{"unanchored: the stated reset wins as before", "24h", "", DryWindow, stated, DryWindow, stated},
		{"no window: untouched", "", "", DryWindow, stated, DryWindow, stated},
		{"unknown window member: untouched", "6h", "03:30", DryWindow, stated, DryWindow, stated},
	} {
		k := &ManagedKey{QuotaWindow: c.window, QuotaWindowAnchor: c.anchor}
		gotKind, gotUntil := declaredWindowMark(k, c.kind, c.until, now)
		if gotKind != c.wantKind || !gotUntil.Equal(c.wantUntil) {
			t.Errorf("%s: declaredWindowMark = (%s, %v), want (%s, %v)",
				c.name, gotKind, gotUntil, c.wantKind, c.wantUntil)
		}
	}
}

// TestRecheckResetFor pins the recheck stamp's resolution: a declared
// anchor rules — the pending recheck rides the anchor's next boundary and
// the provider-stated reset never reschedules; without an anchor (or with
// one that fails to derive) the stated reset stands, and a zero clears.
func TestRecheckResetFor(t *testing.T) {
	now := localAt(2026, time.November, 22, 10, 30)
	stated := now.Add(3 * time.Hour)

	anchored := &ManagedKey{QuotaWindow: "5h", QuotaWindowAnchor: "08:00"}
	wantBoundary, _ := NextQuotaBoundary("5h", "08:00", now)
	if got := recheckResetFor(anchored, stated, now); !got.Equal(wantBoundary) {
		t.Errorf("anchored: recheckResetFor = %v, want the anchor boundary %v (not the stated %v)", got, wantBoundary, stated)
	}

	plain := &ManagedKey{QuotaWindow: "5h"}
	if got := recheckResetFor(plain, stated, now); !got.Equal(stated) {
		t.Errorf("unanchored: recheckResetFor = %v, want the stated reset %v", got, stated)
	}

	broken := &ManagedKey{QuotaWindow: "weekly", QuotaWindowAnchor: "09:00"} // no @day: derives nothing
	if got := recheckResetFor(broken, stated, now); !got.Equal(stated) {
		t.Errorf("malformed anchor: recheckResetFor = %v, want the stated reset %v", got, stated)
	}

	if got := recheckResetFor(plain, time.Time{}, now); !got.IsZero() {
		t.Errorf("zero stated: recheckResetFor = %v, want zero (clears the pending recheck)", got)
	}
}

// TestManagedKeyAnchorRoundTrip pins the store column: a declared anchor
// round-trips through PutKey/Key, clears on an empty write, and every
// malformed pair is refused loud — an anchor only stores beside a window
// kind it fits, the derivation being the validation.
func TestManagedKeyAnchorRoundTrip(t *testing.T) {
	s := openTempStore(t, 0)

	k := poolKey("k-anchor", WireOpenAI, "http://127.0.0.1:9001")
	k.QuotaWindow = "5h"
	k.QuotaWindowAnchor = "03:30"
	mustPutKey(t, s, k)
	got, found, err := s.Key("k-anchor")
	if err != nil || !found {
		t.Fatalf("Key(k-anchor) = (%v, %v, %v)", got, found, err)
	}
	if got.QuotaWindow != "5h" || got.QuotaWindowAnchor != "03:30" {
		t.Errorf("round-tripped anchor = (window %q, anchor %q), want both carried", got.QuotaWindow, got.QuotaWindowAnchor)
	}

	// A weekly anchor rides its day, and the full weekday word stores too.
	k.QuotaWindow = "weekly"
	k.QuotaWindowAnchor = "Saturday@09:00"
	mustPutKey(t, s, k)
	if got, _, _ = s.Key("k-anchor"); got.QuotaWindowAnchor != "Saturday@09:00" {
		t.Errorf("weekly anchor = %q, want the full weekday word kept", got.QuotaWindowAnchor)
	}

	// Clearing the anchor persists; the window stays.
	k.QuotaWindowAnchor = ""
	mustPutKey(t, s, k)
	if got, _, _ = s.Key("k-anchor"); got.QuotaWindowAnchor != "" || got.QuotaWindow != "weekly" {
		t.Errorf("cleared anchor = (window %q, anchor %q), want the anchor gone and the window kept", got.QuotaWindow, got.QuotaWindowAnchor)
	}

	// An anchor-less entry is untouched by the validation.
	if err := s.PutKey(poolKey("k-plain", WireOpenAI, "http://127.0.0.1:9002")); err != nil {
		t.Fatalf("PutKey(no anchor): %v", err)
	}
}

// TestManagedKeyAnchorValidation pins PutKey's loud refusals: an anchor
// without a window kind, a weekly anchor without its day, and a clock the
// derivation cannot parse all refuse — a malformed anchor never reaches a
// row.
func TestManagedKeyAnchorValidation(t *testing.T) {
	s := openTempStore(t, 0)
	for _, c := range []struct {
		name           string
		window, anchor string
	}{
		{"anchor without a window", "", "03:30"},
		{"weekly anchor without the day", "weekly", "09:00"},
		{"hour out of range", "5h", "24:00"},
		{"minute out of range", "24h", "10:60"},
		{"garbage clock", "5h", "soon"},
		{"unknown window member", "daily", "09:00"},
	} {
		k := poolKey("k-bad", WireOpenAI, "http://127.0.0.1:9003")
		k.QuotaWindow = c.window
		k.QuotaWindowAnchor = c.anchor
		if err := s.PutKey(k); err == nil {
			t.Errorf("%s: PutKey = nil, want the anchor refused", c.name)
		} else if !strings.Contains(err.Error(), "quota_window_anchor") {
			t.Errorf("%s: PutKey error = %v, want it naming quota_window_anchor", c.name, err)
		}
	}
}

// TestOpenStoreMigratesLegacyManagedKeys pins the standing-file migration:
// a managed_keys table written before the quota declarations existed opens
// clean, the guarded ALTERs add every postdating column (the quota entry
// surface and the p6 window anchor beside them), the legacy row reads back
// with the default faces, and a freshly written entry with the full quota
// declaration round-trips. The seed itself is pinned to the reported
// failure first: the read path's full column list against the un-migrated
// table errors naming quota_format — what every open of this file
// produced before the migrate ALTERs covered the four late columns.
func TestOpenStoreMigratesLegacyManagedKeys(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	// The pre-quota managed_keys: sixteen columns, no quota surface.
	if _, err := db.Exec(`CREATE TABLE managed_keys (
		alias TEXT PRIMARY KEY, wire TEXT NOT NULL, url TEXT NOT NULL,
		key TEXT NOT NULL, models TEXT NOT NULL, tier INTEGER NOT NULL,
		max_workers INTEGER NOT NULL, max_runs INTEGER NOT NULL,
		enabled INTEGER NOT NULL, dry_until INTEGER NOT NULL,
		dry_kind TEXT NOT NULL, dry_since INTEGER NOT NULL,
		last_used INTEGER NOT NULL, expires_at INTEGER,
		created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL)`); err != nil {
		t.Fatalf("legacy schema: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO managed_keys (alias, wire, url, key, models, tier,
		max_workers, max_runs, enabled, dry_until, dry_kind, dry_since, last_used,
		expires_at, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		"k-legacy", "openai", "http://127.0.0.1:9001", "sk-legacy", "[]", 2,
		0, 0, 1, 0, "", 0, 0, nil, time.Now().UnixNano(), time.Now().UnixNano()); err != nil {
		t.Fatalf("legacy row: %v", err)
	}
	// The reported failure, pinned against the seed: the read path's
	// SELECT on the un-migrated table fails naming quota_format (the
	// first unresolved column positionally) — exactly the live daemon's
	// error for a db migrate did not cover.
	if _, err := db.Query(`SELECT ` + managedKeyCols + ` FROM managed_keys`); err == nil {
		t.Fatal("full-column SELECT on the legacy table = nil, want the reported no-such-column failure")
	} else if !strings.Contains(err.Error(), "no such column: quota_format") {
		t.Errorf("full-column SELECT on the legacy table = %v, want it naming quota_format like the live report", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close legacy db: %v", err)
	}

	s := openStoreAt(t, path, 0) // migrates on open
	got, found, err := s.Key("k-legacy")
	if err != nil || !found {
		t.Fatalf("Key(k-legacy) = (%v, %v, %v)", got, found, err)
	}
	if got.QuotaWindowAnchor != "" || got.QuotaWindow != "" || got.QuotaFormat != "" ||
		got.QuotaWindowType != "" || got.QuotaUsedPercentage != -1 || !got.QuotaResetTimestamp.IsZero() {
		t.Errorf("legacy row = (anchor %q, window %q, format %q, type %q, pct %g, reset %v), want every quota face at its default",
			got.QuotaWindowAnchor, got.QuotaWindow, got.QuotaFormat, got.QuotaWindowType, got.QuotaUsedPercentage, got.QuotaResetTimestamp)
	}

	// The migrated table takes the full p6 declaration and reads it back.
	fresh := poolKey("k-fresh", WireOpenAI, "http://127.0.0.1:9002")
	fresh.Subscription = true
	fresh.QuotaFormat = QuotaFormatOpenRouterKey
	fresh.QuotaWindow = "weekly"
	fresh.QuotaWindowAnchor = "sat@09:00"
	mustPutKey(t, s, fresh)
	if got, found, err = s.Key("k-fresh"); err != nil || !found ||
		got.QuotaWindowAnchor != "sat@09:00" || got.QuotaWindow != "weekly" || !got.Subscription {
		t.Fatalf("Key(k-fresh) = (%+v, %v, %v), want the anchor declaration carried", got, found, err)
	}

	// The whole pool reads through too: both rows, alias-ascending —
	// Keys shares the same full-column SELECT Key ran, so the migration
	// serves it identically.
	keys, err := s.Keys()
	if err != nil {
		t.Fatalf("Keys after the migration: %v", err)
	}
	if len(keys) != 2 || keys[0].Alias != "k-fresh" || keys[1].Alias != "k-legacy" {
		t.Errorf("Keys after the migration = %d rows, want k-fresh then k-legacy alias-ascending", len(keys))
	}
}
