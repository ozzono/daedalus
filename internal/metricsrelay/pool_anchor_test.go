package metricsrelay

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The window anchor's pins (p6, Q1/Q2, D2): the boundary derivation the
// whole feature schedules through (the monthly member included), the
// declared-window dry-mark rules it feeds (the provider-stated reset
// rules; the declared anchor is only the default; a blip keeps its own
// word, D5), the recheck stamp's stated-reset-first resolution, the store
// column's round-trip and its PutKey validation (the derivation is the
// validation), and the standing-file migration that adds the anchor
// column beside the quota fields.

// localAt builds a wall-clock stamp in server-local time — the zone the
// anchor derivation reads, so every expectation below composes from the
// same zone the code uses.
func localAt(y int, mo time.Month, d, h, mi int) time.Time {
	return time.Date(y, mo, d, h, mi, 0, 0, time.Local)
}

// TestNextQuotaBoundary pins the anchor derivation: 5h windows ride the
// anchor+5h·k chain through today's earlier slots; 24h and weekly step
// whole days from the declared wall clock; monthly steps whole months
// with the declared day clamped to the month's length; the boundary is
// at-or-after now; the time slot is optional — an omitted HH:MM reads
// 12:00 server-local (Q1) — and the weekly day reads as a weekday word
// or its stored number 1..7, Sunday=1 (Q3); a malformed anchor or an
// unknown window member derives nothing (ok=false — the derivation never
// guesses).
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
		{"monthly: the declared day this month", "monthly", "25@09:00", now, localAt(2026, time.November, 25, 9, 0), true},
		{"monthly: past the day rolls next month", "monthly", "15@09:00", now, localAt(2026, time.December, 15, 9, 0), true},
		{"monthly: at the slot stands", "monthly", "22@10:30", now, localAt(2026, time.November, 22, 10, 30), true},
		{"monthly: the day clamps to the month's length", "monthly", "31@09:00", now, localAt(2026, time.November, 30, 9, 0), true},
		{"monthly: February clamps the declared day", "monthly", "30@09:00", localAt(2027, time.February, 15, 10, 0), localAt(2027, time.February, 28, 9, 0), true},
		{"5h: unpadded clock tolerated", "5h", "9:05", now, localAt(2026, time.November, 22, 14, 5), true},
		{"anchor whitespace trimmed", "5h", " 12:00 ", now, localAt(2026, time.November, 22, 12, 0), true},
		// The omitted time slot reads 12:00 server-local (Q1) — an empty
		// anchor on every shape, a day-only anchor on weekly/monthly.
		{"5h: an empty anchor reads 12:00", "5h", "", now, localAt(2026, time.November, 22, 12, 0), true},
		{"24h: an empty anchor reads 12:00", "24h", "", now, localAt(2026, time.November, 22, 12, 0), true},
		{"weekly: the day alone reads 12:00", "weekly", "sat", now, localAt(2026, time.November, 28, 12, 0), true},
		{"monthly: the day alone reads 12:00", "monthly", "25", now, localAt(2026, time.November, 25, 12, 0), true},
		// The weekly day also reads as the stored number 1..7, Sunday=1 (Q3).
		{"weekly: number 1 is Sunday", "weekly", "1@09:00", now, localAt(2026, time.November, 29, 9, 0), true},
		{"weekly: number 7 is Saturday", "weekly", "7@09:00", now, localAt(2026, time.November, 28, 9, 0), true},
		{"weekly: the number alone reads 12:00", "weekly", "6", now, localAt(2026, time.November, 27, 12, 0), true},
		{"weekly: number 0 is no day", "weekly", "0@09:00", now, time.Time{}, false},
		{"weekly: number 8 is no day", "weekly", "8@09:00", now, time.Time{}, false},
		// The 5h/24h anchor is the clock alone — a day component is no clock.
		{"5h: a day component is no clock", "5h", "sat@09:00", now, time.Time{}, false},
		{"24h: a day component is no clock", "24h", "15@09:00", now, time.Time{}, false},
		{"weekly needs the @day", "weekly", "09:00", now, time.Time{}, false},
		{"weekly rejects an unknown day", "weekly", "funday@09:00", now, time.Time{}, false},
		{"monthly needs the @day", "monthly", "09:00", now, time.Time{}, false},
		{"monthly rejects day 0", "monthly", "0@09:00", now, time.Time{}, false},
		{"monthly rejects day 32", "monthly", "32@09:00", now, time.Time{}, false},
		{"monthly rejects a word for the day", "monthly", "end@09:00", now, time.Time{}, false},
		{"hour 24 is no clock", "5h", "24:00", now, time.Time{}, false},
		{"minute 60 is no clock", "24h", "10:60", now, time.Time{}, false},
		{"garbage hour", "5h", "abc:10", now, time.Time{}, false},
		{"no colon", "5h", "1000", now, time.Time{}, false},
		{"three-digit hour", "5h", "009:00", now, time.Time{}, false},
		{"seconds form is no clock", "5h", "09:00:00", now, time.Time{}, false},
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

// TestDeclaredWindowMarkPrecedence pins the declared-window mark semantics
// (D2): a window/week mark's boundary resolves stated-first — the
// response's own stated reset, else the quota triple's stated reset, else
// the declared anchor's next boundary (the anchor is the default now, not
// the ruler), else the window's own length; a declared window's shape
// rules the kind, the monthly member riding the weekly kind over a
// 30-day span. A second declared window (Q2) extends only that default:
// the mark rides the farther of the two anchors' boundaries. Transients
// and permanents keep the classifier's word (D5) — a rate-limit blip
// takes its own minutes-scale mark even on an anchored entry.
func TestDeclaredWindowMarkPrecedence(t *testing.T) {
	now := localAt(2026, time.November, 22, 10, 30)
	dayBoundary := localAt(2026, time.November, 23, 3, 30) // the 03:30 anchor's next boundary at now
	stated := now.Add(3 * time.Hour)
	for _, c := range []struct {
		name             string
		window, anchor   string
		kind             string
		until            time.Time
		tripleReset      time.Time
		window2, anchor2 string
		wantKind         string
		wantUntil        time.Time
	}{
		{"anchored: the response's stated reset rules over the anchor", "24h", "03:30", DryWindow, stated, time.Time{}, "", "", DryWindow, stated},
		{"anchored weekly: the response's stated reset rules", "weekly", "sat@09:00", DryWeek, stated, time.Time{}, "", "", DryWeek, stated},
		{"anchored: the triple's stated reset is the next word", "24h", "03:30", DryWindow, time.Time{}, now.Add(2 * time.Hour), "", "", DryWindow, now.Add(2 * time.Hour)},
		{"anchored: no stated reset still lands the boundary", "24h", "03:30", DryWindow, time.Time{}, time.Time{}, "", "", DryWindow, dayBoundary},
		{"a week-kind mark on a 24h entry takes the declared shape", "24h", "03:30", DryWeek, time.Time{}, time.Time{}, "", "", DryWindow, dayBoundary},
		{"monthly: its day boundary is the default", "monthly", "25@09:00", DryWindow, time.Time{}, time.Time{}, "", "", DryWeek, localAt(2026, time.November, 25, 9, 0)},
		{"monthly: window-length default stands", "monthly", "", DryWindow, time.Time{}, time.Time{}, "", "", DryWeek, now.Add(30 * 24 * time.Hour)},
		{"unanchored: the stated reset wins as before", "24h", "", DryWindow, stated, time.Time{}, "", "", DryWindow, stated},
		{"no window: untouched", "", "", DryWindow, stated, time.Time{}, "", "", DryWindow, stated},
		{"unknown window member: untouched", "6h", "03:30", DryWindow, stated, time.Time{}, "", "", DryWindow, stated},
		// Q2 beside the 5h primary: the mark rides the farther of the two
		// declared boundaries — the key stands dry until both windows have
		// refilled — while an absent or malformed secondary never moves the
		// primary's mark and a stated reset still rules over both (D2).
		{"Q2: the farther boundary extends the mark", "5h", "12:00", DryWindow, time.Time{}, time.Time{}, "weekly", "sat@09:00", DryWindow, localAt(2026, time.November, 28, 9, 0)},
		{"Q2: an earlier secondary yields to the primary's", "5h", "12:00", DryWindow, time.Time{}, time.Time{}, "weekly", "sun@11:00", DryWindow, localAt(2026, time.November, 22, 12, 0)},
		{"Q2: no secondary anchor rides the primary alone", "5h", "12:00", DryWindow, time.Time{}, time.Time{}, "weekly", "", DryWindow, localAt(2026, time.November, 22, 12, 0)},
		{"Q2: a malformed secondary anchor is ignored", "5h", "12:00", DryWindow, time.Time{}, time.Time{}, "weekly", "funday@09:00", DryWindow, localAt(2026, time.November, 22, 12, 0)},
		{"Q2: the stated reset still rules over both", "5h", "12:00", DryWindow, time.Time{}, now.Add(2 * time.Hour), "weekly", "sat@09:00", DryWindow, now.Add(2 * time.Hour)},
		{"a marker-less transient keeps its own word (D5)", "24h", "03:30", DryTransient, now.Add(dryTransientDefault), time.Time{}, "", "", DryTransient, now.Add(dryTransientDefault)},
		{"a transient with its own word keeps it", "24h", "03:30", DryTransient, now.Add(2 * time.Hour), time.Time{}, "", "", DryTransient, now.Add(2 * time.Hour)},
		{"permanent is never rewritten", "24h", "03:30", DryPermanent, time.Time{}, time.Time{}, "", "", DryPermanent, time.Time{}},
	} {
		k := &ManagedKey{QuotaWindow: c.window, QuotaWindowAnchor: c.anchor,
			QuotaResetTimestamp: c.tripleReset, QuotaWindow2: c.window2, QuotaWindowAnchor2: c.anchor2}
		gotKind, gotUntil := declaredWindowMark(k, c.kind, c.until, now)
		if gotKind != c.wantKind || !gotUntil.Equal(c.wantUntil) {
			t.Errorf("%s: declaredWindowMark = (%s, %v), want (%s, %v)",
				c.name, gotKind, gotUntil, c.wantKind, c.wantUntil)
		}
	}
}

// TestRecheckResetFor pins the recheck stamp's resolution (D2): a
// provider-stated reset rules — the pending recheck rides it even on an
// anchored entry; without one the declared anchor's next boundary is the
// default, and zero stated with no derivable anchor clears.
func TestRecheckResetFor(t *testing.T) {
	now := localAt(2026, time.November, 22, 10, 30)
	stated := now.Add(3 * time.Hour)

	anchored := &ManagedKey{QuotaWindow: "5h", QuotaWindowAnchor: "08:00"}
	if got := recheckResetFor(anchored, stated, now); !got.Equal(stated) {
		t.Errorf("anchored: recheckResetFor = %v, want the stated reset %v (the provider's word rules, D2)", got, stated)
	}
	wantBoundary, _ := NextQuotaBoundary("5h", "08:00", now)
	if got := recheckResetFor(anchored, time.Time{}, now); !got.Equal(wantBoundary) {
		t.Errorf("anchored, zero stated: recheckResetFor = %v, want the anchor boundary %v", got, wantBoundary)
	}

	plain := &ManagedKey{QuotaWindow: "5h"}
	if got := recheckResetFor(plain, stated, now); !got.Equal(stated) {
		t.Errorf("unanchored: recheckResetFor = %v, want the stated reset %v", got, stated)
	}

	broken := &ManagedKey{QuotaWindow: "weekly", QuotaWindowAnchor: "09:00"} // no @day: derives nothing
	if got := recheckResetFor(broken, stated, now); !got.Equal(stated) {
		t.Errorf("malformed anchor: recheckResetFor = %v, want the stated reset %v", got, stated)
	}
	if got := recheckResetFor(broken, time.Time{}, now); !got.IsZero() {
		t.Errorf("malformed anchor, zero stated: recheckResetFor = %v, want zero (clears the pending recheck)", got)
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

	// A monthly anchor rides its day-of-month; the derivation's parse is
	// the whole validation, so a 31st stores even mid-month.
	k.QuotaWindow = "monthly"
	k.QuotaWindowAnchor = "31@09:00"
	mustPutKey(t, s, k)
	if got, _, _ = s.Key("k-anchor"); got.QuotaWindow != "monthly" || got.QuotaWindowAnchor != "31@09:00" {
		t.Errorf("monthly anchor = (window %q, anchor %q), want the pair carried", got.QuotaWindow, got.QuotaWindowAnchor)
	}

	// Clearing the anchor persists; the window stays — a weekly/monthly
	// window rides its own length when no anchor is declared.
	k.QuotaWindowAnchor = ""
	mustPutKey(t, s, k)
	if got, _, _ = s.Key("k-anchor"); got.QuotaWindowAnchor != "" || got.QuotaWindow != "monthly" {
		t.Errorf("cleared anchor = (window %q, anchor %q), want the anchor gone and the window kept", got.QuotaWindow, got.QuotaWindowAnchor)
	}

	// The omitted time stores as the 12:00 server-local default (Q1): an
	// anchor-less 5h/24h declaration persists the bare default, and a
	// weekly/monthly anchor given without its time gains @12:00 — the
	// stored row always carries the explicit default when the operator
	// omitted it. The day components store as typed.
	k.QuotaWindow = "5h"
	k.QuotaWindowAnchor = ""
	mustPutKey(t, s, k)
	if got, _, _ = s.Key("k-anchor"); got.QuotaWindow != "5h" || got.QuotaWindowAnchor != "12:00" {
		t.Errorf("anchor-less 5h = (window %q, anchor %q), want the 12:00 default stored", got.QuotaWindow, got.QuotaWindowAnchor)
	}
	k.QuotaWindow = "weekly"
	k.QuotaWindowAnchor = "sat"
	mustPutKey(t, s, k)
	if got, _, _ = s.Key("k-anchor"); got.QuotaWindowAnchor != "sat@12:00" {
		t.Errorf("day-only weekly anchor = %q, want sat@12:00 stored", got.QuotaWindowAnchor)
	}
	k.QuotaWindowAnchor = "1@09:00" // the weekday number stores as typed
	mustPutKey(t, s, k)
	if got, _, _ = s.Key("k-anchor"); got.QuotaWindowAnchor != "1@09:00" {
		t.Errorf("numbered weekly anchor = %q, want 1@09:00 stored verbatim", got.QuotaWindowAnchor)
	}

	// The second window rides the same store face (Q2): declared beside
	// the 5h primary it round-trips — its anchor through the same Q1
	// default — and clearing it persists.
	k.QuotaWindow = "5h"
	k.QuotaWindowAnchor = "03:30"
	k.QuotaWindow2 = "weekly"
	k.QuotaWindowAnchor2 = "sat"
	mustPutKey(t, s, k)
	if got, _, _ = s.Key("k-anchor"); got.QuotaWindow2 != "weekly" || got.QuotaWindowAnchor2 != "sat@12:00" {
		t.Errorf("Q2 pair = (window2 %q, anchor2 %q), want weekly with the 12:00 default stored", got.QuotaWindow2, got.QuotaWindowAnchor2)
	}
	k.QuotaWindow2, k.QuotaWindowAnchor2 = "", ""
	mustPutKey(t, s, k)
	if got, _, _ = s.Key("k-anchor"); got.QuotaWindow2 != "" || got.QuotaWindowAnchor2 != "" {
		t.Errorf("cleared Q2 = (window2 %q, anchor2 %q), want the pair gone", got.QuotaWindow2, got.QuotaWindowAnchor2)
	}

	// An anchor-less entry is untouched by the validation.
	if err := s.PutKey(poolKey("k-plain", WireOpenAI, "http://127.0.0.1:9002")); err != nil {
		t.Fatalf("PutKey(no anchor): %v", err)
	}
}

// TestManagedKeyAnchorValidation pins PutKey's loud refusals: an anchor
// without a window kind, a weekly/monthly anchor without its day, a clock
// the derivation cannot parse, and the second window's own refusals — a
// member outside weekly/monthly, an anchor_2 riding no second window, a
// malformed secondary anchor — a malformed pair never reaches a row.
func TestManagedKeyAnchorValidation(t *testing.T) {
	s := openTempStore(t, 0)
	for _, c := range []struct {
		name             string
		window, anchor   string
		window2, anchor2 string
		wantField        string
	}{
		{"anchor without a window", "", "03:30", "", "", "quota_window_anchor"},
		{"weekly anchor without the day", "weekly", "09:00", "", "", "quota_window_anchor"},
		{"monthly anchor without the day", "monthly", "09:00", "", "", "quota_window_anchor"},
		{"monthly day out of range", "monthly", "32@09:00", "", "", "quota_window_anchor"},
		{"hour out of range", "5h", "24:00", "", "", "quota_window_anchor"},
		{"minute out of range", "24h", "10:60", "", "", "quota_window_anchor"},
		{"garbage clock", "5h", "soon", "", "", "quota_window_anchor"},
		{"unknown window member", "daily", "09:00", "", "", "quota_window_anchor"},
		{"Q2 member out of the set", "5h", "", "daily", "", "quota_window_2"},
		{"anchor_2 without a second window", "5h", "", "", "sat@09:00", "quota_window_anchor_2"},
		{"Q2 anchor without its day", "5h", "", "weekly", "09:00", "quota_window_anchor_2"},
		{"Q2 monthly day out of range", "5h", "", "monthly", "32@09:00", "quota_window_anchor_2"},
		{"Q2 garbage clock", "5h", "", "weekly", "sat@25:00", "quota_window_anchor_2"},
	} {
		k := poolKey("k-bad", WireOpenAI, "http://127.0.0.1:9003")
		k.QuotaWindow = c.window
		k.QuotaWindowAnchor = c.anchor
		k.QuotaWindow2 = c.window2
		k.QuotaWindowAnchor2 = c.anchor2
		if err := s.PutKey(k); err == nil {
			t.Errorf("%s: PutKey = nil, want the anchor refused", c.name)
		} else if !strings.Contains(err.Error(), c.wantField) {
			t.Errorf("%s: PutKey error = %v, want it naming %s", c.name, err, c.wantField)
		}
	}
}

// TestOpenStoreMigratesLegacyManagedKeys pins the standing-file migration:
// a managed_keys table written before the quota declarations existed opens
// clean, the guarded ALTERs add every postdating column (the quota entry
// surface, the p6 window anchor, and the role_class class column beside
// them), the legacy row reads back with the default faces, and a freshly
// written entry with the full quota declaration round-trips. The seed
// itself is pinned to the reported failure first: the read path's full
// column list against the un-migrated table errors naming role_class —
// what every open of this file produced before the migrate ALTERs covered
// the late columns.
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
	// SELECT on the un-migrated table fails naming role_class (the first
	// unresolved column positionally) — exactly the live daemon's
	// error for a db migrate did not cover.
	if _, err := db.Query(`SELECT ` + managedKeyCols + ` FROM managed_keys`); err == nil {
		t.Fatal("full-column SELECT on the legacy table = nil, want the reported no-such-column failure")
	} else if !strings.Contains(err.Error(), "no such column: role_class") {
		t.Errorf("full-column SELECT on the legacy table = %v, want it naming role_class like the live report", err)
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
		got.QuotaWindowType != "" || got.QuotaUsedPercentage != -1 || !got.QuotaResetTimestamp.IsZero() ||
		got.QuotaWindow2 != "" || got.QuotaWindowAnchor2 != "" || got.RoleClass != "" {
		t.Errorf("legacy row = (anchor %q, window %q, format %q, type %q, pct %g, reset %v, window2 %q, anchor2 %q, class %q), want every quota face and the class at their defaults",
			got.QuotaWindowAnchor, got.QuotaWindow, got.QuotaFormat, got.QuotaWindowType, got.QuotaUsedPercentage, got.QuotaResetTimestamp,
			got.QuotaWindow2, got.QuotaWindowAnchor2, got.RoleClass)
	}

	// The migrated table takes the full p6 declaration and reads it back —
	// the Q2 pair (Q2) riding the 5h-style primary beside the anchor.
	fresh := poolKey("k-fresh", WireOpenAI, "http://127.0.0.1:9002")
	fresh.Subscription = true
	fresh.QuotaFormat = QuotaFormatOpenRouterKey
	fresh.QuotaWindow = "weekly"
	fresh.QuotaWindowAnchor = "sat@09:00"
	fresh.QuotaWindow2 = "monthly"
	fresh.QuotaWindowAnchor2 = "20@09:00"
	mustPutKey(t, s, fresh)
	if got, found, err = s.Key("k-fresh"); err != nil || !found ||
		got.QuotaWindowAnchor != "sat@09:00" || got.QuotaWindow != "weekly" || !got.Subscription ||
		got.QuotaWindow2 != "monthly" || got.QuotaWindowAnchor2 != "20@09:00" {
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
