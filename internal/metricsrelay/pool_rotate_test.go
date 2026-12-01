package metricsrelay

import (
	"strconv"
	"testing"
	"time"
)

// The --rotate-keys drain ordering's pins: keyWindowRemaining's boundary
// scoring (the D2 stamp-over-anchor precedence, the rotating members only,
// the undecided +∞ tail, the exact tie), and acquire's time-primary
// rotation over the tier/LRU/alias ladder — wired through Start the way
// the dash boots the relay, with the ladder standing when the flag is off.

// rotatePort hands out distinct port numbers — the entries below never
// dial them (no probe pass fires inside a test; live entries are
// skipped), the urls only have to validate and stay distinct.
var rotatePort int

func nextRotateOrigin() string {
	rotatePort++
	return "http://127.0.0.1:93" + strconv.Itoa(1000+rotatePort)
}

// rotatingKey enrolls an enabled tier-2 entry whose boundary is stamped
// in ahead of the pool's fixed now — the provider-stated shape the
// ordering reads first (D2) — with no anchor involved.
func rotatingKey(alias string, stampIn time.Duration) ManagedKey {
	k := poolKey(alias, WireOpenAI, nextRotateOrigin())
	k.QuotaWindow = "24h"
	k.QuotaResetTimestamp = testBase.Add(stampIn)
	return k
}

// TestKeyWindowRemaining pins the drain ordering's scoring function: the
// rotating members (24h, weekly, monthly) score their wall-clock distance
// to the next refill boundary — a provider-stated QuotaResetTimestamp
// while it lies ahead rules, a stale one falls through to the declared
// anchor's next boundary, and neither derivable means unscored; a 5h
// primary never scores itself but its declared second window (Q2) scores
// instead under the same precedence, while "", and unknown window
// members never score (D3); a boundary reached exactly at now is
// unscored too (D6 — just-refilled, it collapses to base priority and
// rides the undecided tail).
func TestKeyWindowRemaining(t *testing.T) {
	// 2026-11-22 is a Sunday (the weekly case leans on that), 10:30 local.
	now := localAt(2026, time.November, 22, 10, 30)
	dayBoundary := localAt(2026, time.November, 22, 12, 0) // the 12:00 anchor's next boundary at now
	weekBoundary := localAt(2026, time.November, 28, 9, 0) // the sat@09:00 anchor's next boundary
	monthBoundary := localAt(2026, time.November, 25, 9, 0)

	for _, c := range []struct {
		name             string
		window, anchor   string
		window2, anchor2 string
		stamp            time.Time
		want             time.Duration
		wantScored       bool
	}{
		{"24h anchor ahead", "24h", "12:00", "", "", time.Time{}, dayBoundary.Sub(now), true},
		{"weekly anchor ahead", "weekly", "sat@09:00", "", "", time.Time{}, weekBoundary.Sub(now), true},
		{"monthly anchor ahead", "monthly", "25@09:00", "", "", time.Time{}, monthBoundary.Sub(now), true},
		{"a stamp ahead rules over the anchor", "24h", "12:00", "", "", now.Add(2 * time.Hour), 2 * time.Hour, true},
		{"weekly rides a stamp too", "weekly", "sat@09:00", "", "", now.Add(30 * time.Minute), 30 * time.Minute, true},
		{"a stale stamp falls to the anchor", "24h", "12:00", "", "", now.Add(-time.Hour), dayBoundary.Sub(now), true},
		{"a stamp exactly at now is not ahead", "24h", "12:00", "", "", now, dayBoundary.Sub(now), true},
		{"no stamp and no anchor is undecided", "24h", "", "", "", time.Time{}, 0, false},
		{"the exact tie collapses to base priority", "24h", "10:30", "", "", time.Time{}, 0, false},
		{"5h never rotates on its own face", "5h", "12:00", "", "", now.Add(time.Hour), 0, false},
		// The 5h primary's second window (Q2) scores instead — its
		// weekly/monthly boundary is the entry's rotation position, under
		// the same stamp-over-anchor precedence.
		{"5h: the second window scores instead", "5h", "", "weekly", "sat@09:00", time.Time{}, weekBoundary.Sub(now), true},
		{"5h: a monthly second window scores", "5h", "", "monthly", "25@09:00", time.Time{}, monthBoundary.Sub(now), true},
		{"5h: the second window rides a stamp too", "5h", "", "weekly", "sat@09:00", now.Add(2 * time.Hour), 2 * time.Hour, true},
		{"5h: a stale stamp falls to the second anchor", "5h", "", "monthly", "25@09:00", now.Add(-time.Hour), monthBoundary.Sub(now), true},
		{"5h: a second window without its anchor is undecided", "5h", "12:00", "weekly", "", time.Time{}, 0, false},
		{"5h: the exact second-window tie collapses", "5h", "", "weekly", "sun@10:30", time.Time{}, 0, false},
		{"an unknown member never rotates", "daily", "12:00", "", "", now.Add(time.Hour), 0, false},
		{"no window never rotates", "", "", "", "", now.Add(time.Hour), 0, false},
	} {
		k := ManagedKey{QuotaWindow: c.window, QuotaWindowAnchor: c.anchor,
			QuotaWindow2: c.window2, QuotaWindowAnchor2: c.anchor2, QuotaResetTimestamp: c.stamp}
		got, scored := keyWindowRemaining(&k, now)
		if scored != c.wantScored || got != c.want {
			t.Errorf("%s: keyWindowRemaining(window %q, anchor %q) = (%v, %v), want (%v, %v)",
				c.name, c.window, c.anchor, got, scored, c.want, c.wantScored)
		}
	}
}

// TestRelayRotateKeysOrdering pins the drain ordering end to end through
// Start — the wiring the dash boots: WithRotateKeys(true) lands on the
// wired pool whatever order the options carry, and acquire then serves
// the eligible key nearest its declared quota boundary ahead of the
// tier/LRU ladder — nearest first, every decided key ahead of the
// undecided tail, ties falling back to tier, then last-used, then alias,
// and a preferred hint demoted to a preference. The flag off (the
// default) keeps the ladder order byte for byte: every enrollment below
// also asserts the choice the ladder would have made.
func TestRelayRotateKeysOrdering(t *testing.T) {
	// startRotateRelay opens a store, enrolls, and starts the relay over
	// the pool with the given options — the same wiring runMetricsDaemon
	// performs. The pool's clock is the suite's fixed testBase, so every
	// stamp below is a plain duration from it. Returns the relay's pool
	// (its store rides Store()).
	startRotateRelay := func(t *testing.T, rotate bool, enroll func(*Store)) *Pool {
		t.Helper()
		s := openTempStore(t, 0)
		enroll(s)
		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		opts := []Option{WithPool(p)}
		if rotate {
			opts = append(opts, WithRotateKeys(true))
		}
		r, err := Start(0, &Ledger{}, NewRegistry(time.Minute), opts...)
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { r.Close() })
		if r.Pool() != p {
			t.Fatal("Start wired a different pool than the one passed")
		}
		return r.Pool()
	}
	// ladderWant asserts the off face — the choice the tier/LRU scan makes
	// on this enrollment without the flag — so every rotation assertion
	// below proves the flag changed the pick, not just that a key served.
	ladderWant := func(t *testing.T, enroll func(*Store), want string) {
		t.Helper()
		off := startRotateRelay(t, false, enroll)
		got, release, ref := off.acquire("c", WireOpenAI, "", "", false, 2)
		if ref != nil || got.Alias != want {
			t.Fatalf("ladder acquire = (%v, %v), want %q (the tier/LRU pick the rotation must displace)", got, ref, want)
		}
		release()
	}

	t.Run("the nearest boundary serves first", func(t *testing.T) {
		enroll := func(s *Store) {
			far := rotatingKey("far", 10*time.Hour)
			far.LastUsed = testBase.Add(-2 * time.Hour) // the stalest — the ladder's head
			mustPutKey(t, s, far)
			near := rotatingKey("near", time.Hour)
			near.LastUsed = testBase.Add(-time.Hour)
			mustPutKey(t, s, near)
		}
		ladderWant(t, enroll, "far")
		p := startRotateRelay(t, true, enroll)
		got, release, ref := p.acquire("c", WireOpenAI, "", "", false, 2)
		if ref != nil || got.Alias != "near" {
			t.Fatalf("rotating acquire = (%v, %v), want the key nearest its refill boundary", got, ref)
		}
		release()
	})

	t.Run("a lower tier waits behind a nearer boundary", func(t *testing.T) {
		enroll := func(s *Store) {
			t1far := rotatingKey("t1-far", 10*time.Hour)
			t1far.Tier = 1 // the ladder would serve this one first
			mustPutKey(t, s, t1far)
			mustPutKey(t, s, rotatingKey("t2-near", time.Hour))
		}
		ladderWant(t, enroll, "t1-far")
		p := startRotateRelay(t, true, enroll)
		got, release, ref := p.acquire("c", WireOpenAI, "", "", false, 2)
		if ref != nil || got.Alias != "t2-near" {
			t.Fatalf("rotating acquire = (%v, %v), want the nearer boundary ahead of the lower tier", got, ref)
		}
		release()
	})

	t.Run("undecided keys drain last", func(t *testing.T) {
		enroll := func(s *Store) {
			undecided := poolKey("undecided", WireOpenAI, nextRotateOrigin()) // no window, no stamp
			undecided.Tier = 1
			undecided.LastUsed = testBase.Add(-2 * time.Hour)
			mustPutKey(t, s, undecided)
			mustPutKey(t, s, rotatingKey("decided", 5*time.Hour))
		}
		ladderWant(t, enroll, "undecided")
		p := startRotateRelay(t, true, enroll)
		got, release, ref := p.acquire("c", WireOpenAI, "", "", false, 2)
		if ref != nil || got.Alias != "decided" {
			t.Fatalf("rotating acquire = (%v, %v), want the decided boundary ahead of the +∞ tail", got, ref)
		}
		release()
	})

	t.Run("ties fall back to the tier/LRU/alias ladder", func(t *testing.T) {
		// Equal remaining, different tier: tier decides.
		tierTie := func(s *Store) {
			t1 := rotatingKey("t1-tie", 3*time.Hour)
			t1.Tier = 1
			t1.LastUsed = testBase.Add(-time.Hour)
			mustPutKey(t, s, t1)
			t2 := rotatingKey("t2-tie", 3*time.Hour)
			t2.LastUsed = testBase.Add(-2 * time.Hour) // the stalest — never gets there
			mustPutKey(t, s, t2)
		}
		p := startRotateRelay(t, true, tierTie)
		if got, release, ref := p.acquire("c", WireOpenAI, "", "", false, 2); ref != nil || got.Alias != "t1-tie" {
			t.Fatalf("tier-tie acquire = (%v, %v), want the lower tier first", got, ref)
		} else {
			release()
		}

		// Equal remaining and tier, different last-used: LRU decides.
		lruTie := func(s *Store) {
			stale := rotatingKey("stale", 3*time.Hour)
			stale.LastUsed = testBase.Add(-2 * time.Hour)
			mustPutKey(t, s, stale)
			fresh := rotatingKey("fresh", 3*time.Hour)
			fresh.LastUsed = testBase.Add(-time.Hour)
			mustPutKey(t, s, fresh)
		}
		p = startRotateRelay(t, true, lruTie)
		if got, release, ref := p.acquire("c", WireOpenAI, "", "", false, 2); ref != nil || got.Alias != "stale" {
			t.Fatalf("lru-tie acquire = (%v, %v), want the stalest last-used first", got, ref)
		} else {
			release()
		}

		// Equal remaining, tier, and last-used (both never served): alias
		// decides — lexicographic, no synthetic base number (D9).
		aliasTie := func(s *Store) {
			for _, k := range []string{"tie-b", "tie-a"} {
				mustPutKey(t, s, rotatingKey(k, 3*time.Hour))
			}
		}
		p = startRotateRelay(t, true, aliasTie)
		if got, release, ref := p.acquire("c", WireOpenAI, "", "", false, 2); ref != nil || got.Alias != "tie-a" {
			t.Fatalf("alias-tie acquire = (%v, %v), want the lexicographic first alias", got, ref)
		} else {
			release()
		}
	})

	t.Run("the preferred hint is a preference, not a reservation", func(t *testing.T) {
		enroll := func(s *Store) {
			hint := rotatingKey("hint", 10*time.Hour)
			hint.LastUsed = testBase.Add(-2 * time.Hour)
			mustPutKey(t, s, hint)
			mustPutKey(t, s, rotatingKey("other", time.Hour))
		}
		hintAt := func(p *Pool) *Pool {
			if err := p.Store().SetAssignment("w", WireOpenAI, "hint"); err != nil {
				t.Fatal(err)
			}
			return p
		}
		off := hintAt(startRotateRelay(t, false, enroll))
		got, release, ref := off.acquire("w", WireOpenAI, "", "hint", false, 2)
		if ref != nil || got.Alias != "hint" {
			t.Fatalf("ladder acquire = (%v, %v), want the hinted head", got, ref)
		}
		release()
		p := hintAt(startRotateRelay(t, true, enroll))
		got, release, ref = p.acquire("w", WireOpenAI, "", "hint", false, 2)
		if ref != nil || got.Alias != "other" {
			t.Fatalf("rotating acquire = (%v, %v), want the nearer boundary over the hint", got, ref)
		}
		release()
	})

	t.Run("option order never matters", func(t *testing.T) {
		enroll := func(s *Store) {
			far := rotatingKey("far", 10*time.Hour)
			far.LastUsed = testBase.Add(-2 * time.Hour)
			mustPutKey(t, s, far)
			mustPutKey(t, s, rotatingKey("near", time.Hour))
		}
		s := openTempStore(t, 0)
		enroll(s)
		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		// WithRotateKeys lands before WithPool — the propagation reads the
		// option results after every option has run, so this order rotates
		// exactly like the reversed one.
		r, err := Start(0, &Ledger{}, NewRegistry(time.Minute), WithRotateKeys(true), WithPool(p))
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { r.Close() })
		got, release, ref := p.acquire("c", WireOpenAI, "", "", false, 2)
		if ref != nil || got.Alias != "near" {
			t.Fatalf("rotating acquire = (%v, %v), want the rotation live on the swapped option order", got, ref)
		}
		release()
	})

	t.Run("no pool wired stays a no-op", func(t *testing.T) {
		r, err := Start(0, &Ledger{}, NewRegistry(time.Minute), WithRotateKeys(true))
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { r.Close() })
		if r.Pool() != nil {
			t.Fatal("Pool() is non-nil — the rotate option must not invent a pool")
		}
	})
}
