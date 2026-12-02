// The managed key pool: the in-process machinery behind the relay's
// per-request selection (the D13 five-step path) and the dry-state owner
// (D25 — the relay probes, nothing else marks or revives). One Pool hangs
// off the relay; the store beneath it persists the entries, the runtime
// half — per-entry in-flight counters, the priority hold queues, the
// stopped FIFO, the probe journal — lives and dies with the daemon.
// Selection is ephemeral per request: an assignment or a seat binding
// names the preferred entry, eligibility and the tier-then-LRU scan pick
// the serving one, and nothing the request does rewrites the persistent
// state except the dry marks and the last-used stamps it earns.
package metricsrelay

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The D19 dry-kind taxonomy (D17-1's vocabulary): what a 429-class
// response means for the entry that served it, and how long the entry
// stands down when the response itself does not say. The kinds and their
// default constants live here, in the relay that classifies and probes —
// never in config.
const (
	// DryTransient is a rate-limit blip: a 429 with a Retry-After, or
	// one with no markers at all. Retry-After sets the boundary, else
	// five minutes.
	DryTransient = "dry-transient"
	// DryWindow is a body-stated short-window reset — the stated reset
	// sets the boundary, else five hours.
	DryWindow = "dry-window"
	// DryWeek is a stated reset on the weekly horizon — the stated reset
	// sets the boundary, else seven days.
	DryWeek = "dry-week"
	// DryPermanent is a billing face (a 402, or an insufficient-quota
	// error type): the entry never auto-revives; only the operator's
	// re-enable returns it.
	DryPermanent = "dry-permanent"
)

// The declared quota formats — the provider dropdown's members (D1): the
// stored value names the provider whose quota status fetch the check
// dispatch runs. plan-quota and openrouter-key keep their names (no data
// migration); claude and openai are the reactive-only subscription
// providers (no endpoint dial — the minimal probe and its header
// observation are the status fetch). An unknown member fails loud at
// every check trigger, never a silent skip (p5 stamp).
const (
	QuotaFormatPlanQuota     = "plan-quota"
	QuotaFormatOpenRouterKey = "openrouter-key"
	QuotaFormatClaude        = "claude"
	QuotaFormatOpenAI        = "openai"
)

const (
	dryTransientDefault = 5 * time.Minute
	dryWindowDefault    = 5 * time.Hour
	dryWeekDefault      = 7 * 24 * time.Hour
	// dryWeekThreshold splits a body-stated reset between the window and
	// the weekly kind: a stated refill inside a day is a window, at or
	// past a day is a weekly horizon. An undeclared entry's rule — a
	// declared window's kind comes from its declared shape, and a
	// provider-stated reset rules the boundary (D2), never this threshold.
	dryWeekThreshold = 24 * time.Hour
	// managedBodyCap bounds how much of an inbound request body the
	// relay buffers to read the model field before selection. Bodies past
	// the cap forward streaming from the buffered head plus the live
	// remainder, and their model arrives unparsed — selection then skips
	// the model constraint rather than guess.
	managedBodyCap = 8 << 20
)

// dryKindDefaults are the fallback boundaries: the kind's constant when
// the response's own markers parse to nothing (D19 — garbage reads as the
// default, never as a guess).
var DryKindDefaults = map[string]time.Duration{
	DryTransient: dryTransientDefault,
	DryWindow:    dryWindowDefault,
	DryWeek:      dryWeekDefault,
}

// DryKindRank orders the kinds by strictness — the probe's re-mark may
// hold or step up a kind, never step down or silently re-admit.
var DryKindRank = map[string]int{
	DryTransient: 1,
	DryWindow:    2,
	DryWeek:      3,
	DryPermanent: 4,
}

// quotaResetHeaders are the reset-bearing response headers a quota-state
// observation prefers (first present wins) — the declared families of the
// passive source, matched by name (http.Header.Get is case-insensitive).
var quotaResetHeaders = []string{
	"anthropic-ratelimit-tokens-reset",
	"x-ratelimit-reset-tokens",
	"x-ratelimit-reset-requests",
}

// quotaUsageHeaderPairs are the remaining/limit header pairs the used
// percentage derives from (UQ7 — for entries with no declared format the
// only passive source; a declared format's endpoint read owns the value).
// First derivable pair wins.
var quotaUsageHeaderPairs = [][2]string{
	{"anthropic-ratelimit-tokens-remaining", "anthropic-ratelimit-tokens-limit"},
	{"anthropic-ratelimit-requests-remaining", "anthropic-ratelimit-requests-limit"},
	{"x-ratelimit-remaining-tokens", "x-ratelimit-limit-tokens"},
	{"x-ratelimit-remaining-requests", "x-ratelimit-limit-requests"},
}

// declaredWindowMark applies the declared quota_window semantics to a D19
// dry mark (maintainer note, semantics (a)): a dry-marked entry with a
// declared window derives dry_until from that window's refill boundary —
// with the D2 precedence: a provider-stated refresh boundary wins over
// the declared one, the declared anchor being only the default. The
// order: the response's own stated reset when the classifier found one,
// else the quota triple's stated reset (the UQ9 refresh: header and
// endpoint stamps the observation persisted), else the declared anchor's
// next boundary (Q3's anchor rules, demoted to the default by D2), else
// the window's own length — instead of the undeclared 5h/7d defaults. A
// second declared window (Q2) extends only that default: the mark rides
// the farther of the two anchors' boundaries, the key standing dry until
// both windows have refilled. The window/week threshold is an undeclared
// entry's rule: a declared 5h entry stays dry-window however far its
// stated reset rides. Window-less
// entries and permanent marks (never auto-revive) keep the classifier's
// word, as does every transient (D5): a rate-limit blip takes its own
// minutes-scale mark — Retry-After when the response carried one, else
// the transient default — plus the scheduled post-429 probe (D3), never
// a quota-window-length dry mark.
func declaredWindowMark(k *ManagedKey, kind string, until, now time.Time) (string, time.Time) {
	if k.QuotaWindow == "" {
		return kind, until
	}
	if kind != DryWindow && kind != DryWeek {
		return kind, until // transients and permanents keep the classifier's word (D5)
	}
	span, windowKind := dryWindowDefault, DryWindow
	switch k.QuotaWindow {
	case "5h":
	case "weekly":
		span, windowKind = dryWeekDefault, DryWeek
	case "monthly":
		span, windowKind = 30*24*time.Hour, DryWeek
	case "24h":
		span = 24 * time.Hour
	default:
		return kind, until // an unknown window member never rewrites the mark
	}
	if !until.IsZero() && until.After(now) && !until.Equal(now.Add(DryKindDefaults[kind])) {
		return windowKind, until // the response's own stated reset — provider wins (D2)
	}
	if !k.QuotaResetTimestamp.IsZero() && k.QuotaResetTimestamp.After(now) {
		return windowKind, k.QuotaResetTimestamp // the triple's provider-stated reset (D2)
	}
	// Declared boundaries (Q3's anchor rules, the default under D2): the
	// primary window's anchor boundary — and when a second window rides
	// (Q2, the 5h pairing), the farther of the two, the key standing dry
	// until every declared window has refilled.
	mark, have := time.Time{}, false
	if k.QuotaWindowAnchor != "" {
		if b, ok := NextQuotaBoundary(k.QuotaWindow, k.QuotaWindowAnchor, now); ok {
			mark, have = b, true // the declared anchor: the default boundary (D2)
		}
	}
	if k.QuotaWindow2 != "" && k.QuotaWindowAnchor2 != "" {
		if b, ok := NextQuotaBoundary(k.QuotaWindow2, k.QuotaWindowAnchor2, now); ok && (!have || b.After(mark)) {
			mark, have = b, true
		}
	}
	if have {
		return windowKind, mark
	}
	return windowKind, now.Add(span) // else the window's own length
}

// NextQuotaBoundary derives a declared window's next refill boundary at or
// after now from its anchor (Q1/Q2): the anchor is the boundary time the
// operator declared — HH:MM for the 5h/24h shapes, day@HH:MM (weekday +
// time) for weekly, day-of-month@HH:MM for monthly — entered and
// interpreted in server-local time. The time slot is optional for every
// shape: an omitted HH:MM (an empty anchor on the 5h/24h forms, a day
// without @ on the weekly/monthly ones) reads as 12:00 server-local
// (Q1=A). Weekly reads its day as a weekday word or the stored number
// 1..7, Sunday=1 (Q3); monthly reads a day-of-month 1..31 (Q4) — the day
// is required, there is no default day. 5h windows ride wall-clock
// boundaries at anchor+5h·k; 24h and weekly step whole days, so a DST
// edge keeps the declared wall clock; monthly steps whole months, the
// declared day clamped to the month's length (a declared 31st reads as
// the month's last day in a 30-day month). ok is false for an unknown
// window member or a malformed anchor — a weekly/monthly anchor without
// its day, a 5h/24h anchor carrying a day component, an unparsable clock
// — the derivation never guesses a boundary the declaration does not
// parse to.
func NextQuotaBoundary(window, anchor string, now time.Time) (time.Time, bool) {
	anchor = strings.TrimSpace(anchor)
	h, m := 12, 0 // the omitted time slot: 12:00 server-local (Q1)
	day := -1
	monthDay := 0
	switch window {
	case "weekly":
		d, rest, _ := strings.Cut(anchor, "@")
		if wd, ok := anchorWeekDay(d); ok {
			day = int(wd)
		} else if n, err := strconv.Atoi(strings.TrimSpace(d)); err == nil && n >= 1 && n <= 7 {
			day = n - 1 // the stored weekday number 1..7, Sunday=1 (Q3)
		} else {
			return time.Time{}, false
		}
		anchor = rest
	case "monthly":
		d, rest, _ := strings.Cut(anchor, "@")
		n, err := strconv.Atoi(strings.TrimSpace(d))
		if err != nil || n < 1 || n > 31 {
			return time.Time{}, false
		}
		monthDay = n
		anchor = rest
	case "5h", "24h":
		// the anchor is the clock alone — no day component
	default:
		return time.Time{}, false
	}
	if anchor != "" {
		var ok bool
		if h, m, ok = parseClock(anchor); !ok {
			return time.Time{}, false
		}
	}
	if window == "monthly" {
		y, mo := now.Year(), now.Month()
		b := monthlyBoundary(y, mo, monthDay, h, m)
		if b.Before(now) {
			if mo == time.December {
				y, mo = y+1, time.January
			} else {
				mo++
			}
			b = monthlyBoundary(y, mo, monthDay, h, m)
		}
		return b, true
	}
	b := time.Date(now.Year(), now.Month(), now.Day(), h, m, 0, 0, time.Local)
	if window == "weekly" {
		b = b.AddDate(0, 0, (day-int(now.Weekday())+7)%7)
		if b.Before(now) {
			b = b.AddDate(0, 0, 7)
		}
		return b, true
	}
	if window == "24h" {
		if b.Before(now) {
			b = b.AddDate(0, 0, 1)
		}
		return b, true
	}
	// 5h: the boundary sequence is anchor+5h·k over all integers k — the
	// chain through today's anchor slot includes the slots earlier in the
	// day, so the step is a signed ceiling division to the first boundary
	// at or after now.
	if d := now.Sub(b); d != 0 {
		span := 5 * time.Hour
		q := d / span
		if d%span > 0 {
			q++
		}
		b = b.Add(time.Duration(q) * span)
	}
	return b, true
}

// monthlyBoundary is one month's day@HH:MM slot in server-local time, the
// declared day-of-month clamped to the month's length.
func monthlyBoundary(y int, mo time.Month, day, h, m int) time.Time {
	if last := time.Date(y, mo, 1, 0, 0, 0, 0, time.Local).AddDate(0, 1, -1).Day(); day > last {
		day = last
	}
	return time.Date(y, mo, day, h, m, 0, 0, time.Local)
}

// parseClock reads an anchor's HH:MM wall clock: a 1–2 digit hour 0–23
// and minute 0–59 (a zero-padded form tolerated).
func parseClock(s string) (h, m int, ok bool) {
	hs, ms, found := strings.Cut(s, ":")
	if !found {
		return 0, 0, false
	}
	h, err := strconv.Atoi(hs)
	if err != nil || h < 0 || h > 23 || len(hs) > 2 {
		return 0, 0, false
	}
	m, err = strconv.Atoi(ms)
	if err != nil || m < 0 || m > 59 || len(ms) > 2 {
		return 0, 0, false
	}
	return h, m, true
}

// anchorWeekDay maps the anchor's weekday word — the three-letter day
// prefix, case-insensitive (so "sat" and "Saturday" both) — to a Weekday.
func anchorWeekDay(s string) (time.Weekday, bool) {
	s = strings.ToLower(strings.TrimSpace(s))
	for i, name := range []string{"sun", "mon", "tue", "wed", "thu", "fri", "sat"} {
		if strings.HasPrefix(s, name) {
			return time.Weekday(i), true
		}
	}
	return 0, false
}

// keyWindowRemaining scores one entry's wall-clock distance to its
// declared quota window's next refill boundary — the --rotate-keys drain
// ordering's primary key (D2/D5: time only, never QuotaUsedPercentage).
// The boundary follows the same D2 precedence the refill paths already
// read the quota triple with: a provider-stated QuotaResetTimestamp while
// it still lies ahead, else the declared anchor's next boundary — a stale
// stamp falls through to the anchor, exactly as declaredWindowMark and
// recheckResetFor demote it. Only the rotating windows participate (D3):
// a declared 5h, an unknown window member, or a window with no decidable
// boundary — no stamp ahead and no derivable anchor (D4) — scores false
// and takes the +∞ tail in acquire's rotation. The exact tie scores
// false too (D6): a boundary landing on now is a just-refilled window —
// its quota already reset — so it collapses to base priority (fraction
// 1) and rides the default ordering with the undecided tail, never
// ahead of a key with positive remaining.
//
// A 5h primary itself never rotates (D3); its second window (Q2), when
// declared, scores instead — the secondary weekly/monthly boundary is
// then the entry's rotation position.
func keyWindowRemaining(k *ManagedKey, now time.Time) (remaining time.Duration, scored bool) {
	switch k.QuotaWindow {
	case "24h", "weekly", "monthly":
		return windowRemaining(k.QuotaWindow, k.QuotaWindowAnchor, k.QuotaResetTimestamp, now)
	case "5h":
		return windowRemaining(k.QuotaWindow2, k.QuotaWindowAnchor2, k.QuotaResetTimestamp, now)
	default:
		return 0, false // "" and unknown members never rotate (D3/D4)
	}
}

// windowRemaining scores one declared window for the rotation ordering:
// the provider-stated reset while it lies ahead, else the declared
// anchor's next boundary (D2). scored is false for a non-rotating member,
// an undecidable boundary — no stamp ahead and no derivable anchor (D4)
// — and the exact tie: a boundary landing on now is a just-refilled
// window (D6), collapsed to base priority by the caller.
func windowRemaining(window, anchor string, reset, now time.Time) (remaining time.Duration, scored bool) {
	switch window {
	case "24h", "weekly", "monthly":
	default:
		return 0, false
	}
	if !reset.IsZero() && reset.After(now) {
		return reset.Sub(now), true // the provider's word beats the declared anchor (D2)
	}
	if anchor == "" {
		return 0, false // no stamp ahead, no anchor — undecidable (D4)
	}
	b, ok := NextQuotaBoundary(window, anchor, now)
	if !ok {
		return 0, false
	}
	if r := b.Sub(now); r > 0 {
		return r, true
	}
	return 0, false // the exact tie: a just-refilled window collapses to base priority (D6)
}

// normalizeQuotaAnchor canonicalizes a declared anchor for storage (Q1):
// an anchor-less 5h/24h declaration persists the 12:00 server-local
// default, and a weekly/monthly anchor given without a time stores with
// the @12:00 default filled — the stored row always carries the explicit
// default when the operator omitted it. The day components store as
// typed (the weekday word or its 1..7 number, the day-of-month). ok is
// false for a malformed anchor or an unknown window member — the same
// parse NextQuotaBoundary schedules through, so a refused face never
// reaches a row.
func normalizeQuotaAnchor(window, anchor string) (string, bool) {
	anchor = strings.TrimSpace(anchor)
	switch window {
	case "5h", "24h":
		if anchor == "" {
			return "12:00", true
		}
		if _, _, ok := parseClock(anchor); !ok {
			return "", false
		}
		return anchor, true
	case "weekly", "monthly":
		if anchor == "" {
			return "", true // no anchor declared — the window rides its own length
		}
		if _, ok := NextQuotaBoundary(window, anchor, time.Now()); !ok {
			return "", false
		}
		day, rest, found := strings.Cut(anchor, "@")
		if !found || strings.TrimSpace(rest) == "" {
			return day + "@12:00", true
		}
		return anchor, true
	}
	return "", false
}

// recheckResetFor resolves the refill-recheck boundary one check response
// stamps (Q3 as flipped by D2): a provider-stated reset rules — the
// recheck rides the stated reset whenever the response carried one — else
// the declared anchor's next boundary is the default. Zero stated with no
// derivable anchor clears any pending recheck
// (setPendingRecheckLocked's zero face).
func recheckResetFor(k *ManagedKey, stated, now time.Time) time.Time {
	if !stated.IsZero() {
		return stated // the provider's word beats the declared anchor (D2)
	}
	if k.QuotaWindow != "" && k.QuotaWindowAnchor != "" {
		if b, ok := NextQuotaBoundary(k.QuotaWindow, k.QuotaWindowAnchor, now); ok {
			return b
		}
	}
	return stated
}

// quotaCheckIfGated runs the quota check for entries gated on
// subscription + declared format — the probe-call trigger of the UQ6 (A)
// posture, beside the operator's explicit action and the refill-anchored
// recheck. The check re-reads the row fresh (the probe's verdict above
// may just have rewritten the dry columns) and persists only the quota
// triple — a failed check is a refresh miss the next trigger retries,
// never a verdict — errors log, nothing here re-marks dry. A disabled
// entry (the Q4 billing-face disable) generates no quota traffic: the
// fresh row's enabled flag gates, not the caller's copy the probe may
// just have disabled.
func (p *Pool) quotaCheckIfGated(k *ManagedKey) {
	if p.store == nil || !k.Subscription || k.QuotaFormat == "" {
		return
	}
	fresh, found, err := p.store.Key(k.Alias)
	if err != nil || !found {
		if err != nil {
			log.Printf("metricsrelay: quota check %s: %v", k.Alias, err)
		}
		return
	}
	if !fresh.Enabled {
		return // out of the pool — no quota traffic for a disabled entry (Q4)
	}
	if err := p.QuotaCheck(&fresh); err != nil {
		log.Printf("metricsrelay: quota check %s: %v", k.Alias, err)
	}
}

// QuotaCheck dispatches the declared provider's check — the D1 table:
// plan-quota's monitor endpoint, openrouter-key's GET /key, and the
// reactive-only subscription providers (claude, openai) whose minimal
// probe and header observation are the status fetch. A format-less entry
// is gated off, not unknown — the p5 no-op stands. An unknown member
// errors loud: a misconfigured entry never silently skips its check (p5
// stamp).
func (p *Pool) QuotaCheck(k *ManagedKey) error {
	switch k.QuotaFormat {
	case QuotaFormatPlanQuota:
		return p.PlanQuotaCheck(k)
	case QuotaFormatOpenRouterKey:
		return p.openRouterKeyCheck(k)
	case QuotaFormatClaude, QuotaFormatOpenAI:
		return p.reactiveQuotaCheck(k)
	case "":
		// Gated off — no declared provider, no quota traffic. The
		// percentage normalizes to the triple's unknown face: a fresh
		// caller struct carries 0, which would read as a real 0% on the
		// keys screen.
		k.QuotaUsedPercentage = -1
		return nil
	default:
		return fmt.Errorf("metricsrelay: quota check %s: unknown quota format %q", k.Alias, k.QuotaFormat)
	}
}

// reactiveQuotaCheck is the subscription providers' status fetch (D3):
// Claude and OpenAI state quota on their generation responses' headers,
// never on an endpoint — the minimal probe is the check. Its header
// observation refreshes and persists the triple — into the row's carried
// percentage, so a reset-only answer never persists an unknown over a
// known value; a probe that never reached an HTTP answer is a refresh
// miss the next trigger retries, the struct's percentage normalized to
// the unknown face. Nothing here classifies or re-marks dry — a check is
// a refresh, never a verdict.
//
// ponytail: on the probe-path trigger (quotaCheckIfGated after a probe)
// this doubles the minimal probe — the probe's own header observation
// already persisted the triple, so the second probe refreshes nothing
// new. One extra 1-token request per probe pass per reactive-format
// entry; not worth a freshness cache.
func (p *Pool) reactiveQuotaCheck(k *ManagedKey) error {
	if !k.Subscription || k.QuotaFormat == "" {
		k.QuotaUsedPercentage = -1
		return nil // no quota traffic for unchecked entries
	}
	_, _, _, headers, perr := p.probeOnce(k)
	if perr != nil {
		k.QuotaUsedPercentage = -1
		return perr // the refresh miss: unknown face, stored row untouched
	}
	p.observeQuotaHeadersFromResponse(k, headers)
	return nil
}

// AdHocCheck is the dash's add-form check outcome (CK-B/CK-D): the live
// probe's verdict and the quota face observed from the responses — read
// into the struct only, never persisted anywhere.
type AdHocCheck struct {
	// Status is the live leg's raw provider status (0 when the leg never
	// ran or never reached an HTTP answer); Live its probeLive verdict.
	Status int
	Live   bool
	// Err is the live leg's transport failure, QuotaErr the quota leg's.
	Err      string
	QuotaErr string
	// QuotaRan reports a provider quota read (the endpoint formats
	// plan-quota / openrouter-key) — the quota face below carries its
	// answer.
	QuotaRan bool
	// The quota face, observed into k and mirrored here.
	QuotaWindowType     string
	QuotaUsedPercentage float64
	QuotaResetTimestamp time.Time
}

// CheckAdHoc is the add-form Check button's engine (CK-A…CK-D): the
// pasted field values are checked before anything is saved. The request
// budget is the format's (CK-B): the 1-token live probe for a format-less
// entry, the provider's quota read plus the probe for the endpoint
// formats, and the probe alone for the reactive formats — its response
// headers are their only quota source, so the one request is the quota
// read too. It persists nothing (CK-D): no SetKeyQuotaState, no pending
// recheck, no probe journal entry, no ledger row — the quota face is
// observed into the caller's struct (observeQuotaHeaders' struct-only
// core) and returned. skipLive is the once-only rule's server half
// (CK-C): the client re-posts it with unchanged fields after a 2xx live
// answer, and the server runs the quota leg only — the reactive and
// format-less faces, whose quota rides the probe, run nothing at all.
// The server stays stateless and trusts skipLive: a diagnostic
// convenience, not a security boundary.
func (p *Pool) CheckAdHoc(k *ManagedKey, skipLive bool) AdHocCheck {
	var out AdHocCheck
	k.Subscription = k.QuotaFormat != ""
	// The quota leg: the endpoint formats' provider read, always —
	// skipLive skips only the live leg. The reactive formats have no
	// endpoint read; their quota face rides the probe's headers below.
	switch k.QuotaFormat {
	case QuotaFormatPlanQuota:
		out.QuotaRan = true
		if _, err := p.planQuotaRead(k); err != nil {
			out.QuotaErr = err.Error()
		}
	case QuotaFormatOpenRouterKey:
		out.QuotaRan = true
		if _, err := p.openRouterKeyRead(k); err != nil {
			out.QuotaErr = err.Error()
		}
	case QuotaFormatClaude, QuotaFormatOpenAI, "":
		// The probe is this format's quota read; the unknown face until
		// its headers state a pair — never a struct-zero 0%. The
		// format-less entry's fresh caller struct carries 0, which would
		// read as a real 0% beside the verdict (QuotaCheck's "" case is
		// the standing writer of this normalization).
		k.QuotaUsedPercentage = -1
	}
	if skipLive && !out.QuotaRan {
		// The probe is the only leg these formats have; with the live leg
		// skipped, nothing runs — the unchanged-fields face answers.
		return out
	}
	if !skipLive {
		status, _, _, headers, perr := p.probeOnce(k)
		out.Status = status
		if perr != nil {
			out.Err = perr.Error()
		} else {
			out.Live = probeLive(status)
			if k.QuotaFormat == "" || k.QuotaFormat == QuotaFormatClaude || k.QuotaFormat == QuotaFormatOpenAI {
				// The reactive formats' quota face rides the probe's own
				// response headers — never a second generation request.
				observeQuotaHeaders(k, headers, p.now())
			}
		}
	}
	out.QuotaWindowType = k.QuotaWindowType
	out.QuotaUsedPercentage = k.QuotaUsedPercentage
	out.QuotaResetTimestamp = k.QuotaResetTimestamp
	return out
}

// PoolStop is one entry of a pool's stopped FIFO (D16): a worker that hit
// a full-pool-dry refusal at the relay, or a wedge the dash pushed through
// the in-process surface. The orchestration loop consumes it in stop
// order — priority-then-stop-order admissions are the consumer's reading
// of these entries.
type PoolStop struct {
	Wire     string    `json:"wire"`
	Worker   string    `json:"worker"`
	Priority int       `json:"priority"`
	Reason   string    `json:"reason"`
	At       time.Time `json:"at"`
}

// The FIFO's feed reasons: all-dry refusals observed at the relay, and
// wedges detected dash-side (dry at last check, no live round, stale
// registration). pool-saturated is used when every eligible key on a wire
// is at its concurrency cap.
const (
	StopReasonAllDry         = "all-dry"
	StopReasonWedge          = "wedge"
	StopReasonPoolSaturation = "pool-saturated"
)

// poolStopCap bounds the FIFO; past it the oldest entries drop (the
// newest stop is the actionable one, and an unbounded queue would grow
// with every refused request during a long outage).
const poolStopCap = 1024

// poolRefusal is the loud per-request failure the relay answers with when
// nothing eligible serves a request. Code shapes the body for the workflow
// side: pool_config failures are non-retriable (the model or pool entry
// named is a maintainer decision); pool_dry failures are the full-pool-dry
// exhausted face (the run waits — a dry or disabled pool answers waiting,
// never a config park).
type poolRefusal struct {
	status  int
	code    string
	message string
	// saturated marks the pool_dry face's saturation flavor — every
	// eligible key at its concurrency cap, none dry. It never rides the
	// wire body (both flavors answer pool_dry); the relay's stopped-FIFO
	// feed reads it to label the stop pool-saturated.
	saturated bool
}

const (
	poolCodeConfig = "pool_config"
	poolCodeDry    = "pool_dry"
	poolCodeError  = "pool_error"
)

// ProbeResult is one probe's outcome, readable in-process by the dash and
// UI: when the relay last probed the entry, the raw status it saw (0 when
// the probe never reached an HTTP answer), and the verdict.
type ProbeResult struct {
	At     time.Time `json:"at"`
	Status int       `json:"status"`
	Live   bool      `json:"live"`
}

// KeyStatus is one entry's full runtime face — the dash's keys screen and
// the metrics folds read the pool through this. No key material: the key
// renders masked only.
type KeyStatus struct {
	Alias               string       `json:"alias"`
	Wire                string       `json:"wire"`
	URL                 string       `json:"url"`
	KeyMasked           string       `json:"key_masked"`
	Models              []string     `json:"models,omitempty"`
	Tier                int          `json:"tier"`
	MaxWorkers          int          `json:"max_workers"`
	MaxRuns             int          `json:"max_runs"`
	EffectiveMaxWorkers int          `json:"effective_max_workers"`
	EffectiveMaxRuns    int          `json:"effective_max_runs"`
	Enabled             bool         `json:"enabled"`
	DryKind             string       `json:"dry_kind,omitempty"`
	DryUntil            time.Time    `json:"dry_until,omitempty"`
	DrySince            time.Time    `json:"dry_since,omitempty"`
	ExpiresAt           *time.Time   `json:"expires_at,omitempty"`
	LastUsed            time.Time    `json:"last_used,omitempty"`
	Inflight            int          `json:"inflight"`
	Holding             []string     `json:"holding,omitempty"`
	LastProbe           *ProbeResult `json:"last_probe,omitempty"`
	AssignedWorkers     []string     `json:"assigned_workers,omitempty"`
	BoundSeats          []string     `json:"bound_seats,omitempty"`
	UpdatedAt           time.Time    `json:"updated_at,omitempty"`
}

// WirePoolState is one wire's pool face on the /status extension: counts
// only, no identities and no secrets — anything on the host may read the
// relay listener. Live is the exhausted-backoff check's answer: at least
// one enabled entry neither dry nor expired means live capacity.
type WirePoolState struct {
	Entries   int `json:"entries"`
	Enabled   int `json:"enabled"`
	Live      int `json:"live"`
	Dry       int `json:"dry"`
	Permanent int `json:"permanent"`
	Expired   int `json:"expired"`
	Holding   int `json:"holding"`
	Stopped   int `json:"stopped"`
}

// gateWaiter is one request holding at a full key. Priority is the D22
// consumer priority (1 highest); seq orders same-level arrivals FIFO.
type gateWaiter struct {
	consumer string
	priority int
	seq      int64
	deadline time.Time
	ch       chan struct{}
}

// entryRuntime is one alias's live gate state: the in-flight count the
// max-runs cap bounds, and the hold queue in priority-then-arrival order.
type entryRuntime struct {
	inflight int
	waiters  []*gateWaiter
}

// Pool is the managed key pool's runtime half over its store. Safe for
// concurrent use; the relay's serving goroutines and the probe loop are
// its only users in-process, and the dash reads through the exported
// faces.
type Pool struct {
	store *Store

	mu      sync.Mutex
	runtime map[string]*entryRuntime
	seq     int64
	stops   []PoolStop
	probes  map[string]ProbeResult

	now             func() time.Time
	client          *http.Client
	probeStop       chan struct{}
	recheckLead     time.Duration        // lead constant: recheck at (reset - lead)
	pendingRechecks map[string]time.Time // alias → stated reset; empty = none
	// pending429Probes marks the pending rechecks the post-429 protocol
	// (D3) scheduled: their firing arm probes through the standing dry
	// boundary — the probe re-classifies the very mark the 429 set —
	// unlike the refill-anchored rechecks, which wait the boundary out.
	pending429Probes map[string]bool

	// rotateKeys is the --rotate-keys window-drain ordering (D1/D2): when
	// set, acquire orders the eligible candidates by ascending time to
	// each key's declared quota boundary — tier → last-used → alias as
	// the tie-break — so the wire drains the key nearest its refill
	// before the provider wipes that quota. The zero value (the default,
	// the wired posture without the dash flag) keeps today's preferred
	// head + redirect ladder byte for byte.
	rotateKeys bool
}

// NewPool returns the pool over store. The store is the pool's persistent
// half — entries, assignments, seats — and must be open (the daemon's
// sqlite mode); without it there is nothing to serve and nothing to
// persist dry state to, so every call on such a pool fails loudly.
func NewPool(store *Store) *Pool {
	return &Pool{
		store:   store,
		runtime: map[string]*entryRuntime{},
		probes:  map[string]ProbeResult{},
		now:     time.Now,
		client:  &http.Client{Timeout: 15 * time.Second},
	}
}

// Store exposes the pool's persistent half — the dash mutates entries and
// seats through it in-process (D21); the CRUD endpoints wrap the same
// calls.
func (p *Pool) Store() *Store { return p.store }

var errNoPoolStore = errors.New("metricsrelay: pool has no store wired")

// entryRuntimeOf returns (creating) the gate state for an alias. Caller
// holds p.mu.
func (p *Pool) entryRuntimeOf(alias string) *entryRuntime {
	rt := p.runtime[alias]
	if rt == nil {
		rt = &entryRuntime{}
		p.runtime[alias] = rt
	}
	return rt
}

// entryEligible is the eligibility check every path shares (D13/D23):
// enabled, not dry (any standing kind holds until the probe or the
// operator clears it), not expired, and — when the request's model was
// parsed — serving that model.
func entryEligible(k *ManagedKey, model string, now time.Time) bool {
	return k.Enabled && k.DryKind == "" && !k.Expired(now) && k.ServesModel(model)
}

// RoleClass values on a pool entry or seat: "" (and the literal "dev")
// is the default class — dev work's keys; "reviewer" is the reviewer
// class — review rounds' keys. The classes share every other field and
// rule; they compete only within themselves.
const (
	ClassDev      = "dev"
	ClassReviewer = "reviewer"
)

// classMatches reports whether the entry serves the requested class:
// the empty class value and "dev" both name the default class.
func classMatches(k *ManagedKey, class string) bool {
	if class == ClassReviewer {
		return k.RoleClass == ClassReviewer
	}
	return k.RoleClass == "" || k.RoleClass == ClassDev
}

// classWord renders the class for a refusal message: "reviewer", or
// "dev" for the default class's two spellings.
func classWord(class string) string {
	if class == ClassReviewer {
		return ClassReviewer
	}
	return ClassDev
}

// reviewRoles are the attribution roles a reviewer round rides — the
// worker-side reviewRole set, mirrored here by string because importing
// activities from the relay would cycle. These rounds acquire
// reviewer-class entries; everything else acquires dev.
var reviewRoles = map[string]bool{
	"dev-review":   true,
	"test-review":  true,
	"final-review": true,
	"triage":       true,
}

// classForRole maps a round's attribution role onto the key class it
// acquires: review roles → the reviewer class, everything else → dev.
// The slim.final_review gate (registration-carried, default true) closed
// sends final-review rounds to the dev class too — the worker-side gate
// semantics, preserved relay-side.
func classForRole(role string, finalReview bool) string {
	if !reviewRoles[role] {
		return ClassDev
	}
	if role == "final-review" && !finalReview {
		return ClassDev
	}
	return ClassReviewer
}

// acquire selects and admits the serving entry for one request — steps
// 2 and 3 of the D13 path (pre-flight, throttle gate) in one pass.
// preferred is the assignment or seat binding's alias ("" for an
// unassigned worker) — a preference with redirect, never a reservation;
// class scopes the candidates to one key class ("" / ClassDev = the
// default class, ClassReviewer = the reviewer class) and priority orders
// the hold queues. release is non-nil exactly when the entry was
// admitted and must be called once the response is done. ref is non-nil
// exactly when nothing was admitted — its shape is the loud 4xx the
// relay answers with, naming the class.
func (p *Pool) acquire(consumer, wire, model, preferred, class string, priority int) (k *ManagedKey, release func(), ref *poolRefusal) {
	if p.store == nil {
		return nil, nil, &poolRefusal{http.StatusInternalServerError, poolCodeError, errNoPoolStore.Error(), false}
	}
	keys, err := p.store.KeysForWire(wire)
	if err != nil {
		return nil, nil, &poolRefusal{http.StatusInternalServerError, poolCodeError, err.Error(), false}
	}
	now := p.now()
	deadline := now.Add(throttleHoldWait)

	// Class scope: the candidates are the wire's entries of the requested
	// class only — dev rounds never acquire a reviewer entry, and a
	// reviewer round never a dev one. An empty reviewer class falls back
	// to the dev class with one log line per fallback round (Q4=A),
	// mirroring config.yaml's unset-group→serving semantics.
	classed := make([]*ManagedKey, 0, len(keys))
	for i := range keys {
		if classMatches(&keys[i], class) {
			classed = append(classed, &keys[i])
		}
	}
	if class == ClassReviewer && len(classed) == 0 {
		log.Printf("metricsrelay: pool: reviewer class empty on wire %s — dev-class keys serve review rounds", wire)
		for i := range keys {
			if classMatches(&keys[i], ClassDev) {
				classed = append(classed, &keys[i])
			}
		}
	}

	// Pool worker or seat: the binding is a preference, not a reservation.
	// The preferred entry goes first when it is eligible right now (cache
	// warmth); the rest of the class's eligible entries follow in the
	// redirect order — tier ascending, then last-used ascending, then
	// alias for a stable tie-break.
	var pref *ManagedKey
	if preferred != "" {
		for _, k := range classed {
			if k.Alias == preferred {
				if entryEligible(k, model, now) {
					pref = k
				}
				break
			}
		}
	}
	cands := make([]*ManagedKey, 0, len(classed)+1)
	if pref != nil {
		cands = append(cands, pref)
	}
	for _, k := range classed {
		if k.Alias == preferred || !entryEligible(k, model, now) {
			continue
		}
		cands = append(cands, k)
	}
	rest := cands
	if pref != nil {
		rest = cands[1:] // the preferred head keeps its place
	}
	sort.Slice(rest, func(a, b int) bool {
		x, y := rest[a], rest[b]
		if x.Tier != y.Tier {
			return x.Tier < y.Tier
		}
		if !x.LastUsed.Equal(y.LastUsed) {
			return x.LastUsed.Before(y.LastUsed)
		}
		return x.Alias < y.Alias
	})
	// --rotate-keys (D2/D9): when the pool rotates, the whole candidate
	// list — the preferred head included, the binding staying a
	// preference, not a reservation — re-orders time-primary: ascending
	// distance to each key's declared quota boundary, so the wire
	// converges on the nearest-refill key and burns its quota down
	// before the provider wipes it at the refresh boundary. Keys with no
	// decidable boundary sort last (D4), behind every decided key, and
	// the ladder above is the tie-break throughout — lexicographic, no
	// synthetic base number (D9). Off — the zero value — nothing here
	// runs and the order above stands exactly as before.
	if p.rotateKeys {
		sort.Slice(cands, func(a, b int) bool {
			x, y := cands[a], cands[b]
			rx, ox := keyWindowRemaining(x, now)
			ry, oy := keyWindowRemaining(y, now)
			if ox != oy {
				return ox // a decided boundary drains ahead of the +∞ tail (D4)
			}
			if ox && rx != ry {
				return rx < ry // the nearest boundary serves first (D2)
			}
			if x.Tier != y.Tier {
				return x.Tier < y.Tier
			}
			if !x.LastUsed.Equal(y.LastUsed) {
				return x.LastUsed.Before(y.LastUsed)
			}
			return x.Alias < y.Alias
		})
	}
	if len(cands) == 0 {
		return nil, nil, p.classifyRefusal(keys, classed, wire, model, class, now)
	}
	for _, c := range cands {
		// The hold budget is the request's, not the candidate's: the
		// throttle hold on the first pick may spend all of it, and a
		// redirect that finds the budget spent admits only a key with
		// capacity free right now — admit's zero-wait fast path answers
		// before the deadline is ever read, and a spent budget fails a
		// queued candidate instantly. Either way the total wait is
		// bounded by throttleHoldWait.
		if p.admit(consumer, c.Alias, priority, EffectiveMaxRuns(*c), deadline) {
			p.markUsed(c.Alias, now)
			alias := c.Alias
			return c, func() { p.releaseEntry(alias) }, nil
		}
	}
	return nil, nil, p.classifyRefusal(keys, classed, wire, model, class, now)
}

// classifyRefusal builds the loud nothing-eligible answer from the
// requested class's pool state. The split is deliberate: a class that
// cannot serve the model at all — no entries, or none serving the model —
// is a config error the workflow parks fast; a class whose entries are
// all disabled, dry, expired, or saturated is a waiting state (D18 —
// disable is waiting, never pool-config), and rides the exhausted face.
// The saturation case keeps the pool_dry code (the waiting face's one
// wire code) and stamps the saturated marker for the FIFO feed's
// pool-saturated label. Every message names the class, and the
// parenthetical counts ride the classed slice — the requested class's
// entries, never the whole wire.
func (p *Pool) classifyRefusal(keys []ManagedKey, classed []*ManagedKey, wire, model, class string, now time.Time) *poolRefusal {
	if len(keys) == 0 {
		return &poolRefusal{http.StatusBadRequest, poolCodeConfig,
			fmt.Sprintf("no %s-class managed keys are enrolled for wire %s", classWord(class), wire), false}
	}
	ready, serving := 0, 0
	for i := range keys {
		k := &keys[i]
		if !classMatches(k, class) || !k.Enabled || k.DryKind != "" || k.Expired(now) {
			continue
		}
		ready++
		if k.ServesModel(model) {
			serving++
		}
	}
	if ready == 0 {
		return &poolRefusal{http.StatusTooManyRequests, poolCodeDry,
			fmt.Sprintf("every %s-class managed key on wire %s is disabled, dry, or expired (%s) — the pool is waiting, not misconfigured",
				classWord(class), wire, poolState(wire, classed, now)), false}
	}
	if model != "" && serving == 0 {
		return &poolRefusal{http.StatusBadRequest, poolCodeConfig,
			fmt.Sprintf("no %s-class managed key on wire %s serves model %q (%s)", classWord(class), wire, model, poolState(wire, classed, now)), false}
	}
	return &poolRefusal{http.StatusTooManyRequests, poolCodeDry,
		fmt.Sprintf("every eligible %s-class managed key on wire %s is at its concurrency cap (%s)", classWord(class), wire, poolState(wire, classed, now)), true}
}

// poolState renders the requested class's entry counts for a refusal
// message — the pool state the loud 4xx names (D17-4).
func poolState(wire string, keys []*ManagedKey, now time.Time) string {
	enabled, dry, expired := 0, 0, 0
	for i := range keys {
		k := keys[i]
		switch {
		case k.Expired(now):
			expired++
		case k.DryKind != "":
			dry++
		case k.Enabled:
			enabled++
		}
	}
	return fmt.Sprintf("wire %s: %d entries, %d enabled, %d dry, %d expired",
		wire, len(keys), enabled, dry, expired)
}

// dryState renders an entry's dry state for messages: the kind with its
// boundary when one is stated, the reprobe-pending face when the boundary
// has passed and the probe has not yet spoken.
func dryState(k *ManagedKey, now time.Time) string {
	if k.DryKind == DryPermanent {
		return "permanent — manual re-enable only"
	}
	if now.Before(k.DryUntil) {
		return fmt.Sprintf("%s until %s", k.DryKind, k.DryUntil.Format(time.RFC3339))
	}
	return fmt.Sprintf("%s, reprobe pending", k.DryKind)
}

// admit takes one in-flight slot on an entry, bounded by its max runs.
// A newcomer walks straight in when the gate is idle and under cap;
// otherwise it joins the hold queue (priority 1 over 2 over 3, FIFO
// within a level — D22) and waits until it heads the queue and capacity
// frees, or the request's hold budget runs out. The budget is absolute:
// every waiter of one request shares the same deadline.
func (p *Pool) admit(consumer, alias string, priority, maxRuns int, deadline time.Time) bool {
	p.mu.Lock()
	rt := p.entryRuntimeOf(alias)
	if len(rt.waiters) == 0 && rt.inflight < maxRuns {
		rt.inflight++
		p.mu.Unlock()
		return true
	}
	p.seq++
	w := &gateWaiter{
		consumer: consumer,
		priority: clampPriority(priority),
		seq:      p.seq,
		deadline: deadline,
		ch:       make(chan struct{}, 1),
	}
	rt.waiters = insertWaiter(rt.waiters, w)
	for {
		if len(rt.waiters) > 0 && rt.waiters[0] == w && rt.inflight < maxRuns {
			rt.waiters = removeWaiter(rt.waiters, w)
			rt.inflight++
			signalHead(rt)
			p.mu.Unlock()
			return true
		}
		remain := deadline.Sub(p.now())
		if remain <= 0 {
			rt.waiters = removeWaiter(rt.waiters, w)
			signalHead(rt)
			p.mu.Unlock()
			return false
		}
		p.mu.Unlock()
		timer := time.NewTimer(remain)
		select {
		case <-w.ch:
		case <-timer.C:
		}
		timer.Stop()
		p.mu.Lock()
	}
}

// releaseEntry returns one in-flight slot and wakes the hold queue's head.
func (p *Pool) releaseEntry(alias string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if rt := p.runtime[alias]; rt != nil && rt.inflight > 0 {
		rt.inflight--
		signalHead(rt)
	}
}

// clampPriority folds any out-of-range priority onto the D22 default
// (3, the lowest): an unregistered or misregistered consumer holds last.
func clampPriority(priority int) int {
	if priority < 1 || priority > 3 {
		return 3
	}
	return priority
}

// insertWaiter slots w into the queue by priority then arrival seq.
func insertWaiter(waiters []*gateWaiter, w *gateWaiter) []*gateWaiter {
	i := sort.Search(len(waiters), func(i int) bool {
		q := waiters[i]
		return q.priority > w.priority || (q.priority == w.priority && q.seq > w.seq)
	})
	waiters = append(waiters, nil)
	copy(waiters[i+1:], waiters[i:])
	waiters[i] = w
	return waiters
}

func removeWaiter(waiters []*gateWaiter, w *gateWaiter) []*gateWaiter {
	for i, q := range waiters {
		if q == w {
			return append(waiters[:i], waiters[i+1:]...)
		}
	}
	return waiters
}

// signalHead wakes the queue's head — the only waiter whose admission
// check could have changed.
func signalHead(rt *entryRuntime) {
	if len(rt.waiters) > 0 {
		select {
		case rt.waiters[0].ch <- struct{}{}:
		default:
		}
	}
}

// markUsed stamps the serving entry's last-used time — the LRU dimension
// of the redirect order. Best-effort: a failed stamp costs one request's
// LRU accuracy, never the forward.
func (p *Pool) markUsed(alias string, at time.Time) {
	if err := p.store.MarkKeyUsed(alias, at); err != nil {
		log.Printf("metricsrelay: %v", err)
	}
}

// markDry writes a dry state the classifier produced. Loud: the log line
// is how an operator watching the daemon log sees a key go down. The
// billing faces (Q4) land here too — every DryPermanent mark also sets
// Enabled = false: the entry drops out of the pool and stays excluded
// from every polling path (rechecks, boundary reprobes, check-now);
// revival is the manual re-enable only.
func (p *Pool) markDry(alias, kind string, until, now time.Time) {
	if err := p.store.SetKeyDry(alias, kind, until, now); err != nil {
		log.Printf("metricsrelay: %v", err)
		return
	}
	if kind == DryPermanent {
		if err := p.store.SetKeyEnabled(alias, false); err != nil {
			log.Printf("metricsrelay: billing-face disable %s: %v", alias, err)
		}
	}
	if kind == "" {
		log.Printf("metricsrelay: managed key %s re-admitted to the pool", alias)
		return
	}
	log.Printf("metricsrelay: managed key %s marked %s until %s", alias, kind, until.Format(time.RFC3339))
}

// PushStop appends to the pool's stopped FIFO (D16): the all-dry failures
// the relay observes, and the wedges the dash pushes through this
// in-process surface. A (wire, worker, reason) already queued keeps its
// earliest stop — a thousand refusals during one outage are one stop.
func (p *Pool) PushStop(st PoolStop) {
	if st.Priority = clampPriority(st.Priority); st.Reason == "" {
		st.Reason = StopReasonAllDry
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := range p.stops {
		if p.stops[i].Wire == st.Wire && p.stops[i].Worker == st.Worker && p.stops[i].Reason == st.Reason {
			return
		}
	}
	p.stops = append(p.stops, st)
	if len(p.stops) > poolStopCap {
		p.stops = p.stops[1:]
	}
}

// Stops returns the FIFO's contents in stop order without consuming them.
func (p *Pool) Stops() []PoolStop {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]PoolStop, len(p.stops))
	copy(out, p.stops)
	return out
}

// TakeStops consumes the FIFO — the orchestration loop's admissions read
// (P3): everything queued, stop order preserved, queue emptied.
func (p *Pool) TakeStops() []PoolStop {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := p.stops
	p.stops = nil
	return out
}

// Snapshot returns every entry's full runtime face for the dash and UI.
// Store failures degrade to fewer rows (logged) — the screen renders what
// the pool can see, never invents.
func (p *Pool) Snapshot() []KeyStatus {
	if p.store == nil {
		log.Printf("metricsrelay: %v", errNoPoolStore)
		return nil
	}
	keys, err := p.store.Keys()
	if err != nil {
		log.Printf("metricsrelay: %v", err)
		return nil
	}
	assigned := map[string][]string{}
	if as, err := p.store.Assignments(); err != nil {
		log.Printf("metricsrelay: %v", err)
	} else {
		seen := map[string]bool{} // a worker holds one row per class — listed once
		for _, a := range as {
			if seen[a.Alias+"\x00"+a.Worker] {
				continue
			}
			seen[a.Alias+"\x00"+a.Worker] = true
			assigned[a.Alias] = append(assigned[a.Alias], a.Worker)
		}
	}
	bound := map[string][]string{}
	if seats, err := p.store.Seats(); err != nil {
		log.Printf("metricsrelay: %v", err)
	} else {
		for _, st := range seats {
			bound[st.BoundAlias] = append(bound[st.BoundAlias], st.Name)
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]KeyStatus, 0, len(keys))
	for i := range keys {
		k := &keys[i]
		v := KeyStatus{
			Alias:               k.Alias,
			Wire:                k.Wire,
			URL:                 k.URL,
			KeyMasked:           maskKey(k.Key),
			Models:              k.Models,
			Tier:                k.Tier,
			MaxWorkers:          k.MaxWorkers,
			MaxRuns:             k.MaxRuns,
			EffectiveMaxWorkers: EffectiveMaxWorkers(*k),
			EffectiveMaxRuns:    EffectiveMaxRuns(*k),
			Enabled:             k.Enabled,
			DryKind:             k.DryKind,
			DryUntil:            k.DryUntil,
			DrySince:            k.DrySince,
			ExpiresAt:           k.ExpiresAt,
			LastUsed:            k.LastUsed,
			AssignedWorkers:     assigned[k.Alias],
			BoundSeats:          bound[k.Alias],
			UpdatedAt:           k.UpdatedAt,
		}
		if rt := p.runtime[k.Alias]; rt != nil {
			v.Inflight = rt.inflight
			for _, w := range rt.waiters {
				v.Holding = append(v.Holding, w.consumer)
			}
		}
		if pr, ok := p.probes[k.Alias]; ok {
			pr := pr
			v.LastProbe = &pr
		}
		out = append(out, v)
	}
	return out
}

// WireStates folds the pool into the per-wire counts the /status extension
// serves — the exhausted-backoff check reads Live. Stopped carries the
// FIFO depth for the wire.
func (p *Pool) WireStates() map[string]WirePoolState {
	states := map[string]WirePoolState{}
	if p.store == nil {
		return states
	}
	keys, err := p.store.Keys()
	if err != nil {
		log.Printf("metricsrelay: %v", err)
		return states
	}
	now := p.now()
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := range keys {
		k := &keys[i]
		st := states[k.Wire]
		st.Entries++
		switch {
		case k.Expired(now):
			st.Expired++
		case k.DryKind == DryPermanent:
			st.Permanent++
		case k.DryKind != "":
			st.Dry++
		}
		if k.Enabled && k.DryKind == "" && !k.Expired(now) {
			st.Live++
			st.Enabled++
		} else if k.Enabled {
			st.Enabled++
		}
		if rt := p.runtime[k.Alias]; rt != nil {
			st.Holding += len(rt.waiters)
		}
		states[k.Wire] = st
	}
	for i := range p.stops {
		st := states[p.stops[i].Wire]
		st.Stopped++
		states[p.stops[i].Wire] = st
	}
	return states
}

// maskKey renders key material for display: a leading hint and the tail,
// never the middle. Short keys render as nothing but the ellipsis.
func maskKey(key string) string {
	if len(key) <= 8 {
		return "…"
	}
	return key[:3] + "…" + key[len(key)-4:]
}

// MaskKey is the exported face of the one mask rule — the dash's
// store-only keys view masks through it rather than re-deriving a second
// display rule for key material.
func MaskKey(key string) string { return maskKey(key) }

// beginProbes starts the reprobe loop (D19/D25): the relay owns the dry
// state, so the relay re-probes entries at their revival boundaries.
// Idempotent; the relay starts it when a pool is wired and stops it at
// close.
func (p *Pool) beginProbes() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.probeStop != nil {
		return
	}
	p.probeStop = make(chan struct{})
	go p.probeLoop(p.probeStop)
}

// stopProbes ends the reprobe loop; a pool never probed is a no-op.
func (p *Pool) stopProbes() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.probeStop == nil {
		return
	}
	close(p.probeStop)
	p.probeStop = nil
}

// probeTick is the reprobe cadence: dry boundaries are minutes long
// (the kinds' shortest default is 5m), so a half-minute lag on a revival
// is nothing against the kind constants.
const probeTick = 30 * time.Second

func (p *Pool) probeLoop(stop chan struct{}) {
	ticker := time.NewTicker(probeTick)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			p.probePass()
		}
	}
}

// probePass probes every entry standing at its revival boundary — enabled,
// dry with a kind that can revive, past its dry_until, not expired (an
// expired entry never probes: revival there is edit-only, D23) — and
// re-admits or re-marks per the verdict. Still-dry entries re-mark with
// the same or the next-stricter kind, never a silent re-admit.
func (p *Pool) probePass() {
	if p.store == nil {
		return
	}
	// Refill-anchored rechecks (Scope 4 item 4) ride the same tick: a
	// pending recheck past its (stated reset − lead) deadline fires here
	// through the same machinery, its result feeding the revival path
	// exactly as a probe-pass. The probe loop's cadence is already the
	// relay's — no interval ticker of its own is added.
	p.mu.Lock()
	var due []string
	for alias := range p.pendingRechecks {
		if p.recheckDueLocked(alias) {
			due = append(due, alias)
		}
	}
	p.mu.Unlock()
	fired := make(map[string]bool, len(due))
	for _, alias := range due {
		if p.fireRecheckLocked(alias) {
			fired[alias] = true
		}
	}
	keys, err := p.store.Keys()
	if err != nil {
		log.Printf("metricsrelay: probe pass: %v", err)
		return
	}
	for i := range keys {
		k := &keys[i]
		// A recheck fired for this alias earlier in the pass already
		// probed and quota-checked it — the key loop below must not hit
		// the same provider twice in one pass.
		if fired[k.Alias] {
			continue
		}
		now := p.now()
		if !k.Enabled || k.DryKind == "" || k.DryKind == DryPermanent || k.Expired(now) || now.Before(k.DryUntil) {
			continue
		}
		status, retryAfter, body, headers, perr := p.probeOnce(k)
		// Probe enrichment: quota headers observed before the verdict, so
		// a dry re-mark below can derive its boundary from a stated reset
		// the response carried.
		p.observeQuotaHeadersFromResponse(k, headers)
		live := perr == nil && probeLive(status)
		p.setProbe(k.Alias, ProbeResult{At: now, Status: status, Live: live})
		if live {
			if err := p.store.ClearKeyDry(k.Alias); err != nil {
				log.Printf("metricsrelay: %v", err)
				continue
			}
			log.Printf("metricsrelay: managed key %s probe live (status %d) — re-admitted", k.Alias, status)
		} else {
			cause := "probe unreachable"
			if perr != nil {
				cause = perr.Error()
			} else {
				cause = fmt.Sprintf("status %d", status)
			}
			kind, until, _ := classifyDry(status, retryAfter, body, now)
			switch {
			case kind == "" || DryKindRank[kind] < DryKindRank[k.DryKind]:
				// The probe gave nothing classifiable, or something milder
				// than the standing kind: hold the stricter kind on its
				// default boundary and try again there.
				kind = k.DryKind
				until = now.Add(DryKindDefaults[kind])
			case until.IsZero() || !until.After(now):
				until = now.Add(DryKindDefaults[kind])
			}
			// A declared quota_window shapes the boundary (semantics (a)).
			kind, until = declaredWindowMark(k, kind, until, now)
			log.Printf("metricsrelay: managed key %s probe still dry (%s) — re-marked %s until %s",
				k.Alias, cause, kind, until.Format(time.RFC3339))
			p.markDry(k.Alias, kind, until, now)
		}
		// UQ6 (A): the probe call is a quota-check trigger for gated
		// entries. The check re-reads the row fresh — the verdict above
		// may just have rewritten the dry columns.
		p.quotaCheckIfGated(k)
	}
}

// setProbe records one probe outcome for the dash's in-process reads.
func (p *Pool) setProbe(alias string, res ProbeResult) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.probes[alias] = res
}

// recheckLead is the constant lead time before a recheck fires: the
// pending recheck is due when now has passed (resetTime − recheckLead).
var recheckLead = 30 * time.Second

// recheckDue returns true if the pending recheck for alias has passed its
// deadline (now > resetTime − recheckLead). The caller must hold p.mu.
func (p *Pool) recheckDueLocked(alias string) bool {
	reset, has := p.pendingRechecks[alias]
	if !has {
		return false
	}
	return p.now().After(reset.Add(-recheckLead))
}

// clearRecheckLocked clears the pending recheck for alias.
// The caller must hold p.mu.
func (p *Pool) clearRecheckLocked(alias string) {
	delete(p.pendingRechecks, alias)
}

// setPendingRecheckLocked sets the pending recheck for alias to the stated
// reset time. If a recheck was already pending, the newer reset replaces it;
// if the stated reset is zero, any pending recheck is cleared. Either way
// the post-429 face (D3) dies with the replaced schedule — a
// provider-stated stamp rules the recheck again until a 429 reschedules
// the minute-out probe.
// The caller must hold p.mu.
func (p *Pool) setPendingRecheckLocked(alias string, reset time.Time) {
	delete(p.pending429Probes, alias)
	if reset.IsZero() {
		delete(p.pendingRechecks, alias)
		return
	}
	if p.pendingRechecks == nil {
		p.pendingRechecks = map[string]time.Time{}
	}
	p.pendingRechecks[alias] = reset
}

// post429ProbeDelay is the fixed delay any serving-path 429 schedules its
// quota-status probe at (D3): ~1 minute, riding the pendingRechecks
// machinery — no verbatim mining of the 429 body for window identity; the
// probe's own output re-classifies the face (quota exhaustion vs
// rate-limit noise) and supplies the refresh stamp.
const post429ProbeDelay = time.Minute

// schedule429Recheck stamps the one pending recheck a serving-path 429
// schedules (D3): post429ProbeDelay out, firing through the standing dry
// boundary (the pending429Probes mark). A quota check landing before it
// fires replaces it — setPendingRecheckLocked's newer-reset face.
func (p *Pool) schedule429Recheck(alias string, now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.setPendingRecheckLocked(alias, now.Add(post429ProbeDelay))
	if p.pending429Probes == nil {
		p.pending429Probes = map[string]bool{}
	}
	p.pending429Probes[alias] = true
}

// fireRecheck fires a recheck for alias if one is pending and due.
// Returns true if a recheck was fired. It takes p.mu itself for the
// pending check and releases it before probing — the probe path (markDry,
// the store) must run unlocked, so a caller holding p.mu must not invoke
// it. A post-429-scheduled recheck (D3) fires forced — probeOnceKey reads
// that face off the pending429Probes mark.
func (p *Pool) fireRecheckLocked(alias string) bool {
	p.mu.Lock()
	if !p.recheckDueLocked(alias) {
		p.mu.Unlock()
		return false
	}
	p.clearRecheckLocked(alias)
	p.mu.Unlock()
	// Fire the probe — result feeds the revival path exactly as a probe-pass.
	p.probeOnceKey(alias)
	return true
}

// probeOnceKey probes one entry on demand — fireRecheckLocked's firing
// arm and the machinery the refill-anchored recheck rides. The result
// feeds the revival path exactly as a probe-pass (D19/UQ9): a passing
// probe clears the dry state; still-dry re-marks with same-or-stricter
// kind per D19 boundary rules. Runs without p.mu held — markDry and the
// store take their own coordination. A pending429Probes mark (D3) relaxes
// only the dry-boundary wait — the post-429 probe re-classifies inside
// it; a disabled, expired, or dry-permanent entry still never probes.
func (p *Pool) probeOnceKey(alias string) bool {
	p.mu.Lock()
	forced := p.pending429Probes[alias]
	delete(p.pending429Probes, alias)
	p.mu.Unlock()
	// Direct probe logic mirrored from Pool.probeOnce; kept minimal.
	k, found, err := p.store.Key(alias)
	if err != nil || !found {
		return false
	}
	now := p.now()
	// Expiry and dry-permanent never probe (D23/D19); a disabled entry
	// never probes either (the Q4 billing-face disable keeps it out of
	// every polling path). A still-dry entry inside its boundary waits it
	// out — unless this is the post-429 probe (D3), which exists to
	// re-classify that boundary. A live entry (no dry kind) stays
	// eligible: the quota-refill recheck targets entries whose check
	// fired regardless of how the revival path has since left them, and
	// its result feeds the revival path exactly as a probe-pass.
	if !k.Enabled || k.Expired(now) || k.DryKind == DryPermanent || (!forced && now.Before(k.DryUntil)) {
		return false
	}
	status, retryAfter, body, headers, perr := p.probeOnce(&k)
	// Probe enrichment: the quota-state headers ride this response too —
	// observed into the triple (and persisted) before the verdict, so a
	// dry re-mark below can still derive its boundary from a stated reset
	// the response carried.
	p.observeQuotaHeadersFromResponse(&k, headers)
	live := perr == nil && probeLive(status)
	if live {
		if err := p.store.ClearKeyDry(k.Alias); err != nil {
			log.Printf("metricsrelay: recheck clear dry: %v", err)
		}
	} else {
		cause := "probe unreachable"
		if perr != nil {
			cause = perr.Error()
		} else {
			cause = fmt.Sprintf("status %d", status)
		}
		kind, until, _ := classifyDry(status, retryAfter, body, now)
		switch {
		case kind == "" || DryKindRank[kind] < DryKindRank[k.DryKind]:
			kind = k.DryKind
			until = now.Add(DryKindDefaults[kind])
		case until.IsZero() || !until.After(now):
			until = now.Add(DryKindDefaults[kind])
		}
		// A declared quota_window shapes the boundary (semantics (a)).
		kind, until = declaredWindowMark(&k, kind, until, now)
		log.Printf("metricsrelay: recheck %s still dry (%s) — re-marked %s until %s",
			k.Alias, cause, kind, until.Format(time.RFC3339))
		p.markDry(k.Alias, kind, until, now)
	}
	// UQ6 (A): the probe call is a quota-check trigger — gated entries
	// refresh their quota state on every probe (endpoint read where the
	// declared format names one). The recheck re-reads the row first: the
	// verdict above may just have rewritten the dry columns.
	p.quotaCheckIfGated(&k)
	return live
}

// ProbeReport is one manual key test's outcome — the keys screen's Test
// button reads it (D18). Status/Live/Err carry the minimal request's three
// faces: url reachability (a transport error names the dial), key
// acceptance and quota admission (Live — the same verdict probeLive gives
// the reprobe loop), and wire match (the request dials the entry wire's own
// provider path, so a wire misconfigured for the endpoint fails visibly).
// Models is the best-effort models listing off the provider's /v1/models;
// ModelsErr carries that face's failure (optional — its absence says
// nothing about the key).
type ProbeReport struct {
	At        time.Time `json:"at"`
	Status    int       `json:"status"`
	Live      bool      `json:"live"`
	Err       string    `json:"err,omitempty"`
	Models    []string  `json:"models,omitempty"`
	ModelsErr string    `json:"models_err,omitempty"`
}

// ProbeKey runs the probe machinery against one enrolled entry on demand —
// the keys screen's Test button. Diagnostic only: the verdict is reported
// and journaled (the entry's LastProbe face updates through the same
// setProbe the reprobe loop writes) but never classified into a dry mark —
// the D19 dry state is the reprobe loop's and the tee's to write, and a
// manual test's 429 is information, not a stand-down. Expired entries
// answer the same edit-only rule the reprobe applies: no probe (D23).
func (p *Pool) ProbeKey(alias string) (ProbeReport, error) {

	if p.store == nil {
		return ProbeReport{}, errNoPoolStore
	}
	k, found, err := p.store.Key(alias)
	if err != nil {
		return ProbeReport{}, err
	}
	if !found {
		return ProbeReport{}, fmt.Errorf("metricsrelay: no such key %q", alias)
	}
	now := p.now()
	rep := ProbeReport{At: now}
	if k.Expired(now) {
		return rep, fmt.Errorf("metricsrelay: key %q is expired — revival is the expiry edit, not a probe", alias)
	}
	status, _, _, headers, perr := p.probeOnce(&k)
	// Probe enrichment (Scope 4 item 5): the quota-state headers ride
	// every probe response — observe them into the triple and persist.
	// Diagnostic posture unchanged: no dry write rides a manual test.
	p.observeQuotaHeadersFromResponse(&k, headers)
	if perr != nil {
		rep.Err = perr.Error()
	} else {
		rep.Status = status
		rep.Live = probeLive(status)
	}
	// Journaled like the reprobe loop's verdicts: status 0 is the face a
	// probe that never reached an HTTP answer carries (an unreachable url
	// is an answer about the url).
	p.setProbe(alias, ProbeResult{At: now, Status: rep.Status, Live: rep.Live})
	// The optional models listing: one credential GET at the entry's
	// models endpoint (the base path composes through the same
	// version-slot helper, default /v1) — both wires serve the same
	// shape. Failure is the listing's own face, never the verdict's.
	if mu, merr := url.Parse(k.URL); merr == nil && mu.Scheme != "" && mu.Host != "" {
		req, merr := http.NewRequest(http.MethodGet, mu.Scheme+"://"+mu.Host+entryUpstreamPath(mu, "v1/models"), nil)
		if merr == nil {
			setCredential(req.Header, k.Wire, k.Key)
			if k.Wire == WireAnthropic {
				// Same version header probeOnce sends: without it the API
				// answers 400 before auth is consulted and the listing
				// never works on this wire.
				req.Header.Set("anthropic-version", "2023-06-01")
			}
			resp, merr := p.client.Do(req)
			if merr != nil {
				rep.ModelsErr = merr.Error()
			} else {
				defer resp.Body.Close()
				b, rerr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
				if rerr != nil || resp.StatusCode != http.StatusOK {
					rep.ModelsErr = fmt.Sprintf("status %d", resp.StatusCode)
					if rerr != nil {
						rep.ModelsErr = rerr.Error()
					}
				} else if models, perr := parseModelsList(b); perr != nil {
					rep.ModelsErr = perr.Error()
				} else {
					rep.Models = models
				}
			}
		}
	}
	return rep, nil
}

// parseModelsList reads a provider models listing: {"data":[{"id":…}, …]} —
// the one shape both wires return. A body that is not that shape errors.
func parseModelsList(body []byte) ([]string, error) {
	var doc struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(doc.Data))
	for _, m := range doc.Data {
		if m.ID != "" {
			out = append(out, m.ID)
		}
	}
	return out, nil
}

// probeLive reads a probe response as "the key can serve": anything the
// provider processed past authentication and quota admission — a success,
// or a request-shape rejection (our minimal body was wrong, the key was
// not the problem). A quota-dry key answers 429 and a dead key 401/403;
// neither reads live.
func probeLive(status int) bool {
	return (status >= 200 && status < 300) || status == 400 || status == 404 || status == 422
}

// probeOnce sends the minimal request the probe machinery rides: one
// token of user content at the entry's first model (a placeholder name
// when the entry lists none — a model-shape rejection still proves the
// key passed auth and quota). The probe dials the entry's own url and
// key directly; it never rides the proxy path, so it lands in no ledger
// and marks nothing but what probePass decides.
func (p *Pool) probeOnce(k *ManagedKey) (status int, retryAfter string, body []byte, headers http.Header, err error) {
	u, err := url.Parse(k.URL)
	if err != nil {
		return 0, "", nil, nil, fmt.Errorf("key %q url %q: %v", k.Alias, k.URL, err)
	}
	if u.Scheme == "" || u.Host == "" {
		return 0, "", nil, nil, fmt.Errorf("key %q url %q has no scheme/host", k.Alias, k.URL)
	}
	// The entry's url is scheme://host plus an optional base path (PutKey
	// stores it normalized), so the probe dials the same composition
	// serving dials: entryUpstreamPath with the wire's version slot —
	// v1/chat/completions on the openai wire, v1/messages on the
	// anthropic — replaced by the entry's base path when it carries one.
	slot := "v1/messages"
	if k.Wire == WireOpenAI {
		slot = "v1/chat/completions"
	}
	path := entryUpstreamPath(u, slot)
	model := "probe"
	if len(k.Models) > 0 {
		model = k.Models[0]
	}
	payload, err := json.Marshal(map[string]any{
		"model":      model,
		"max_tokens": 1,
		"messages":   []map[string]string{{"role": "user", "content": "ping"}},
	})
	if err != nil { // unreachable: map of marshalable values
		return 0, "", nil, nil, err
	}
	// The probe dials the composed endpoint — entryUpstreamPath keeps it
	// on the exact path serving dials, base path included.
	req, err := http.NewRequest(http.MethodPost, u.Scheme+"://"+u.Host+path, bytes.NewReader(payload))
	if err != nil {
		return 0, "", nil, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	setCredential(req.Header, k.Wire, k.Key)
	if k.Wire == WireAnthropic {
		// The Messages API rejects a version-less request with 400 before
		// auth or quota admission is consulted — and probeLive reads 400
		// as live — so without it every revival boundary would re-admit a
		// still-dry key. Same header the provider probe machinery sends.
		req.Header.Set("anthropic-version", "2023-06-01")
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return 0, "", nil, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return resp.StatusCode, resp.Header.Get("Retry-After"), b, resp.Header, err
	}
	return resp.StatusCode, resp.Header.Get("Retry-After"), b, resp.Header, nil
}

// classifyDry applies the D19 taxonomy to a raw provider response: status
// plus structured error type, never message text. dry is true exactly
// when the response should stand its entry down. The billing faces (Q4)
// — a 402 payment face, a structured billing error type, or an OpenRouter
// budget face (a 403 carrying a limit_source marker) — classify permanent:
// markDry's disable keeps them out of every polling path. The one carve-
// out is OpenRouter's in-flight-budget 402, a transient hold that carries
// Retry-After and self-clears: it rides the transient path below, never
// disables, never schedules.
func classifyDry(status int, retryAfter string, body []byte, now time.Time) (kind string, until time.Time, dry bool) {
	src := openRouterLimitSource(body)
	inFlight := status == http.StatusPaymentRequired && src == "openrouter_in_flight_budget"
	billing := status == http.StatusPaymentRequired || errorTypeIsBilling(body) ||
		(status == http.StatusForbidden && src != "")
	if billing && !inFlight {
		return DryPermanent, time.Time{}, true
	}
	if status != http.StatusTooManyRequests && !inFlight {
		return "", time.Time{}, false
	}
	if reset, found, ok := bodyReset(body, now); found {
		if ok && reset.After(now) {
			kind = DryWindow
			if reset.Sub(now) >= dryWeekThreshold {
				kind = DryWeek
			}
			return kind, reset, true
		}
		// The body carried a reset marker whose value was garbage or
		// already past: the shape says window, the value says nothing —
		// the kind's default constant.
		return DryWindow, now.Add(dryWindowDefault), true
	}
	if d, ok := retryAfterDelta(retryAfter, now); ok && d > 0 {
		return DryTransient, now.Add(d), true
	}
	return DryTransient, now.Add(dryTransientDefault), true
}

// openRouterLimitSource reads error.metadata.limit_source from an
// OpenRouter error body — the structured marker the Q4 ruling branches on
// ("openrouter_in_flight_budget" transient, the rest billing). Any body
// that is not that shape reads "" (the marker decides, never message
// text).
func openRouterLimitSource(body []byte) string {
	if len(body) == 0 {
		return ""
	}
	var doc struct {
		Error struct {
			Metadata struct {
				LimitSource string `json:"limit_source"`
			} `json:"metadata"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &doc) != nil {
		return ""
	}
	return doc.Error.Metadata.LimitSource
}

// billingTypeFragments are the structured error-type substrings that read
// as a permanent dry: a billing face the operator resolves, not a rate
// limit the pool waits out. Matched case-insensitively against the body's
// error.type field — never against message text.
var billingTypeFragments = []string{"billing", "insufficient"}

// errorTypeIsBilling reports whether the response body's structured error
// type names a billing/insufficient-quota face. A body that is not an
// error object reads false.
func errorTypeIsBilling(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	var doc struct {
		Error struct {
			Type string `json:"type"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &doc) != nil {
		return false
	}
	t := strings.ToLower(doc.Error.Type)
	for _, frag := range billingTypeFragments {
		if strings.Contains(t, frag) {
			return true
		}
	}
	return false
}

// bodyReset extracts a body-stated reset timestamp from a 429 body — the
// absolute or relative marker the window/week kinds set their boundary
// from. found is true when a reset-shaped key stood in the body (top level
// or the error object); ok is true when its value parsed to a sane time.
// The first present key in the fixed order decides, garbage included —
// garbage reads as the kind's default at the caller.
func bodyReset(body []byte, now time.Time) (until time.Time, found bool, ok bool) {
	if len(body) == 0 {
		return time.Time{}, false, false
	}
	var doc map[string]any
	if json.Unmarshal(body, &doc) != nil {
		return time.Time{}, false, false
	}
	if until, found, ok = scanReset(doc, now); found {
		return until, found, ok
	}
	if sub, isMap := doc["error"].(map[string]any); isMap {
		if until, found, ok = scanReset(sub, now); found {
			return until, found, ok
		}
		// The OpenRouter error shape states its resets one level deeper
		// (error.metadata.resets_at — the p6 evidence's budget/limit
		// faces); the scan prefers top level, then error, then metadata,
		// first present key deciding as before.
		if meta, isMap := sub["metadata"].(map[string]any); isMap {
			until, found, ok = scanReset(meta, now)
		}
	}
	return until, found, ok
}

// resetKeys are the body field names a stated reset may ride, in the
// order the scan prefers them; keys containing "after" carry
// delta-seconds, the others absolute stamps.
var resetKeys = []string{"resets_at", "reset_at", "reset", "resets", "retry_after", "retry-after", "reset_after"}

func scanReset(m map[string]any, now time.Time) (until time.Time, found bool, ok bool) {
	for _, key := range resetKeys {
		v, has := m[key]
		if !has {
			continue
		}
		t, parsed := resetValue(v, strings.Contains(key, "after"), now)
		return t, true, parsed
	}
	return time.Time{}, false, false
}

// resetValue parses one reset marker's value: JSON numbers as
// delta-seconds (after-keys, or small bare numbers) or epoch seconds /
// milliseconds (large bare numbers); strings as RFC3339, HTTP-date, or a
// numeric form of the same. A parsed value outside a day's past to a
// month's future is garbage — nothing a real reset looks like.
func resetValue(v any, relative bool, now time.Time) (time.Time, bool) {
	sane := func(t time.Time) (time.Time, bool) {
		if t.After(now.Add(-24*time.Hour)) && t.Before(now.Add(30*24*time.Hour)) {
			return t, true
		}
		return time.Time{}, false
	}
	numeric := func(n float64) (time.Time, bool) {
		// Bare numbers read by magnitude: under a billion the only sane
		// reading is delta-seconds; the epoch-seconds and epoch-millises
		// ranges sit above it (today's epochs are ~1.8e9 and ~1.8e12).
		switch {
		case relative || n < 1e9:
			return sane(now.Add(time.Duration(n) * time.Second))
		case n < 1e12:
			return sane(time.Unix(0, int64(n)*int64(time.Second)))
		default:
			return sane(time.Unix(0, int64(n)*int64(time.Millisecond)))
		}
	}
	switch val := v.(type) {
	case float64:
		return numeric(val)
	case string:
		s := strings.TrimSpace(val)
		if t, err := time.Parse(time.RFC3339, s); err == nil {
			return sane(t)
		}
		if t, err := http.ParseTime(s); err == nil {
			return sane(t)
		}
		if n, err := strconv.ParseFloat(s, 64); err == nil {
			return numeric(n)
		}
	}
	return time.Time{}, false
}

// retryAfterDelta parses the Retry-After header's delta-seconds or
// HTTP-date form; garbage reads as absent (the kind's default applies).
func retryAfterDelta(h string, now time.Time) (time.Duration, bool) {
	h = strings.TrimSpace(h)
	if h == "" {
		return 0, false
	}
	if n, err := strconv.Atoi(h); err == nil {
		return time.Duration(n) * time.Second, true
	}
	if t, err := http.ParseTime(h); err == nil {
		return t.Sub(now), true
	}
	return 0, false
}
