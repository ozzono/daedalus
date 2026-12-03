// The dashboard's Keys tab (D21): the managed key pool's operational view —
// the entry table with its identity, status, consumer, queue, and usage
// columns, the add/edit form with the D18 controls (test probe, consumed
// delete, dry re-enable, alias-collision warning), and the seats section
// (D20) with its form. Everything reads the pool in-process: the persistent
// half through the store handle, the runtime half (hold queues, probe
// journal, stopped FIFO) through the pool object — so a pool that is not
// wired degrades to the store alone, "—" in every runtime cell, and memory
// mode (no store at all) renders the not-wired face. The same file builds
// the /metrics tab's managed-keys fold with its parallel Seats section
// (D10/D20): per-entry and per-seat folds over the relay ledger, never
// merged into the worker bands.
package main

import (
	"fmt"
	"log"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ozzono/daedalus/internal/activities"
	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/metricsrelay"
)

// keyEditConfirm is the edit submit's confirm text (D18): the operator
// hears the edit's real semantics before it lands — no worker-side
// interruption, the rebalance face of a shrink, and where excess workers
// wait.
const keyEditConfirm = "Save this edit? No worker is interrupted — a tier or max-workers/max-runs shrink rebalances placements, and excess workers sleep at the throttle gate until a slot frees."

// uiKeysView is the Keys tab's polled body: the entry table, the seats
// table, and the pool's unserved stopped-FIFO in stop order (D16).
type uiKeysView struct {
	Rows  []uiKeyRow
	Stops []uiStopRow
	Seats []uiSeatRow
	// NotWired is memory mode: no store, no pool — nothing to render.
	NotWired bool
	// Degraded is the relay-down face: the store renders the entries, and
	// every runtime cell answers "—" rather than an invented zero.
	Degraded bool
	StoreErr string
	// Locked is the locked boot face (dash key): the box exists but no
	// password was given, so no credential read can succeed — the banner
	// and the unlock field are the screen. NoPassword is the unciphered
	// face: no box exists, and the set-password affordance renders.
	Locked     bool
	NoPassword bool
}

// uiKeyAuth is the Keys tab's password face, rendered outside the polled
// region (a poll may never swap editable inputs): the unlock field on a
// locked store, the set-password field plus the cipher-legacy toggle on
// an unciphered one, nothing otherwise (not wired, or unlocked with a box
// already). Err is the failed submit's re-render message.
type uiKeyAuth struct {
	Locked     bool
	NoPassword bool
	Cipher     bool
	Err        string
}

// uiKeyRow is one entry's display-ready row. Runtime faces (holds, probe)
// stay empty when degraded; the template renders the dash for them.
type uiKeyRow struct {
	Alias            string
	Wire             string
	Class            string // "dev" or "reviewer" — "" reads as dev
	Host             string
	KeyMasked        string
	Tier             int
	CapWorkers       string
	CapRuns          string
	Enabled          bool
	Status           string
	Badge            string
	Note             string
	Probe            string
	Workers          []string
	Seats            []string
	HoldCount        int
	Holding          []string
	Calls            int64
	In, Out          int64
	Cost             string
	Dryable          bool
	DryKind          string
	Expired          bool
	DeleteConfirm    string
	QuotaWindowType  string // "" = unlimited / no declared window
	QuotaUsedPercent string // "—" when unknown, else "NN%""
	QuotaReset       string // humanized reset timestamp or "—"
	QuotaNext        string // anchor-derived next refill boundary or "—" (p6)
}

// uiSeatRow is one seat's display-ready row (D20).
type uiSeatRow struct {
	Name          string
	HasSecret     bool
	BoundAlias    string
	BoundState    string
	Priority      int
	Enabled       bool
	Calls         int64
	In, Out       int64
	Cost          string
	DeleteConfirm string
}

// uiStopRow is one unserved stopped-FIFO entry, in stop order.
type uiStopRow struct {
	Wire     string
	Worker   string
	Reason   string
	Priority int
	At       string
}

// keyUsageFold is one consumer's ledger fold: calls, tokens, and the
// render-time cost of the priced models (Priced gates the cost cell — an
// unpriced consumer renders the dash, never a zero).
type keyUsageFold struct {
	Calls   int64
	In, Out int64
	priced  bool
	cost    float64
}

// cost renders the fold's cost cell: fmtUSD when any call carried a priced
// model, the dash otherwise.
func (u keyUsageFold) renderCost() string {
	if !u.priced {
		return "—"
	}
	return fmtUSD(u.cost)
}

// keysView folds the store, the ledger, and the pool's runtime faces into
// the Keys tab's body. Store failures degrade loudly (the error note); a
// missing pool degrades per cell; empty consumer and queue cells render
// explicit empty states.
func (s *uiServer) keysView() uiKeysView {
	if s.mstore == nil {
		return uiKeysView{NotWired: true}
	}
	// The locked face: every credential read refuses (the master key is
	// wrapped away in the box), so the tables have nothing to fold — the
	// banner explains and the unlock field (frag_key_auth, outside the
	// poll) is the way back in.
	if s.mstore.Locked() {
		return uiKeysView{Locked: true}
	}
	now := time.Now()
	v := uiKeysView{Degraded: s.pool == nil, NoPassword: !s.mstore.HasPassword()}
	keys, err := s.mstore.Keys()
	if err != nil {
		v.StoreErr = err.Error()
		return v
	}
	workersByAlias := map[string][]string{}
	if asg, err := s.mstore.Assignments(); err != nil {
		log.Printf("dash: read assignments for the keys view: %v", err)
	} else {
		seen := map[string]bool{} // a worker holds one row per class — listed once
		for _, a := range asg {
			if seen[a.Alias+"\x00"+a.Worker] {
				continue
			}
			seen[a.Alias+"\x00"+a.Worker] = true
			workersByAlias[a.Alias] = append(workersByAlias[a.Alias], a.Worker)
		}
	}
	seatsByAlias := map[string][]string{}
	var seatRows []metricsrelay.Seat
	if rows, err := s.mstore.Seats(); err != nil {
		log.Printf("dash: read seats for the keys view: %v", err)
	} else {
		seatRows = rows
		for _, st := range rows {
			seatsByAlias[st.BoundAlias] = append(seatsByAlias[st.BoundAlias], st.Name)
		}
	}
	// Runtime overlay: the pool's own face. Degraded, the maps stay empty
	// and every runtime cell answers the dash.
	holding := map[string][]string{}
	probe := map[string]metricsrelay.ProbeResult{}
	if s.pool != nil {
		for _, ks := range s.pool.Snapshot() {
			holding[ks.Alias] = ks.Holding
			if ks.LastProbe != nil {
				probe[ks.Alias] = *ks.LastProbe
			}
		}
		for _, st := range s.pool.Stops() {
			v.Stops = append(v.Stops, uiStopRow{
				Wire:     st.Wire,
				Worker:   st.Worker,
				Reason:   st.Reason,
				Priority: st.Priority,
				At:       relTime(st.At, now),
			})
		}
	}
	entries := s.ledgerEntries()
	prices := s.currentPrices()
	usage := foldKeyUsage(entries, prices)
	seatUsage := foldSeatUsage(entries, prices)
	for i := range keys {
		k := &keys[i]
		workers := workersByAlias[k.Alias]
		bound := seatsByAlias[k.Alias]
		status, badge := keyStatusOf(k, now)
		class := k.RoleClass
		if class != metricsrelay.ClassReviewer {
			class = metricsrelay.ClassDev
		}
		row := uiKeyRow{
			Alias:      k.Alias,
			Wire:       k.Wire,
			Class:      class,
			Host:       urlHost(k.URL),
			KeyMasked:  metricsrelay.MaskKey(k.Key),
			Tier:       k.Tier,
			CapWorkers: capCell(k.MaxWorkers, metricsrelay.EffectiveMaxWorkers(*k)),
			CapRuns:    capCell(k.MaxRuns, metricsrelay.EffectiveMaxRuns(*k)),
			Enabled:    k.Enabled,
			Status:     status,
			Badge:      badge,
			Note:       keyStatusNote(k, now),
			Workers:    workers,
			Seats:      bound,
			HoldCount:  len(holding[k.Alias]),
			Holding:    holding[k.Alias],
			Dryable:    k.DryKind != "" && !k.Expired(now),
			DryKind:    k.DryKind,
			Expired:    k.Expired(now),
			Cost:       "—", // no ledger fold yet — explicit empty, never blank
			// Quota triple (Scope 4 item 7): window, used percentage, and
			// the humanized reset — "—" in every unknown face, per the
			// degradation idiom. Beside them, the anchor-derived next
			// refill boundary (p6), "—" without a declared anchor.
			QuotaWindowType:  k.QuotaWindowType,
			QuotaUsedPercent: quotaPctCell(k.QuotaUsedPercentage),
			QuotaReset:       quotaResetCell(k.QuotaResetTimestamp, now),
			QuotaNext:        quotaNextCell(k, now),
			DeleteConfirm:    keyDeleteConfirm(k.Alias, workers, bound),
		}
		if pr, ok := probe[k.Alias]; ok {
			verdict := "refused"
			if pr.Live {
				verdict = "live"
			}
			row.Probe = fmt.Sprintf("%s · status %d · %s", verdict, pr.Status, relTime(pr.At, now))
		}
		if u, ok := usage[k.Alias]; ok {
			row.Calls, row.In, row.Out, row.Cost = u.Calls, u.In, u.Out, u.renderCost()
		}
		v.Rows = append(v.Rows, row)
	}
	for _, st := range seatRows {
		row := uiSeatRow{
			Name:          st.Name,
			HasSecret:     st.Secret != "",
			BoundAlias:    st.BoundAlias,
			Priority:      st.Priority,
			Enabled:       st.Enabled,
			Cost:          "—", // no ledger fold yet — explicit empty, never blank
			DeleteConfirm: "Delete seat " + st.Name + "? Its /seat/" + st.Name + "/… endpoint answers not-found from the next request.",
		}
		if bk, found, err := s.mstore.Key(st.BoundAlias); err != nil {
			row.BoundState = "unreadable"
		} else if !found {
			row.BoundState = "deleted"
		} else {
			row.BoundState, _ = keyStatusOf(&bk, now)
		}
		if u, ok := seatUsage[st.Name]; ok {
			row.Calls, row.In, row.Out, row.Cost = u.Calls, u.In, u.Out, u.renderCost()
		}
		v.Seats = append(v.Seats, row)
	}
	return v
}

// keyStatusOf names an entry's pool face: expired first (D23 — an expired
// entry is dry-permanent-like everywhere), then the dry kinds, then the
// pool toggle.
func keyStatusOf(k *metricsrelay.ManagedKey, now time.Time) (status, badge string) {
	switch {
	case k.Expired(now):
		return "expired", "b-fail"
	case k.DryKind == metricsrelay.DryPermanent:
		return "permanent-dry", "b-fail"
	case k.DryKind != "":
		return "dry (" + k.DryKind + ")", "b-wait"
	case !k.Enabled:
		return "disabled", "b-idle"
	default:
		return "live", "b-run"
	}
}

// keyStatusNote is the status cell's second line: dried-at plus the
// humanized expected refill, the permanent face, or the expiry wording —
// exactly the D21/D23 faces.
func keyStatusNote(k *metricsrelay.ManagedKey, now time.Time) string {
	switch {
	case k.Expired(now):
		return "expired " + k.ExpiresAt.Local().Format("2006-01-02 15:04") + " — set to the future or clear to revive"
	case k.DryKind == metricsrelay.DryPermanent:
		if !k.DrySince.IsZero() {
			return "dried " + relTime(k.DrySince, now) + " — manual re-enable only"
		}
		return "manual re-enable only"
	case k.DryKind != "":
		note := ""
		if !k.DrySince.IsZero() {
			note = "dried " + relTime(k.DrySince, now) + " · "
		}
		if now.Before(k.DryUntil) {
			return note + "refill " + humanizeIn(k.DryUntil.Sub(now))
		}
		return note + "reprobe pending"
	case k.ExpiresAt != nil:
		return "expires " + k.ExpiresAt.Local().Format("2006-01-02 15:04")
	}
	return ""
}

// humanizeIn renders a wait until a stated boundary the way the status
// cell reads: "in 12m", "in 3h", "in 5d".
func humanizeIn(d time.Duration) string {
	switch {
	case d <= 0:
		return "now"
	case d < time.Minute:
		return fmt.Sprintf("in %ds", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("in %dm", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("in %dh", int(d.Hours()))
	default:
		return fmt.Sprintf("in %dd", int(d.Hours()/24))
	}
}

// quotaPctCell renders the triple's used percentage: "—" while unknown
// (the -1 unknown face — 0 is a real, fully-unspent answer).
func quotaPctCell(pct float64) string {
	if pct < 0 {
		return "—"
	}
	return fmt.Sprintf("%.0f%%", pct)
}

// quotaResetCell renders the triple's stated reset, humanized against
// now; "—" when absent (the triple's nullable face).
func quotaResetCell(t, now time.Time) string {
	if t.IsZero() {
		return "—"
	}
	if now.Before(t) {
		return "refill " + humanizeIn(t.Sub(now))
	}
	return relTime(t, now)
}

// quotaNextCell renders the anchor-derived next refill boundary (p6, Q2):
// the boundary's local wall clock plus the wait — "—" when no anchor
// stands, or nothing derives (an anchor only parses beside a window kind;
// the row may still carry a stale pair the store would refuse today).
func quotaNextCell(k *metricsrelay.ManagedKey, now time.Time) string {
	if k.QuotaWindow == "" || k.QuotaWindowAnchor == "" {
		return "—"
	}
	b, ok := metricsrelay.NextQuotaBoundary(k.QuotaWindow, k.QuotaWindowAnchor, now)
	if !ok {
		return "—"
	}
	return "anchor " + b.Local().Format("Mon 15:04") + " · " + humanizeIn(b.Sub(now))
}

// capCell renders an effective cap: the override shown plain, the tier
// default noted when inherited (D12/D21).
func capCell(override, effective int) string {
	if override > 0 {
		return strconv.Itoa(effective)
	}
	return strconv.Itoa(effective) + " (tier default)"
}

// urlHost renders an entry's endpoint identity — host plus base path
// (BP-D): a bare host would render two distinct base-path entries
// identically.
func urlHost(raw string) string {
	if u, err := url.Parse(raw); err == nil && u.Host != "" {
		return strings.TrimSuffix(u.Host+u.Path, "/")
	}
	return raw
}

// keyDeleteConfirm is the delete button's confirm text (D18): the consumers
// named, the mid-work stop stated, the cascade declared.
func keyDeleteConfirm(alias string, workers, seats []string) string {
	var b strings.Builder
	b.WriteString("Delete key ")
	b.WriteString(alias)
	b.WriteString("?")
	if len(workers) > 0 {
		b.WriteString(" Assigned workers: ")
		b.WriteString(strings.Join(workers, ", "))
		b.WriteString(".")
	}
	if len(seats) > 0 {
		b.WriteString(" Bound seats: ")
		b.WriteString(strings.Join(seats, ", "))
		b.WriteString(".")
	}
	if len(workers) == 0 && len(seats) == 0 {
		b.WriteString(" Nothing consumes it.")
	}
	b.WriteString(" The key_assignments cascade and in-flight rounds die loud pool-config at their next request.")
	return b.String()
}

// foldKeyUsage folds the ledger per pool entry alias — managed rows stamp
// the serving entry, redirected ones included. A worker-registered
// key_alias colliding with an enrolled alias folds into the same row until
// renamed: the D10 caveat the collision warning exists for.
func foldKeyUsage(entries []metricsrelay.Entry, prices map[string]modelPrice) map[string]keyUsageFold {
	out := map[string]keyUsageFold{}
	for _, e := range entries {
		if e.Alias == "" {
			continue
		}
		u := out[e.Alias]
		u.Calls++
		u.In += inputTokensTotal(e)
		u.Out += e.OutputTokens
		if p, ok := prices[e.Model]; ok {
			u.priced = true
			u.cost += entryCost(e, p)
		}
		out[e.Alias] = u
	}
	return out
}

// foldSeatUsage folds the ledger per seat (D20): seat rows carry the
// seat:<name> pseudo-worker and the seat consumer type.
func foldSeatUsage(entries []metricsrelay.Entry, prices map[string]modelPrice) map[string]keyUsageFold {
	out := map[string]keyUsageFold{}
	for _, e := range entries {
		if e.ConsumerType != metricsrelay.ConsumerSeat {
			continue
		}
		name, ok := strings.CutPrefix(e.Worker, "seat:")
		if !ok || name == "" {
			continue
		}
		u := out[name]
		u.Calls++
		u.In += inputTokensTotal(e)
		u.Out += e.OutputTokens
		if p, ok := prices[e.Model]; ok {
			u.priced = true
			u.cost += entryCost(e, p)
		}
		out[name] = u
	}
	return out
}

// uiKeyForm is the entry add/edit form's state, carried whole through a
// failed submit so the operator's input never clears (the price-editor
// posture: a server-rendered form re-rendered with the errors inline).
// The key material itself is never carried back out — only its mask, as
// the password input's placeholder.
type uiKeyForm struct {
	Editing bool
	Alias   string
	Wire    string
	// Class is the key class select's value: "dev" (the default class)
	// or "reviewer". Stored normalized — "" reads as dev everywhere.
	Class      string
	URL        string
	KeyMasked  string
	Models     string
	Tier       int
	MaxWorkers string
	MaxRuns    string
	Expires    string
	// Quota entry surface (D1): the optional quota provider (empty = off,
	// the quota-management gate), and the declared refresh window and
	// time — rendered, submitted, and preserved across a failed submit
	// with the rest. The subscription flag is derived at save (true iff a
	// provider is picked), never a form field. QuotaWindowAnchor is the
	// declared refresh time (p6, D2): only rendered beside a window kind,
	// and the provider-stated boundary overrules it.
	QuotaFormat       string
	QuotaWindow       string
	QuotaWindowAnchor string
	// QuotaWindow2 is the second window (Q2): weekly/monthly, offered
	// only beside a 5h primary — the form drops a stale pick when the
	// primary moves off 5h. QuotaWindowAnchor2 rides the same rules as
	// QuotaWindowAnchor: weekday/day-of-month required, time optional.
	QuotaWindow2       string
	QuotaWindowAnchor2 string
	Enabled            bool
	DryKind            string
	Expired            bool
	// SubmitConfirm is the edit submit's hx-confirm text (D18) — empty on
	// a create, where no confirm is due.
	SubmitConfirm string
	Errors        map[string]string
	Err           string
	Collision     []string
}

// uiBoundKeyOption is one bound-key selector row: eligible entries, the
// seat's current binding kept visible even when it left the eligible set
// (disabled, expired, or its key deleted) so the operator sees what the
// seat rides today and why it should move.
type uiBoundKeyOption struct {
	Alias    string
	Label    string
	Selected bool
}

// uiSeatForm is the seat form's state (D20): name, optional write-only
// secret, the one bound key, priority default 1 downgradeable to 2/3, and
// the enabled toggle. The seat carries no class of its own — it rides its
// bound key's class.
type uiSeatForm struct {
	Editing    bool
	Name       string
	HasSecret  bool
	BoundAlias string
	Priority   int
	Enabled    bool
	Options    []uiBoundKeyOption
	Errors     map[string]string
	Err        string
}

// uiKeyTest is the Test button's result fragment (D18): the probe's
// verdict plus the optional models listing.
type uiKeyTest struct {
	Alias     string
	Live      bool
	Status    int
	Err       string
	Models    []string
	ModelsErr string
	At        string
}

// keysPageData is the Keys tab page's whole payload: the polled view, the
// two forms (rendered outside the polled region — a poll may never swap
// editable inputs), the password face, and the post-save flash with its
// collision banner.
type keysPageData struct {
	Chrome       uiChrome
	View         uiKeysView
	KeyForm      uiKeyForm
	SeatForm     uiSeatForm
	SeatSnippet  uiSeatSnippet
	Decision     uiDecisionRow
	DecisionForm uiDecisionForm
	Auth         uiKeyAuth
	Flash        string
	Collision    []string
}

// uiSeatSnippet is the seat's worker-config face (S4): the provider block
// a worker config needs to ride the seat — the bound key's wire as the
// provider type, the seat's endpoint shaped for that wire, and the key
// line only when the seat carries a secret. Empty Name = nothing to show
// (unknown seat, or no bound key to shape the endpoint from).
type uiSeatSnippet struct {
	Name      string
	Type      string // the bound key's wire — provider.type
	URL       string // the seat endpoint base for that wire
	HasSecret bool   // the key: line renders only then
}

// uiDecisionRow is the Decision API row's display face: the effective
// verdict_repair config — the endpoint the review activity's marker-less
// verdict repair dials (the /v1 base, systemone decision contract). These
// are the exact values a worker boot exports as
// DAEDALUS_VERDICT_REPAIR_URL/MODEL/KEY, the env repairConfigured reads;
// an empty url/model is the not-configured face.
type uiDecisionRow struct {
	URL    string // the endpoint base, "—" when unset
	Model  string // the decision model, "—" when unset
	Key    string // masked, "—" when unset — the material is never rendered
	Export string // the env names a worker boot exports, "—" when none
	Set    bool   // url and model both set — the repair layer's own on-rule
	// Managed names the row's source (D7): true — the values fold the
	// dash-managed entry (alias verdict_repair, wire decision), which
	// overrides the config's section at worker boot while the store is
	// unsealed (Sealed false); false — the config's own verdict_repair
	// section stands.
	Managed bool
	// Sealed is the store's at-rest face: a dash password is set, so
	// worker boots — which hold no dash password — open the store locked
	// and never adopt the entry; the boot-export claim above holds only
	// from a passwordless store.
	Sealed bool
}

// decisionEntry reads the dash-managed Decision API entry (D5): found
// only when the store is wired, unlocked, and holds the decision row —
// the wire decision row under the reserved alias; a legacy pool entry
// that merely borrowed the alias is not adopted. A locked store refuses
// every credential read, and the section folds the config alone (D9's
// locked face).
func (s *uiServer) decisionEntry() (metricsrelay.ManagedKey, bool) {
	if s.mstore == nil || s.mstore.Locked() {
		return metricsrelay.ManagedKey{}, false
	}
	k, found, err := s.mstore.Key(metricsrelay.DecisionAlias)
	if err != nil || !found || k.Wire != metricsrelay.WireDecision {
		return metricsrelay.ManagedKey{}, false
	}
	return k, true
}

// decisionRow folds the effective verdict_repair config into the row
// (D7): the managed entry when present, the serving config's section
// otherwise. The export list mirrors the boot export's only-explicitly-
// set rule against the same effective values, so the row cannot claim an
// export the boot skips.
func (s *uiServer) decisionRow() uiDecisionRow {
	vr := s.cfg.VerdictRepair
	row := uiDecisionRow{}
	if s.mstore != nil {
		row.Sealed = s.mstore.HasPassword()
	}
	if k, found := s.decisionEntry(); found {
		vr = config.VerdictRepairConfig{URL: k.URL, Key: k.Key}
		if len(k.Models) > 0 {
			vr.Model = k.Models[0]
		}
		row.Managed = true
	}
	row.URL = vr.URL
	row.Model = vr.Model
	row.Key = "—"
	row.Set = vr.URL != "" && vr.Model != ""
	if row.URL == "" {
		row.URL = "—"
	}
	if row.Model == "" {
		row.Model = "—"
	}
	if vr.Key != "" {
		row.Key = metricsrelay.MaskKey(vr.Key)
	}
	add := func(name string, set bool) {
		if !set {
			return
		}
		if row.Export != "" {
			row.Export += " · "
		}
		row.Export += name
	}
	add(config.VerdictRepairURLEnv, vr.URL != "")
	add(config.VerdictRepairModelEnv, vr.Model != "")
	add(config.VerdictRepairKeyEnv, vr.Key != "")
	if row.Export == "" {
		row.Export = "—"
	}
	return row
}

// uiDecisionForm is the Decision API section's inline form state (D6):
// url and model required, the key write-only optional (D10). Open is the
// render gate — the store wired and unlocked; a locked or unwired store
// renders the read-only row alone.
type uiDecisionForm struct {
	Open      bool
	Editing   bool
	URL       string
	Model     string
	HasKey    bool
	KeyMasked string
	Errors    map[string]string
	Err       string
	// Sealed is the store's at-rest face (uiDecisionRow.Sealed): it
	// qualifies the form note's boot-export claim — a password-sealed
	// store boots locked for workers, so the saved entry overrides the
	// config's section at worker boot only from a passwordless store.
	Sealed bool
}

// decisionFormFor builds the form's state from the managed entry — a
// create when no decision row is stored (a legacy pool entry under the
// alias is not adopted), an edit (url/model pre-filled, key masked in the
// placeholder) when one is.
func (s *uiServer) decisionFormFor() uiDecisionForm {
	form := uiDecisionForm{Errors: map[string]string{}}
	if s.mstore == nil || s.mstore.Locked() {
		return form
	}
	form.Open = true
	form.Sealed = s.mstore.HasPassword()
	k, found, err := s.mstore.Key(metricsrelay.DecisionAlias)
	if err != nil || !found || k.Wire != metricsrelay.WireDecision {
		return form
	}
	form.Editing = true
	form.URL = k.URL
	if len(k.Models) > 0 {
		form.Model = k.Models[0]
	}
	form.HasKey = k.Key != ""
	form.KeyMasked = metricsrelay.MaskKey(k.Key)
	return form
}

// keyAuthState folds the store's at-rest face into the password form's
// data: which field renders (unlock vs set) and none when neither applies.
func (s *uiServer) keyAuthState() uiKeyAuth {
	if s.mstore == nil {
		return uiKeyAuth{}
	}
	locked := s.mstore.Locked()
	return uiKeyAuth{Locked: locked, NoPassword: !locked && !s.mstore.HasPassword()}
}

// unlockKeys is POST /keys/unlock — the Keys tab's password face's submit.
// On a locked store it unwraps the master box (the unlock field); on an
// unciphered one it sets the password, the cipher toggle adding a re-seal
// pass over the legacy plaintext columns (SetPassword). A failure
// re-renders the password form with the error; a success redirects back —
// the refreshed screen has no password form to keep (unlocked, or boxed).
func (s *uiServer) unlockKeys(w http.ResponseWriter, req *http.Request) {
	fail := func(a uiKeyAuth) {
		if req.Header.Get("HX-Request") != "" {
			s.render(w, http.StatusOK, "frag_key_auth", a)
			return
		}
		d := s.keysPageData(req)
		d.Auth = a
		s.render(w, http.StatusOK, "page_keys", d)
	}
	if s.mstore == nil {
		// Neither face renders an error here — frag_key_auth renders
		// nothing without Locked/NoPassword, and the page's not-wired
		// card already explains — so fail empty and let the card speak.
		fail(uiKeyAuth{})
		return
	}
	if err := req.ParseForm(); err != nil {
		a := s.keyAuthState()
		a.Err = "read form: " + err.Error()
		fail(a)
		return
	}
	pw := req.FormValue("password")
	cipher := req.FormValue("cipher") != ""
	a := s.keyAuthState()
	a.Cipher = cipher
	switch {
	case a.Locked:
		if pw == "" {
			a.Err = "enter the password — the store is locked and cannot serve keys until it is unlocked."
			fail(a)
			return
		}
		if err := s.mstore.Unlock(pw); err != nil {
			a.Err = err.Error()
			fail(a)
			return
		}
		s.seeOtherKeys(w, req, "/keys?auth=unlocked")
	case a.NoPassword:
		if pw == "" {
			a.Err = "enter a password — a blank one never seals the box."
			fail(a)
			return
		}
		if err := s.mstore.SetPassword(pw, cipher); err != nil {
			a.Err = err.Error()
			fail(a)
			return
		}
		loc := "/keys?auth=set"
		if cipher {
			loc += "&cipher=1"
		}
		s.seeOtherKeys(w, req, loc)
	default:
		// Unlocked with the box already present: nothing to do.
		s.seeOtherKeys(w, req, "/keys")
	}
}

func (s *uiServer) pageKeys(w http.ResponseWriter, req *http.Request) {
	s.render(w, http.StatusOK, "page_keys", s.keysPageData(req))
}

// fragKeys is the Keys tab's polled region: the tables and the FIFO strip
// alone.
func (s *uiServer) fragKeys(w http.ResponseWriter, req *http.Request) {
	s.renderFrag(w, req, "frag_keys", s.keysView())
}

func (s *uiServer) keysPageData(req *http.Request) keysPageData {
	d := keysPageData{
		Chrome:       uiChromeFor("keys", "daedalus — keys"),
		View:         s.keysView(),
		KeyForm:      s.keyFormFor(req.URL.Query().Get("edit")),
		SeatForm:     s.seatFormFor(req.URL.Query().Get("seat")),
		Decision:     s.decisionRow(),
		DecisionForm: s.decisionFormFor(),
		Auth:         s.keyAuthState(),
	}
	switch req.URL.Query().Get("auth") {
	case "unlocked":
		d.Flash = "store unlocked — keys are readable and serve again until the daemon restarts."
	case "set":
		d.Flash = "password set — the master key is sealed under it; dash starts now prompt for it."
		if req.URL.Query().Get("cipher") != "" {
			d.Flash += " Legacy plaintext key and seat values were re-sealed."
		}
	}
	if saved := req.URL.Query().Get("saved"); saved != "" {
		d.Flash = "saved key " + saved + "."
		if req.URL.Query().Get("trimmed") != "" {
			d.Flash += " Trimmed the endpoint tail (a trailing slash included) from the url — the entry stores the provider base the composition dials."
		}
		if k, found, err := s.mstoreKey(saved); err == nil && found {
			d.Collision = s.aliasCollision(saved, k.Wire)
		}
	}
	if req.URL.Query().Get("decisionSaved") != "" {
		d.Flash = "saved the Decision API entry — worker boots now export it over the config's verdict_repair section."
		if s.mstore != nil && s.mstore.HasPassword() {
			// The override claim holds only from a passwordless store: a
			// sealed store boots locked for workers (they hold no dash
			// password), so the boot export never fires and the config's
			// section stands — say so where the claim is made.
			d.Flash += " Sealed store: workers hold no dash password, so their boots read it locked and keep the config's verdict_repair section — the entry reaches workers only while the store is unsealed."
		}
	}
	if saved := req.URL.Query().Get("seatSaved"); saved != "" {
		d.Flash = "saved seat " + saved + "."
	}
	// The seat's worker-config snippet rides both faces that name a seat:
	// the just-saved flash render and the seat detail view (?seat=, the
	// edit form's prefill param).
	name := req.URL.Query().Get("seatSaved")
	if name == "" {
		name = req.URL.Query().Get("seat")
	}
	if name != "" {
		d.SeatSnippet = s.seatSnippet(name)
	}
	// Replicate prefills the add-key form from a stored entry — the submit
	// stays the plain create path, so this only shapes the render.
	if rep := req.URL.Query().Get("replicate"); rep != "" {
		d.KeyForm = s.replicateForm(rep)
	}
	return d
}

// mstoreKey is the nil-safe store read the flash path uses.
func (s *uiServer) mstoreKey(alias string) (metricsrelay.ManagedKey, bool, error) {
	if s.mstore == nil {
		return metricsrelay.ManagedKey{}, false, nil
	}
	return s.mstore.Key(alias)
}

// aliasCollision names the workers whose registered key_alias equals the
// alias (D18) — the collision warning's source. Empty means no collision.
func (s *uiServer) aliasCollision(alias, wire string) []string {
	if s.registry == nil || alias == "" {
		return nil
	}
	var workers []string
	for _, v := range s.registry.Views() {
		if v.Aliases[wire] == alias {
			workers = append(workers, v.Worker)
		}
	}
	sort.Strings(workers)
	return workers
}

// keyFormFor builds the form state for one alias ("" = the blank create
// form). The form renders outside the polled region, so its values are
// read once per page render, never per poll.
func (s *uiServer) keyFormFor(alias string) uiKeyForm {
	form := uiKeyForm{
		Wire:    metricsrelay.WireAnthropic,
		Tier:    1,
		Enabled: true,
		Errors:  map[string]string{},
	}
	if alias == "" || s.mstore == nil {
		return form
	}
	k, found, err := s.mstore.Key(alias)
	if err != nil || !found {
		return form
	}
	form.Editing = true
	form.Alias = k.Alias
	form.Wire = k.Wire
	form.Class = k.RoleClass
	if form.Class != metricsrelay.ClassReviewer {
		form.Class = metricsrelay.ClassDev
	}
	form.URL = k.URL
	form.KeyMasked = metricsrelay.MaskKey(k.Key)
	form.Models = strings.Join(k.Models, ", ")
	form.Tier = k.Tier
	if k.MaxWorkers > 0 {
		form.MaxWorkers = strconv.Itoa(k.MaxWorkers)
	}
	if k.MaxRuns > 0 {
		form.MaxRuns = strconv.Itoa(k.MaxRuns)
	}
	if k.ExpiresAt != nil {
		form.Expires = k.ExpiresAt.Local().Format("2006-01-02T15:04")
	}
	form.QuotaFormat = k.QuotaFormat
	form.QuotaWindow = k.QuotaWindow
	form.QuotaWindowAnchor = k.QuotaWindowAnchor
	form.QuotaWindow2 = k.QuotaWindow2
	form.QuotaWindowAnchor2 = k.QuotaWindowAnchor2
	form.Enabled = k.Enabled
	form.DryKind = k.DryKind
	form.Expired = k.Expired(time.Now())
	form.SubmitConfirm = keyEditConfirm
	// The disable half of the D20 micro-gap ⑤: the same confirm names the
	// seats a disabled (or deleted) key leaves to the redirect.
	if seats, err := s.mstore.SeatsBoundTo(k.Alias); err == nil && len(seats) > 0 {
		form.SubmitConfirm += " Bound seats " + strings.Join(seats, ", ") + " ride the pool's redirect while the key is out."
	}
	form.Collision = s.aliasCollision(k.Alias, k.Wire)
	return form
}

// replicateForm prefills the add-key form from a stored entry — everything
// except the alias and the key material (the maintainer's replicate): the
// submit stays the plain create path, so the edit confirm, the dry state,
// and the collision banner stay behind. An unknown alias yields the blank
// create form.
func (s *uiServer) replicateForm(alias string) uiKeyForm {
	form := s.keyFormFor(alias)
	form.Editing = false
	form.Alias = ""
	form.KeyMasked = ""
	form.DryKind = ""
	form.Expired = false
	form.SubmitConfirm = ""
	form.Collision = nil
	return form
}

// seatFormFor builds the seat form's state for one name ("" = the blank
// create form, priority 1 preselected).
func (s *uiServer) seatFormFor(name string) uiSeatForm {
	form := uiSeatForm{
		Priority: 1,
		Enabled:  true,
		Errors:   map[string]string{},
		Options:  s.seatOptions(""),
	}
	if name == "" || s.mstore == nil {
		return form
	}
	st, found, err := s.mstore.Seat(name)
	if err != nil || !found {
		return form
	}
	form.Editing = true
	form.Name = st.Name
	form.HasSecret = st.Secret != ""
	form.BoundAlias = st.BoundAlias
	form.Priority = st.Priority
	form.Enabled = st.Enabled
	form.Options = s.seatOptions(st.BoundAlias)
	return form
}

// seatSnippet builds the seat's worker-config face: the bound key's wire
// picks the provider type and the endpoint shape — an openai-wire agent
// appends /chat/completions, so its base ends in /v1; claude (anthropic
// wire) appends /v1/messages, so its base ends at the wire segment. The
// relay_port is the daemon's own listener. A seat with no bound key (or
// naming a deleted one) has nothing to show — the endpoint cannot serve.
func (s *uiServer) seatSnippet(name string) uiSeatSnippet {
	if name == "" || s.mstore == nil {
		return uiSeatSnippet{}
	}
	st, found, err := s.mstore.Seat(name)
	if err != nil || !found || st.BoundAlias == "" {
		return uiSeatSnippet{}
	}
	k, kfound, err := s.mstore.Key(st.BoundAlias)
	if err != nil || !kfound {
		return uiSeatSnippet{}
	}
	endpoint := fmt.Sprintf("http://127.0.0.1:%d/seat/%s/%s", s.cfg.Metrics.RelayPort, st.Name, k.Wire)
	if k.Wire == metricsrelay.WireOpenAI {
		endpoint += "/v1"
	}
	return uiSeatSnippet{Name: st.Name, Type: k.Wire, URL: endpoint, HasSecret: st.Secret != ""}
}

// seatOptions lists the bound-key selector's rows: enabled, non-expired
// entries (a seat has no class of its own — its bound key's class is the
// resolution class, so any live key binds), plus the seat's current
// binding kept visible when it no longer qualifies — labeled with why.
func (s *uiServer) seatOptions(current string) []uiBoundKeyOption {
	if s.mstore == nil {
		return nil
	}
	keys, err := s.mstore.Keys()
	if err != nil {
		return nil
	}
	now := time.Now()
	opts := make([]uiBoundKeyOption, 0, len(keys))
	haveCurrent := false
	for i := range keys {
		k := &keys[i]
		if k.Alias == current {
			haveCurrent = true
		}
		eligible := k.Enabled && !k.Expired(now)
		if !eligible && k.Alias != current {
			continue // the re-bind block: not offered for a new binding
		}
		label := k.Alias + " · " + k.Wire
		if !eligible {
			switch {
			case k.Expired(now):
				label += " · expired — current binding"
			default:
				label += " · disabled — current binding"
			}
		}
		opts = append(opts, uiBoundKeyOption{Alias: k.Alias, Label: label, Selected: k.Alias == current})
	}
	if current != "" && !haveCurrent {
		// The binding names a deleted key: kept visible so the operator
		// sees the seat is riding a ghost and picks a live key.
		opts = append(opts, uiBoundKeyOption{Alias: current, Label: current + " · deleted — pick another key", Selected: true})
	}
	sort.Slice(opts, func(i, j int) bool { return opts[i].Label < opts[j].Label })
	return opts
}

// saveKey upserts the submitted entry (create, or an edit that preserves
// the enrollment age, the live dry state, and the last-used stamp — the
// dry re-enable is the dry state's only writer). The key field is
// write-only: blank on an edit keeps the stored material, and the
// submitted material never rides the re-rendered form. The expiry field
// is the D23 revival: clearing or future-dating returns an expired entry
// to the pool with no probe and no re-enable — the store write is the
// whole mechanism, eligibility reads the row fresh.
func (s *uiServer) saveKey(w http.ResponseWriter, req *http.Request) {
	// The Decision API entry rides the same route (D11): a submission
	// whose kind field says "decision" is the decision form's, dispatched
	// before the pool-key path reads anything.
	if req.FormValue("kind") == "decision" {
		s.saveDecision(w, req)
		return
	}
	fail := func(form uiKeyForm) {
		if req.Header.Get("HX-Request") != "" {
			s.render(w, http.StatusOK, "frag_key_form", form)
			return
		}
		// The page path rides keysPageData so the seat form keeps its
		// preselected priority and its bound-key options; only the key
		// form is the failed submit's re-render.
		d := s.keysPageData(req)
		d.KeyForm = form
		s.render(w, http.StatusOK, "page_keys", d)
	}
	if s.mstore == nil {
		form := uiKeyForm{Errors: map[string]string{}}
		form.Err = "the managed pool is not wired — the keys screen needs the sqlite metrics store"
		fail(form)
		return
	}
	if err := req.ParseForm(); err != nil {
		form := uiKeyForm{Errors: map[string]string{}}
		form.Err = "read form: " + err.Error()
		fail(form)
		return
	}
	alias := strings.TrimSpace(req.FormValue("alias"))
	stored, found, err := s.mstore.Key(alias)
	if err != nil || !found {
		stored, found = metricsrelay.ManagedKey{}, false
	}
	form := uiKeyForm{
		Editing:            found,
		Alias:              alias,
		Wire:               req.FormValue("wire"),
		Class:              strings.TrimSpace(req.FormValue("class")),
		URL:                strings.TrimSpace(req.FormValue("url")),
		Models:             req.FormValue("models"),
		MaxWorkers:         strings.TrimSpace(req.FormValue("max_workers")),
		MaxRuns:            strings.TrimSpace(req.FormValue("max_runs")),
		Expires:            strings.TrimSpace(req.FormValue("expires")),
		QuotaFormat:        strings.TrimSpace(req.FormValue("quota_format")),
		QuotaWindow:        strings.TrimSpace(req.FormValue("quota_window")),
		QuotaWindowAnchor:  strings.TrimSpace(req.FormValue("quota_window_anchor")),
		QuotaWindow2:       strings.TrimSpace(req.FormValue("quota_window_2")),
		QuotaWindowAnchor2: strings.TrimSpace(req.FormValue("quota_window_anchor_2")),
		Enabled:            req.FormValue("enabled") != "",
		Errors:             map[string]string{},
	}
	if found {
		form.KeyMasked = metricsrelay.MaskKey(stored.Key)
		form.DryKind = stored.DryKind
		form.Expired = stored.Expired(time.Now())
		form.SubmitConfirm = keyEditConfirm
	}
	if t, err := strconv.Atoi(strings.TrimSpace(req.FormValue("tier"))); err == nil {
		form.Tier = t // the re-render keeps the operator's pick
	}
	k, errs := keyFromForm(form, req.FormValue("key"), req.FormValue("tier"), stored, found)
	form.Errors = errs
	if len(errs) > 0 {
		fail(form)
		return
	}
	if err := s.mstore.PutKey(k); err != nil {
		form.Err = err.Error()
		fail(form)
		return
	}
	// QA1 (stamped A): a save that newly picks a quota provider fires the
	// initial quota check; an unchanged pick fires nothing. The check
	// persists only the quota triple (SetKeyQuotaState), so it cannot
	// revert dry state — and on a create the seeded unknown percentage
	// keeps the "—" until a check states a real value. A failed initial
	// check is a refresh miss the next trigger retries — logged, never a
	// failed save.
	if s.pool != nil && k.QuotaFormat != "" && stored.QuotaFormat == "" {
		if err := s.pool.QuotaCheck(&k); err != nil {
			log.Printf("dash: initial quota check %s: %v", k.Alias, err)
		}
	}
	s.golensSyncLayout()
	// BP-D: PutKey stores the url normalized (trailing slash, the wire's
	// endpoint tail trimmed) — a stored value that differs from the typed
	// one never passes silently.
	loc := "/keys?saved=" + url.QueryEscape(k.Alias)
	if k.URL != form.URL {
		loc += "&trimmed=1"
	}
	s.seeOtherKeys(w, req, loc)
}

// saveDecision upserts the Decision API entry (D6/D11): the POST /keys
// submission whose kind field says "decision", stored as the single
// verdict_repair row (wire decision) beside the pool keys — the same
// store, the same seal, the same unlock gate (D5/D9). Url and model are
// required (the repair layer's own on-rule, D10); the key is write-only
// optional — blank on an edit keeps the stored material. A legacy pool
// row holding the reserved alias is not adopted (the create face renders)
// and a save over it refuses — the row leaves only through the pool's own
// removal (D18 confirm, assignment cascade, seat notice). A save lands
// back on /keys with the decision flash; a failure re-renders the form
// (the fragment on an HX submit, the page otherwise).
func (s *uiServer) saveDecision(w http.ResponseWriter, req *http.Request) {
	sealed := s.mstore != nil && s.mstore.HasPassword()
	fail := func(form uiDecisionForm) {
		form.Sealed = sealed
		if req.Header.Get("HX-Request") != "" {
			s.render(w, http.StatusOK, "frag_decision_form", form)
			return
		}
		d := s.keysPageData(req)
		d.DecisionForm = form
		s.render(w, http.StatusOK, "page_keys", d)
	}
	if s.mstore == nil {
		fail(uiDecisionForm{Errors: map[string]string{}, Err: "the managed pool is not wired — the keys screen needs the sqlite metrics store"})
		return
	}
	if s.mstore.Locked() {
		fail(uiDecisionForm{Errors: map[string]string{}, Err: "the key store is locked — unlock it on the Keys screen to edit the Decision API entry"})
		return
	}
	if err := req.ParseForm(); err != nil {
		fail(uiDecisionForm{Errors: map[string]string{}, Err: "read form: " + err.Error()})
		return
	}
	urlStr := strings.TrimSpace(req.FormValue("url"))
	model := strings.TrimSpace(req.FormValue("model"))
	keyMaterial := req.FormValue("key")
	form := uiDecisionForm{Open: true, URL: urlStr, Model: model, Errors: map[string]string{}}
	stored, found, err := s.mstore.Key(metricsrelay.DecisionAlias)
	legacy := err == nil && found && stored.Wire != metricsrelay.WireDecision
	if err != nil || !found || stored.Wire != metricsrelay.WireDecision {
		stored, found = metricsrelay.ManagedKey{}, false
	}
	if found {
		form.Editing = true
		form.HasKey = stored.Key != ""
		form.KeyMasked = metricsrelay.MaskKey(stored.Key)
	}
	if urlStr == "" {
		form.Errors["url"] = "a url is required — the repair layer dials nothing without it."
	} else if u, err := url.Parse(urlStr); err != nil || u.Scheme == "" || u.Host == "" {
		form.Errors["url"] = "the url needs a scheme and a host."
	}
	if model == "" {
		form.Errors["model"] = "a model is required — the repair layer names no decision model without it."
	}
	if len(form.Errors) > 0 {
		fail(form)
		return
	}
	if legacy {
		form.Err = "the alias verdict_repair is held by a legacy pool key — remove it through the pool's own remove (its confirm included) before the Decision API entry can save"
		fail(form)
		return
	}
	k := metricsrelay.ManagedKey{
		Alias:     metricsrelay.DecisionAlias,
		Wire:      metricsrelay.WireDecision,
		URL:       urlStr,
		Models:    []string{model},
		Tier:      1,
		Enabled:   true,
		UpdatedAt: time.Now(),
	}
	// Write-only key: re-submitted only on change — blank on an edit keeps
	// the stored material; a create may leave it unset (the key is
	// optional, D10).
	if keyMaterial != "" {
		k.Key = keyMaterial
	} else if found {
		k.Key = stored.Key
	}
	if err := s.mstore.PutKey(k); err != nil {
		form.Err = err.Error()
		fail(form)
		return
	}
	s.seeOtherKeys(w, req, "/keys?decisionSaved=1")
}

// uiDecisionProbe is the Decision API form's Probe verdict fragment.
type uiDecisionProbe struct {
	Live   bool
	Status int
	Err    string
	At     string
}

// decisionProbe is POST /keys/decision/probe — the form's Probe button
// (D10): one live classify call against the entered url, model, and key,
// verification before save. Nothing persists and nothing is read back
// from the store — the entered values are the whole probe.
func (s *uiServer) decisionProbe(w http.ResponseWriter, req *http.Request) {
	fail := func(msg string) {
		s.render(w, http.StatusOK, "frag_decision_probe", uiDecisionProbe{Err: msg, At: time.Now().Format("15:04:05")})
	}
	if err := req.ParseForm(); err != nil {
		fail("read form: " + err.Error())
		return
	}
	p := activities.ProbeDecisionEndpoint(req.Context(),
		strings.TrimSpace(req.FormValue("url")),
		strings.TrimSpace(req.FormValue("model")),
		req.FormValue("key"))
	s.render(w, http.StatusOK, "frag_decision_probe", uiDecisionProbe{
		Live:   p.Live,
		Status: p.Status,
		Err:    p.Err,
		At:     time.Now().Format("15:04:05"),
	})
}

// keyFromForm validates the submitted fields — the inline-error set — and
// builds the entry. found selects the edit semantics: a blank key keeps
// the stored material; the enrollment age rides the store's conflict
// clause, and the live dry state and the last-used stamp are carried from
// the stored row (PutKey takes those columns from the written struct, so
// a fresh struct would wipe them — reviving a dry entry and dropping the
// pool's LRU stamp; the dry re-enable is the dry state's only writer);
// the pool toggle and the expiry take the form's values.
func keyFromForm(form uiKeyForm, keyMaterial, tierStr string, stored metricsrelay.ManagedKey, found bool) (metricsrelay.ManagedKey, map[string]string) {
	errs := map[string]string{}
	k := metricsrelay.ManagedKey{
		Alias: form.Alias,
		Wire:  form.Wire,
		// BP-D: the paste stores trimmed, and the save flash says so —
		// normalize here so k.URL differs from the typed one exactly when
		// a tail was trimmed (PutKey's own trim is idempotent on this).
		URL:       metricsrelay.NormalizeEntryURL(form.Wire, form.URL),
		Models:    splitModels(form.Models),
		UpdatedAt: time.Now(),
	}
	if k.Alias == "" {
		errs["alias"] = "an alias is required."
	} else if k.Alias == metricsrelay.DecisionAlias && k.Wire == metricsrelay.WireDecision {
		// Wire-based (D12): only the decision kind is reserved — a legacy
		// pool entry that merely borrowed the alias keeps its pool form.
		errs["alias"] = "verdict_repair is the Decision API entry's reserved alias — edit that entry in its Decision API section."
	} else if k.Alias == metricsrelay.DecisionAlias && !found {
		// A fresh pool create under the reserved alias refuses too (D12):
		// only a stored pool row that borrowed the alias keeps editing.
		errs["alias"] = "verdict_repair is the Decision API entry's reserved alias — pool keys may not take it."
	} else if strings.ContainsAny(k.Alias, "/\x00") {
		errs["alias"] = "the alias may not contain '/'."
	}
	switch k.Wire {
	case metricsrelay.WireAnthropic, metricsrelay.WireOpenAI:
	default:
		errs["wire"] = "pick a wire."
	}
	// The class select: dev (the default class) or reviewer. The decision
	// wire is the Decision API entry's alone and cannot take the reviewer
	// class — the store refuses it, and the form names it here.
	switch form.Class {
	case "", metricsrelay.ClassDev:
		k.RoleClass = metricsrelay.ClassDev
	case metricsrelay.ClassReviewer:
		k.RoleClass = metricsrelay.ClassReviewer
		if k.Wire == metricsrelay.WireDecision {
			errs["class"] = "the Decision API entry (wire decision) cannot take the reviewer class."
		}
	default:
		errs["class"] = "the class is dev or reviewer."
	}
	// The url's loud gate is the store's: a base path composes (BP-A), a
	// query/fragment rides nowhere — PutKey refuses those, and the save
	// renders its refusal as the form error.
	if u, err := url.Parse(k.URL); err != nil || u.Scheme == "" || u.Host == "" {
		errs["url"] = "the upstream url needs a scheme and a host."
	}
	// Write-only key: re-submitted only on change — blank on an edit keeps
	// the stored material; a create needs it.
	if keyMaterial != "" {
		k.Key = keyMaterial
	} else if found {
		k.Key = stored.Key
	} else {
		errs["key"] = "paste the key material — it is stored once and never rendered back."
	}
	tier, err := strconv.Atoi(strings.TrimSpace(tierStr))
	if err != nil || tier < 1 || tier > 3 {
		errs["tier"] = "the tier is 1, 2, or 3."
	} else {
		k.Tier = tier
	}
	if mw, err := parseOptInt(form.MaxWorkers); err != nil {
		errs["max_workers"] = "max workers is a whole number, empty for the tier default."
	} else {
		k.MaxWorkers = mw
	}
	if mr, err := parseOptInt(form.MaxRuns); err != nil {
		errs["max_runs"] = "max runs is a whole number, empty for the tier default."
	} else {
		k.MaxRuns = mr
	}
	// The optional expiry: empty clears it (itself the D23 revival — the
	// eligibility checks read the row fresh, so the next request finds the
	// entry back in the pool, no probe, no re-enable).
	if form.Expires != "" {
		exp, err := parseExpiry(form.Expires)
		if err != nil {
			errs["expires"] = "the expiry is a date or date-time."
		} else {
			k.ExpiresAt = exp
		}
	}
	// The quota entry fields (D1): the provider enum's unknown member is
	// a loud form error, never a silent skip; the window enum likewise.
	// Subscription is derived at save — true iff a provider is picked —
	// so an unknown provider can never silently turn management on.
	switch form.QuotaFormat {
	case "", metricsrelay.QuotaFormatPlanQuota, metricsrelay.QuotaFormatOpenRouterKey,
		metricsrelay.QuotaFormatClaude, metricsrelay.QuotaFormatOpenAI:
	default:
		errs["quota_format"] = "the quota provider is plan-quota, openrouter-key, claude, openai, or empty for off."
	}
	switch form.QuotaWindow {
	case "", "5h", "weekly", "24h", "monthly":
	default:
		errs["quota_window"] = "the quota window is 5h, weekly, 24h, or monthly — empty for none."
	}
	// The refresh time (p6, Q1/Q2, D2): captured only beside a window
	// kind, read server-local — HH:MM for the 5h/24h shapes, day@HH:MM
	// for weekly, day-of-month@HH:MM for monthly. The derivation is the
	// validation: the same helper the engine schedules through must parse
	// it, or the form errors loud. The provider's own stated boundary
	// overrules it (D2).
	if form.QuotaWindowAnchor != "" {
		if form.QuotaWindow == "" {
			errs["quota_window_anchor"] = "the refresh time rides a window kind — pick 5h, weekly, 24h, or monthly first."
		} else if _, ok := metricsrelay.NextQuotaBoundary(form.QuotaWindow, form.QuotaWindowAnchor, time.Now()); !ok {
			errs["quota_window_anchor"] = "the refresh time is HH:MM — a weekly anchor needs its weekday (or 1-7, Sunday=1), a monthly anchor its day-of-month; the time is optional and defaults to 12:00 server-local."
		}
	}
	// The second window (Q2): offered beside a 5h primary only, so a
	// primary that moved off 5h drops the stale pick rather than storing
	// a second window the form no longer shows. Its anchor rides the
	// same rules as the primary's — the day required, the time optional
	// (the store persists the 12:00 default when omitted).
	if form.QuotaWindow != "5h" {
		form.QuotaWindow2, form.QuotaWindowAnchor2 = "", ""
	}
	switch form.QuotaWindow2 {
	case "", "weekly", "monthly":
	default:
		errs["quota_window_2"] = "the second window is weekly or monthly — empty for none."
	}
	if form.QuotaWindowAnchor2 != "" {
		if form.QuotaWindow2 == "" {
			errs["quota_window_anchor_2"] = "the second refresh time rides a second window — pick weekly or monthly first."
		} else if _, ok := metricsrelay.NextQuotaBoundary(form.QuotaWindow2, form.QuotaWindowAnchor2, time.Now()); !ok {
			errs["quota_window_anchor_2"] = "the second refresh time is day@HH:MM — a weekday for weekly, a day-of-month for monthly; the time is optional and defaults to 12:00 server-local."
		}
	}
	if found {
		k.DryKind, k.DryUntil, k.DrySince = stored.DryKind, stored.DryUntil, stored.DrySince
		k.LastUsed = stored.LastUsed
		// The observed quota triple rides the stored row (PutKey writes
		// the whole row): an edit must not wipe checks' and header
		// observation's values with zero faces.
		k.QuotaWindowType, k.QuotaUsedPercentage, k.QuotaResetTimestamp = stored.QuotaWindowType, stored.QuotaUsedPercentage, stored.QuotaResetTimestamp
	} else {
		// A create seeds the triple's unknown face: the zero percentage
		// would persist as a real, fully-unspent 0% — absent fields are
		// never guessed (UQ7), the dash degrades to "—" until a check or
		// header observation states a real value.
		k.QuotaUsedPercentage = -1
	}
	k.QuotaFormat = form.QuotaFormat
	k.Subscription = form.QuotaFormat != "" // derived state (D1)
	k.QuotaWindow = form.QuotaWindow
	k.QuotaWindowAnchor = form.QuotaWindowAnchor
	k.QuotaWindow2 = form.QuotaWindow2
	k.QuotaWindowAnchor2 = form.QuotaWindowAnchor2
	k.Enabled = form.Enabled
	return k, errs
}

// parseOptInt reads an optional non-negative integer: empty is 0 (the
// tier default), anything unparsable or negative errors.
func parseOptInt(s string) (int, error) {
	if s == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%q is not a whole number", s)
	}
	return n, nil
}

// parseExpiry reads the expiry input: datetime-local's minute form, its
// seconds form, or a bare date (midnight local).
func parseExpiry(s string) (*time.Time, error) {
	for _, layout := range []string{"2006-01-02T15:04", "2006-01-02T15:04:05", "2006-01-02"} {
		if t, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			return &t, nil
		}
	}
	return nil, fmt.Errorf("%q is not a date", s)
}

// deleteKey performs the confirmed delete (D18): the assignments cascade
// — the rounds riding them die loud pool-config at their next request —
// and the bound seats, named by the confirm, ride the pool's redirect
// from their next request on. The confirm is the gate; the handler
// executes what it named.
func (s *uiServer) deleteKey(w http.ResponseWriter, req *http.Request) {
	alias := req.PathValue("alias")
	flash := func(msg string) {
		s.render(w, http.StatusOK, "frag_flash", msg)
	}
	if s.mstore == nil {
		flash("the managed pool is not wired")
		return
	}
	k, found, err := s.mstore.Key(alias)
	if err != nil {
		flash("read key: " + err.Error())
		return
	}
	if !found {
		flash("no such key " + alias)
		return
	}
	// The Decision API row (wire decision) is not pool-operable (D12): its
	// section above owns it — the pool's controls refuse. A legacy pool
	// entry that merely borrowed the alias keeps working.
	if found && k.Wire == metricsrelay.WireDecision {
		flash("verdict_repair is the Decision API entry — not a pool key; its section above owns the row")
		return
	}
	var workers []string
	if asg, err := s.mstore.Assignments(); err != nil {
		flash("read assignments: " + err.Error())
		return
	} else {
		seen := map[string]bool{} // a worker holds one row per class — listed once
		for _, a := range asg {
			if a.Alias == alias && !seen[a.Worker] {
				seen[a.Worker] = true
				workers = append(workers, a.Worker)
			}
		}
	}
	seats, err := s.mstore.SeatsBoundTo(alias)
	if err != nil {
		flash("read seat bindings: " + err.Error())
		return
	}
	if err := s.mstore.DeleteAliasAssignments(alias); err != nil {
		flash("cascade assignments: " + err.Error())
		return
	}
	if err := s.mstore.DeleteKey(alias); err != nil {
		flash("delete key: " + err.Error())
		return
	}
	s.golensSyncLayout()
	msg := "deleted " + alias + " — key_assignments cascaded; in-flight rounds die loud pool-config at their next request."
	if len(workers) > 0 {
		msg += " Formerly assigned: " + strings.Join(workers, ", ") + "."
	}
	if len(seats) > 0 {
		msg += " Seats " + strings.Join(seats, ", ") + " ride the pool's redirect from their next request."
	}
	flash(msg)
}

// testKey runs the probe machinery on demand (D18): key acceptance, url
// reachability, wire match, and the optional models listing. Diagnostic
// only — the standing dry state is the reprobe loop's to write.
func (s *uiServer) testKey(w http.ResponseWriter, req *http.Request) {
	alias := req.PathValue("alias")
	// The Decision API row (wire decision) is not pool-operable (D12) —
	// the pool's probe dials chat/messages paths a decision endpoint
	// never speaks; its section's Probe button is the way. A legacy pool
	// entry that merely borrowed the alias keeps probing.
	if s.mstore != nil {
		if k, found, err := s.mstore.Key(alias); err == nil && found && k.Wire == metricsrelay.WireDecision {
			s.render(w, http.StatusOK, "frag_key_test", uiKeyTest{Alias: alias, Err: "the Decision API entry is not a pool key — probe it with its section's Probe button"})
			return
		}
	}
	if s.pool == nil {
		s.render(w, http.StatusOK, "frag_key_test", uiKeyTest{Alias: alias, Err: "the managed pool is not wired"})
		return
	}
	rep, err := s.pool.ProbeKey(alias)
	out := uiKeyTest{
		Alias:     alias,
		Live:      rep.Live,
		Status:    rep.Status,
		Err:       rep.Err,
		Models:    rep.Models,
		ModelsErr: rep.ModelsErr,
		At:        rep.At.Format("15:04:05"),
	}
	if err != nil {
		out.Err = err.Error()
	}
	s.render(w, http.StatusOK, "frag_key_test", out)
}

// checkKeyForm is POST /keys/check — the create face's Check button
// (CK-A…CK-E): the pasted field values are verified before anything is
// saved. The ad-hoc check persists nothing (CK-D); the verdict renders
// inline in the form's action row. A malformed field answers the loud
// form-error face — the same gates keyFromForm applies, here to values no
// store row backs (an empty key material included: no client gating, the
// server speaks).
func (s *uiServer) checkKeyForm(w http.ResponseWriter, req *http.Request) {
	fail := func(msg string) {
		s.render(w, http.StatusOK, "frag_key_check", uiKeyCheck{Err: msg, At: time.Now().Format("15:04:05")})
	}
	if s.pool == nil {
		fail("the managed pool is not wired")
		return
	}
	if err := req.ParseForm(); err != nil {
		fail("read form: " + err.Error())
		return
	}
	k := metricsrelay.ManagedKey{
		Alias: "form-check", // never stored — names the entry in the check's error faces alone
		Wire:  req.FormValue("wire"),
		// BP-B: the check certifies the exact path serving dials — the
		// paste stores normalized (BP-D), so the check dials the same
		// normalized base, never the raw paste with its endpoint tail.
		URL:               metricsrelay.NormalizeEntryURL(req.FormValue("wire"), strings.TrimSpace(req.FormValue("url"))),
		Key:               req.FormValue("key"),
		Models:            splitModels(req.FormValue("models")),
		QuotaFormat:       strings.TrimSpace(req.FormValue("quota_format")),
		QuotaWindow:       strings.TrimSpace(req.FormValue("quota_window")),
		QuotaWindowAnchor: strings.TrimSpace(req.FormValue("quota_window_anchor")),
	}
	switch k.Wire {
	case metricsrelay.WireAnthropic, metricsrelay.WireOpenAI:
	default:
		fail("pick a wire.")
		return
	}
	if u, err := url.Parse(k.URL); err != nil || u.Scheme == "" || u.Host == "" {
		fail("the upstream url needs a scheme and a host.")
		return
	}
	if k.Key == "" {
		fail("paste the key material to check.")
		return
	}
	// The provider enum's unknown member is a loud form error, never a
	// silently invented quota face: an unvalidated member would reach
	// CheckAdHoc outside every format case and render a struct-zero 0%
	// beside the verdict.
	switch k.QuotaFormat {
	case "", metricsrelay.QuotaFormatPlanQuota, metricsrelay.QuotaFormatOpenRouterKey,
		metricsrelay.QuotaFormatClaude, metricsrelay.QuotaFormatOpenAI:
	default:
		fail("the quota provider is plan-quota, openrouter-key, claude, openai, or empty for off.")
		return
	}
	skipLive := req.FormValue("skip_live") == "1"
	out := s.pool.CheckAdHoc(&k, skipLive)
	face := uiKeyCheck{
		Live:   out.Live,
		Status: out.Status,
		// CK-E: the green quota-refresh face is the skip_live path's
		// alone — a live leg that ran and came back refused answers the
		// red face, quota riding beside it through the Quota face below.
		QuotaRan: out.QuotaRan && skipLive,
		Skipped:  skipLive && !out.QuotaRan,
		At:       time.Now().Format("15:04:05"),
	}
	switch {
	case out.QuotaErr != "":
		face.Err = "quota read failed — " + out.QuotaErr
	case out.Err != "":
		face.Err = "check failed — " + out.Err
	}
	// The quota face rides beside the verdict when a provider read ran
	// (the endpoint formats) or the key answered live (the reactive
	// formats' probe IS the read) — never on the skipped or refused-only
	// faces, where it would render a row of dashes.
	if out.QuotaRan || out.Live {
		face.Quota = quotaFaceText(k.QuotaWindowType, k.QuotaUsedPercentage, k.QuotaResetTimestamp)
	}
	s.render(w, http.StatusOK, "frag_key_check", face)
}

// checkKeyRow is POST /keys/{alias}/check — the row's Check Now button
// (CK-G), joined to the per-row action family: the stored entry's quota
// check through the standing QuotaCheck — persistence intended, the
// triple and recheck schedule refresh exactly the QA1 save-time posture —
// with the refreshed triple flashed into #keys-flash. The flash renders
// the check-only marked variant (frag_flash_check) so the page's
// round-anchored fade retires it after 2 refresh rounds; the action
// family's other flashes (delete, re-enable, seat delete) stay unmarked.
// Not-wired, unknown-alias, and expired reuse the row family's loud
// answers — an expired entry runs no provider traffic (D23, the same
// edit-only rule ProbeKey refuses on).
func (s *uiServer) checkKeyRow(w http.ResponseWriter, req *http.Request) {
	alias := req.PathValue("alias")
	flash := func(msg string) {
		s.render(w, http.StatusOK, "frag_flash_check", msg)
	}
	if s.pool == nil || s.mstore == nil {
		flash("the managed pool is not wired")
		return
	}
	k, found, err := s.mstore.Key(alias)
	if err != nil {
		flash("read key: " + err.Error())
		return
	}
	if !found {
		flash("no such key " + alias)
		return
	}
	// The Decision API row (wire decision) is not pool-operable (D12) —
	// its section above owns it; a legacy pool entry that merely borrowed
	// the alias keeps its checks.
	if k.Wire == metricsrelay.WireDecision {
		flash("verdict_repair is the Decision API entry — not a pool key; its section above owns the row")
		return
	}
	if k.Expired(time.Now()) {
		flash("key " + alias + " is expired — revival is the expiry edit, not a check")
		return
	}
	if k.QuotaFormat == "" {
		flash("no quota provider declared for " + alias + " — pick one on the entry to enable checks")
		return
	}
	if err := s.pool.QuotaCheck(&k); err != nil {
		flash("quota check " + alias + " failed — " + err.Error())
		return
	}
	msg := "quota checked " + alias
	if face := quotaFaceText(k.QuotaWindowType, k.QuotaUsedPercentage, k.QuotaResetTimestamp); face != "" {
		msg += " — " + face
	}
	flash(msg)
}

// quotaFaceText renders the quota triple's plain text face — used
// percentage and humanized reset, the "—" unknown idiom throughout, the
// window type prefixed when one stands. A triple with nothing stated
// renders "" — the callers' guards drop it, never a row of dashes beside
// a verdict. The inline check verdict's and the Check Now flash's shared
// formatter.
func quotaFaceText(windowType string, usedPct float64, reset time.Time) string {
	if windowType == "" && usedPct < 0 && reset.IsZero() {
		return ""
	}
	face := quotaPctCell(usedPct) + " · " + quotaResetCell(reset, time.Now())
	if windowType != "" {
		face = windowType + " · " + face
	}
	return face
}

// uiKeyCheck is the create-form Check button's inline verdict fragment
// (CK-E): compact text in the form's action row, never a card. The
// fragment carries data-live on the 2xx live face alone — the page's
// once-only fingerprint keys off it (CK-C), so a refused or skipped
// answer never arms the skip.
type uiKeyCheck struct {
	Err      string // the loud refusal face: not wired, form error, transport, or quota-leg failure
	Live     bool
	Status   int
	Skipped  bool   // the once-only rule's unchanged-fields face
	QuotaRan bool   // the green quota-refresh face — the skip_live path's alone (a refused live leg answers red, quota riding beside)
	Quota    string // the quota triple's plain text, "" when none
	At       string
}

// reenableKey is the dry re-enable (D18/D23): clears the dry state and
// enables — inert for an expired entry, whose revival is the expiry edit
// alone.
func (s *uiServer) reenableKey(w http.ResponseWriter, req *http.Request) {
	alias := req.PathValue("alias")
	flash := func(msg string) {
		s.render(w, http.StatusOK, "frag_flash", msg)
	}
	if s.mstore == nil {
		flash("the managed pool is not wired")
		return
	}
	k, found, err := s.mstore.Key(alias)
	if err != nil {
		flash("read key: " + err.Error())
		return
	}
	if !found {
		flash("no such key " + alias)
		return
	}
	// The Decision API row (wire decision) is not pool-operable (D12) —
	// it never dries, so there is nothing to re-enable; a legacy pool
	// entry that merely borrowed the alias keeps its re-enable.
	if k.Wire == metricsrelay.WireDecision {
		flash("verdict_repair is the Decision API entry — not a pool key; its section above owns the row")
		return
	}
	if k.Expired(time.Now()) {
		flash("re-enable is inert for " + alias + " — the key is expired; set the expiry to the future or clear it to revive")
		return
	}
	k.DryKind, k.DryUntil, k.DrySince = "", time.Time{}, time.Time{}
	k.Enabled = true
	k.UpdatedAt = time.Now()
	if err := s.mstore.PutKey(k); err != nil {
		flash("re-enable: " + err.Error())
		return
	}
	flash("re-enabled " + alias + " — the relay's reprobe and the orchestration loop take it from here")
}

// saveSeat upserts the seat (D20): the one bound key, the priority
// (default 1, downgradeable to 2 or 3), the optional write-only secret —
// blank on an edit keeps the stored one. Re-binding is blocked at the UI:
// a seat may not take a disabled or expired key, though a standing
// binding to one stays visible and saveable until the operator moves it.
func (s *uiServer) saveSeat(w http.ResponseWriter, req *http.Request) {
	// Preserve the page's ?edit=/?seat= query params so the failure render
	// does not reset both forms to create mode. The form POST may strip
	// the original page URL params, so capture them here.
	editAlias := req.URL.Query().Get("edit")
	seatName := req.URL.Query().Get("seat")

	fail := func(form uiSeatForm) {
		if req.Header.Get("HX-Request") != "" {
			s.render(w, http.StatusOK, "frag_seat_form", form)
			return
		}
		if seatName != "" {
			// Use the captured ?seat= state so the form retains its existing
			// configuration rather than resetting to create mode.
			s.render(w, http.StatusOK, "page_keys", keysPageData{
				Chrome:   uiChromeFor("keys", "daedalus — keys"),
				View:     s.keysView(),
				SeatForm: s.seatFormFor(seatName),
				KeyForm:  s.keyFormFor(editAlias),
				Decision: s.decisionRow(),
				Auth:     s.keyAuthState(),
			})
		} else {
			s.render(w, http.StatusOK, "page_keys", keysPageData{
				Chrome:   uiChromeFor("keys", "daedalus — keys"),
				View:     s.keysView(),
				SeatForm: form,
				KeyForm:  s.keyFormFor(editAlias),
				Decision: s.decisionRow(),
				Auth:     s.keyAuthState(),
			})
		}
	}
	if s.mstore == nil {
		form := uiSeatForm{Errors: map[string]string{}, Priority: 1}
		form.Err = "the managed pool is not wired — the seats section needs the sqlite metrics store"
		fail(form)
		return
	}
	if err := req.ParseForm(); err != nil {
		form := uiSeatForm{Errors: map[string]string{}, Priority: 1}
		form.Err = "read form: " + err.Error()
		fail(form)
		return
	}
	name := strings.TrimSpace(req.FormValue("name"))
	stored, found, err := s.mstore.Seat(name)
	if err != nil || !found {
		stored, found = metricsrelay.Seat{}, false
	}
	form := uiSeatForm{
		Editing:    found,
		Name:       name,
		HasSecret:  found && stored.Secret != "",
		BoundAlias: strings.TrimSpace(req.FormValue("bound_alias")),
		Priority:   1,
		Enabled:    req.FormValue("enabled") != "",
		Errors:     map[string]string{},
	}
	form.Options = s.seatOptions(strings.TrimSpace(req.FormValue("bound_alias")))
	if prio, err := strconv.Atoi(strings.TrimSpace(req.FormValue("priority"))); err != nil || prio < 1 || prio > 3 {
		form.Errors["priority"] = "the priority is 1, 2, or 3 — 1 is the default."
	} else {
		form.Priority = prio
	}
	if form.Name == "" {
		form.Errors["name"] = "a seat name is required."
	} else if strings.ContainsAny(form.Name, "/\x00") {
		form.Errors["name"] = "the seat name may not contain '/'."
	}
	if form.BoundAlias != "" {
		// The bound-key existence/disabled checks run only when a binding
		// is submitted: a seat may bind no key at all (optional binding).
		// No class check — the seat has no class of its own; it rides its
		// bound key's class.
		boundKey, boundFound, err := s.mstore.Key(form.BoundAlias)
		switch {
		case err != nil:
			form.Errors["bound_alias"] = "read key: " + err.Error()
		case !boundFound:
			form.Errors["bound_alias"] = "seat " + form.Name + " cannot bind unknown key " + form.BoundAlias + "."
		case !boundKey.Enabled || boundKey.Expired(time.Now()):
			// The re-bind block (D20 micro-gap ⑤): a new binding may not
			// take a disabled or expired key. The seat's own standing
			// binding is the exception — it stays saveable until moved.
			if !(found && stored.BoundAlias == form.BoundAlias) {
				form.Errors["bound_alias"] = "key " + form.BoundAlias + " is " + boundKeyStatusWord(&boundKey, time.Now()) + " — seats bind live keys only."
			}
		}
	}
	if len(form.Errors) > 0 {
		fail(form)
		return
	}
	st := metricsrelay.Seat{
		Name:       form.Name,
		Secret:     req.FormValue("secret"),
		BoundAlias: form.BoundAlias,
		Priority:   form.Priority,
		Enabled:    form.Enabled,
		UpdatedAt:  time.Now(),
	}
	if found {
		st.CreatedAt = stored.CreatedAt
		if st.Secret == "" {
			st.Secret = stored.Secret // write-only: blank keeps the stored secret
		}
	}
	if err := s.mstore.PutSeat(st); err != nil {
		form.Err = err.Error()
		fail(form)
		return
	}
	s.golensSyncLayout()
	s.seeOtherKeys(w, req, "/keys?seatSaved="+url.QueryEscape(st.Name))
}

// boundKeyStatusWord names a key's disqualifying state for the seat form's
// re-bind error.
func boundKeyStatusWord(k *metricsrelay.ManagedKey, now time.Time) string {
	switch {
	case k.Expired(now):
		return "expired"
	case !k.Enabled:
		return "disabled"
	default:
		return "live"
	}
}

// deleteSeat removes the seat binding; its endpoint answers not-found from
// the next request (the confirm says so).
func (s *uiServer) deleteSeat(w http.ResponseWriter, req *http.Request) {
	name := req.PathValue("name")
	flash := func(msg string) {
		s.render(w, http.StatusOK, "frag_flash", msg)
	}
	if s.mstore == nil {
		flash("the managed pool is not wired")
		return
	}
	_, found, err := s.mstore.Seat(name)
	if err != nil {
		flash("read seat: " + err.Error())
		return
	}
	if !found {
		flash("no such seat " + name)
		return
	}
	if err := s.mstore.DeleteSeat(name); err != nil {
		flash("delete seat: " + err.Error())
		return
	}
	s.golensSyncLayout()
	flash("deleted seat " + name + " — its endpoint answers not-found from the next request")
}

// uiManagedKeyRow is one entry's managed-fold row (/metrics): usage,
// dry-state, and the workers assigned to it.
type uiManagedKeyRow struct {
	Alias   string
	Status  string
	Badge   string
	Calls   int64
	In, Out int64
	Cost    string
	Workers []string
}

// uiSeatFoldRow / uiSeatKeyRow / uiSeatModelRow are the Seats section's
// three folds: per-seat usage, the per-bound-key distribution, and the
// per-model breakdown (D20).
type uiSeatFoldRow struct {
	Seat    string
	Calls   int64
	In, Out int64
	Cost    string
}
type uiSeatKeyRow struct {
	Seat  string
	Alias string
	Calls int64
}
type uiSeatModelRow struct {
	Seat    string
	Model   string
	Calls   int64
	In, Out int64
}

// uiManagedFold is the /metrics tab's managed block: the managed-keys fold
// and its parallel Seats section. Nil when no store is wired (memory
// mode) or nothing is enrolled — the fold is purely additive.
type uiManagedFold struct {
	Keys       []uiManagedKeyRow
	Seats      []uiSeatFoldRow
	SeatKeys   []uiSeatKeyRow
	SeatModels []uiSeatModelRow
}

// managedFold builds the /metrics managed block: one ledger pass folds the
// per-entry rows (every entry's traffic, seats included), and the seat
// rows, per-bound-key distribution, and per-model breakdown fold beside
// them — parallel surfaces, never merged into the worker bands (D10/D20).
func (s *uiServer) managedFold() *uiManagedFold {
	if s.mstore == nil || s.mstore.Locked() {
		return nil
	}
	keys, err := s.mstore.Keys()
	if err != nil {
		log.Printf("dash: read keys for the managed fold: %v", err)
		return nil
	}
	seats, err := s.mstore.Seats()
	if err != nil {
		log.Printf("dash: read seats for the managed fold: %v", err)
		return nil
	}
	if len(keys) == 0 && len(seats) == 0 {
		return nil
	}
	now := time.Now()
	prices := s.currentPrices()
	f := &uiManagedFold{}
	aliasSet := map[string]bool{}
	for i := range keys {
		k := &keys[i]
		aliasSet[k.Alias] = true
		status, badge := keyStatusOf(k, now)
		f.Keys = append(f.Keys, uiManagedKeyRow{Alias: k.Alias, Status: status, Badge: badge, Cost: "—"})
	}
	if asg, err := s.mstore.Assignments(); err == nil {
		byAlias := map[string][]string{}
		seen := map[string]bool{} // a worker holds one row per class — listed once
		for _, a := range asg {
			if seen[a.Alias+"\x00"+a.Worker] {
				continue
			}
			seen[a.Alias+"\x00"+a.Worker] = true
			byAlias[a.Alias] = append(byAlias[a.Alias], a.Worker)
		}
		for i := range f.Keys {
			f.Keys[i].Workers = byAlias[f.Keys[i].Alias]
		}
	}
	seatFold := map[string]keyUsageFold{}
	keyFold := map[string]*keyUsageFold{}
	seatKeyFold := map[uiSeatKeyRow]int64{}
	seatModelFold := map[uiSeatModelRow]*keyUsageFold{}
	for _, e := range s.ledgerEntries() {
		if aliasSet[e.Alias] {
			ku := keyFold[e.Alias]
			if ku == nil {
				ku = &keyUsageFold{}
				keyFold[e.Alias] = ku
			}
			ku.Calls++
			ku.In += inputTokensTotal(e)
			ku.Out += e.OutputTokens
			if p, ok := prices[e.Model]; ok {
				ku.priced = true
				ku.cost += entryCost(e, p)
			}
		}
		if e.ConsumerType != metricsrelay.ConsumerSeat {
			continue
		}
		seat, ok := strings.CutPrefix(e.Worker, "seat:")
		if !ok || seat == "" {
			continue
		}
		u := seatFold[seat]
		u.Calls++
		u.In += inputTokensTotal(e)
		u.Out += e.OutputTokens
		if p, ok := prices[e.Model]; ok {
			u.priced = true
			u.cost += entryCost(e, p)
		}
		seatFold[seat] = u
		sk := uiSeatKeyRow{Seat: seat, Alias: e.Alias}
		seatKeyFold[sk]++
		sm := uiSeatModelRow{Seat: seat, Model: e.Model}
		mu := seatModelFold[sm]
		if mu == nil {
			mu = &keyUsageFold{}
			seatModelFold[sm] = mu
		}
		mu.Calls++
		mu.In += inputTokensTotal(e)
		mu.Out += e.OutputTokens
	}
	for i := range f.Keys {
		if u := keyFold[f.Keys[i].Alias]; u != nil {
			f.Keys[i].Calls, f.Keys[i].In, f.Keys[i].Out, f.Keys[i].Cost = u.Calls, u.In, u.Out, u.renderCost()
		}
	}
	for _, st := range seats {
		f.Seats = append(f.Seats, uiSeatFoldRow{
			Seat:  st.Name,
			Calls: seatFold[st.Name].Calls,
			In:    seatFold[st.Name].In,
			Out:   seatFold[st.Name].Out,
			Cost:  seatFold[st.Name].renderCost(),
		})
	}
	for sk, calls := range seatKeyFold {
		f.SeatKeys = append(f.SeatKeys, uiSeatKeyRow{Seat: sk.Seat, Alias: sk.Alias, Calls: calls})
	}
	for sm, u := range seatModelFold {
		f.SeatModels = append(f.SeatModels, uiSeatModelRow{Seat: sm.Seat, Model: sm.Model, Calls: u.Calls, In: u.In, Out: u.Out})
	}
	sort.Slice(f.SeatKeys, func(i, j int) bool {
		if f.SeatKeys[i].Seat != f.SeatKeys[j].Seat {
			return f.SeatKeys[i].Seat < f.SeatKeys[j].Seat
		}
		if f.SeatKeys[i].Calls != f.SeatKeys[j].Calls {
			return f.SeatKeys[i].Calls > f.SeatKeys[j].Calls
		}
		return f.SeatKeys[i].Alias < f.SeatKeys[j].Alias
	})
	sort.Slice(f.SeatModels, func(i, j int) bool {
		if f.SeatModels[i].Seat != f.SeatModels[j].Seat {
			return f.SeatModels[i].Seat < f.SeatModels[j].Seat
		}
		if f.SeatModels[i].Calls != f.SeatModels[j].Calls {
			return f.SeatModels[i].Calls > f.SeatModels[j].Calls
		}
		return f.SeatModels[i].Model < f.SeatModels[j].Model
	})
	return f
}

// splitModels splits a comma- or newline-separated models list.
func splitModels(s string) []string {
	var out []string
	for _, part := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == '\n' }) {
		if m := strings.TrimSpace(part); m != "" {
			out = append(out, m)
		}
	}
	return out
}

// seeOtherKeys answers the save redirect both ways: htmx swaps via
// HX-Redirect, a plain form post follows the 303.
func (s *uiServer) seeOtherKeys(w http.ResponseWriter, req *http.Request, loc string) {
	if req.Header.Get("HX-Request") != "" {
		w.Header().Set("HX-Redirect", loc)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	http.Redirect(w, req, loc, http.StatusSeeOther)
}
