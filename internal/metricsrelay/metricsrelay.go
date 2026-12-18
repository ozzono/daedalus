// Package metricsrelay implements the metrics daemon's loopback reverse
// proxy and its per-request usage ledger. With metrics enabled, the worker
// stages the relay's URL into every jailed round's provider environment
// (config.MetricsRelayAnthropicEnv / MetricsRelayOpenAIEnv), so a round
// that would dial its provider dials the relay instead: the staged path is
// /relay/<worker-name>/<wire><upstream-path>, the relay strips the prefix,
// resolves the upstream from its registration map (worker-name → upstream
// per wire, registered by the worker at boot and TTL-refreshed by its
// heartbeat), and forwards. POSTs ending in /chat/completions (openai
// wire) or /v1/messages (anthropic wire) are streamed through a tee that
// buffers the body while it forwards, so the client keeps its SSE stream
// and the ledger reads the usage block at EOF — structurally uniform
// across both wires, whatever CLI produced the round. A keyed round's
// inspected call additionally tees its request body and the response's
// assistant text into the per-round capture (capture.go) — the
// primary source `daedalus log <wf> -cot` renders. Every other request
// proxies verbatim. The relay reads no request or response content beyond
// that capture, the usage blocks, and the attribution encoding the worker
// attached (the
// synthetic per-round key in the credential slot —
// task-<id>-role-<role>-round-<n>, staged with the registration's secret
// token as its -rk- tail; the token gates key restoration, anything else
// attributes at worker level). The ledger persists to the relay_entries
// table of the shared metrics database (store.go — sqlite mode, the
// daemon's default); memory mode (the zero-value Ledger, no store wired)
// keeps the rows in-process only — explicitly the no-disk posture, so its
// slice is unbounded by design. The capture persists beside it in the
// same database's relay_captures table, riding the ledger's store; a
// memory-mode relay keeps the captures in-process too. Cost stays
// render-time: the
// operator's price
// table (the dashboard's models tab) prices entries when the dashboard
// reads them, and CostUSD is never written.
//
// The managed key pool (pool.go, store.go) rides beside all of that, off
// by default: a worker whose registration carries no managed marker
// resolves and is served exactly as above — no managed machinery engages.
// A marker (pool mode) moves that worker's wire onto the pool: the relay
// resolves the serving key from the managed entries (enabled, not dry, not
// expired, serving the request's model, of the round's key class — dev
// work rides dev-class entries, review rounds reviewer-class ones — tier
// ascending then last-used ascending when the assignment misses), holds
// it at the per-key concurrency gate, substitutes the entry's key and
// url upstream, and observes the tee — 429-class responses stand the
// entry down per the D19 taxonomy, successes stamp the ledger row with
// the serving alias. Seats (D20) are static consumers beside the worker
// paths: one bound key each through the identical selection pipeline
// (within the seat's class), attributed seat:<name>.
package metricsrelay

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Wire names — the path segment the staged URL carries and the registry's
// per-wire upstream key.
const (
	WireAnthropic = "anthropic"
	WireOpenAI    = "openai"
	// WireDecision is the Decision API entry's kind marker (D5/D12): the
	// dash's verdict_repair row stores under it. It is not a staged wire —
	// no round ever stages a decision path, so no KeysForWire call ever
	// names it — and the pool's scan list (Keys) skips the kind outright:
	// the row is a credential store entry, never a pool key.
	WireDecision = "decision"
)

// DecisionAlias is the single upsertable Decision API entry's alias
// (D5/D12): one managed_keys row, sealed like every other credential,
// read by the dash's Decision API section and the worker boot's decision
// override.
const DecisionAlias = "verdict_repair"

// prefix is the staged path root: /relay/<worker>/<wire>/…
const prefix = "/relay/"

// seatPrefix is the seats' staged path root: /seat/<seat>/<wire>/… (D20).
const seatPrefix = "/seat/"

// ModePool is the managed marker's only value: a worker registered
// "pool" on a wire rides key_assignments (the placement hint the
// orchestration loop keeps), with the ephemeral tier-then-LRU redirect
// when the hint misses. Every binding is a preference with redirect —
// the pinned-alias marker form is retired.
const ModePool = "pool"

// ConsumerType values stamped on ledger rows: which kind of consumer the
// traffic rode. "" is the unmanaged shape — legacy rows and legacy
// registrations, byte-identical to the pre-pool ledger.
const (
	ConsumerWorker = "worker"
	ConsumerSeat   = "seat"
)

// StagedBase joins a relay root, the staged prefix (/relay/<worker>/<wire>)
// and a provider base URL's path prefix — the base URL a caller stages so
// its requests arrive carrying the prefix (the CLI-appended suffix
// included) and the relay can reproduce the path verbatim upstream. "" when
// either URL does not parse.
func StagedBase(root, worker, wire, base string) string {
	r, err := url.Parse(strings.TrimSuffix(root, "/"))
	if err != nil {
		return ""
	}
	b, err := url.Parse(base)
	if err != nil {
		return ""
	}
	staged := *r
	staged.Path = prefix + worker + "/" + wire + strings.TrimSuffix(b.Path, "/")
	return staged.String()
}

// StagedManagedBase returns the staged base URL a managed wire's rounds
// dial: the relay root plus the staged prefix (/relay/<worker>/<wire>)
// with no upstream path — a managed section carries no provider base URL
// (the pool entries own the endpoints), so there is no upstream path
// prefix to preserve, and the serving entry's own origin carries the
// request path the CLI appends. "" when root does not parse.
func StagedManagedBase(root, worker, wire string) string {
	r, err := url.Parse(strings.TrimSuffix(root, "/"))
	if err != nil {
		return ""
	}
	staged := *r
	staged.Path = prefix + worker + "/" + wire
	return staged.String()
}

// Entry is one relayed provider request's record. Task/Role/Round are
// parsed from the synthetic attribution key when the round carried one;
// empty means an unkeyed round attributed at worker level. Alias is the
// worker's registered display label for the key the wire dialed
// (key_alias on the provider section) — the per-key dimension metrics
// group by; empty for an unaliased wire.
type Entry struct {
	At               time.Time `json:"at"`
	Worker           string    `json:"worker"`
	Queue            string    `json:"queue,omitempty"`
	Alias            string    `json:"alias,omitempty"`
	Wire             string    `json:"wire"`
	Task             string    `json:"task,omitempty"`
	Role             string    `json:"role,omitempty"`
	Round            string    `json:"round,omitempty"`
	Model            string    `json:"model,omitempty"`
	InputTokens      int64     `json:"input_tokens"`
	OutputTokens     int64     `json:"output_tokens"`
	CacheReadTokens  int64     `json:"cache_read_tokens"`
	CacheWriteTokens int64     `json:"cache_write_tokens"`
	// Reserved and never written: cost is computed at render time from
	// the operator's price table (see the package comment).
	CostUSD    float64 `json:"cost_usd"`
	DurationMS int64   `json:"duration_ms"`
	Status     int     `json:"status"`
	// Source stamps the capture path: "" is the relay's own observation
	// (the ordinary shape), SourceOtel/SourceOtelExternal mark usage
	// folded from an OTLP export by the receiver (otel.go) — those rows
	// carry no per-request status or duration.
	Source string `json:"source,omitempty"`
	// ConsumerType stamps the kind of consumer the traffic rode
	// (ConsumerWorker / ConsumerSeat; "" for the unmanaged shape). Alias
	// is the serving entry's alias — attribution per key even when the
	// request redirected (D13) — and Worker is the worker name, or the
	// seat:<name> pseudo-worker for a seat's request (D20).
	ConsumerType string `json:"consumer_type,omitempty"`
}

// Ledger is the relay's usage record: sqlite mode when a Store is wired
// in (NewLedger — the daemon's shape, rows persist across restarts),
// memory mode as the zero value (the rows live in the in-process slice,
// dropped on exit — unbounded by design, the no-disk posture). Safe for
// concurrent append and query; the daemon process is its only writer and
// reader.
type Ledger struct {
	mu       sync.Mutex
	store    *Store
	entries  []Entry // memory mode only
	onAppend func(Entry)
}

// NewLedger returns a ledger persisting through the store.
func NewLedger(store *Store) *Ledger { return &Ledger{store: store} }

// SetOnAppend installs fn as the ledger's append observer — the daemon
// feeds its golens-metrics registry this way. fn runs after the entry is
// stored, once per Append, on the relay's serving goroutine; the invoke
// happens outside the ledger lock, so fn may call back into the ledger
// (Query, Len) without deadlocking, though two concurrent appends may
// deliver out of order. Unset is the ordinary shape — the CLI reads the
// ledger by polling, no observer.
func (l *Ledger) SetOnAppend(fn func(Entry)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.onAppend = fn
}

// Append records one entry: sqlite mode writes the row (the ledger is the
// table), memory mode appends the slice.
func (l *Ledger) Append(e Entry) {
	if l.store != nil {
		l.store.Append(e)
	} else {
		l.mu.Lock()
		l.entries = append(l.entries, e)
		l.mu.Unlock()
	}
	fn := l.onAppendRead()
	// Observed outside the lock, so an observer that reads the ledger
	// cannot deadlock against the append it belongs to; two concurrent
	// appends may deliver to the observer out of order, which no fold of
	// the samples cares about.
	if fn != nil {
		fn(e)
	}
}

func (l *Ledger) onAppendRead() func(Entry) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.onAppend
}

// Len reports the ledger's current size.
func (l *Ledger) Len() int {
	if l.store != nil {
		return l.store.Len()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.entries)
}

// Ascending returns every entry, oldest first — the folds' full-window
// read. The result is a fresh slice; callers may filter it in place.
func (l *Ledger) Ascending() []Entry {
	if l.store != nil {
		return l.store.Ascending()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]Entry, len(l.entries))
	copy(out, l.entries)
	return out
}

// ledgerPageSizeCap bounds one query's page — the retired ring cap's
// request-side stand-in: /ledger serves the loopback listener, which any
// local process reaches (jailed rounds included, by design), and an
// unbounded page_size would materialize the whole retained table per
// request.
const ledgerPageSizeCap = 10_000

// Query returns the newest entries first, one page's worth: page counts
// from 1, pageSize bounds it (below 1 means the 50 default, above the
// page cap clamps to it), worker filters to one worker's entries when
// non-empty. total is the filtered count across all pages; a page past
// the last one — an overflowed page number included, whose offset would
// leave int's range in the multiply below — is empty.
func (l *Ledger) Query(worker string, page, pageSize int) (entries []Entry, total, size int) {
	// Clamped before either body: /ledger's request is the only external
	// caller and routes through here in both ledger modes.
	if pageSize > ledgerPageSizeCap {
		pageSize = ledgerPageSizeCap
	}
	if l.store != nil {
		return l.store.Query(worker, page, pageSize)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	// Newest first: walk the append-ordered slice backwards.
	var filtered []Entry
	for i := len(l.entries) - 1; i >= 0; i-- {
		e := l.entries[i]
		if worker == "" || e.Worker == worker {
			filtered = append(filtered, e)
		}
	}
	total = len(filtered)
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = 50
	}
	size = pageSize
	// int64 arithmetic: total + pageSize - 1 would wrap for a page_size
	// near MaxInt, serving an empty page for an in-range one.
	if last := (int64(total) + int64(pageSize) - 1) / int64(pageSize); int64(page) > last {
		return nil, total, size
	}
	start := (page - 1) * pageSize
	end := min(start+pageSize, total)
	return filtered[start:end], total, size
}

// registration is one worker's upstream mapping, refreshed by its
// heartbeat. Expired entries serve nothing: a worker that stopped
// refreshing is gone, and its staged URLs describe upstreams only it
// should reach. Keys are the real API keys per wire — what a keyed
// round's synthetic attribution key displaced from the credential slot;
// a wire registered without one forwards the inbound credential
// untouched (OAuth pass-through). Aliases are the per-wire display labels
// (the config's key_alias) stamped onto ledger entries beside Queue —
// metadata about the credential, not a credential. Token is the worker's
// credential-restoration secret, minted worker-side (NewToken) and
// presented at every registration and by every keyed round. Managed is
// the per-wire pool marker (ModePool) that moves the wire's resolution
// onto the managed key pool; Priority is the worker's D22 consumer
// priority (1-3) for the throttle-gate hold queues; FinalReview is the
// worker's resolved slim.final_review gate (default true) — a closed gate
// sends final-review rounds to the dev class. All zero/false on a legacy
// registration — the pre-pool shape.
type registration struct {
	Queue       string
	Upstreams   map[string]*url.URL
	Keys        map[string]string
	Aliases     map[string]string
	Token       string
	Expires     time.Time
	Managed     map[string]string
	Priority    int
	FinalReview bool
}

// RegisterOption carries a registration extension the legacy callers
// never pass.
type RegisterOption func(*registration)

// WithManaged arms a registration's pool marker: wire → ModePool (ride
// the assignments), plus the worker's D22 consumer priority for the hold
// queues and the resolved slim.final_review gate for the relay's
// final-review class routing.
func WithManaged(managed map[string]string, priority int, finalReview bool) RegisterOption {
	return func(reg *registration) {
		reg.Managed = managed
		reg.Priority = priority
		reg.FinalReview = finalReview
	}
}

// Registry holds the live registrations. TTL-refreshed: the worker
// re-registers well inside the TTL, so an expired entry means a dead
// worker.
type Registry struct {
	mu  sync.Mutex
	ttl time.Duration
	m   map[string]registration
	now func() time.Time
}

// NewRegistry returns a registry whose entries live ttl past their last
// registration.
func NewRegistry(ttl time.Duration) *Registry {
	return &Registry{ttl: ttl, m: map[string]registration{}, now: time.Now}
}

// Register (re-)arms one worker's mapping. Token is the worker's own
// restoration secret — the worker mints it (NewToken), stages it into its
// rounds' synthetic attribution keys, and presents it here; the relay
// stores it and never returns it, so no code path hands the secret to a
// caller that did not present it. A live registration is replaced only by
// a caller presenting its current secret (the heartbeat does); a name
// collision without it is refused, so a loopback process can neither
// harvest a worker's token by re-registering its name nor quietly
// redirect its upstreams, and a name squatted before the worker boots
// fails the worker's registration loudly instead of adopting the
// squatter's secret. Expired entries are pruned in the same pass, so a
// worker that stopped heartbeating is dropped by the next registration
// from anywhere and the map cannot grow without bound.
func (r *Registry) Register(worker, queue string, upstreams map[string]*url.URL, keys, aliases map[string]string, token string, opts ...RegisterOption) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	for name, reg := range r.m {
		if now.After(reg.Expires) {
			delete(r.m, name)
		}
	}
	if reg, live := r.m[worker]; live && !tokenPresented(token, reg.Token) {
		return fmt.Errorf("worker %q is already registered", worker)
	}
	reg := registration{Queue: queue, Upstreams: upstreams, Keys: keys, Aliases: aliases, Token: token, Expires: now.Add(r.ttl)}
	for _, opt := range opts {
		opt(&reg)
	}
	r.m[worker] = reg
	return nil
}

// Deregister removes a worker's registration when the caller presents the
// registered secret — the graceful exit's handshake, closing the restart
// orphan window: a successor boot of the same name then registers on its
// first attempt instead of waiting out this entry's TTL (the 409 delayed
// boot). The secret is the one Register stored, so only the process that
// registered can clear the name — a stale ghost from a SIGKILLed process
// presents nothing and still ages out through the TTL sweep alone, and a
// loopback peer cannot clear a live worker's staged paths by guessing. An
// unknown or already-removed name is a no-op success: the dereg is
// idempotent (a restart can hand the token over twice — drain shutdown
// and pre-exec), and a boot that never registered has nothing to clean.
func (r *Registry) Deregister(worker, token string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	reg, known := r.m[worker]
	if !known {
		return nil
	}
	if !tokenPresented(token, reg.Token) {
		return fmt.Errorf("worker %q registration refuses this token", worker)
	}
	delete(r.m, worker)
	return nil
}

// NewToken mints a worker's registration secret: 128 bits of crypto/rand,
// hex. "" on rand failure — the minting caller refuses a tokenless
// registration rather than register one nothing could ever match.
func NewToken() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		log.Printf("metricsrelay: mint registration token: %v", err)
		return ""
	}
	return hex.EncodeToString(b)
}

// tokenPresented reports whether presented is a non-empty match for the
// registered secret. Constant-time: both sides of this comparison arrive
// from untrusted on-host processes.
func tokenPresented(presented, registered string) bool {
	return presented != "" && subtle.ConstantTimeCompare([]byte(presented), []byte(registered)) == 1
}

// Resolve is the forward path's one atomic read: the worker's live
// registration resolves to its upstream, queue, registered alias, key, and
// restoration token in a single lock, so a concurrent re-registration can
// never pair one entry's upstream with another entry's credential. ok is
// false when the worker has no live registration (never registered, or
// its heartbeat lapsed past the TTL) or no upstream for that wire; key is
// "" for a wire registered keyless (OAuth pass-through — the inbound
// credential, the round's own, forwards untouched); alias is "" for a wire
// registered without a label.
func (r *Registry) Resolve(worker, wire string) (upstream *url.URL, queue, alias, key, token string, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	reg, known := r.m[worker]
	if !known || r.now().After(reg.Expires) {
		return nil, "", "", "", "", false
	}
	u, known := reg.Upstreams[wire]
	return u, reg.Queue, reg.Aliases[wire], reg.Keys[wire], reg.Token, known
}

// ManagedMode reads one worker's pool marker, consumer priority, and
// final-review gate off its live registration — the resolve step's gate.
// mode "" means the worker rides the legacy path untouched (D2: the pool
// is off by default, and a worker with its own key/url or a
// worker-registered key_alias never engages the managed machinery). A
// second read beside Resolve rather than a wider signature: the legacy
// resolve shape is frozen.
func (r *Registry) ManagedMode(worker, wire string) (mode string, priority int, finalReview bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	reg, known := r.m[worker]
	if !known || r.now().After(reg.Expires) {
		return "", 0, false
	}
	return reg.Managed[wire], reg.Priority, reg.FinalReview
}

// Live reports how many workers currently hold an unexpired registration.
func (r *Registry) Live() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	now := r.now()
	for _, reg := range r.m {
		if !now.After(reg.Expires) {
			n++
		}
	}
	return n
}

// RegistrationView is one live registration's dash-readable face — the
// orchestration loop's membership read (which workers are on the pool,
// on which wires, at what consumer priority, polling which queue) and the
// keys screen's alias read (the worker-registered key_alias labels, the
// D18 alias-collision warning's source). No credentials: upstreams, keys,
// and the restoration token stay behind — aliases are metadata about the
// credential, exactly as the ledger stamps carry them.
type RegistrationView struct {
	Worker   string
	Queue    string
	Wires    []string
	Managed  map[string]string
	Aliases  map[string]string
	Priority int
}

// Views returns every unexpired registration's dash-readable face,
// worker-ascending for stable ordering everywhere the loop scans.
func (r *Registry) Views() []RegistrationView {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	views := make([]RegistrationView, 0, len(r.m))
	for name, reg := range r.m {
		if now.After(reg.Expires) {
			continue
		}
		wires := make([]string, 0, len(reg.Upstreams))
		for wire := range reg.Upstreams {
			wires = append(wires, wire)
		}
		sort.Strings(wires)
		managed := make(map[string]string, len(reg.Managed))
		for wire, marker := range reg.Managed {
			managed[wire] = marker
		}
		aliases := make(map[string]string, len(reg.Aliases))
		for wire, alias := range reg.Aliases {
			aliases[wire] = alias
		}
		views = append(views, RegistrationView{
			Worker:   name,
			Queue:    reg.Queue,
			Wires:    wires,
			Managed:  managed,
			Aliases:  aliases,
			Priority: reg.Priority,
		})
	}
	sort.Slice(views, func(a, b int) bool { return views[a].Worker < views[b].Worker })
	return views
}

// inflightCapture is one keyed+inspected forward's overlay entry (D4):
// the response-side tee buffer still filling as the upstream streams, the
// request-side capture the final record will carry, and the forward's
// start. The entry lives only between the forward's start and its capture
// filing (or an error exit); while it exists, /capture and /capture/latest
// serve the call's live assistantText extraction off the buffer — the
// decode-stream face the -cot views poll. An extraction still empty serves
// nothing: the entry is invisible until the first assistant delta lands,
// and the stored record shows instead.
type inflightCapture struct {
	start time.Time
	req   *cappedBuffer
	resp  *cappedBuffer
}

// Relay is the loopback proxy: the metrics daemon owns its lifecycle.
type Relay struct {
	ledger     *Ledger
	registry   *Registry
	captures   Captures
	inflightMu sync.Mutex
	inflight   map[captureKey]inflightCapture // live forwards' capture overlay; nil until first use
	pool       *Pool                          // nil = no managed pool wired; every pool face answers off
	rotateKeys bool                           // the --rotate-keys drain ordering, propagated to a wired pool at Start
	started    time.Time
	srv        *http.Server
	listener   net.Listener
}

// inflightBegin registers a forward's overlay entry: from here until
// inflightEnd the capture endpoints may serve the call's live extraction
// off resp's growing buffer. The tee writes resp; req is the request-side
// capture already teeing on the way upstream.
func (r *Relay) inflightBegin(k captureKey, req, resp *cappedBuffer, start time.Time) {
	r.inflightMu.Lock()
	defer r.inflightMu.Unlock()
	if r.inflight == nil {
		r.inflight = map[captureKey]inflightCapture{}
	}
	r.inflight[k] = inflightCapture{start: start, req: req, resp: resp}
}

// inflightEnd removes the overlay entry — the same scope that files the
// capture via Put, error exits included; after it only the stored record
// serves.
func (r *Relay) inflightEnd(k captureKey) {
	r.inflightMu.Lock()
	defer r.inflightMu.Unlock()
	delete(r.inflight, k)
}

// Option is a Start extension.
type Option func(*Relay)

// WithPool wires the managed key pool: the managed markers on
// registrations begin to engage selection, the seat endpoints and the
// CRUD endpoints answer, and the reprobe loop runs. Without it the relay
// is the pre-pool relay, byte for byte (D2 default off).
func WithPool(p *Pool) Option {
	return func(r *Relay) { r.pool = p }
}

// WithRotateKeys turns the pool's window-drain ordering on (the dash's
// --rotate-keys): acquire serves the eligible key nearest its declared
// quota boundary first — use-it-or-lose-it draining toward the refresh —
// instead of the preferred head + redirect ladder. No pool wired, it is
// the same no-op WithPool's absence is; off (the default) the pool keeps
// today's order exactly.
func WithRotateKeys(enabled bool) Option {
	return func(r *Relay) { r.rotateKeys = enabled }
}

// Start binds the relay on 127.0.0.1:port and serves it until Close. The
// bind keeps the relay unreachable off-host; on-host it is not an
// authentication — credential restoration additionally requires the
// registration's token (see Register), so a loopback peer cannot spend a
// registered worker's key with a fabricated attribution key.
func Start(port int, ledger *Ledger, registry *Registry, opts ...Option) (*Relay, error) {
	ln, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err != nil {
		return nil, fmt.Errorf("listen on 127.0.0.1:%d: %w", port, err)
	}
	r := &Relay{
		ledger:   ledger,
		registry: registry,
		// The capture rides the ledger's store: sqlite mode persists the
		// per-round records across restarts (the relay_captures table),
		// memory mode keeps the in-process map only — the ledger's own
		// zero-value split, no separate wiring to forget.
		captures: Captures{store: ledger.store},
		started:  time.Now(),
		listener: ln,
	}
	for _, opt := range opts {
		opt(r)
	}
	// The relay owns the dry state (D25), so the relay runs the reprobe
	// loop when a pool is wired — started with the listener, stopped at
	// close. The rotate option propagates here, after every option has
	// landed, so the two options' order on the Start call never matters.
	if r.pool != nil {
		r.pool.rotateKeys = r.rotateKeys
		r.pool.beginProbes()
	}
	// Close goes through the server so Serve exits on http.ErrServerClosed
	// (the designed shutdown) rather than a raw accept error.
	r.srv = &http.Server{Handler: r, ReadHeaderTimeout: 30 * time.Second}
	go func() {
		if err := r.srv.Serve(ln); err != http.ErrServerClosed {
			log.Printf("metricsrelay: serve: %v", err)
		}
	}()
	return r, nil
}

// Pool returns the wired managed pool, or nil — the dash and orchestration
// read the runtime state in-process through it (D21).
func (r *Relay) Pool() *Pool { return r.pool }

// Close stops the relay; in-flight requests are not drained — the metrics
// daemon owns the lifecycle and exits whole.
func (r *Relay) Close() error {
	if r.pool != nil {
		r.pool.stopProbes()
	}
	return r.srv.Close()
}

func (r *Relay) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	switch {
	case req.URL.Path == "/register" && req.Method == http.MethodPost:
		r.serveRegister(w, req)
	case req.URL.Path == "/deregister" && req.Method == http.MethodPost:
		r.serveDeregister(w, req)
	case req.URL.Path == "/status" && req.Method == http.MethodGet:
		r.serveStatus(w)
	case req.URL.Path == "/pool/check" && (req.Method == http.MethodGet || req.Method == http.MethodPost):
		// GET (the keys screen's polled callers) and POST (the check-now
		// button fires hx-post) both land here — a method the handler
		// answers must never 404 at the default arm.
		r.serveCheckNow(w)
	case req.URL.Path == "/ledger" && req.Method == http.MethodGet:
		r.serveLedger(w, req)
	case req.URL.Path == "/v1/metrics" && req.Method == http.MethodPost:
		r.serveOTLP(w, req)
	// The exporters pointed at this listener deliver traces and logs to
	// stubs: acknowledged and discarded (see otel.go's package comment).
	case (req.URL.Path == "/v1/traces" || req.URL.Path == "/v1/logs") && req.Method == http.MethodPost:
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
	case req.URL.Path == "/capture" && req.Method == http.MethodGet:
		r.serveCapture(w, req)
	case req.URL.Path == "/capture/latest" && req.Method == http.MethodGet:
		r.serveLatestCapture(w, req)
	// The managed pool's surfaces (off entirely with no pool wired): the
	// seat proxies beside the worker proxies, and the CRUD endpoints the
	// keys screen's remote callers ride — loopback only, like everything
	// else on this listener.
	case strings.HasPrefix(req.URL.Path, seatPrefix):
		r.serveSeatProxy(w, req)
	case req.URL.Path == "/keys":
		r.serveKeysCollection(w, req)
	case strings.HasPrefix(req.URL.Path, "/keys/"):
		r.serveKeyItem(w, req)
	case req.URL.Path == "/seats":
		r.serveSeatsCollection(w, req)
	case strings.HasPrefix(req.URL.Path, "/seats/"):
		r.serveSeatItem(w, req)
	case strings.HasPrefix(req.URL.Path, prefix):
		r.serveProxy(w, req)
	default:
		http.Error(w, "metricsrelay: unknown endpoint", http.StatusNotFound)
	}
}

// registerRequest is one worker's boot/heartbeat body: the worker's name
// (the staged path prefix's worker segment) and its serving upstreams —
// one per wire it actually stages, each the provider URL its rounds would
// dial without the relay.
type registerRequest struct {
	Worker    string            `json:"worker"`
	Queue     string            `json:"queue,omitempty"`
	Upstreams map[string]string `json:"upstreams"`
	// Keys are the real API keys per wire, restoring the credential slot a
	// keyed round's synthetic attribution key displaced. A wire registered
	// without a key forwards the inbound credential untouched (OAuth
	// pass-through).
	Keys map[string]string `json:"keys,omitempty"`
	// Aliases are the per-wire display labels (the config's key_alias)
	// stamped onto ledger entries beside Queue — metadata about the
	// credential, not a credential, carried here because the registration
	// is the one worker→relay channel.
	Aliases map[string]string `json:"aliases,omitempty"`
	// Managed is the per-wire pool marker: ModePool rides the
	// assignments. Absent on a legacy registration — the pre-pool shape,
	// byte for byte.
	Managed map[string]string `json:"managed,omitempty"`
	// Priority is the worker's D22 consumer priority (1 highest, 3 the
	// default) for the throttle-gate hold queues.
	Priority int `json:"priority,omitempty"`
	// FinalReview is the worker's resolved slim.final_review gate
	// (default true): a closed gate sends final-review rounds to the dev
	// class at the relay.
	FinalReview bool `json:"final_review,omitempty"`
	// Token is the worker's own restoration secret (worker-minted — see
	// Register). Stored, compared, never returned: the response carries no
	// body.
	Token string `json:"token"`
}

func (r *Relay) serveRegister(w http.ResponseWriter, req *http.Request) {
	var rr registerRequest
	if err := json.NewDecoder(req.Body).Decode(&rr); err != nil {
		http.Error(w, "metricsrelay: bad registration body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if rr.Worker == "" || len(rr.Upstreams) == 0 {
		http.Error(w, "metricsrelay: registration needs worker and at least one upstream", http.StatusBadRequest)
		return
	}
	if rr.Token == "" {
		http.Error(w, "metricsrelay: registration needs a restoration token", http.StatusBadRequest)
		return
	}
	upstreams := map[string]*url.URL{}
	for wire, raw := range rr.Upstreams {
		if wire != WireAnthropic && wire != WireOpenAI {
			http.Error(w, "metricsrelay: unknown wire "+wire, http.StatusBadRequest)
			return
		}
		u, err := url.Parse(raw)
		if err != nil || u.Scheme == "" || u.Host == "" {
			http.Error(w, fmt.Sprintf("metricsrelay: upstream %s %q has no scheme/host", wire, raw), http.StatusBadRequest)
			return
		}
		upstreams[wire] = u
	}
	keys := map[string]string{}
	for wire, key := range rr.Keys {
		// Keys for unstaged wires can never be looked up (forwarding only
		// consults staged wires) — dropped, not an error.
		if _, staged := upstreams[wire]; staged {
			keys[wire] = key
		}
	}
	aliases := map[string]string{}
	for wire, alias := range rr.Aliases {
		// Same drop rule as keys: unstaged wires are never looked up.
		if _, staged := upstreams[wire]; staged {
			aliases[wire] = alias
		}
	}
	// The managed marker (opted-in workers): per staged wire, the pool
	// mode, plus the worker's D22 consumer priority for the hold queues
	// and the resolved slim.final_review gate. A registration without the
	// marker is exactly the legacy shape — the option is not applied and
	// nothing else differs.
	var opts []RegisterOption
	if len(rr.Managed) > 0 {
		for wire, marker := range rr.Managed {
			if _, staged := upstreams[wire]; !staged {
				http.Error(w, "metricsrelay: managed marker on unstaged wire "+wire, http.StatusBadRequest)
				return
			}
			if marker != ModePool {
				http.Error(w, fmt.Sprintf("metricsrelay: managed marker on wire %s must be %q — the pinned-alias form is retired; a single-key deployment puts its url/key in the provider section (the unmanaged path)", wire, ModePool), http.StatusBadRequest)
				return
			}
		}
		if rr.Priority < 0 || rr.Priority > 3 {
			http.Error(w, fmt.Sprintf("metricsrelay: priority %d out of range 0-3 (0 = the default)", rr.Priority), http.StatusBadRequest)
			return
		}
		priority := rr.Priority
		if priority == 0 {
			priority = 3
		}
		opts = append(opts, WithManaged(rr.Managed, priority, rr.FinalReview))
	}
	if err := r.registry.Register(rr.Worker, rr.Queue, upstreams, keys, aliases, rr.Token, opts...); err != nil {
		http.Error(w, "metricsrelay: "+err.Error(), http.StatusConflict)
		return
	}
	// No body: the secret came from the caller and goes nowhere.
	w.WriteHeader(http.StatusNoContent)
}

// deregisterRequest is one worker's graceful-exit body: its name and the
// secret that registered it (registerRequest's token, presented one last
// time to clear the entry).
type deregisterRequest struct {
	Worker string `json:"worker"`
	Token  string `json:"token"`
}

func (r *Relay) serveDeregister(w http.ResponseWriter, req *http.Request) {
	var dr deregisterRequest
	if err := json.NewDecoder(req.Body).Decode(&dr); err != nil {
		http.Error(w, "metricsrelay: bad deregistration body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if dr.Worker == "" || dr.Token == "" {
		http.Error(w, "metricsrelay: deregistration needs worker and token", http.StatusBadRequest)
		return
	}
	if err := r.registry.Deregister(dr.Worker, dr.Token); err != nil {
		// The name exists but the secret does not match it — the same
		// unauthorized shape a keyed round's token gate answers with.
		http.Error(w, "metricsrelay: "+err.Error(), http.StatusUnauthorized)
		return
	}
	// No body: removal says everything.
	w.WriteHeader(http.StatusNoContent)
}

func (r *Relay) serveStatus(w http.ResponseWriter) {
	doc := map[string]any{
		"status":             "ok",
		"uptime_seconds":     int64(time.Since(r.started) / time.Second),
		"entries":            r.ledger.Len(),
		"live_registrations": r.registry.Live(),
	}
	if r.pool != nil {
		// The pool extension: per-wire liveness for the worker-side
		// exhausted-backoff check (P1's branch reads it). Counts only —
		// no identities, no aliases, no key material in the reply.
		doc["pools"] = r.pool.WireStates()
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(doc)
}

// checkNow is a relay-owned forced reprobe per D19/D25: it probes every
// currently-dry key (excluding dry-permanent, disabled — the Q4
// billing-face disable keeps those entries out of every polling path —
// and expired entries, which never probe), writes only what a D19
// boundary reprobe may write (same-or-stricter re-marks; a passing probe
// clears the dry state per the standing revival rules), and returns
// {checked, still-dry, revived} counts — no identities, no secrets, same
// posture as the /status pool extension.
func (r *Relay) serveCheckNow(w http.ResponseWriter) {
	if r.pool == nil {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"checked":   0,
			"still-dry": 0,
			"revived":   0,
		})
		return
	}
	keys, err := r.pool.store.Keys()
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		json.NewEncoder(w).Encode(map[string]any{
			"checked":   0,
			"still-dry": 0,
			"revived":   0,
			"error":     err.Error(),
		})
		return
	}
	now := time.Now()
	checked, stillDry, revived := 0, 0, 0
	for i := range keys {
		k := &keys[i]
		// Skip disabled, dry-permanent, and expired entries — they never
		// probe (the Q4 billing-face disable parks an entry on both the
		// disabled and the permanent faces at once).
		if !k.Enabled || k.DryKind == DryPermanent || k.Expired(now) {
			continue
		}
		// Only probe keys at or past their revival boundary.
		if k.DryKind == "" || now.Before(k.DryUntil) {
			continue
		}
		checked++
		status, retryAfter, body, headers, perr := r.pool.probeOnce(k)
		// Probe enrichment: quota headers observed before the verdict, so
		// a dry re-mark below can derive its boundary from a stated reset
		// the response carried.
		r.pool.observeQuotaHeadersFromResponse(k, headers)
		live := perr == nil && probeLive(status)
		if live {
			if err := r.pool.store.ClearKeyDry(k.Alias); err != nil {
				log.Printf("metricsrelay: check-now clear dry: %v", err)
			} else {
				revived++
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
			kind, until = declaredWindowMark(k, kind, until, now)
			log.Printf("metricsrelay: check-now %s still dry (%s) — re-marked %s until %s",
				k.Alias, cause, kind, until.Format(time.RFC3339))
			// Re-mark with same-or-stricter kind per D19 boundary rules.
			r.pool.markDry(k.Alias, kind, until, now)
			stillDry++
		}
		// UQ6 (A): the operator's check-now is an explicit quota-check
		// trigger beside the probe call and the refill-anchored recheck.
		r.pool.quotaCheckIfGated(k)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"checked":   checked,
		"still-dry": stillDry,
		"revived":   revived,
	})
}

// planQuotaCheck performs a single quota check per UQ6 (A): gated on
// subscription + quota_format both set, fired on probe/operator/recheck
// triggers (no interval ticker). It reads the coding-plan quota-limit
// endpoint, parses the limits triple (window_type, used_percentage,
// reset_timestamp) and persists it through the targeted quota-state write
// (a dry mark landing during the round-trip is never reverted) — and
// stamps the refill-recheck (Scope 4 item 4, D2): a provider-stated
// reset rules — the one pending recheck rides the stated reset, a
// newer stated reset replaces it — and without one the declared
// anchor's next boundary is the default; the zero value (stated with
// no derivable anchor) clears any pending one. A non-subscription
// entry never generates quota traffic even with a format declared; an
// unknown format member yields a loud config-class error, never a
// silent skip.
func (p *Pool) PlanQuotaCheck(k *ManagedKey) error {
	// Gate: only check entries that have both gated fields set. The
	// percentage normalizes to the triple's unknown face — a fresh struct
	// carries 0, which would read as a real 0% on the keys screen — and a
	// checked response that names no TOKENS_LIMIT member leaves the
	// percentage unknown too: absent fields are never guessed (UQ7).
	if !k.Subscription || k.QuotaFormat == "" {
		k.QuotaUsedPercentage = -1
		return nil // no quota traffic for unchecked entries
	}
	stated, err := p.planQuotaRead(k)
	if err != nil {
		return err
	}

	// Refill scheduling (Scope 4 item 4, D2): a provider-stated reset
	// rules — the recheck rides the stated reset when the response
	// carried one. Without one the declared anchor's next boundary is the
	// default; the zero value clears —
	// setPendingRecheckLocked's zero face. Never an interval ticker.
	p.mu.Lock()
	p.setPendingRecheckLocked(k.Alias, recheckResetFor(k, stated, time.Now()))
	p.mu.Unlock()

	// Persist the triple through the targeted quota-state write: the
	// check's HTTP round-trip is the longest race window of any writer,
	// and a dry mark landing inside it must not be reverted by a whole-row
	// write (the check learns nothing else about the row).
	return p.store.SetKeyQuotaState(k.Alias, k.QuotaWindowType, k.QuotaUsedPercentage, k.QuotaResetTimestamp)
}

// planQuotaRead is the monitor-endpoint read behind PlanQuotaCheck and the
// dash's ad-hoc check: origin-anchored (BP-C — the endpoint rides
// scheme://host whatever base path the entry carries), it maps the
// response's TOKENS_LIMIT/CREDIT_LIMIT members into the triple's fields
// and returns the response's own stated reset (zero when none stated). It
// writes nothing — the pending recheck and the SetKeyQuotaState persist
// stay with the callers that persist.
func (p *Pool) planQuotaRead(k *ManagedKey) (time.Time, error) {
	k.QuotaUsedPercentage = -1
	// Derive base URL from the key's provider URL. The quota endpoint
	// rides the entry's origin (BP-C): a parse failure or a non-http(s)
	// scheme is a misconfigured entry, refused loud here — url.Parse alone
	// accepts schemeless/opaque shapes the request would only trip on
	// later, past the point the caller sees a legible error.
	u, err := url.Parse(k.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return time.Time{}, fmt.Errorf("metricsrelay: plan-quota check: invalid key URL %q", k.URL)
	}
	base := fmt.Sprintf("%s://%s", u.Scheme, u.Host)

	// Compute startTime/endTime window params based on QuotaWindow.
	now := time.Now()
	var startTime, endTime string
	switch k.QuotaWindow {
	case "5h":
		startTime = now.Add(-5 * time.Hour).Format("2006-01-02 15:04:05")
		endTime = now.Format("2006-01-02 15:04:05")
	case "24h":
		startTime = now.Add(-24 * time.Hour).Format("2006-01-02 15:04:05")
		endTime = now.Format("2006-01-02 15:04:05")
	case "weekly":
		startTime = now.Add(-7 * 24 * time.Hour).Format("2006-01-02 15:04:05")
		endTime = now.Format("2006-01-02 15:04:05")
	case "monthly":
		startTime = now.Add(-30 * 24 * time.Hour).Format("2006-01-02 15:04:05")
		endTime = now.Format("2006-01-02 15:04:05")
	default:
		startTime = now.Add(-5 * time.Hour).Format("2006-01-02 15:04:05")
		endTime = now.Format("2006-01-02 15:04:05")
	}

	// Execute HTTP GET to {base}/api/monitor/usage/quota/limit
	// with raw token in Authorization header (no Bearer prefix)
	// and startTime/endTime window params.
	req, err := http.NewRequest("GET", base+"/api/monitor/usage/quota/limit", nil)
	if err != nil {
		return time.Time{}, fmt.Errorf("metricsrelay: plan-quota check: build request: %w", err)
	}
	req.Header.Set("Authorization", k.Key) // raw token, no Bearer prefix
	q := req.URL.Query()
	q.Set("startTime", startTime)
	q.Set("endTime", endTime)
	req.URL.RawQuery = q.Encode()

	resp, err := p.client.Do(req)
	if err != nil {
		return time.Time{}, fmt.Errorf("metricsrelay: plan-quota check: request: %w", err)
	}
	defer resp.Body.Close()

	// Parse the limits JSON response. The token-limit member's percentage
	// feeds the triple; a member's stated resets_at (when one rides along)
	// feeds the reset timestamp — the stamp the provider stated, never the
	// check's own clock.
	type limitEntry struct {
		Type       string  `json:"type"`
		Percentage float64 `json:"percentage"`
		ResetsAt   string  `json:"resets_at"`
	}
	type quotaResponse struct {
		Limits []limitEntry `json:"limits"`
	}

	var qr quotaResponse
	if err := json.NewDecoder(resp.Body).Decode(&qr); err != nil {
		return time.Time{}, fmt.Errorf("metricsrelay: plan-quota check: decode response: %w", err)
	}

	// statedReset carries this response's own stated reset — zero when the
	// response stated none (Scope 4 item 4: no stated reset schedules
	// nothing and clears any pending recheck).
	var statedReset time.Time
	for _, entry := range qr.Limits {
		switch entry.Type {
		case "TOKENS_LIMIT":
			// The tokens member is the 5-hour window the triple's
			// window_type models; the entry's declared quota_window
			// overrides the member's default shape.
			k.QuotaUsedPercentage = entry.Percentage
			if k.QuotaWindow != "" {
				k.QuotaWindowType = k.QuotaWindow
			} else {
				k.QuotaWindowType = "5h"
			}
		case "CREDIT_LIMIT":
			if t, ok := parseQuotaReset(entry.ResetsAt); ok {
				k.QuotaResetTimestamp = t
				statedReset = t
			}
		}
	}
	return statedReset, nil
}

// planQuotaCheck is the relay face of the pool's quota check — the
// exported trigger callers outside the pool use; the dispatch (the D1
// provider table) and the machinery itself live
// on the pool, which owns the recheck schedule and the store write.
func (r *Relay) planQuotaCheck(k *ManagedKey) error {
	if r.pool == nil {
		return errNoPoolStore
	}
	return r.pool.QuotaCheck(k)
}

// parseQuotaReset parses a provider-stated quota reset stamp: RFC3339
// first; a naive stamp (no zone) reads in the provider's reporting zone —
// UTC+8, the same normalization edge internal/provider/probe.go's
// quotaResetZone carries — and converts to UTC. A stamp that parses to
// nothing yields ok=false: absent fields are never guessed (UQ7).
func parseQuotaReset(stamp string) (time.Time, bool) {
	if stamp == "" {
		return time.Time{}, false
	}
	if t, err := time.Parse(time.RFC3339, stamp); err == nil {
		return t, true
	}
	reporting := time.FixedZone("UTC+8", 8*60*60)
	if t, err := time.ParseInLocation("2006-01-02T15:04:05", stamp, reporting); err == nil {
		return t.UTC(), true
	}
	return time.Time{}, false
}

// openRouterKeyCheck reads OpenRouter's key face — GET /api/v1/key with
// Bearer auth (unlike plan-quota's raw token), per the p6 evidence — and
// maps the quota triple: window_type from limit_reset (else the binding
// budget's reset_interval, read off effective_budget when the live shape
// carries it whole), used_percentage from limit/limit_remaining when both
// are non-null (otherwise absent — never guessed), reset_timestamp from
// the earliest future resets_at across budgets[]. Same gating, relay-owned
// posture, and refill scheduling as plan-quota: a stated reset rules (D2),
// else the declared anchor's boundary stamps the one pending recheck.
// The payload shapes are docs-verified, row-unverified (no live key at
// stamping) — a decode miss or a non-200 is a refresh miss the next
// trigger retries, never a verdict, and nothing here re-marks dry.
func (p *Pool) openRouterKeyCheck(k *ManagedKey) error {
	if !k.Subscription || k.QuotaFormat == "" {
		k.QuotaUsedPercentage = -1
		return nil // no quota traffic for unchecked entries
	}
	stated, err := p.openRouterKeyRead(k)
	if err != nil {
		return err
	}
	now := p.now()
	// Refill scheduling, same face as plan-quota: the provider-stated
	// reset rules (D2), else the declared anchor stamps the pending
	// recheck.
	p.mu.Lock()
	p.setPendingRecheckLocked(k.Alias, recheckResetFor(k, stated, now))
	p.mu.Unlock()
	// Targeted quota-state write: the check's round-trip must not revert
	// a dry mark landing inside it.
	return p.store.SetKeyQuotaState(k.Alias, k.QuotaWindowType, k.QuotaUsedPercentage, k.QuotaResetTimestamp)
}

// openRouterKeyRead is the GET /api/v1/key read behind openRouterKeyCheck
// and the dash's ad-hoc check: origin-anchored like plan-quota's read
// (BP-C), it maps the key face into the triple's fields and returns the
// stated reset (the earliest future resets_at across budgets[], zero when
// none). It writes nothing — persistence stays with the callers that
// persist.
func (p *Pool) openRouterKeyRead(k *ManagedKey) (time.Time, error) {
	k.QuotaUsedPercentage = -1
	// Same origin rule as plan-quota: the check endpoint rides the
	// entry's origin; a parse failure or non-http(s) scheme is a
	// misconfigured entry, refused loud.
	u, err := url.Parse(k.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return time.Time{}, fmt.Errorf("metricsrelay: openrouter-key check: invalid key URL %q", k.URL)
	}
	req, err := http.NewRequest(http.MethodGet, fmt.Sprintf("%s://%s/api/v1/key", u.Scheme, u.Host), nil)
	if err != nil {
		return time.Time{}, fmt.Errorf("metricsrelay: openrouter-key check: build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+k.Key)
	resp, err := p.client.Do(req)
	if err != nil {
		return time.Time{}, fmt.Errorf("metricsrelay: openrouter-key check: request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return time.Time{}, fmt.Errorf("metricsrelay: openrouter-key check: status %d", resp.StatusCode)
	}
	var doc struct {
		Data struct {
			Limit          *float64 `json:"limit"`
			LimitReset     string   `json:"limit_reset"`
			LimitRemaining *float64 `json:"limit_remaining"`
			Budgets        []struct {
				ResetsAt string `json:"resets_at"`
			} `json:"budgets"`
			EffectiveBudget json.RawMessage `json:"effective_budget"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
		return time.Time{}, fmt.Errorf("metricsrelay: openrouter-key check: decode response: %w", err)
	}
	d := doc.Data
	// window_type: the provider's own reset-shape word; when limit_reset
	// is absent (never resets), the binding budget's reset_interval when
	// effective_budget states it — a string-typed effective_budget names
	// nothing this mapping can link, and stays absent (never guessed).
	k.QuotaWindowType = d.LimitReset
	if k.QuotaWindowType == "" {
		var binding struct {
			ResetInterval string `json:"reset_interval"`
		}
		if json.Unmarshal(d.EffectiveBudget, &binding) == nil {
			k.QuotaWindowType = binding.ResetInterval
		}
	}
	// Used percentage only when both faces state their numbers — a free
	// key with no credit cap reads unknown, the "—" face.
	if d.Limit != nil && d.LimitRemaining != nil && *d.Limit > 0 {
		k.QuotaUsedPercentage = (*d.Limit - *d.LimitRemaining) / *d.Limit * 100
	}
	// The stated reset: the earliest future resets_at across budgets[] —
	// the provider's own refill boundary (OpenRouter states ISO 8601 UTC;
	// parseQuotaReset normalizes the zone, Q2).
	now := p.now()
	var stated time.Time
	for _, b := range d.Budgets {
		if t, ok := parseQuotaReset(b.ResetsAt); ok && t.After(now) && (stated.IsZero() || t.Before(stated)) {
			stated = t
		}
	}
	k.QuotaResetTimestamp = stated
	return stated, nil
}

func (r *Relay) serveLedger(w http.ResponseWriter, req *http.Request) {
	q := req.URL.Query()
	page, _ := strconv.Atoi(q.Get("page"))
	pageSize, _ := strconv.Atoi(q.Get("page_size"))
	entries, total, size := r.ledger.Query(q.Get("worker"), page, pageSize)
	if entries == nil {
		entries = []Entry{}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"total":     total,
		"page":      max(page, 1),
		"page_size": size,
		"entries":   entries,
	})
}

// serveProxy is the whole forward path: strip /relay/<worker>/<wire>,
// resolve the upstream, forward, and — for the two inspected POST shapes —
// tee the response body so the usage block lands in the ledger while the
// client's bytes stream through unharmed.
func (r *Relay) serveProxy(w http.ResponseWriter, req *http.Request) {
	rest, ok := strings.CutPrefix(req.URL.Path, prefix)
	if !ok {
		http.Error(w, "metricsrelay: bad relay path", http.StatusNotFound)
		return
	}
	worker, remainder, found := strings.Cut(rest, "/")
	if !found || worker == "" || remainder == "" {
		http.Error(w, "metricsrelay: relay path needs /relay/<worker>/<wire>/…", http.StatusNotFound)
		return
	}
	wire, upstreamPath, found := strings.Cut(remainder, "/")
	// The staged base URL always carries at least the upstream's own path
	// prefix, so the CLI's appended suffix follows a real slash; when the
	// upstream has no path prefix, upstreamPath is what the CLI appended
	// after the slash this Cut consumed (possibly empty for a bare-base
	// request).
	if !found {
		http.Error(w, "metricsrelay: relay path needs /relay/<worker>/<wire>/…", http.StatusNotFound)
		return
	}
	if wire != WireAnthropic && wire != WireOpenAI {
		http.Error(w, "metricsrelay: unknown wire "+wire, http.StatusNotFound)
		return
	}
	upstream, queue, alias, cred, regToken, ok := r.registry.Resolve(worker, wire)
	if !ok {
		http.Error(w, "metricsrelay: no live registration for worker "+worker+" on wire "+wire, http.StatusBadGateway)
		return
	}
	// The managed branch (D13's five-step path): a worker whose
	// registration carries the pool marker for this wire resolves through
	// the managed entries — pre-flight, redirect, throttle gate, entry
	// substitution, dry observation. Non-pooled workers never reach it:
	// a worker with its own key/url, or a key_alias riding this same
	// registration, continues below through the unchanged legacy
	// restoration path, its provider rate-limit behavior exactly as
	// before the pool existed (D2 default off).
	if mode, priority, finalReview := r.registry.ManagedMode(worker, wire); mode != "" {
		r.serveManagedProxy(w, req, worker, wire, upstreamPath, queue, regToken, finalReview, priority)
		return
	}
	// The remainder — the upstream's own path prefix plus whatever the CLI
	// appended — is forwarded verbatim: the staged URL reproduced the full
	// path the request would have had without the relay. The registered
	// upstream contributes scheme and host only.
	forward := upstream.Scheme + "://" + upstream.Host + "/" + upstreamPath
	if req.URL.RawQuery != "" {
		forward += "?" + req.URL.RawQuery
	}
	// The attribution encoding rides the credential slot; parsed once here
	// — it decides the credential handling, the ledger entry, and whether
	// the request side joins the content capture. Parsed before the
	// upstream request is built, so the tee below can consult it.
	task, role, round, run, token, keyed := parseAttribution(attributionKey(req, wire))
	// Inspect exactly the two provider-call shapes, whichever upstream
	// path prefix the staged URL carried.
	inspect := req.Method == http.MethodPost &&
		(strings.HasSuffix("/"+upstreamPath, "/chat/completions") ||
			strings.HasSuffix("/"+upstreamPath, "/v1/messages"))
	// A keyed, inspected round's request body tees into the capture on its
	// way upstream — the prompt side -cot renders. The tee never errors
	// the forward: cappedBuffer discards past its bound.
	//
	// The forward is full duplex by shape: the upstream transport reads
	// this request body from its own write goroutine while the response
	// streams back. Without EnableFullDuplex, the server's chunkWriter
	// writeHeader — the first flush of the response — discards-and-closes
	// the not-yet-EOF request body, the write goroutine's next read fails
	// with "http: invalid Read on closed Body", and the transport closes
	// its fresh connection mid-response: a clean-truncation tear of the
	// client's SSE stream with no error surfaced to either side (the
	// shape the inflight overlay tests' held streams caught). A failure
	// here leaves the legacy discard behavior in place — the call is
	// best-effort hardening, never a reason to refuse the round.
	if err := http.NewResponseController(w).EnableFullDuplex(); err != nil {
		log.Printf("metricsrelay: full-duplex forward unavailable: %v", err)
	}
	var reqCap *cappedBuffer
	var body io.Reader = req.Body
	if inspect && keyed {
		reqCap = newCappedBuffer(contentCap)
		body = io.TeeReader(req.Body, reqCap)
	}
	// The upstream leg rides the detached context (forwardContext): the
	// inbound connection's post-upload half-close must not cancel the
	// forward mid-stream (the truncated-SSE tear forwardContext
	// documents), and the deferred cancel releases the leg whatever exit
	// this handler takes — every error return below already wrote its
	// response, and the plain returns happen only after stream() has
	// ended both legs.
	upCtx, cancelUp := forwardContext(req)
	defer cancelUp()
	up, err := http.NewRequestWithContext(upCtx, req.Method, forward, body)
	if err != nil {
		http.Error(w, "metricsrelay: build upstream request: "+err.Error(), http.StatusBadGateway)
		return
	}
	// http.NewRequestWithContext leaves ContentLength unset for a body it
	// did not size itself; without it the forward goes out chunked and a
	// strict upstream may refuse the length-less request.
	up.ContentLength = req.ContentLength
	up.Header = cloneHeaders(req.Header)
	// A transport asked to negotiate gzip transparently unwraps the body —
	// pin identity so the bytes tee'd into the ledger are the client's
	// bytes (same invariant as the tool relay's roundTrip).
	up.Header.Set("Accept-Encoding", "identity")
	// Restore-only and token-gated: the registration's real key goes back
	// into the credential slot exactly when the request presents the
	// registration's secret alongside the synthetic attribution key. The
	// shape alone is forgeable by any on-host process — jailed rounds are
	// exactly that, with loopback access by design — and an ungated
	// restore would let any of them spend any registered worker's key. A
	// credential-less request forwards credential-less: nothing is minted
	// for anyone. A wire registered keyless (OAuth pass-through) forwards
	// the inbound credential untouched once the token checks.
	if keyed {
		if !tokenPresented(token, regToken) {
			http.Error(w, "metricsrelay: keyed round presents no valid registration token", http.StatusUnauthorized)
			return
		}
		if cred != "" {
			setCredential(up.Header, wire, cred)
		}
	}

	start := time.Now()
	var respCap *cappedBuffer
	if keyed && inspect {
		// The keyed round's response side joins the in-flight overlay:
		// from here until the capture files below (or the forward errors)
		// the capture endpoints serve the stream's live extraction — the
		// decode-stream face the -cot views poll mid-call.
		respCap = newCappedBuffer(contentCap)
		ck := captureKey{task, role, round, run}
		r.inflightBegin(ck, reqCap, respCap, start)
		defer r.inflightEnd(ck)
	}
	resp, err := http.DefaultTransport.RoundTrip(up)
	if err != nil {
		log.Printf("metricsrelay: upstream unreachable worker=%s wire=%s: %v", worker, wire, err)
		http.Error(w, "metricsrelay: upstream unreachable", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	hdr := w.Header()
	for k, vv := range resp.Header {
		if inspect && (k == "Content-Length" || k == "Connection") {
			// The tee re-chunks (it cannot know the length up front); a
			// trusted-then-violated Content-Length would truncate the
			// client's body.
			continue
		}
		if !inspect && (k == "Connection" || k == "Keep-Alive") {
			continue
		}
		for _, v := range vv {
			hdr.Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	var buf bytes.Buffer
	if inspect {
		dst := io.Writer(&buf)
		if respCap != nil {
			dst = respCap
		}
		stream(w, io.TeeReader(resp.Body, dst))
	} else {
		stream(w, resp.Body)
	}
	// Only the inspected provider-call shapes are recorded — the ledger is
	// the usage ledger behind `metrics list`'s pages, and every model-list
	// GET or health probe staged through the relay would land as a bare
	// zero-usage row diluting it. Inspected calls are recorded with
	// failures included: Status carries the outcome, and a flood of
	// failures during a provider flap is exactly what this ledger exists
	// to show. Everything else proxies verbatim, unrecorded.
	if inspect {
		respBody := buf.Bytes()
		if respCap != nil {
			respBody = respCap.snapshot()
		}
		e := Entry{
			At:         start,
			Worker:     worker,
			Queue:      queue,
			Alias:      alias,
			Wire:       wire,
			DurationMS: time.Since(start).Milliseconds(),
			Status:     resp.StatusCode,
		}
		// Keyed rounds carry the worker's chosen attribution (parsed above);
		// unkeyed ones left the round's own credentials in place — never
		// second-guessed.
		if keyed {
			e.Task, e.Role, e.Round = task, role, round
		}
		applyUsage(&e, respBody)
		r.ledger.Append(e)
		log.Printf("metricsrelay: recorded worker=%s wire=%s model=%s in=%d out=%d status=%d",
			e.Worker, e.Wire, e.Model, e.InputTokens, e.OutputTokens, e.Status)
		// Keyed rounds capture content beside usage: the round's last
		// provider call carries the whole conversation its -cot renders.
		if keyed {
			r.captures.Put(task, role, round, run, CapturedRound{
				At:       start,
				Prompt:   reqCap.String(),
				Response: assistantText(respBody),
			})
		}
	}
}

// serveManagedProxy is the D13 five-step path for a pooled worker's wire:
// resolve (the marker and its assignment, token check unchanged),
// pre-flight (enabled, dry, expired, serving the request's model, of the
// round's class — each failure redirecting tier-then-LRU among the
// eligible), the throttle gate (per-entry in-flight bounded by max runs,
// priority hold queue, bounded hold then redirect), substitute + forward
// (the serving entry's key and url), and the tee's observation (429-class
// stands the entry down per the D19 taxonomy; the ledger row stamps the
// serving alias). The round's attribution role maps
// onto the key class (review roles → reviewer; everything else, and a
// final-review round under a closed slim.final_review gate, → dev).
func (r *Relay) serveManagedProxy(w http.ResponseWriter, req *http.Request, worker, wire, upstreamPath, queue, regToken string, finalReview bool, priority int) {
	if r.pool == nil {
		// Memory mode wires no pool: answer the same shaped pool_error a
		// store-less pool's acquire refuses with, so a managed worker's
		// rounds fail loudly and legibly rather than as a bare 500.
		writePoolRefusal(w, &poolRefusal{http.StatusInternalServerError, poolCodeError, errNoPoolStore.Error(), false})
		return
	}
	// The token check is unchanged: the managed path substitutes a pool
	// key into the request, and the substitution is gated exactly like
	// the legacy restoration it extends — a keyed round presenting the
	// registration's secret. An unkeyed request has no worker credential
	// behind it (a managed worker registers no local key to pass
	// through), so it answers unauthorized rather than spend a pool key
	// ungated.
	task, role, round, run, token, keyed := parseAttribution(attributionKey(req, wire))
	if !keyed || !tokenPresented(token, regToken) {
		http.Error(w, "metricsrelay: managed wire presents no valid registration token", http.StatusUnauthorized)
		return
	}
	inspect := req.Method == http.MethodPost &&
		(strings.HasSuffix("/"+upstreamPath, "/chat/completions") ||
			strings.HasSuffix("/"+upstreamPath, "/v1/messages"))
	// Pre-flight wants the request's model (serves the model?), so an
	// inspected request's body buffers up front — the same bytes replay
	// upstream, and a keyed round's capture keeps them. Bodies past the
	// cap forward from the buffered head plus the live remainder; their
	// model reads unparsed and selection skips the model constraint.
	// ponytail: the model field has sat first in both wires' request
	// shapes so far — a body that big is a capture-truncating outlier
	// already.
	var head []byte
	var reqCap *cappedBuffer
	var body io.Reader = req.Body
	if inspect {
		b, err := io.ReadAll(io.LimitReader(req.Body, managedBodyCap))
		if err != nil {
			http.Error(w, "metricsrelay: read request body: "+err.Error(), http.StatusBadRequest)
			return
		}
		head = b
		body = io.MultiReader(bytes.NewReader(head), req.Body)
		if keyed {
			reqCap = newCappedBuffer(contentCap)
			reqCap.Write(head)
		}
	}
	model := requestModel(head)
	// Resolve: pool mode rides the worker's assignment hint (the relay
	// never rewrites it — the ephemeral scan below is what serves when
	// the hint misses, D13). The hint is per class: the round's role maps
	// onto the key class and the read targets that class's row, so review
	// rounds carry their own locality hint. The final-review gate rides
	// the registration (default true).
	class := classForRole(role, finalReview)
	preferred := ""
	// A store-less pool (NewPool(nil)) has nothing to read the hint from:
	// skip the read rather than dereference the nil store — acquire below
	// refuses it with the same loud pool_error.
	if r.pool.store != nil {
		if alias, found, err := r.pool.store.Assignment(worker, wire, class); err != nil {
			log.Printf("metricsrelay: assignment read worker=%s wire=%s class=%s: %v", worker, wire, class, err)
		} else if found {
			preferred = alias
		}
	}
	k, release, ref := r.pool.acquire(worker, wire, model, preferred, class, priority)
	if ref != nil {
		if ref.code == poolCodeDry {
			// A full-pool-dry refusal feeds the pool's stopped FIFO (D16).
			// Seats never enter it (D20). Both dry flavors ride the one
			// pool_dry wire face; the saturated marker (every key at cap,
			// none dry) labels its stop pool-saturated (D18 audit pin A3),
			// the rest all-dry.
			reason := StopReasonAllDry
			if ref.saturated {
				reason = StopReasonPoolSaturation
			}
			r.pool.PushStop(PoolStop{Wire: wire, Worker: worker, Priority: priority, Reason: reason, At: time.Now()})
		}
		log.Printf("metricsrelay: pool refusal worker=%s wire=%s model=%q class=%s: %s",
			worker, wire, model, class, ref.message)
		writePoolRefusal(w, ref)
		return
	}
	defer release()
	start := time.Now()
	forward, ok := entryForward(k, upstreamPath, req.URL.RawQuery)
	if !ok {
		http.Error(w, "metricsrelay: serving entry url has no scheme/host", http.StatusBadGateway)
		return
	}
	var respCap *cappedBuffer
	if keyed && inspect {
		// The keyed round's response side joins the in-flight overlay:
		// from here until observeManaged files the capture (or the
		// forward errors) the capture endpoints serve the stream's live
		// extraction — the decode-stream face the -cot views poll
		// mid-call.
		respCap = newCappedBuffer(contentCap)
		ck := captureKey{task, role, round, run}
		r.inflightBegin(ck, reqCap, respCap, start)
		defer r.inflightEnd(ck)
	}
	fr, ok := r.forwardManaged(w, req, forward, body, wire, k.Key, inspect, respCap)
	if !ok {
		return
	}
	rec := managedRecord{
		worker:   worker,
		queue:    queue,
		task:     task,
		role:     role,
		round:    round,
		run:      run,
		keyed:    true,
		inspect:  inspect,
		reqCap:   reqCap,
		consumer: ConsumerWorker,
	}
	r.observeManaged(wire, k, rec, start, fr)
}

// managedRecord carries what one managed request's ledger row and capture
// need beyond the serving entry — worker (or seat pseudo-worker), queue,
// the keyed attribution, the request-side capture buffer, and whether the
// shape is one of the inspected provider calls (only those are recorded;
// see forward's ledger comment).
type managedRecord struct {
	worker   string
	queue    string
	task     string
	role     string
	round    string
	run      string
	keyed    bool
	inspect  bool
	reqCap   *cappedBuffer
	consumer string
}

// forwardResult is what the observer needs from a completed forward.
type forwardResult struct {
	status     int
	retryAfter string
	body       []byte // inspected shapes only
	headers    http.Header
}

// entryUpstreamPath is the base-path composition's one helper (BP-B, the
// version-slot rule): the staged relay path's remainder — the upstream's
// own path prefix plus whatever the CLI appended — carries the wire's
// version slot as its leading v1 segment (v1/chat/completions on the
// openai wire, v1/messages on the anthropic), and a path-bearing entry's
// base path replaces that slot, so a provider prefix (…/api/coding/paas/v4,
// …/compatibility/v1) lands the request on the provider's real endpoint.
// A remainder that does not start with v1/ prefixes verbatim (fallback),
// and a bare-origin entry keeps the default /v1 slot, composing exactly
// as the pre-base-path relay did. entryForward, probeOnce, and the models
// listing all shape their path through this one helper — a probe
// certifies the exact path serving dials.
func entryUpstreamPath(u *url.URL, remainder string) string {
	if u.Path == "" || u.Path == "/" {
		return "/" + remainder
	}
	base := strings.TrimSuffix(u.Path, "/")
	if remainder == "v1" {
		return base
	}
	if rest, ok := strings.CutPrefix(remainder, "v1/"); ok {
		return base + "/" + rest
	}
	return base + "/" + remainder
}

// entryForward composes the upstream URL from the serving entry:
// scheme://host plus the entry's base path composed with the staged
// path's remainder through entryUpstreamPath's version-slot rule — the
// upstream's own path prefix (after the slot) plus whatever the CLI
// appended forwards, the same composition the registered upstream gets.
func entryForward(k *ManagedKey, upstreamPath, rawQuery string) (string, bool) {
	u, err := url.Parse(k.URL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "", false
	}
	forward := u.Scheme + "://" + u.Host + entryUpstreamPath(u, upstreamPath)
	if rawQuery != "" {
		forward += "?" + rawQuery
	}
	return forward, true
}

// forwardManaged substitutes the serving entry's credential into the
// clone of the inbound request, sends it upstream, streams the response
// back (teeing the body when the shape is inspected — into respCap, the
// in-flight overlay's buffer, when one is handed over; seats pass nil and
// tee nowhere persistent), and returns what the observer needs. ok is
// false when the forward never happened — the error response is already
// written.
func (r *Relay) forwardManaged(w http.ResponseWriter, req *http.Request, forward string, body io.Reader, wire, key string, inspect bool, respCap *cappedBuffer) (forwardResult, bool) {
	// The upstream leg rides the detached context (forwardContext), same
	// as the legacy path: the inbound connection's post-upload half-close
	// must not cancel the forward mid-stream (the truncated-SSE tear
	// forwardContext documents), and the deferred cancel releases the leg
	// whatever exit this handler takes — forwardManaged answers 502 on
	// its error exits and streams to completion before the observer runs.
	// The forward is also full duplex by shape (the legacy path's
	// EnableFullDuplex comment carries the tear this prevents): without
	// it the server closes the still-unread request-body remainder at the
	// response's first flush, the transport's write goroutine dies on the
	// closed-body read, and the fresh upstream connection tears down
	// mid-response. A failure leaves the legacy behavior — best-effort
	// hardening, never a reason to refuse the round.
	if err := http.NewResponseController(w).EnableFullDuplex(); err != nil {
		log.Printf("metricsrelay: full-duplex forward unavailable: %v", err)
	}
	upCtx, cancelUp := forwardContext(req)
	defer cancelUp()
	up, err := http.NewRequestWithContext(upCtx, req.Method, forward, body)
	if err != nil {
		http.Error(w, "metricsrelay: build upstream request: "+err.Error(), http.StatusBadGateway)
		return forwardResult{}, false
	}
	// http.NewRequestWithContext leaves ContentLength unset for a body it
	// did not size itself; without it the forward goes out chunked and a
	// strict upstream may refuse the length-less request.
	up.ContentLength = req.ContentLength
	up.Header = cloneHeaders(req.Header)
	// A transport asked to negotiate gzip transparently unwraps the body —
	// pin identity so the bytes tee'd into the ledger are the client's
	// bytes (same invariant as the legacy path).
	up.Header.Set("Accept-Encoding", "identity")
	setCredential(up.Header, wire, key)
	resp, err := http.DefaultTransport.RoundTrip(up)
	if err != nil {
		log.Printf("metricsrelay: upstream unreachable wire=%s: %v", wire, err)
		http.Error(w, "metricsrelay: upstream unreachable", http.StatusBadGateway)
		return forwardResult{}, false
	}
	defer resp.Body.Close()
	hdr := w.Header()
	forwardHeaders := http.Header{}
	for k, vv := range resp.Header {
		if inspect && (k == "Content-Length" || k == "Connection") {
			// The tee re-chunks (it cannot know the length up front); a
			// trusted-then-violated Content-Length would truncate the
			// client's body.
			continue
		}
		if !inspect && (k == "Connection" || k == "Keep-Alive") {
			continue
		}
		for _, v := range vv {
			hdr.Add(k, v)
			forwardHeaders.Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	var buf bytes.Buffer
	if inspect {
		dst := io.Writer(&buf)
		if respCap != nil {
			dst = respCap
		}
		stream(w, io.TeeReader(resp.Body, dst))
		fwdBody := buf.Bytes()
		if respCap != nil {
			fwdBody = respCap.snapshot()
		}
		return forwardResult{
			status:     resp.StatusCode,
			retryAfter: resp.Header.Get("Retry-After"),
			body:       fwdBody,
			headers:    forwardHeaders,
		}, true
	}
	stream(w, resp.Body)
	return forwardResult{
		status:     resp.StatusCode,
		retryAfter: resp.Header.Get("Retry-After"),
		headers:    forwardHeaders,
	}, true
}

// observeManaged lands a completed managed forward's observations: the
// D19 dry mark the classifier produces from the raw response — the relay
// owns the dry state (D25), so the mark happens here, at the only point
// the raw 429-class response is in hand, and for uninspected shapes too
// (status and Retry-After are shape-independent) — and, for the inspected
// provider-call shapes only, the usage ledger row stamped with the
// serving entry's alias and the consumer type (attribution per key even
// when redirected) and the keyed round's capture. Uninspected calls stay
// unrecorded for the reason serveProxy's tee gives: this ledger is the
// usage ledger behind `metrics list`, not a request log.
func (r *Relay) observeManaged(wire string, k *ManagedKey, rec managedRecord, start time.Time, fr forwardResult) {
	if rec.inspect {
		e := Entry{
			At:           start,
			Worker:       rec.worker,
			Queue:        rec.queue,
			Alias:        k.Alias,
			Wire:         wire,
			DurationMS:   time.Since(start).Milliseconds(),
			Status:       fr.status,
			ConsumerType: rec.consumer,
		}
		if rec.keyed {
			e.Task, e.Role, e.Round = rec.task, rec.role, rec.round
		}
		applyUsage(&e, fr.body)
		r.ledger.Append(e)
		log.Printf("metricsrelay: recorded worker=%s wire=%s key=%s model=%s in=%d out=%d status=%d",
			e.Worker, e.Wire, e.Alias, e.Model, e.InputTokens, e.OutputTokens, e.Status)
		if rec.keyed {
			// Keyed rounds capture content beside usage: the round's last
			// provider call carries the whole conversation its -cot renders.
			r.captures.Put(rec.task, rec.role, rec.round, rec.run, CapturedRound{
				At:       start,
				Prompt:   rec.reqCap.String(),
				Response: assistantText(fr.body),
			})
		}
	}
	now := time.Now()
	// Header observation first (Scope 4 item 6): the quota triple
	// refreshes from the response's headers before the dry mark, so a dry
	// event that carried no stated reset of its own still derives its
	// boundary from the observed one (UQ9) — a classifier-stated reset
	// always wins below, per declaredWindowMark's order.
	r.pool.observeQuotaHeadersFromResponse(k, fr.headers)
	if kind, until, dry := classifyDry(fr.status, fr.retryAfter, fr.body, now); dry {
		// A declared quota_window shapes the boundary (semantics (a),
		// D2 precedence).
		kind, until = declaredWindowMark(k, kind, until, now)
		r.pool.markDry(k.Alias, kind, until, now)
		// D3's uniform protocol: any serving-path 429 schedules a
		// quota-status probe ~1 minute out — the probe's own output
		// re-classifies the face (quota exhaustion vs rate-limit noise)
		// and supplies the refresh stamp. The billing faces never poll
		// again: the ones that mark without a 429 never reach this gate,
		// and the one that arrives as a 429 (OpenAI's prepaid
		// insufficient_quota) is permanent — the kind guard holds it out.
		// The in-flight-budget 402 carries its own Retry-After — neither
		// schedules.
		if fr.status == http.StatusTooManyRequests && kind != DryPermanent {
			r.pool.schedule429Recheck(k.Alias, now)
		}
	}
}

// observeQuotaHeaders is the header observation's struct-only core: it
// refreshes k's quota triple from the reset-bearing and usage-bearing
// header families (matched by name, case-insensitively; absent headers
// leave the triple untouched — nulls are never written over known values;
// a naive reset stamp parses through parseQuotaReset's UTC+8
// normalization) and reports whether anything was observed. It writes
// nothing anywhere — the persist (SetKeyQuotaState) is the wrapper's, so
// the dash's ad-hoc check can observe into a caller-owned struct alone
// (CK-D).
func observeQuotaHeaders(k *ManagedKey, headers http.Header, now time.Time) bool {
	beforeType, beforePct, beforeReset := k.QuotaWindowType, k.QuotaUsedPercentage, k.QuotaResetTimestamp
	for _, name := range quotaResetHeaders {
		if raw := headers.Get(name); raw != "" {
			if t, ok := parseQuotaReset(raw); ok && t.After(now) &&
				(k.QuotaResetTimestamp.IsZero() || k.QuotaResetTimestamp.Before(t)) {
				k.QuotaResetTimestamp = t
			}
			break
		}
	}
	// The used percentage derives from a remaining+limit pair when both
	// ride along — for entries with no declared provider (UQ7) and for
	// the reactive-only providers (claude, openai), whose headers are
	// the only quota source there is (no endpoint read owns the value).
	// A declared endpoint format's read owns the value for the rest.
	if k.QuotaFormat == "" || k.QuotaFormat == QuotaFormatClaude || k.QuotaFormat == QuotaFormatOpenAI {
		for _, pair := range quotaUsageHeaderPairs {
			remaining, rerr := strconv.ParseFloat(headers.Get(pair[0]), 64)
			limit, lerr := strconv.ParseFloat(headers.Get(pair[1]), 64)
			if rerr == nil && lerr == nil && limit > 0 && remaining >= 0 && remaining <= limit {
				k.QuotaUsedPercentage = (limit - remaining) / limit * 100
				break
			}
		}
	}
	return k.QuotaWindowType != beforeType || k.QuotaUsedPercentage != beforePct || !k.QuotaResetTimestamp.Equal(beforeReset)
}

// observeQuotaHeadersFromResponse reads the quota-state header families
// from one response — the proxy pass-through and every probe path land
// here — refreshing the entry's quota triple through observeQuotaHeaders'
// struct-only face and persisting it when the observation changed it
// (SetKeyQuotaState), so an observation racing a dry mark never reverts
// either side. The bool reports whether anything was observed.
func (p *Pool) observeQuotaHeadersFromResponse(k *ManagedKey, headers http.Header) bool {
	if headers == nil {
		return false
	}
	changed := observeQuotaHeaders(k, headers, p.now())
	if changed && p.store != nil {
		if err := p.store.SetKeyQuotaState(k.Alias, k.QuotaWindowType, k.QuotaUsedPercentage, k.QuotaResetTimestamp); err != nil {
			log.Printf("metricsrelay: quota state %s: %v", k.Alias, err)
		}
	}
	return changed
}

// serveSeatProxy is the seat path (D20): /seat/<seat>/<wire><upstream-path>
// beside the worker proxies. The seat's optional Bearer secret gates the
// endpoint (set ⇒ required and matched; unset ⇒ open — the listener is
// loopback-only, the decided posture); its one bound key resolves through
// the identical D13 pipeline, with redirect allowed on a bound key that
// is dry, expired, disabled, or not serving the model. Attribution is the
// seat:<name> pseudo-worker; nothing else of the pool machinery applies
// to a seat — no assignment residency, no worker budget, no revival FIFO.
func (r *Relay) serveSeatProxy(w http.ResponseWriter, req *http.Request) {
	rest, ok := strings.CutPrefix(req.URL.Path, seatPrefix)
	seat, remainder, seatFound := strings.Cut(rest, "/")
	wire, upstreamPath, wireFound := strings.Cut(remainder, "/")
	if !ok || !seatFound || !wireFound || seat == "" ||
		(wire != WireAnthropic && wire != WireOpenAI) {
		http.Error(w, "metricsrelay: seat path needs /seat/<seat>/<wire>/…", http.StatusNotFound)
		return
	}
	if !r.poolReady(w) {
		return
	}
	st, found, err := r.pool.store.Seat(seat)
	if err != nil {
		http.Error(w, "metricsrelay: "+err.Error(), http.StatusInternalServerError)
		return
	}
	if !found || !st.Enabled {
		http.Error(w, "metricsrelay: no such seat (or it is disabled)", http.StatusNotFound)
		return
	}
	if st.BoundAlias == "" {
		// A seat with no bound key cannot serve: refuse loud instead of
		// letting an empty alias reach the pool as an unknown key.
		http.Error(w, fmt.Sprintf("metricsrelay: seat %q has no bound key — bind one on the Keys screen", st.Name), http.StatusBadRequest)
		return
	}
	if st.Secret != "" {
		auth := req.Header.Get("Authorization")
		bearer, _ := strings.CutPrefix(auth, "Bearer ")
		if !tokenPresented(strings.TrimSpace(bearer), st.Secret) {
			http.Error(w, "metricsrelay: seat presents no valid secret", http.StatusUnauthorized)
			return
		}
		if wire == WireAnthropic {
			// The anthropic wire's credential slot is X-Api-Key — the
			// secret rode Authorization only for this gate and must not
			// forward upstream (the forward substitutes the entry's key
			// into X-Api-Key; nothing upstream should see the seat's).
			req.Header.Del("Authorization")
		}
	}
	inspect := req.Method == http.MethodPost &&
		(strings.HasSuffix("/"+upstreamPath, "/chat/completions") ||
			strings.HasSuffix("/"+upstreamPath, "/v1/messages"))
	// Same model read as the worker path; seats have no per-round
	// attribution, so no capture rides the buffer.
	var head []byte
	var body io.Reader = req.Body
	if inspect {
		b, err := io.ReadAll(io.LimitReader(req.Body, managedBodyCap))
		if err != nil {
			http.Error(w, "metricsrelay: read request body: "+err.Error(), http.StatusBadRequest)
			return
		}
		head = b
		body = io.MultiReader(bytes.NewReader(head), req.Body)
	}
	model := requestModel(head)
	pseudo := "seat:" + st.Name
	// The seat's class is its bound key's — the role signal the seat's
	// traffic does not carry. Resolution (and redirect) happens within
	// that class only: a seat bound to a reviewer entry rides reviewer
	// entries, a dev-bound seat dev ones. A binding naming a deleted key
	// has no class to derive, so it rides the default class.
	bound, boundFound, err := r.pool.store.Key(st.BoundAlias)
	if err != nil {
		http.Error(w, "metricsrelay: "+err.Error(), http.StatusInternalServerError)
		return
	}
	var class string
	if boundFound {
		class = classWord(bound.RoleClass)
	}
	k, release, ref := r.pool.acquire(pseudo, wire, model, st.BoundAlias, class, st.Priority)
	if ref != nil {
		log.Printf("metricsrelay: pool refusal seat=%s wire=%s model=%q: %s", st.Name, wire, model, ref.message)
		writePoolRefusal(w, ref)
		return
	}
	defer release()
	start := time.Now()
	forward, ok := entryForward(k, upstreamPath, req.URL.RawQuery)
	if !ok {
		http.Error(w, "metricsrelay: serving entry url has no scheme/host", http.StatusBadGateway)
		return
	}
	fr, ok := r.forwardManaged(w, req, forward, body, wire, k.Key, inspect, nil)
	if !ok {
		return
	}
	rec := managedRecord{worker: pseudo, inspect: inspect, consumer: ConsumerSeat}
	r.observeManaged(wire, k, rec, start, fr)
}

// requestModel reads the model field off a buffered request body — the
// pre-flight's model dimension. A body that is not the plain JSON both
// inspected shapes carry (including one truncated at the buffer cap)
// reads "".
func requestModel(body []byte) string {
	var head struct {
		Model string `json:"model"`
	}
	if json.Unmarshal(body, &head) == nil {
		return head.Model
	}
	return ""
}

// writePoolRefusal answers with the loud JSON error shape the provider
// CLIs render: the type field carries the taxonomy face (pool_config vs
// pool_dry) and the message names the model and the pool state (D17-4).
func writePoolRefusal(w http.ResponseWriter, ref *poolRefusal) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(ref.status)
	json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]string{"type": ref.code, "message": ref.message},
	})
}

// poolReady gates every pool-backed endpoint: without a wired pool (the
// default, D2) they answer unavailable rather than pretend.
func (r *Relay) poolReady(w http.ResponseWriter) bool {
	if r.pool == nil || r.pool.store == nil {
		http.Error(w, "metricsrelay: no managed pool wired", http.StatusServiceUnavailable)
		return false
	}
	return true
}

// stream copies body to w, flushing after every chunk so SSE arrives as
// it is produced.
func stream(w http.ResponseWriter, body io.Reader) {
	flusher, _ := w.(http.Flusher)
	buf := make([]byte, 32*1024)
	for {
		n, err := body.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if err != nil {
			return
		}
	}
}

// hopHeaders are stripped from the forwarded request (RFC 7230 §6.1):
// they shape one connection, not the message.
var hopHeaders = []string{
	"Connection", "Proxy-Connection", "Keep-Alive", "TE", "Trailer",
	"Transfer-Encoding", "Upgrade",
}

// forwardContext detaches the upstream leg from the inbound request's
// exact context: it carries the client's cancellation values but not the
// inbound connection's cancellation or deadline — the relay cancels it
// itself, when its own serving leg ends. Binding the upstream leg to
// req.Context() lets a reverse-proxy client's legitimate post-upload
// TCP half-close (the documented behavior of Go's own transport, RFC
// 9110 §8.6: a request with a fully-read body may close its direction
// while still reading the response) cancel the upstream mid-stream, so
// the client sees a truncated SSE body that just stops after the bytes
// already flushed — a wedge-shaped tear with no error reported to
// either side. The relay is never a pass-through that relies on client
// teardown: every path that stops a forward calls the relay back to
// write 502 into w or returns from the handler, and the deferred
// resp.Body.Close ends the upstream leg. The cancel is unconditional —
// a per-request value is never retained beyond its handler.
func forwardContext(req *http.Request) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(req.Context()))
	return ctx, cancel
}

func cloneHeaders(h http.Header) http.Header {
	out := h.Clone()
	for _, k := range hopHeaders {
		out.Del(k)
	}
	return out
}

// attributionKey reads the credential slot the wire puts its API key in:
// x-api-key on the anthropic wire, the Bearer token on the openai wire.
// An OAuth bearer (unkeyed round) arrives here too and simply never parses
// as the synthetic shape.
func attributionKey(req *http.Request, wire string) string {
	if wire == WireAnthropic {
		return req.Header.Get("X-Api-Key")
	}
	auth := req.Header.Get("Authorization")
	if bearer, ok := strings.CutPrefix(auth, "Bearer "); ok {
		return strings.TrimSpace(bearer)
	}
	return auth
}

// setCredential writes key into the credential slot the wire reads — the
// restore half of attributionKey.
func setCredential(h http.Header, wire, key string) {
	if wire == WireAnthropic {
		h.Set("X-Api-Key", key)
		return
	}
	h.Set("Authorization", "Bearer "+key)
}

// parseAttribution splits the worker's synthetic per-round key
// (task-<id>-role-<role>-round-<n>[-run-<runID>], optionally -rk-<token>
// staged by the worker) into its parts; keyed is false for anything that
// is not that shape — an OAuth bearer, a plain API key, garbage. The task
// id's sanitization (worker-side) excludes "-" for exactly this parse:
// the first "-role-" always starts the role part. The -run- segment (the
// Temporal run id — a UUID, dashes and all) is optional so a key staged
// by a pre-run worker binary still parses — it files under an empty run,
// the old three-part behavior. The token is the split-off tail,
// restore-gating in serveProxy; the round and run parts stay clean of it
// for the capture key. Split order: the -rk- cut runs first (the token
// is hex and never carries the marker, so an activity id containing
// "-rk-" still parses), and the -run- cut is last, taking the remainder
// whole — the run id's dashes survive it.
func parseAttribution(key string) (task, role, round, run, token string, keyed bool) {
	rest, ok := strings.CutPrefix(key, "task-")
	if !ok {
		return "", "", "", "", "", false
	}
	taskPart, rest2, ok := strings.Cut(rest, "-role-")
	if !ok {
		return "", "", "", "", "", false
	}
	rolePart, roundPart, ok := strings.Cut(rest2, "-round-")
	if !ok || taskPart == "" || rolePart == "" || roundPart == "" {
		return "", "", "", "", "", false
	}
	if i := strings.LastIndex(roundPart, "-rk-"); i >= 0 {
		token, roundPart = roundPart[i+len("-rk-"):], roundPart[:i]
	}
	roundPart, run, _ = strings.Cut(roundPart, "-run-")
	return taskPart, rolePart, roundPart, run, token, true
}

// wireUsage is either wire's usage block: the anthropic field names are
// primary, the openai prompt/completion names map onto the same slots.
// Pointers, not ints, so an absent field is distinguishable from a zero
// one — a message_delta carrying only output_tokens must not zero the
// input side message_start already set.
type wireUsage struct {
	InputTokens              *int64 `json:"input_tokens"`
	OutputTokens             *int64 `json:"output_tokens"`
	CacheReadInputTokens     *int64 `json:"cache_read_input_tokens"`
	CacheCreationInputTokens *int64 `json:"cache_creation_input_tokens"`
	PromptTokens             *int64 `json:"prompt_tokens"`
	CompletionTokens         *int64 `json:"completion_tokens"`
	PromptTokensDetails      *struct {
		CachedTokens *int64 `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
}

// present reports whether the block carried any token count at all — a
// plain-JSON body without a usage block (a model list, an error object)
// must not be mistaken for one.
func (u *wireUsage) present() bool {
	if u.PromptTokensDetails != nil && u.PromptTokensDetails.CachedTokens != nil {
		return true
	}
	return u.InputTokens != nil || u.OutputTokens != nil ||
		u.CacheReadInputTokens != nil || u.CacheCreationInputTokens != nil ||
		u.PromptTokens != nil || u.CompletionTokens != nil
}

// applyUsage extracts the usage block from a buffered response body —
// either wire's plain-JSON shape or its SSE chunk stream — into e. A body
// that is neither shape (an error page) leaves e untouched.
func applyUsage(e *Entry, body []byte) {
	// Plain JSON first: a non-streaming response on either wire.
	var plain struct {
		Model string    `json:"model"`
		Usage wireUsage `json:"usage"`
	}
	if json.Unmarshal(body, &plain) == nil && plain.Usage.present() {
		e.Model = plain.Model
		setTokens(e, &plain.Usage)
		return
	}
	// SSE: walk the stream's data payloads. Anthropic reports the input
	// side in message_start's message.usage and the output side in each
	// message_delta's (cumulative) usage; openai reports a whole usage
	// block on the (single) chunk that carries one, and every chunk names
	// its model.
	for _, line := range strings.Split(string(body), "\n") {
		payload, ok := strings.CutPrefix(strings.TrimSpace(line), "data:")
		if !ok {
			continue
		}
		payload = strings.TrimSpace(payload)
		if payload == "" || payload == "[DONE]" {
			continue
		}
		var chunk struct {
			Model string `json:"model"`
			// Choices is the openai chunk's payload side. Only a chunk that
			// carries payload vouches for the model name it names: model
			// hosts emit synthetic SSE keepalive frames naming a non-model
			// while a request waits (omlx streams a model literally named
			// "keepalive" while a model loads, and again during generation
			// stalls), and a stream killed in that phase must not record
			// the phantom name as a live model's row. An explicit null
			// tool_calls carries none — RawMessage keeps the literal
			// bytes, so the guard rejects the null literal outright.
			Choices []struct {
				Delta struct {
					Content          string          `json:"content"`
					ReasoningContent string          `json:"reasoning_content"`
					ToolCalls        json.RawMessage `json:"tool_calls"`
				} `json:"delta"`
				FinishReason string `json:"finish_reason"`
			} `json:"choices"`
			Message *struct {
				Model string    `json:"model"`
				Usage wireUsage `json:"usage"`
			} `json:"message"`
			Usage *wireUsage `json:"usage"`
		}
		if json.Unmarshal([]byte(payload), &chunk) != nil {
			continue
		}
		if chunk.Message != nil {
			if chunk.Message.Model != "" {
				e.Model = chunk.Message.Model
			}
			setTokens(e, &chunk.Message.Usage)
		}
		serves := chunk.Usage != nil
		for _, c := range chunk.Choices {
			if c.Delta.Content != "" || c.Delta.ReasoningContent != "" ||
				(len(c.Delta.ToolCalls) > 0 && string(c.Delta.ToolCalls) != "null") ||
				c.FinishReason != "" {
				serves = true
				break
			}
		}
		if chunk.Model != "" && serves {
			e.Model = chunk.Model
		}
		if chunk.Usage != nil {
			setTokens(e, chunk.Usage)
		}
	}
}

// setTokens maps a usage block onto the entry, openai's prompt/completion
// naming included; the pointer-nil discipline in wireUsage keeps an absent
// field from zeroing one an earlier chunk set.
func setTokens(e *Entry, u *wireUsage) {
	if u.InputTokens != nil {
		e.InputTokens = *u.InputTokens
	}
	if u.PromptTokens != nil {
		e.InputTokens = *u.PromptTokens
	}
	if u.OutputTokens != nil {
		e.OutputTokens = *u.OutputTokens
	}
	if u.CompletionTokens != nil {
		e.OutputTokens = *u.CompletionTokens
	}
	if u.CacheReadInputTokens != nil {
		e.CacheReadTokens = *u.CacheReadInputTokens
	}
	if u.CacheCreationInputTokens != nil {
		e.CacheWriteTokens = *u.CacheCreationInputTokens
	}
	if u.PromptTokensDetails != nil && u.PromptTokensDetails.CachedTokens != nil {
		e.CacheReadTokens = *u.PromptTokensDetails.CachedTokens
	}
}

// keyUpsert is the key CRUD endpoint's body: the entry's configuration
// face. Dry state and last-used never ride it — an edit preserves the
// entry's live state; the re-enable action is the dry state's writer.
type keyUpsert struct {
	Alias      string     `json:"alias"`
	Wire       string     `json:"wire"`
	RoleClass  string     `json:"role_class,omitempty"`
	URL        string     `json:"url"`
	Key        string     `json:"key"`
	Models     []string   `json:"models"`
	Tier       int        `json:"tier"`
	MaxWorkers int        `json:"max_workers"`
	MaxRuns    int        `json:"max_runs"`
	Enabled    *bool      `json:"enabled"`
	ExpiresAt  *time.Time `json:"expires_at"`
}

// serveKeysCollection answers GET (the screen's list — every entry's
// runtime face, key material masked) and POST (an upsert: create, or an
// edit that preserves the live dry/last-used state).
func (r *Relay) serveKeysCollection(w http.ResponseWriter, req *http.Request) {
	if !r.poolReady(w) {
		return
	}
	switch req.Method {
	case http.MethodGet:
		views := r.pool.Snapshot()
		if views == nil {
			views = []KeyStatus{}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"keys": views})
	case http.MethodPost:
		var up keyUpsert
		if err := json.NewDecoder(req.Body).Decode(&up); err != nil {
			http.Error(w, "metricsrelay: bad key body: "+err.Error(), http.StatusBadRequest)
			return
		}
		stored, found, err := r.pool.store.Key(up.Alias)
		if err != nil {
			http.Error(w, "metricsrelay: "+err.Error(), http.StatusInternalServerError)
			return
		}
		// The Decision API pair is not pool CRUD-able (D12): the decision
		// wire is the dash's Decision API section's alone, and a pool
		// body may not clobber the stored entry — the same refusals the
		// dash's pool handlers answer, so every write path enforces the
		// reservation.
		if up.Wire == WireDecision {
			http.Error(w, fmt.Sprintf("metricsrelay: the decision wire is the Decision API entry's (%s) — write the entry through the dash's Decision API section, not the key pool", DecisionAlias), http.StatusBadRequest)
			return
		}
		if found && stored.Wire == WireDecision {
			http.Error(w, fmt.Sprintf("metricsrelay: %s is the Decision API entry — not a pool key; the dash's Decision API section owns the row", up.Alias), http.StatusBadRequest)
			return
		}
		k := ManagedKey{
			Alias:      up.Alias,
			Wire:       up.Wire,
			RoleClass:  up.RoleClass,
			URL:        up.URL,
			Key:        up.Key,
			Models:     cleanModels(up.Models),
			Tier:       up.Tier,
			MaxWorkers: up.MaxWorkers,
			MaxRuns:    up.MaxRuns,
			ExpiresAt:  up.ExpiresAt,
			UpdatedAt:  time.Now(),
		}
		if found {
			// An edit: the alias's enrollment age and its live state
			// survive; only what the body names changes. Expiry edits are
			// the D23 revival — clearing or future-dating returns an
			// expired entry to the pool with no probe and no re-enable.
			k.CreatedAt = stored.CreatedAt
			k.DryKind, k.DryUntil, k.DrySince = stored.DryKind, stored.DryUntil, stored.DrySince
			k.LastUsed = stored.LastUsed
			k.Enabled = stored.Enabled
			if up.Enabled != nil {
				k.Enabled = *up.Enabled
			}
		} else {
			// A create defaults to enabled.
			k.Enabled = up.Enabled == nil || *up.Enabled
		}
		if err := r.pool.store.PutKey(k); err != nil {
			http.Error(w, "metricsrelay: "+err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "metricsrelay: keys answers GET and POST", http.StatusMethodNotAllowed)
	}
}

// cleanModels trims whitespace and drops empties from a models list.
func cleanModels(models []string) []string {
	var out []string
	for _, m := range models {
		if m = strings.TrimSpace(m); m != "" {
			out = append(out, m)
		}
	}
	return out
}

// serveKeyItem answers DELETE /keys/<alias> (refused while consumed —
// assignments and seats named — unless ?force=1, which cascades the
// assignments per the D18 confirm) and POST /keys/<alias>/reenable (the
// screen's dry re-enable: clears the dry state and enables; inert for an
// expired entry, whose revival is the expiry edit, D23).
func (r *Relay) serveKeyItem(w http.ResponseWriter, req *http.Request) {
	if !r.poolReady(w) {
		return
	}
	alias, action, hasAction := strings.Cut(strings.TrimPrefix(req.URL.Path, "/keys/"), "/")
	switch {
	case req.Method == http.MethodDelete && !hasAction && alias != "":
		k, found, err := r.pool.store.Key(alias)
		if err != nil {
			http.Error(w, "metricsrelay: "+err.Error(), http.StatusInternalServerError)
			return
		}
		if !found {
			http.Error(w, "metricsrelay: no such key "+alias, http.StatusNotFound)
			return
		}
		// The Decision API row is not pool CRUD-able (D12) — the pool's
		// delete would take the repair layer's endpoint out behind its
		// section's back.
		if k.Wire == WireDecision {
			http.Error(w, fmt.Sprintf("metricsrelay: %s is the Decision API entry — not a pool key; the dash's Decision API section owns the row", alias), http.StatusBadRequest)
			return
		}
		// The confirm's reads are the guard, not display: a store error
		// must fail the delete loud, or the empty lists it yields would
		// wave a consumed key through without the ?force=1 confirm.
		as, err := r.pool.store.Assignments()
		if err != nil {
			http.Error(w, "metricsrelay: "+err.Error(), http.StatusInternalServerError)
			return
		}
		var workers []string
		seen := map[string]bool{} // a worker holds one row per class — listed once
		for _, a := range as {
			if a.Alias == alias && !seen[a.Worker] {
				seen[a.Worker] = true
				workers = append(workers, a.Worker)
			}
		}
		seats, err := r.pool.store.SeatsBoundTo(alias)
		if err != nil {
			http.Error(w, "metricsrelay: "+err.Error(), http.StatusInternalServerError)
			return
		}
		if len(workers) > 0 || len(seats) > 0 {
			if req.URL.Query().Get("force") != "1" {
				http.Error(w, fmt.Sprintf("metricsrelay: key %q is consumed — assigned workers %s, bound seats %s; re-issue with ?force=1 after the confirm (the assignments cascade; in-flight rounds die loud at the next request)",
					alias, strings.Join(workers, ", "), strings.Join(seats, ", ")), http.StatusConflict)
				return
			}
			if err := r.pool.store.DeleteAliasAssignments(alias); err != nil {
				http.Error(w, "metricsrelay: "+err.Error(), http.StatusInternalServerError)
				return
			}
		}
		if err := r.pool.store.DeleteKey(alias); err != nil {
			http.Error(w, "metricsrelay: "+err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case req.Method == http.MethodPost && hasAction && action == "reenable":
		k, found, err := r.pool.store.Key(alias)
		if err != nil {
			http.Error(w, "metricsrelay: "+err.Error(), http.StatusInternalServerError)
			return
		}
		if !found {
			http.Error(w, "metricsrelay: no such key "+alias, http.StatusNotFound)
			return
		}
		// The Decision API row never dries (D12) — the pool's re-enable
		// has nothing to do on it; its section owns the row.
		if k.Wire == WireDecision {
			http.Error(w, fmt.Sprintf("metricsrelay: %s is the Decision API entry — not a pool key; the dash's Decision API section owns the row", alias), http.StatusBadRequest)
			return
		}
		k.DryKind, k.DryUntil, k.DrySince = "", time.Time{}, time.Time{}
		k.Enabled = true
		k.UpdatedAt = time.Now()
		if err := r.pool.store.PutKey(k); err != nil {
			http.Error(w, "metricsrelay: "+err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "metricsrelay: key item answers DELETE, or POST .../reenable", http.StatusMethodNotAllowed)
	}
}

// seatUpsert is the seat CRUD endpoint's body. Secret rides the write
// only; reads answer has_secret, never the material (D20's masked
// posture).
type seatUpsert struct {
	Name       string `json:"name"`
	Secret     string `json:"secret"`
	BoundAlias string `json:"bound_alias"`
	RoleClass  string `json:"role_class,omitempty"`
	Priority   int    `json:"priority"`
	Enabled    *bool  `json:"enabled"`
}

// seatView is the seat read face: the secret as presence only.
type seatView struct {
	Name       string    `json:"name"`
	HasSecret  bool      `json:"has_secret"`
	BoundAlias string    `json:"bound_alias"`
	Priority   int       `json:"priority"`
	Enabled    bool      `json:"enabled"`
	CreatedAt  time.Time `json:"created_at,omitempty"`
	UpdatedAt  time.Time `json:"updated_at,omitempty"`
}

func seatViewOf(st Seat) seatView {
	return seatView{
		Name:       st.Name,
		HasSecret:  st.Secret != "",
		BoundAlias: st.BoundAlias,
		Priority:   st.Priority,
		Enabled:    st.Enabled,
		CreatedAt:  st.CreatedAt,
		UpdatedAt:  st.UpdatedAt,
	}
}

// serveSeatsCollection answers GET (the seats list, secret presence only)
// and POST (an upsert; priority 0 means the seat default 1).
func (r *Relay) serveSeatsCollection(w http.ResponseWriter, req *http.Request) {
	if !r.poolReady(w) {
		return
	}
	switch req.Method {
	case http.MethodGet:
		seats, err := r.pool.store.Seats()
		if err != nil {
			http.Error(w, "metricsrelay: "+err.Error(), http.StatusInternalServerError)
			return
		}
		views := make([]seatView, 0, len(seats))
		for _, st := range seats {
			views = append(views, seatViewOf(st))
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"seats": views})
	case http.MethodPost:
		var up seatUpsert
		if err := json.NewDecoder(req.Body).Decode(&up); err != nil {
			http.Error(w, "metricsrelay: bad seat body: "+err.Error(), http.StatusBadRequest)
			return
		}
		if up.BoundAlias != "" {
			if _, found, err := r.pool.store.Key(up.BoundAlias); err != nil {
				http.Error(w, "metricsrelay: "+err.Error(), http.StatusInternalServerError)
				return
			} else if !found {
				http.Error(w, fmt.Sprintf("metricsrelay: seat %q cannot bind unknown key %q", up.Name, up.BoundAlias), http.StatusBadRequest)
				return
			}
		}
		if up.Priority == 0 {
			up.Priority = 1
		}
		stored, found, err := r.pool.store.Seat(up.Name)
		if err != nil {
			http.Error(w, "metricsrelay: "+err.Error(), http.StatusInternalServerError)
			return
		}
		st := Seat{
			Name:       up.Name,
			Secret:     up.Secret,
			BoundAlias: up.BoundAlias,
			RoleClass:  up.RoleClass,
			Priority:   up.Priority,
			Enabled:    true,
			UpdatedAt:  time.Now(),
		}
		if found {
			st.CreatedAt = stored.CreatedAt
			st.Enabled = stored.Enabled
		}
		if up.Enabled != nil {
			st.Enabled = *up.Enabled
		}
		if err := r.pool.store.PutSeat(st); err != nil {
			http.Error(w, "metricsrelay: "+err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "metricsrelay: seats answers GET and POST", http.StatusMethodNotAllowed)
	}
}

// serveSeatItem answers DELETE /seats/<name>.
func (r *Relay) serveSeatItem(w http.ResponseWriter, req *http.Request) {
	if !r.poolReady(w) {
		return
	}
	name := strings.TrimPrefix(req.URL.Path, "/seats/")
	if req.Method != http.MethodDelete || name == "" || strings.Contains(name, "/") {
		http.Error(w, "metricsrelay: seat item answers DELETE /seats/<name>", http.StatusMethodNotAllowed)
		return
	}
	_, found, err := r.pool.store.Seat(name)
	if err != nil {
		http.Error(w, "metricsrelay: "+err.Error(), http.StatusInternalServerError)
		return
	}
	if !found {
		http.Error(w, "metricsrelay: no such seat "+name, http.StatusNotFound)
		return
	}
	if err := r.pool.store.DeleteSeat(name); err != nil {
		http.Error(w, "metricsrelay: "+err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
