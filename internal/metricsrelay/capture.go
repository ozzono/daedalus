// Per-round content capture — the tee's second retention, beside the usage
// ledger. Every keyed, inspected round's request body (the prompt side —
// for a chained CLI the accumulated conversation its last provider call
// carried) and the assistant text extracted from its response stream are
// kept here, last write wins per round under one guard: an empty response
// (a pure tool-call turn's stream) never replaces a stored text-bearing
// one — the round's single text turn is the prose -cot renders. The
// discipline is the ledger's own: sqlite mode (a store wired) persists
// the records in the shared database's relay_captures table, memory mode
// (the zero value) keeps them in-process, dropped on restart, plain
// eviction. The capture is keyed-only by construction — an unkeyed round
// has no per-round attribution to file it under. `daedalus log <wf> -cot`
// reads it as its primary source (see cmd/daedalus/tasklog.go) over the
// /capture endpoint; durable roll-ups stay the golens-metrics embed's
// concern.
package metricsrelay

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"
)

// contentCap bounds each captured side of one round's record — the
// per-entry byte bound the content-bearing entries forced (the ledger's
// entry-count ring alone cannot bound content). Sized to the largest
// plausible single round: a full-window conversation plus its answer stays
// two orders of magnitude under it.
const contentCap = 1 << 20

// captureCap bounds how many rounds the capture tracks; past it the oldest
// round's record is evicted — plain eviction, the ring's own rule.
const captureCap = 2048

// captureKey is one jailed round's attribution: the parts the synthetic
// attribution key encodes, split by the relay's parse. Run is the
// Temporal run id — two executions of one workflow share the task, role,
// and round (the activity id), so only it keeps both runs' captures.
type captureKey struct{ task, role, round, run string }

// CapturedRound is one keyed round's wire record. Prompt is the request
// body of the round's latest filed provider call (the empty-response guard
// may leave an earlier, text-bearing one standing); Response is the
// assistant text extracted from that call's stream — the material `-cot`
// renders. A capture that hit its byte cap says so inline (the truncation
// marker), never silently.
type CapturedRound struct {
	At       time.Time `json:"at"`
	Prompt   string    `json:"prompt,omitempty"`
	Response string    `json:"response,omitempty"`
}

// Captures is the per-round capture store: last write wins per round (the
// empty-response guard aside), so a round's record always holds its most
// complete provider call (a chained CLI's last request carries everything
// before it). Memory mode as the zero value — in-process only, dropped on
// exit; sqlite mode when a store is wired, the records persisting in the
// shared database across restarts. Zero value ready.
type Captures struct {
	mu    sync.Mutex
	m     map[captureKey]CapturedRound
	order []captureKey
	store *Store // nil keeps the in-memory-only path
}

// Put records one round's capture. An existing record for the round is
// replaced, not appended; rounds past captureCap evict oldest-first. One
// guard bends last-write-wins: an empty Response never replaces a stored
// text-bearing one, and a wired store takes the write-through — memory
// and the relay_captures table move together under the same lock, with
// the guard reading the table for a pre-restart record the restarted
// memory map has not seen. A failed consult files nothing: the guard
// cannot see the table, so it must not act on it.
func (c *Captures) Put(task, role, round, run string, cr CapturedRound) {
	if task == "" || round == "" {
		return // no per-round attribution, nothing to file the capture under
	}
	k := captureKey{task, role, round, run}
	c.mu.Lock()
	defer c.mu.Unlock()
	prev, seen := c.m[k]
	if !seen && cr.Response == "" && c.store != nil {
		// Memory starts empty after a restart; the stored text capture —
		// what the guard exists to protect — reads back from the table.
		var err error
		prev, seen, err = c.store.getCapture(task, role, round, run)
		if err != nil {
			// The guard is blind: it cannot tell whether a text row
			// survives, so file nothing — the memory map included, or it
			// would shadow the surviving row from every later Get —
			// rather than risk the destructive upsert. The suppressed
			// record is an empty one, nothing -cot would have rendered.
			return
		}
	}
	if seen && prev.Response != "" && cr.Response == "" {
		return
	}
	if _, seen := c.m[k]; !seen {
		if c.m == nil {
			c.m = map[captureKey]CapturedRound{}
		}
		c.m[k] = cr
		c.order = append(c.order, k)
		if len(c.order) > captureCap {
			delete(c.m, c.order[0])
			c.order = c.order[1:]
		}
	} else {
		c.m[k] = cr
	}
	if c.store != nil {
		c.store.putCapture(task, role, round, run, cr)
	}
}

// Get returns one round's record; ok is false when the capture holds none
// (never captured, aged out, or — memory mode — the daemon restarted).
// With a store wired, a restart-surviving record reads back from the
// relay_captures table when the in-memory map misses; a failed read
// degrades to capture-absent (logged at the source), as it reads without
// a store.
func (c *Captures) Get(task, role, round, run string) (CapturedRound, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cr, ok := c.m[captureKey{task, role, round, run}]
	if ok || c.store == nil {
		return cr, ok
	}
	cr, found, _ := c.store.getCapture(task, role, round, run)
	return cr, found
}

// GetLatest returns the most recently stored capture for a task — the
// in-flight face's lookup, scoped to the one task (the scrubbed workflow
// id) and, when run is non-empty, the one run: a run prefix matches the
// capture key's run (and the table's run column) so two executions of one
// workflow never leak each other's latest; empty run keeps the task-only
// scope. Insertion order is the recency order (Put files a round's key
// when its first capture lands, last write wins on the stored value), so
// the map path scans backwards; memory mode after a daemon restart starts
// empty, and the sqlite table answers instead. ok is false when the
// capture holds no record under the key; a failed table read degrades to
// capture-absent, logged at the source like Get's.
func (c *Captures) GetLatest(task, run string) (CapturedRound, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := len(c.order) - 1; i >= 0; i-- {
		if k := c.order[i]; k.task == task && (run == "" || strings.HasPrefix(k.run, run)) {
			if cr, ok := c.m[k]; ok {
				return cr, true
			}
		}
	}
	if c.store == nil {
		return CapturedRound{}, false
	}
	query := `SELECT at, prompt, response FROM relay_captures WHERE task = ?`
	args := []any{task}
	if run != "" {
		// Run ids are UUIDs, but the param rides a URL query — escape the
		// LIKE wildcards so a hand-typed pattern cannot widen the match
		// back across runs.
		pattern := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(run) + "%"
		query += ` AND run LIKE ? ESCAPE '\'`
		args = append(args, pattern)
	}
	query += ` ORDER BY at DESC LIMIT 1`
	var at int64
	var cr CapturedRound
	err := c.store.db.QueryRow(query, args...).Scan(&at, &cr.Prompt, &cr.Response)
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			log.Printf("metricsrelay: latest capture read: %v", err)
		}
		return CapturedRound{}, false
	}
	cr.At = time.Unix(0, at)
	return cr, true
}

// inflightRecord renders one in-flight forward's live record (D4
// ordering): the request capture and the assistantText extraction off the
// still-growing response buffer, stamped with the forward's start. ok is
// false when no forward is in flight under the key or its extraction is
// still empty — the caller falls through to the stored record, which the
// empty extraction has not overwritten.
func (r *Relay) inflightRecord(k captureKey) (CapturedRound, bool) {
	r.inflightMu.Lock()
	e, ok := r.inflight[k]
	r.inflightMu.Unlock()
	if !ok {
		return CapturedRound{}, false
	}
	resp := assistantText(e.resp.snapshot())
	if resp == "" {
		return CapturedRound{}, false
	}
	var prompt string
	if e.req != nil {
		prompt = e.req.String()
	}
	return CapturedRound{At: e.start, Prompt: prompt, Response: resp}, true
}

// inflightLatest is GetLatest's in-flight face: the newest-starting live
// forward under the task (run prefix-matched when run is non-empty, the
// same scope GetLatest holds) whose extraction is non-empty. The map is
// live calls only — a handful at once — so the scan is cheap.
func (r *Relay) inflightLatest(task, run string) (CapturedRound, bool) {
	r.inflightMu.Lock()
	defer r.inflightMu.Unlock()
	var best CapturedRound
	var bestAt time.Time
	found := false
	for k, e := range r.inflight {
		if k.task != task || (run != "" && !strings.HasPrefix(k.run, run)) {
			continue
		}
		resp := assistantText(e.resp.snapshot())
		if resp == "" {
			continue
		}
		if !found || e.start.After(bestAt) {
			var prompt string
			if e.req != nil {
				prompt = e.req.String()
			}
			best, bestAt, found = CapturedRound{At: e.start, Prompt: prompt, Response: resp}, e.start, true
		}
	}
	return best, found
}

// serveLatestCapture answers the newest capture for a task key — the
// `-cot` live face's endpoint. An optional run query param narrows the
// lookup to one run (prefix match). The in-flight overlay is consulted
// first (D4): a keyed forward streaming now serves its live extraction,
// an in-flight call that has produced no assistant deltas yet falls
// through to the stored record it has not overwritten. 404 — not an
// error shape — is the capture-absent case the caller degrades on.
func (r *Relay) serveLatestCapture(w http.ResponseWriter, req *http.Request) {
	task := req.URL.Query().Get("task")
	if task == "" {
		http.Error(w, "metricsrelay: task parameter required", http.StatusBadRequest)
		return
	}
	if cr, ok := r.inflightLatest(task, req.URL.Query().Get("run")); ok {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(cr)
		return
	}
	cr, ok := r.captures.GetLatest(task, req.URL.Query().Get("run"))
	if !ok {
		http.Error(w, "metricsrelay: no capture for that task", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(cr)
}

// serveCapture answers one round's record for the -cot reader. The
// in-flight overlay is consulted first (D4): a forward streaming under
// this key serves its live extraction; an empty one falls through to the
// stored record. 404 — not an error shape — is the capture-absent case
// the caller degrades on.
func (r *Relay) serveCapture(w http.ResponseWriter, req *http.Request) {
	q := req.URL.Query()
	if cr, ok := r.inflightRecord(captureKey{q.Get("task"), q.Get("role"), q.Get("round"), q.Get("run")}); ok {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(cr)
		return
	}
	cr, ok := r.captures.Get(q.Get("task"), q.Get("role"), q.Get("round"), q.Get("run"))
	if !ok {
		http.Error(w, "metricsrelay: no capture for that round", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(cr)
}

// cappedBuffer is an io.Writer that keeps its first cap bytes and discards
// the rest, remembering that it did — the tee must never fail a forward
// over capture bookkeeping, and a truncated capture must say so. The
// mutex guards the buffer across goroutines: the in-flight overlay's
// response buffer is written by the forward's tee while the capture
// endpoints extract from it on their poll goroutines (the request side
// rides the same guard — it is read at record time only, but the type
// cannot know its writers).
type cappedBuffer struct {
	mu       sync.Mutex
	buf      bytes.Buffer
	cap      int
	overflow bool
}

func newCappedBuffer(cap int) *cappedBuffer { return &cappedBuffer{cap: cap} }

func (c *cappedBuffer) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if room := c.cap - c.buf.Len(); room > 0 {
		if len(p) > room {
			c.buf.Write(p[:room])
			c.overflow = true
		} else {
			c.buf.Write(p)
		}
	} else if len(p) > 0 {
		c.overflow = true
	}
	return len(p), nil // always claim the full write: the tee never errors
}

// String renders the captured bytes, appending one truncation marker when
// the cap bit — the reader can tell a bounded capture from a whole one.
func (c *cappedBuffer) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.buf.String()
	if c.overflow {
		s += fmt.Sprintf("\n[daedalus: capture truncated at %d bytes]", c.cap)
	}
	return s
}

// snapshot returns a copy of the captured bytes — no truncation marker,
// the raw prefix the usage and extraction walks parse. The copy is what
// makes a concurrent read safe: the underlying slice moves under a
// writing tee.
func (c *cappedBuffer) snapshot() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]byte, c.buf.Len())
	copy(out, c.buf.Bytes())
	return out
}

// assistantText extracts the assistant-visible text — thinking plus answer
// — from a buffered response body, either wire's plain-JSON shape or its
// SSE chunk stream: the same bodies applyUsage reads the usage block from.
// A shape it does not recognize extracts to "" (an error page carries no
// assistant text to find). Distinct content blocks join with a blank line;
// deltas within one streamed run concatenate directly — a token stream is
// a single text run, not one paragraph per token. ponytail: only the four
// documented shapes are walked — the wires' canonical completions shapes;
// anything else was never assistant text.
func assistantText(body []byte) string {
	var pieces []string
	add := func(s string) {
		if s != "" {
			pieces = append(pieces, s)
		}
	}
	// Streamed deltas accumulate into one run per kind; fragments
	// concatenate directly and a kind switch — thinking to answer or
	// back — closes the run so the two stay separable blocks.
	var run string
	runThinking := false
	delta := func(s string, thinking bool) {
		if s == "" {
			return
		}
		if run != "" && runThinking != thinking {
			add(run)
			run = ""
		}
		runThinking = thinking
		run += s
	}
	flush := func() {
		if run != "" {
			add(run)
			run = ""
		}
	}
	// Plain JSON first, either wire.
	var plain struct {
		Content []struct {
			Type     string `json:"type"`
			Text     string `json:"text"`
			Thinking string `json:"thinking"`
		} `json:"content"`
		Choices []struct {
			Message struct {
				Content          string `json:"content"`
				ReasoningContent string `json:"reasoning_content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if json.Unmarshal(body, &plain) == nil {
		for _, b := range plain.Content {
			add(b.Text)
			add(b.Thinking)
		}
		for _, c := range plain.Choices {
			add(c.Message.ReasoningContent)
			add(c.Message.Content)
		}
		if len(pieces) > 0 {
			return strings.Join(pieces, "\n\n")
		}
	}
	// SSE: anthropic reports text and thinking in content_block_delta
	// events; openai streams choices[].delta.content plus
	// choices[].delta.reasoning_content thinking deltas.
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
			Type  string `json:"type"`
			Delta struct {
				Type     string `json:"type"`
				Text     string `json:"text"`
				Thinking string `json:"thinking"`
				Content  string `json:"content"`
			} `json:"delta"`
			Choices []struct {
				Delta struct {
					Content          string `json:"content"`
					ReasoningContent string `json:"reasoning_content"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if json.Unmarshal([]byte(payload), &chunk) != nil {
			continue
		}
		if chunk.Type == "content_block_delta" {
			delta(chunk.Delta.Text, false)
			delta(chunk.Delta.Thinking, true)
		}
		for _, c := range chunk.Choices {
			delta(c.Delta.ReasoningContent, true)
			delta(c.Delta.Content, false)
		}
	}
	flush()
	return strings.Join(pieces, "\n\n")
}
