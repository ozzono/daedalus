package activities

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Usage carries the raw per-invocation provider metrics of one jailed
// round, exactly as the agent CLI reported them (claude's result event:
// total_cost_usd, usage token counts, duration_ms; pi's message_update
// usage objects). Raw figures only —
// deltas are computed at aggregation time — so per-round token attribution
// and tokens/sec stay lossless if provider semantics change. CLIs without
// a structured result (opencode's, codex's, and aider's plain text) contribute
// nothing.
type Usage struct {
	// Worker names the worker process that ran the round (config
	// worker_id, else its task queue, stamped from the worker's
	// DAEDALUS_WORKER_NAME), so history aggregates per worker. Empty in
	// rounds run by workers that predate the field.
	Worker string
	// CostUSD is the CLI-reported total cost of the invocation.
	CostUSD float64
	// InputTokens and OutputTokens are the invocation's prompt and
	// completion token counts.
	InputTokens  int64
	OutputTokens int64
	// CacheReadTokens and CacheWriteTokens are claude's
	// cache_read_input_tokens and cache_creation_input_tokens.
	CacheReadTokens  int64
	CacheWriteTokens int64
	// Duration is the CLI-reported duration_ms when it reported one, else
	// the worker's measured wall time for the round.
	Duration time.Duration
}

// streamMessage is one line of claude --output-format json/stream-json
// output: the json format emits a single result object (carrying the final
// text in Result); stream-json additionally emits assistant messages with
// content blocks (thinking, text). The result object also carries the raw
// provider metrics captured per round (Usage).
type streamMessage struct {
	Type   string `json:"type"`
	Result string `json:"result"`
	// TerminalReason rides the result event when the run ended on a
	// provider error: terminal_reason "api_error" marks a request the
	// API rejected outright (the img-upload incident — a healthy
	// 167-turn round ending in a single 400, exit 1), distinct from a
	// genuine task-level failure. Read only by agentAPIError.
	TerminalReason string `json:"terminal_reason"`
	// SessionID is the conversation id claude reports on every event of a
	// run (and the json format's result object carries); resuming a later
	// round with it continues the same conversation.
	SessionID string `json:"session_id"`
	// TotalCostUSD, DurationMS, and Usage ride the result event: the
	// round's cost, wall duration in ms, and token counts, captured raw
	// into Usage.
	TotalCostUSD float64 `json:"total_cost_usd"`
	DurationMS   int64   `json:"duration_ms"`
	Usage        struct {
		InputTokens              int64 `json:"input_tokens"`
		OutputTokens             int64 `json:"output_tokens"`
		CacheReadInputTokens     int64 `json:"cache_read_input_tokens"`
		CacheCreationInputTokens int64 `json:"cache_creation_input_tokens"`
	} `json:"usage"`
	Message struct {
		Content []struct {
			Type     string `json:"type"`
			Thinking string `json:"thinking"`
			Text     string `json:"text"`
		} `json:"content"`
	} `json:"message"`
}

// parseAgentStream extracts the agent's chain of thought, visible text, and
// conversation session id from json or stream-json output. Non-JSON or
// uninteresting lines are skipped — the stream also carries system/init and
// delta events. The session id is whatever the last event carrying one
// reported (they all agree within a run; a resumed run keeps its id).
func parseAgentStream(stdout string) (thinking, text, session string) {
	for line := range strings.SplitSeq(stdout, "\n") {
		var m streamMessage
		if json.Unmarshal([]byte(line), &m) != nil {
			continue
		}
		if m.SessionID != "" {
			session = m.SessionID
		}
		switch m.Type {
		case "assistant":
			for _, block := range m.Message.Content {
				switch block.Type {
				case "thinking":
					thinking += block.Thinking
				case "text":
					text += block.Text
				}
			}
		case "result":
			// The json format's single object; also the terminal event of
			// a stream-json run, where it restates the final assistant
			// text — overwrite rather than append to avoid duplication.
			if m.Result != "" {
				text = m.Result
			}
		}
	}
	return thinking, text, session
}

// parseAgentUsage extracts the raw provider metrics (Usage) from json or
// stream-json output — the terminal result event's cost, token counts, and
// duration_ms, captured raw per the maintainer decision so aggregation
// computes deltas. A stream without a result event (opencode's, codex's,
// and aider's plain text) reports a zero Usage.
func parseAgentUsage(stdout string) (usage Usage) {
	for line := range strings.SplitSeq(stdout, "\n") {
		var m streamMessage
		if json.Unmarshal([]byte(line), &m) != nil {
			continue
		}
		if m.Type != "result" {
			continue
		}
		usage.CostUSD = m.TotalCostUSD
		usage.InputTokens = m.Usage.InputTokens
		usage.OutputTokens = m.Usage.OutputTokens
		usage.CacheReadTokens = m.Usage.CacheReadInputTokens
		usage.CacheWriteTokens = m.Usage.CacheCreationInputTokens
		if m.DurationMS > 0 {
			usage.Duration = time.Duration(m.DurationMS) * time.Millisecond
		}
	}
	return usage
}

// piUsage is pi's provider-reported usage object (pi.dev/docs/latest/json,
// schema from pi's packages/ai types): token counts per side plus cost
// totals.
type piUsage struct {
	Input      int64 `json:"input"`
	Output     int64 `json:"output"`
	CacheRead  int64 `json:"cacheRead"`
	CacheWrite int64 `json:"cacheWrite"`
	Cost       struct {
		Total float64 `json:"total"`
	} `json:"cost"`
}

// piStreamMessage is one line of pi --mode json output — pi's own schema,
// not claude's: a first-line session header carrying the session id,
// message_update delta events (whose top-level usage is the latest
// cumulative provider-reported usage), and message_end events carrying the
// final authoritative message.
type piStreamMessage struct {
	Type string `json:"type"`
	// ID is the session id on the "session" header line.
	ID string `json:"id"`
	// Usage rides message_update events; it may remain zero when a
	// provider only reports usage at completion.
	Usage   piUsage `json:"usage"`
	Message struct {
		Content []struct {
			Type     string `json:"type"`
			Text     string `json:"text"`
			Thinking string `json:"thinking"`
		} `json:"content"`
		// StopReason "error" + ErrorMessage mark a message pi folded on a
		// provider/API failure — pi still exits 0, so without reading this
		// the round would count as a success carrying an error-shaped
		// body. Read only by agentAPIError.
		StopReason   string `json:"stopReason"`
		ErrorMessage string `json:"errorMessage"`
	} `json:"message"`
}

// parsePiStream is parseAgentStream for pi's --mode json event stream: the
// session header line carries the conversation id, and the last
// message_end carrying content is the round's final authoritative message
// — intermediate narration and tool-call turns do not dilute it.
// Non-JSON lines are skipped like the claude parser's.
func parsePiStream(stdout string) (thinking, text, session string) {
	for line := range strings.SplitSeq(stdout, "\n") {
		var m piStreamMessage
		if json.Unmarshal([]byte(line), &m) != nil {
			continue
		}
		switch m.Type {
		case "session":
			session = m.ID
		case "message_end":
			var th, tx strings.Builder
			for _, block := range m.Message.Content {
				switch block.Type {
				case "thinking":
					th.WriteString(block.Thinking)
				case "text":
					tx.WriteString(block.Text)
				}
			}
			if th.Len() > 0 {
				thinking = th.String()
			}
			if tx.Len() > 0 {
				text = tx.String()
			}
		}
	}
	return thinking, text, session
}

// parsePiUsage is parseAgentUsage for pi: usage rides message_update
// events cumulatively, so the last one seen is the round's final figure.
// A stream without message_update events (a provider reporting only at
// completion) reports a zero Usage — the worker's measured wall time still
// lands in Duration at the caller.
func parsePiUsage(stdout string) (usage Usage) {
	for line := range strings.SplitSeq(stdout, "\n") {
		var m piStreamMessage
		if json.Unmarshal([]byte(line), &m) != nil {
			continue
		}
		if m.Type != "message_update" {
			continue
		}
		usage.CostUSD = m.Usage.Cost.Total
		usage.InputTokens = m.Usage.Input
		usage.OutputTokens = m.Usage.Output
		usage.CacheReadTokens = m.Usage.CacheRead
		usage.CacheWriteTokens = m.Usage.CacheWrite
	}
	return usage
}

// handsEvent is one line of `hands round --format json` output — hands's
// own protocol, the first agent schema in this package owned end-to-end by
// the agent itself (shape probe-pinned live 2026-10-25 against the
// installed binary; no dialect folklore): an envelope carrying the round
// id, a monotonic seq, a kind, and a kind-shaped payload. Observed kinds:
// started (payload.session — the conversation UUID hands's own recovery
// pin and daedalus's resume key, minted by hands before any model turn,
// so nothing the model says can forge it), usage (one per provider
// request), tool_call, tool_result, delivered / partial (payload.payload —
// the forced delivery tool's arguments), and failed (class retriable /
// stuck / no-delivery / delivery-invalid / terminal + reason). partial's
// exact payload shape is probe-owed (never observed live); it decodes
// through the same delivery
// struct, and a shape drift degrades to an empty summary — the caller's
// raw-stdout fallback — never a wrong one.
type handsEvent struct {
	RoundID string `json:"round_id"`
	Seq     int    `json:"seq"`
	Kind    string `json:"kind"`
	Payload struct {
		Session string `json:"session"`
		Class   string `json:"class"`
		Reason  string `json:"reason"`
		// Text is kind "text"'s prose, riding flat on the payload — the
		// level failed carries class and reason at — probe-pinned live
		// against the strand a deliver-contract kill leaves behind.
		Text string `json:"text"`
		// Payload is the kind-shaped body: the session id under
		// started, class/reason under failed, the delivery arguments
		// under delivered/partial at this one nested level — decoded
		// per kind. The usage figures ride flat, siblings of these
		// keys (probed 2026-10-25: usage carries no nested object), so
		// they sit directly on this struct below.
		Payload json.RawMessage `json:"payload"`

		// Call is kind "tool_call"'s payload face — the invoked tool's
		// name and its raw arguments object ({"call":{"name":...,
		// "args":{...}}}, probe-settled), captured at decode so the
		// frame-domain salvage (handsStrandedText on the serve ride's
		// frames) never needs the raw line the one-shot scrape
		// re-unmarshaled. The re-encode round-trips it unchanged.
		Call struct {
			Name string          `json:"name"`
			Args json.RawMessage `json:"args"`
		} `json:"call"`

		InputTokens      int64   `json:"input_tokens"`
		OutputTokens     int64   `json:"output_tokens"`
		CacheReadTokens  int64   `json:"cache_read_tokens"`
		CacheWriteTokens int64   `json:"cache_write_tokens"`
		CostDollars      float64 `json:"cost_dollars"`
	} `json:"payload"`
}

// handsDelivery is the forced delivery tool's argument schema, fixed in
// this hands build (summary required, files_changed optional — probed
// live; the fit review's caller-supplied-schema shape did not land), so a
// round always ends in a structured deliverable instead of free prose.
// Content is the optional deliverable passthrough: the full deliverable
// text beside the minimal summary, present when the hands build carries it
// and the model supplied it. A summary-only payload is live-proven
// unsatisfiable for a transcription consumer — the parse stage reads the
// delivery and gets the narration ABOUT the deliverable, never the
// deliverable, so its strict contract can never parse — which is why the
// field exists and why summary stays only the fallback.
type handsDelivery struct {
	Summary      string   `json:"summary"`
	FilesChanged []string `json:"files_changed"`
	Content      string   `json:"content"`
}

// handsToolCall is the kind "tool_call" payload: the call envelope with
// the invoked tool's name and its raw arguments object (shape
// probe-settled from the 2026-11-30 delivery-invalid strand:
// {"call":{"id":"...","name":"deliver","args":{...}}}). Args stays raw —
// each consumer decodes only the fields it needs.
type handsToolCall struct {
	Call struct {
		Name string          `json:"name"`
		Args json.RawMessage `json:"args"`
	} `json:"call"`
}

// parseHandsStream is parseAgentStream for hands's --format json event
// stream: the started event carries the conversation session, and the
// terminal delivered/partial event's delivery is the round's visible text
// — the deliverable content when the payload carries it, the delivery
// summary as the fallback — the forced deliverable, not whatever narration
// preceded it. hands emits no thinking events (the wire thinking knob
// stages through its config), so thinking stays empty.
func parseHandsStream(stdout string) (thinking, text, session string) {
	for line := range strings.SplitSeq(stdout, "\n") {
		var e handsEvent
		if json.Unmarshal([]byte(line), &e) != nil {
			continue
		}
		switch e.Kind {
		case "started":
			session = e.Payload.Session
		case "delivered", "partial":
			var d handsDelivery
			if json.Unmarshal(e.Payload.Payload, &d) == nil {
				switch {
				case d.Content != "":
					text = d.Content
				case d.Summary != "":
					text = d.Summary
				}
			}
		}
	}
	return "", text, session
}

// parseHandsUsage is parseAgentUsage for hands: usage events ride per
// provider request, so the round's raw figure is the sum across them (the
// same total claude's single result event carries). Duration stays zero —
// hands reports none — and the caller stamps the measured wall time.
func parseHandsUsage(stdout string) (usage Usage) {
	for line := range strings.SplitSeq(stdout, "\n") {
		var e handsEvent
		if json.Unmarshal([]byte(line), &e) != nil {
			continue
		}
		if e.Kind != "usage" {
			continue
		}
		usage.CostUSD += e.Payload.CostDollars
		usage.InputTokens += e.Payload.InputTokens
		usage.OutputTokens += e.Payload.OutputTokens
		usage.CacheReadTokens += e.Payload.CacheReadTokens
		usage.CacheWriteTokens += e.Payload.CacheWriteTokens
	}
	return usage
}

// handsCotWatcher watches one hands round's json stream live for the
// round's last chain of thought, mirroring it to a hands sessions file so
// the freshness faces serve hands mid-round with no relay (the per-call
// relay capture is the relay-on leg; Q6-A's decision — hands's own stream
// is the source). It implements io.Writer and rides the round's stdout
// tee (an io.MultiWriter beside the collection buffer, which keeps its
// existing role), carrying partial lines between writes and parsing each
// completed line as a handsEvent — the piToolLoopWatcher pattern, minus
// the kill: nothing here ends a round. The started event's payload.session
// names the conversation — minted by hands before any model turn, so
// nothing the model says can forge it — and is correlated into the round's
// ownership claim through claim (the transcript watchers' "session state
// appeared" event's hands analog), so the claim-gated legs can attribute
// the mirror from its first write. A text event with non-blank
// payload.text, or a delivered/partial event whose delivery has content
// (else summary), overwrites <HandsSessionsDir>/<session>.txt with that
// prose — last cot only, plain text, mtime advancing per event; every
// other kind (usage, tool_call, tool_result, failed) leaves the file
// untouched. Writes arrive on exec's stdout-copy goroutine and all
// complete before cmd.Wait returns (Wait reaps the copiers), so the
// caller reads the fields after Wait without a lock. Best-effort end to
// end: Write never fails (the tee must stay transparent), and a mirror
// that cannot land (no sessions dir, unwritable file) degrades the faces
// to their other legs, never the round.
type handsCotWatcher struct {
	// worktree names the round's worktree — the mirror dir is
	// per-worktree (HandsSessionsDir).
	worktree string
	// claim correlates the conversation id into the round's ownership
	// claim once the started event lands. Called on exec's
	// stdout-copy goroutine.
	claim   func(id string)
	session string // conversation uuid once the started event landed
	buf     []byte // partial line carried between writes
	dirOK   bool   // the sessions dir is created lazily, once
}

// Write tees the stream through the line scanner. It never fails: the
// tee must stay transparent, and an error here would corrupt the round's
// own output collection.
func (w *handsCotWatcher) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	for {
		i := bytes.IndexByte(w.buf, '\n')
		if i < 0 {
			break
		}
		w.scanLine(w.buf[:i])
		w.buf = w.buf[i+1:]
	}
	return len(p), nil
}

// scanLine folds one completed stream line into the mirror: the started
// event names (and claims) the conversation, prose-bearing events
// overwrite the session file.
func (w *handsCotWatcher) scanLine(line []byte) {
	var e handsEvent
	if json.Unmarshal(line, &e) != nil {
		return
	}
	switch e.Kind {
	case "started":
		if e.Payload.Session == "" || e.Payload.Session == w.session {
			return
		}
		w.session = e.Payload.Session
		if w.claim != nil {
			w.claim(w.session)
		}
	case "text":
		w.mirror(e.Payload.Text)
	case "delivered", "partial":
		var d handsDelivery
		if json.Unmarshal(e.Payload.Payload, &d) != nil {
			return
		}
		prose := d.Content
		if prose == "" {
			prose = d.Summary
		}
		w.mirror(prose)
	}
}

// mirror overwrites the conversation's sessions file with one piece of
// prose — the faces read it back verbatim. Blank prose writes nothing,
// and without a started event there is no file name to write under
// (hands mints the session before any model turn, so this never loses
// real content). Errors are swallowed: a lost mirror degrades the faces,
// never the round.
func (w *handsCotWatcher) mirror(prose string) {
	if strings.TrimSpace(prose) == "" || w.session == "" {
		return
	}
	if !w.dirOK {
		if err := os.MkdirAll(HandsSessionsDir(w.worktree), 0o700); err != nil {
			return
		}
		w.dirOK = true
	}
	_ = os.WriteFile(filepath.Join(HandsSessionsDir(w.worktree), w.session+".txt"), []byte(prose), 0o600)
}

// parseRoundOutput extracts a jailed round's chain of thought, visible
// text, conversation session id, and raw usage metrics from its stdout,
// dispatching on the CLI: claude's event schema is parseAgentStream; pi
// emits its own JSON-lines schema (parsePiStream);
// hands emits its own typed event protocol (parseHandsStream); opencode,
// codex, and aider print plain text and yield empty fields — the
// caller's cue to take the raw stdout as the text.
func parseRoundOutput(agent, stdout string) (thinking, text, session string, usage Usage) {
	if agent == "pi" {
		thinking, text, session = parsePiStream(stdout)
		return thinking, text, session, parsePiUsage(stdout)
	}
	if agent == "hands" {
		thinking, text, session = parseHandsStream(stdout)
		return thinking, text, session, parseHandsUsage(stdout)
	}
	thinking, text, session = parseAgentStream(stdout)
	return thinking, text, session, parseAgentUsage(stdout)
}

// agentAPIError reports the API-level failure a round's structured output
// declares, ("", 0) when none, with its taxonomy kind: claude's terminal result event carries
// terminal_reason "api_error" when the CLI died on a provider error
// (shape verified against the img-upload incident stdout), and pi's
// json stream folds the same failures into a message whose stopReason is
// "error" — with pi still exiting 0, so without reading it the round
// would count as a success carrying an error-shaped body (shape verified
// against pi's published source; no pi binary on this host to probe
// live). The classification is the CLI's own machine-readable report, not
// chat text, so the caller can route it into the ErrAPIExhausted rescue
// (immediate provider failover, then the workflow's hourly heartbeat)
// wherever the CLI chose to put the report.
// Agents without a structured stream (opencode, codex, aider) report ""
// here; their plain-text face is matched separately (apiErrorTextMarkers).
// hands reports through its terminal failed event, and the class
// "retriable" is its API-level report (probe-pinned 2026-10-25: a failed
// event is always the stream's last line — the process exits 1 right
// after it — because an internally retried provider failure, two attempts
// per request under a persistent 500 and under a mid-stream connection
// drop alike, emits no failed event at all; a refused connection or an
// exhausted-retry 500 surfaces as class retriable; the other observed
// classes are round-level — "no-delivery" and "delivery-invalid"
// (handsWatchdogNoDeliver), the loop guard (handsWatchdogStuck), and
// "terminal", a
// response hands could not use — and stay off the api-error report). One rider reclassifies at this
// boundary: a non-retriable failed event whose reason carries a transient
// provider serving signature (transientProviderReason) reports anyway —
// the harness cannot know a serving stack's transient vocabulary, and the
// 409 unload-pending wedge reached this parser as class terminal while
// the server answered normally minutes later.
// agentAPIError returns the taxonomy kind beside the report: the hands
// branch decides it — a declared-retriable event whose reason is a
// model-output artifact (generationArtifactReason) is a generation
// artifact; a report whose reason carries an authentication/configuration
// rejection signature (authConfigRejection — the recorded 401 "Missing
// Authentication header", retriable or riding another declared class) is
// the auth/config kind; every other report, retriable or transient-rider
// alike, is exhaustion (the rescue those faces share). claude's and pi's
// faces are exhaustion unless their report text carries the same
// rejection signature — their reports quote the provider's refusal
// verbatim, which is where the recorded 401 lived.
func agentAPIError(agent, stdout string) (string, APIErrorKind) {
	switch agent {
	case "hands":
		apiErr := ""
		var kind APIErrorKind // ("", 0) when no failed event qualifies
		for line := range strings.SplitSeq(stdout, "\n") {
			var e handsEvent
			if json.Unmarshal([]byte(line), &e) != nil {
				continue
			}
			if e.Kind != "failed" {
				continue
			}
			// Last failed event wins — a totality guard, not a pi-mirror
			// standing rule: a failed event is stream-terminal (probe-
			// pinned 2026-10-25 — hands's internal retries are silent, so
			// nothing ever follows a failed event, least of all a
			// delivery), so no later clean event can exist here to clear
			// it. A declared-retriable event is the API-level report. Any
			// other class stays the round-level verdict it was — unless
			// its reason carries a transient provider serving signature
			// (transientProviderReason), which daedalus reclassifies
			// retryable at this boundary regardless of the declared class:
			// the harness cannot know a serving stack's vocabulary, and
			// the recorded event is never touched — only this read
			// reclassifies. The same rider shape reclassifies an
			// authentication/configuration rejection signature
			// (authConfigRejection) — the recorded 401 reached a hands
			// face only as round-level verdicts, and the refusal's fix is
			// the wire's configuration, never a retry. A retriable event
			// whose reason is a model-output artifact is the
			// generation-artifact kind — the work is good and the
			// generation was not, a short re-run's job, never the
			// exhaustion crawl.
			switch {
			case e.Payload.Class == "retriable":
				apiErr = "class retriable: " + e.Payload.Reason
				switch {
				case generationArtifactReason(e.Payload.Reason):
					kind = APIGenerationArtifact
				case authConfigRejection(e.Payload.Reason):
					kind = APIAuthConfig
				default:
					kind = APIExhausted
				}
			case authConfigRejection(e.Payload.Reason):
				// The auth/config rider mirrors the transient one below: a
				// rejection signature reclassifies at this boundary
				// regardless of the declared class — the harness cannot
				// know a serving stack's credential vocabulary, and the
				// recorded event is never touched — only this read
				// reclassifies.
				declared := e.Payload.Class
				if declared == "" {
					declared = "none"
				}
				apiErr = "provider auth/config rejection (declared " + declared + "): " + e.Payload.Reason
				kind = APIAuthConfig
			case transientProviderReason(e.Payload.Reason):
				declared := e.Payload.Class
				if declared == "" {
					declared = "none"
				}
				apiErr = "provider transient (declared " + declared + "): " + e.Payload.Reason
				kind = APIExhausted
			}
		}
		return apiErr, kind
	case "pi":
		// The last message_end decides, mirroring parsePiStream's own
		// authority rule: pi writes an error-stopReason message_end the
		// moment one completion fails — before its own auto-retry has had
		// its chance — so the first hit must not decide; a later
		// message_end (any stopReason but error, the empty shape of a
		// clean end included) clears it. Only an error still standing at
		// the end of the stream means the round folded.
		errMsg := ""
		for line := range strings.SplitSeq(stdout, "\n") {
			var m piStreamMessage
			if json.Unmarshal([]byte(line), &m) != nil {
				continue
			}
			if m.Type != "message_end" {
				continue
			}
			if m.Message.StopReason == "error" {
				if m.Message.ErrorMessage != "" {
					errMsg = m.Message.ErrorMessage
				} else {
					errMsg = "stopReason error"
				}
			} else {
				errMsg = ""
			}
		}
		if errMsg != "" {
			if authConfigRejection(errMsg) {
				return errMsg, APIAuthConfig
			}
			return errMsg, APIExhausted
		}
		return "", 0
	case "claude":
		for line := range strings.SplitSeq(stdout, "\n") {
			var m streamMessage
			if json.Unmarshal([]byte(line), &m) != nil {
				continue
			}
			if m.Type == "result" && m.TerminalReason == "api_error" {
				if m.Result != "" {
					report := "terminal_reason api_error: " + m.Result
					if authConfigRejection(report) {
						return report, APIAuthConfig
					}
					return report, APIExhausted
				}
				return "terminal_reason api_error", APIExhausted
			}
		}
	}
	return "", 0
}

// transientProviderStatus matches the HTTP status a provider error line
// carries as a word in a hands failed event's reason. The set is the
// serving stack's "come back later" vocabulary — 429 (rate limit) and
// 502/503/504 (gateway, overloaded, upstream) are transient always; 409
// is transient only with the unload/busy serving phrase, never blanket.
var transientProviderStatus = regexp.MustCompile(`\b(?:429|502|503|504|409)\b`)

// transientProviderReason reports whether a hands failed event's reason
// names a transient provider serving state — the failure belonged to the
// serving stack, not the round, and the round is retryable here at the
// runner boundary regardless of the class the harness declared (it
// cannot know a serving stack's vocabulary; the observed wedge was a
// 409 "Model … is busy; cannot start work while unload is pending …"
// declared terminal that cleared minutes later). The status rides the
// reason text as a word — provider error lines lead with it. A 409
// counts only when the message carries the unload phrase ("unload is
// pending …", matched on the stem, so rewordings of the same serving
// state still hit); any other 409 is a genuine request conflict and
// keeps its declared class.
// ponytail: the word match can in principle fire on a reason that merely
// quotes one of the codes in prose; the cost is bounded (failover,
// heartbeat, park — never silent wrong work) and the reasons carrying
// codes are provider error lines, so the looseness is accepted.
func transientProviderReason(reason string) bool {
	code := transientProviderStatus.FindString(reason)
	if code == "" {
		return false
	}
	if code == "409" {
		return strings.Contains(strings.ToLower(reason), "unload")
	}
	return true
}

// generationArtifactReason reports whether a declared-retriable hands
// failed event's reason names a model-output artifact — the model's own
// turn coming back broken (the incomplete_tool_call family: the serving
// wire refused or truncated the tool call the model was emitting), not the
// provider being dry. Matched on the artifact's shapes — the underscore
// token and its spaced prose — status-and-type keyed like the transient
// rider, never on free text around them. Such a failure is retriable by
// the class the harness declared and worth short attempts: the work and
// prompt are sound, a re-run regenerates the turn. ponytail: the family
// list is the one observed shape; an unlisted artifact phrasing still
// lands in the exhaustion face — bounded (failover, short or hourly
// retry, park — never silent wrong work) until a live round's reason
// grows the family.
func generationArtifactReason(reason string) bool {
	r := strings.ToLower(reason)
	return strings.Contains(r, "incomplete_tool_call") || strings.Contains(r, "incomplete tool call")
}

// authConfigStatus matches the HTTP 401 status word in a provider error
// line — the recorded authentication rejection's own face ("Failed to
// authenticate. API Error: 401 Missing Authentication header", the claude
// round that reached the workflow as exhaustion and sent an operator
// fixing the wrong layer). 401 alone is adequate evidence for the
// auth/config category, unlike the transient statuses: 401 is by
// definition a credential/configuration refusal, never a capacity state.
var authConfigStatus = regexp.MustCompile(`\b401\b`)

// authConfigPhrases are the credential-rejection wordings providers and
// their CLIs print with or without the status word ("invalid api key",
// "missing authentication", "authentication_error"). Matched
// case-insensitively as substrings, like the other riders' vocabularies.
var authConfigPhrases = []string{
	"missing authentication",
	"invalid api key",
	"invalid_api_key",
	"invalid x-api-key",
	"authentication error",
	"authentication_error",
	"unauthorized",
}

// authConfigRejection reports whether a provider error line is an
// authentication/configuration rejection — the provider refused the
// request on its credentials or endpoint configuration, a state no retry,
// failover, or quota wait can answer (the fix is the wire's configuration,
// not its capacity). Matched like the transient rider — the status word
// and the rejection vocabulary, never free text around them, and never a
// quota shape: 429 rate-limit lines carry no 401 and none of these
// phrases, so the exhaustion face keeps them. ponytail: the word match can
// in principle fire on a reason that merely quotes "401" or "unauthorized"
// in prose; the cost is bounded (one park with the evidence preserved —
// never silent wrong work, never the hourly crawl), and lines carrying
// these shapes are provider error lines, so the looseness is accepted.
func authConfigRejection(reason string) bool {
	r := strings.ToLower(reason)
	if authConfigStatus.MatchString(r) {
		return true
	}
	for _, phrase := range authConfigPhrases {
		if strings.Contains(r, phrase) {
			return true
		}
	}
	return false
}

// handsEventsFromStream decodes a hands event stream — one json event per
// line, the shape `hands round --format json` prints and the serve socket
// re-delivers as replayed event frames — into its events. Undecodable lines
// are skipped (the parsers' standing tolerance).
func handsEventsFromStream(stream string) []handsEvent {
	var events []handsEvent
	for line := range strings.SplitSeq(stream, "\n") {
		var e handsEvent
		if json.Unmarshal([]byte(line), &e) != nil {
			continue
		}
		events = append(events, e)
	}
	return events
}

// handsWatchdogStuck reports a hands round's event stream declaring its own
// death stuck, "" when none: the failed event carrying class "stuck" —
// hands's watchdog verdict that the round went silent, zero wire events
// for its whole silence window (prompt-prefill time included), with the
// window in the reason. Returns the "class stuck: <reason>" composite, so
// a hit is never empty even when the event carries no reason — the caller
// branches on non-emptiness, and a bare-reason return would let a missing
// payload field launder the class match back into the generic failure
// path (the same shape agentAPIError's retriable branch returns). Parsed
// from the event's class field exactly like that branch reads — the
// harness's machine report, never raw text — and last-wins for the same
// totality reason: a failed event is stream-terminal (the process exits
// right after it), so no later clean event can exist to clear it. Every
// other class stays untracked here: retriable belongs to agentAPIError,
// no-delivery and delivery-invalid to handsWatchdogNoDeliver, the rest to
// the generic failure path. Consumes decoded events — the serve-socket
// ride's frames land here directly; the stdout form is the one-shot
// scrape's adapter.
func handsWatchdogStuck(events []handsEvent) string {
	reason := ""
	for _, e := range events {
		if e.Kind == "failed" && e.Payload.Class == "stuck" {
			reason = "class stuck: " + e.Payload.Reason
		}
	}
	return reason
}

// handsStuck is handsWatchdogStuck over a captured stdout stream — the
// retired one-shot scrape's adapter. It has no production caller (the
// serve ride consumes handsWatchdogStuck on decoded frames); the stdout
// form stays only as the face the classification pins hold in place.
func handsStuck(stdout string) string {
	return handsWatchdogStuck(handsEventsFromStream(stdout))
}

// handsWatchdogNoDeliver is handsWatchdogStuck for the deliver contract's
// watchdog family: the failed event carrying class "no-delivery" — hands's
// verdict that every model turn completed but none ended in the forced
// delivery tool call, so its no-tool-call strike budget killed the round
// with the turns' prose stranded in the stream (the strike count rides the
// reason) — or the same family's schema-refusal face, class
// "delivery-invalid": the delivery came but violated the deliver
// contract's schema, and the second refusal is terminal (live-proven
// 2026-11-30 on a "payload.files_changed is not a array" fumble), the
// provider healthy throughout, the round's prose stranded in the stream
// the same way. Both classes mean the model's output never made it
// through the delivery contract, so they mint the same sentinel
// (ErrAgentNoDelivery, wrapped unchanged by the caller — every existing
// consumer fires) with the same composite, "class <matched class>:
// <reason>", the matched class named verbatim so the logs stay truthful.
// Same parse-from-the-class-field shape, same last-wins totality argument
// as handsWatchdogStuck — a failed event is stream-terminal, so nothing
// can clear it. The classes are mutually exclusive (one class per
// terminal event), so a stream can never hit both parsers. Every other
// class stays untracked here: stuck belongs to handsWatchdogStuck,
// retriable to agentAPIError, the rest to the generic failure path.
// Consumes decoded events — the serve-socket ride's frames land here
// directly; the stdout form is the one-shot scrape's adapter.
func handsWatchdogNoDeliver(events []handsEvent) string {
	reason := ""
	for _, e := range events {
		if e.Kind == "failed" && (e.Payload.Class == "no-delivery" || e.Payload.Class == "delivery-invalid") {
			reason = "class " + e.Payload.Class + ": " + e.Payload.Reason
		}
	}
	return reason
}

// handsNoDelivery is handsWatchdogNoDeliver over a captured stdout stream
// — the retired one-shot scrape's adapter. It has no production caller
// (the serve ride consumes handsWatchdogNoDeliver on decoded frames); the
// stdout form stays only as the face the classification pins hold in
// place.
func handsNoDelivery(stdout string) string {
	return handsWatchdogNoDeliver(handsEventsFromStream(stdout))
}

// handsStrandedText returns the text of a hands round's last substantive
// output — the prose the deliver contract refused, which survives only in
// the stream when the kill lands before any accepted delivery (the
// stranded plan or review a salvage feeds onward; parseHandsStream never
// surfaces it, its text return being the delivered summary alone). The
// candidates are the text events' prose (payload.text) and the refused
// deliver tool calls' passthrough content (payload.call.args.content — a
// delivery-invalid kill's authoritative deliverable rides the delivery
// the contract rejected, not the narration around it), and the last
// candidate non-blank after trimming wins, never a concatenation: the
// strikes regenerate the same prose (live-proven byte-identical across a
// watchdog's two strikes), so joining them would hand the consumer a
// duplicated plan, and the winner is the round's last word. Blank-only
// events never win — the live delivery-invalid kill's last text event was
// bare whitespace over the refused delivery's full review. The text
// payload shape is probe-settled live: the prose rides flat on the
// payload (payload.text, the level failed carries class and reason at),
// decoded first; the deeper shapes — the body under a nested payload
// key, then a bare JSON string payload — stay as drift fallbacks, and a
// total drift degrades to "" (the caller routes the kill to the plain
// park, never to a wrong plan). Turn-level events are the observed grain
// (the live kill rode its full plan as whole per-turn events); a
// per-delta emitter would degrade to a fragment, which spends the parse
// round's re-ask rather than fabricating a plan. Consumes decoded events
// — the serve-socket ride's frames land here directly.
func handsStrandedText(events []handsEvent) string {
	text := ""
	for _, e := range events {
		var candidate string
		switch e.Kind {
		case "text":
			// The probe-proven shape: the prose flat on the payload.
			candidate = e.Payload.Text
			// The drift fallbacks: the body one nesting level deeper,
			// then a bare JSON string payload.
			if candidate == "" {
				var body struct {
					Text string `json:"text"`
				}
				if err := json.Unmarshal(e.Payload.Payload, &body); err == nil && body.Text != "" {
					candidate = body.Text
				}
			}
			if candidate == "" {
				var s string
				if err := json.Unmarshal(e.Payload.Payload, &s); err == nil {
					candidate = s
				}
			}
		case "tool_call":
			// A refused delivery is salvage prose only when it is the
			// forced deliver tool's call — captured at decode on the
			// payload (probe-settled flat shape).
			if e.Payload.Call.Name != "deliver" {
				continue
			}
			// Content-only decode: the refused args can carry
			// schema-invalid siblings (the live kill's files_changed
			// was a string where the contract wants an array — the
			// field that triggered the class), and the full
			// handsDelivery decode errors on exactly that field.
			var d struct {
				Content string `json:"content"`
			}
			if json.Unmarshal(e.Payload.Call.Args, &d) == nil {
				candidate = d.Content
			}
		default:
			continue
		}
		// Last non-blank candidate wins, by stream position.
		if strings.TrimSpace(candidate) != "" {
			text = candidate
		}
	}
	return text
}

// handsTextEvents is handsStrandedText over a captured stdout stream — the
// retired one-shot scrape's adapter. It has no production caller (the
// serve ride consumes handsStrandedText on decoded frames); the stdout
// form stays only as the face the classification pins hold in place.
func handsTextEvents(stdout string) string {
	return handsStrandedText(handsEventsFromStream(stdout))
}

// toolLoopThreshold is the consecutive-identical-call count at which a pi
// round's loop watcher kills the round: three — one legitimate retry of a
// flaky command is a single repeat, so two identical calls stay under the
// threshold, and a third in a row is the degenerate livelock (every call
// succeeds, heartbeats stay fresh, and only the round budget would ever
// end it). Named so the kill's wrap can cite the count it fired at.
const toolLoopThreshold = 3

// piToolExecEvent is the one pi json event the loop watcher consumes
// (pi.dev/docs/latest/json): tool_execution_start fires once per executed
// tool call, naming the tool and carrying its arguments object. The
// generated call id is deliberately not captured — a re-issued call gets
// a new id every time, so the loop identity excludes it by construction.
type piToolExecEvent struct {
	Type     string          `json:"type"`
	ToolName string          `json:"toolName"`
	Args     json.RawMessage `json:"args"`
}

// canonicalJSON re-encodes raw json so equal values render equal strings:
// decoding into any and marshaling again sorts object keys and strips
// whitespace, while UseNumber keeps every number literal verbatim — plain
// float64 decoding collapses adjacent integers above 2^53 (snowflake ids,
// unix-nano timestamps) onto one float, which would alias distinct calls
// into one loop identity. Two emissions of the same call compare equal
// regardless of key order or spacing; any argument difference stays
// distinct. Raw bytes fall through when they are not exactly one json
// value — byte-identical repeats still compare equal.
func canonicalJSON(raw json.RawMessage) string {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return string(raw)
	}
	// Unmarshal's own strictness: the input must be exactly one value, or
	// the raw bytes stay the identity.
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return string(raw)
	}
	b, err := json.Marshal(v)
	if err != nil {
		return string(raw)
	}
	return string(b)
}

// piToolLoopWatcher watches one pi round's json stream live for the
// identical-tool-call livelock small models fall into: every round-trip
// re-issues the call, every call executes successfully, and the round
// looks healthy to everything but its budget while it produces nothing.
// It implements io.Writer and rides the round's stdout tee (an
// io.MultiWriter beside the collection buffer, which keeps its existing
// role), carrying partial lines between writes, and counts consecutive
// tool_execution_start identities — tool name plus canonicalized
// arguments. At toolLoopThreshold identical calls it kills the round
// through kill (the round's process-group kill) and stays fired; a call
// with a different identity resets the streak, so interleaved distinct
// calls, tool-name changes, and argument changes never fire it. The
// comparison runs on parsed structured events — the same machine-readable
// surface agentAPIError reads post-hoc — never on raw text markers, so
// nothing the agent prints can forge the kill or its classification.
// Writes arrive on exec's stdout-copy goroutine and all complete before
// cmd.Wait returns (Wait reaps the copiers), so the caller reads fired
// after Wait without a lock.
type piToolLoopWatcher struct {
	// kill ends the round once fired. Called on exec's stdout-copy
	// goroutine.
	kill  func()
	buf   []byte // partial line carried between writes
	last  string // identity of the previous tool call
	count int    // consecutive calls matching last
	fired bool
}

// Write tees the stream through the line scanner. It never fails: the tee
// must stay transparent, and an error here would corrupt the round's own
// output collection.
func (w *piToolLoopWatcher) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	for {
		i := bytes.IndexByte(w.buf, '\n')
		if i < 0 {
			break
		}
		w.scanLine(w.buf[:i])
		w.buf = w.buf[i+1:]
	}
	return len(p), nil
}

// scanLine folds one completed stream line into the streak, killing the
// round on the threshold hit.
func (w *piToolLoopWatcher) scanLine(line []byte) {
	var e piToolExecEvent
	if json.Unmarshal(line, &e) != nil || e.Type != "tool_execution_start" {
		return
	}
	id := e.ToolName + "\x00" + canonicalJSON(e.Args)
	if id == w.last {
		w.count++
	} else {
		w.last, w.count = id, 1
	}
	if w.count >= toolLoopThreshold && !w.fired {
		w.fired = true
		w.kill()
	}
}

// verdictMarkers are the four daedalus review verdict markers — the set
// parseReviewVerdict exact-matches and the NoVerdict repair's classifier
// chooses among, declared once so the two cannot drift.
var verdictMarkers = []string{"APPROVED", "CHANGES_REQUESTED", "NEEDS_MAINTAINER", "REBUILD"}

// parseReviewVerdict extracts the verdict from reviewer output: the last
// non-empty line decides. APPROVED approves; NEEDS_MAINTAINER parks the run
// for a maintainer; REBUILD (offered only to the test reviewer) routes the
// finding back to the implementation cycle; CHANGES_REQUESTED (or any other
// unrecognized line, including a missing marker) counts as changes
// requested, with everything above the verdict line — or the whole output,
// when no marker was found — as the comments to feed back to the
// implementing agent. A missing marker additionally reports NoVerdict, so
// the workflow can count marker-less exits against its strike budget; a
// marker-less round is still a changes-requested round (the contract above
// is unchanged), just a distinctly-counted one.
func parseReviewVerdict(out string) ReviewResult {
	lines := strings.Split(out, "\n")
	for i, raw := range slices.Backward(lines) {
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}
		if slices.Contains(verdictMarkers, line) {
			return ReviewResult{
				Approved:        line == "APPROVED",
				NeedsMaintainer: line == "NEEDS_MAINTAINER",
				Rebuild:         line == "REBUILD",
				Comments:        strings.TrimSpace(strings.Join(lines[:i], "\n")),
			}
		}
		break
	}
	return ReviewResult{Approved: false, NoVerdict: true, Comments: strings.TrimSpace(out)}
}
