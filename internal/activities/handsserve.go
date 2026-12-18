package activities

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/coder/websocket"

	"github.com/ozzono/daedalus/internal/config"
)

// The hands serve face: hands rounds run on a per-worktree hands serve
// daemon instead of a one-shot jailed process (D1, detach-default). The
// daemon is spawned lazily per worktree, jailed under ai-jail like every
// round (D6 — one jail per worktree daemon; its child rounds inherit the
// confinement), and outlives the worker that spawned it: a worker restart
// cancels the riding activity, whose socket client disconnects and returns
// the detached outcome while the round runs on under the daemon (the
// workflow parks; `daedalus continue` resumes from the preserved tree).
//
// The socket is the single channel (D3): websocket over a unix socket at
// $HOME/.config/hands/hands.sock — inside the jail that path is the
// mounted scratch dir (handsJailMounts), so the socket, the session store,
// and the staged config are all worktree-private and land in the git-
// excluded scratch. Wire shapes (envelope v1) are pinned in the task
// record: caller frames {"v":1,"op":...,"request"?,"round_id"?,"after_seq"?},
// daemon frames {"op":"event","event":{...}}, rejects as connection-local
// failed events with seq -1 and class "terminal", and no ack frames — the
// round's terminal event (delivered/partial/failed) is its ack. A start
// attaches the starting connection itself (hands serve §5.1; the
// auto-attach carries the AfterSeq -1 replay semantics, existing round
// included), so no attach is sent beside the start — a second attach on
// the same connection is a typed reject.
//
// ponytail: the live probe — a long-lived jailed daemon (spawn, socket
// reachability through the --rw-map, child-round confinement inheritance)
// is maintainer-owned and was skipped in earlier rounds; the client and
// the lifecycle here are built against the recorded wire shapes, never
// against a hands tree. The start request's body is hands's own
// protocol.Request (mirrored below, pinned by the contract test) — the
// earlier args/stdin composition was daedalus's invention, never spoke
// the real daemon, and every serve round staged on it died on hands's
// "loop: request.worktree is required".

// handsServeRequest mirrors hands's protocol.Request (hands
// protocol/protocol.go) — the exact shape the daemon decodes from the
// start frame's `request` field. No field is filled in daemon-side: an
// empty worktree is what hands's checkReq rejects, and worktree must name
// an existing dir. A local mirror, not an import — daedalus's go.mod has
// no hands dependency; the contract pin test holds this mirror to the
// daemon's decode shape.
type handsServeRequest struct {
	RoundID  string            `json:"round_id"`         // caller-minted; multiplexes rounds and keys reattach
	Session  string            `json:"session"`          // session token (uuid or alias, resolved uuid-first); empty = fresh conversation
	Worktree string            `json:"worktree"`         // jail root; must exist, must be a dir
	Prompt   string            `json:"prompt"`           // full user prompt; hands owns no task prompts
	System   []string          `json:"system,omitempty"` // caller-supplied system additions, before hands' own assembly; nil here
	Delivery handsDeliverySpec `json:"delivery"`         // the closing tool and the shape of its payload
	Budget   handsBudgetSpec   `json:"budget"`           // the round's opt-in token cap; 0 = unlimited
}

// handsDeliverySpec mirrors hands's protocol.DeliverySpec.
type handsDeliverySpec struct {
	Name   string          `json:"name"`
	Schema json.RawMessage `json:"schema,omitempty"`
}

// handsBudgetSpec mirrors hands's protocol.BudgetSpec.
type handsBudgetSpec struct {
	MaxTokens int64 `json:"max_tokens"`
}

// handsCliDelivery mirrors hands's cliDelivery() (cmd/hands/round.go) —
// the deliver contract every one-shot round closed with, byte for byte, so
// the serve round's deliver payload and the ride's terminal faces
// (delivered/partial/failed, the no-delivery watchdog) keep their
// one-shot semantics.
var handsCliDelivery = handsDeliverySpec{
	Name: "deliver",
	Schema: json.RawMessage(`{
  "type": "object",
  "required": ["summary"],
  "properties": {
    "summary": {"type": "string", "description": "What this round did and found, for the caller."},
    "files_changed": {"type": "array", "items": {"type": "string"}, "description": "Worktree-relative paths this round created or edited."},
    "content": {"type": "string", "description": "The full deliverable this round produced, verbatim — the plan, the parsed output, the artifact text. Omit only when the round produced no deliverable beyond its work."}
  }
}`),
}

// handsServeFrame is one caller frame, envelope version 1. AfterSeq is a
// pointer so an omitted cursor stays omitted — the wire's omitted value
// means -1 (replay from the first event), never a silent 0.
type handsServeFrame struct {
	V        int                `json:"v"`
	Op       string             `json:"op"`
	Request  *handsServeRequest `json:"request,omitempty"`
	RoundID  string             `json:"round_id,omitempty"`
	AfterSeq *int               `json:"after_seq,omitempty"`
}

// handsServeEnvelope is the only outbound daemon frame shape: one event.
type handsServeEnvelope struct {
	Op    string     `json:"op"`
	Event handsEvent `json:"event"`
}

// handsServeClient is one websocket connection to the worktree daemon.
// Reads and writes are sequenced by the ride loop; the connection carries
// one attach at a time (a second attach on the same connection is a
// daemon-side reject).
type handsServeClient struct {
	conn *websocket.Conn
}

// dialHandsServe dials the daemon's unix socket, running the websocket
// handshake over it. The dial ignores the ws:// URL's host — the custom
// transport pins the dial to the socket path.
func dialHandsServe(ctx context.Context, socketPath string) (*handsServeClient, error) {
	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return net.Dial("unix", socketPath)
		},
	}
	conn, _, err := websocket.Dial(ctx, "ws://hands/", &websocket.DialOptions{HTTPClient: &http.Client{Transport: tr}})
	if err != nil {
		return nil, err
	}
	return &handsServeClient{conn: conn}, nil
}

// send writes one caller frame.
func (c *handsServeClient) send(ctx context.Context, f handsServeFrame) error {
	b, err := json.Marshal(f)
	if err != nil {
		return err
	}
	return c.conn.Write(ctx, websocket.MessageText, b)
}

// readFrame blocks for the next daemon frame.
func (c *handsServeClient) readFrame(ctx context.Context) (handsServeEnvelope, error) {
	var env handsServeEnvelope
	_, data, err := c.conn.Read(ctx)
	if err != nil {
		return env, err
	}
	if err := json.Unmarshal(data, &env); err != nil {
		return env, fmt.Errorf("decode hands serve frame: %w", err)
	}
	return env, nil
}

// close drops the connection without a close handshake — the client's
// disconnect is the detach primitive, and a daemon on the far side of a
// lost worker must not wait on a handshake.
func (c *handsServeClient) close() {
	_ = c.conn.CloseNow()
}

// handsServeRejectClass classifies a reject — the connection-local failed
// event with seq -1 and class "terminal" whose reason carries the daemon's
// message and whose round_id rides along. Returns ("", false) for anything
// that is not a reject shape. ponytail: the vocabulary is pinned only
// loosely ("no such round" is the quoted face; the others are the task
// record's paraphrase) — classification matches the pinned fragments, and
// an unrecognized reason stays a reject that fails the round loudly with
// the reason carried, never a silent anything.
func handsServeRejectClass(ev handsEvent) (string, bool) {
	if ev.Seq != -1 || ev.Kind != "failed" || ev.Payload.Class != "terminal" {
		return "", false
	}
	reason := ev.Payload.Reason
	switch {
	case strings.Contains(reason, "duplicate") || strings.Contains(reason, "already used"):
		// "already used" is hands's real duplicate face: start on an
		// existing round id ("serve: round_id already used: <id>").
		return "duplicate", true
	case strings.Contains(reason, "no such round") || strings.Contains(reason, "no longer kept"):
		// "no longer kept" is hands's evicted-buffer face: a late attach
		// to an evicted round ("... buffer is no longer kept — re-drive
		// through its session UUID (§5.3)").
		for _, frag := range []string{"evict", "recover", "store", "re-drive"} {
			if strings.Contains(reason, frag) {
				return "evicted", true
			}
		}
		return "unknown", true
	case strings.Contains(reason, "shut"):
		return "shutdown", true
	case strings.Contains(reason, "attached"):
		return "attached", true
	}
	return "reject", true
}

// handsServeRoundOutcome names how a ride ended.
type handsServeRoundOutcome int

const (
	handsRideTerminal handsServeRoundOutcome = iota // a terminal round event arrived
	handsRideDetached                               // the caller's context died or the worker stopped — the round runs on
	handsRideEvicted                                // the round's replay buffer is gone — fall to the store
	handsRideShutdown                               // the daemon rejected with shutting-down — re-ensure and retry
	handsRideLost                                   // the daemon connection died with no cancel behind it
	handsRideRejected                               // an unhandled reject — the reason rides
)

// handsServeRideResult carries a ride's end state beside its outcome.
type handsServeRideResult struct {
	outcome handsServeRoundOutcome
	event   handsEvent // the terminal event when outcome == handsRideTerminal
	reason  string     // reject reason (handsRideRejected) or conn error text (handsRideLost)
}

// rideHandsServeRound consumes one connection's frames from a start
// handshake to the ride's end, folding every real event into events (and
// the jsonl body the downstream parsers speak), recording the conversation
// session the moment its started frame lands (D2 — on disk within
// milliseconds of round start), and mirroring prose through the same cot
// watcher the one-shot tee used. Rejects fold into the outcome: a
// duplicate round id is the adoption primitive (the round already exists —
// the start's own auto-attach replays it to its terminal), evicted names
// the store recovery path, shutting-down is retryable at the caller. A
// caller cancel or a worker stop disconnects and reports detached — never
// a round kill: the daemon owns the round's lifecycle now. The variadic
// arm carries the started round's id; with it, the evicted outcome's
// cancel of the abandoned round is written on this connection before the
// ride returns — the teardown cancel + conn abort would otherwise race a
// post-return send and could lose the frame before the wire.
func rideHandsServeRound(ctx context.Context, c *handsServeClient, role SessionRole, worktreePath string, watcher *handsCotWatcher, events *[]handsEvent, body *strings.Builder, session *string, cancelOnEvicted ...string) handsServeRideResult {
	rctx, cancel := context.WithCancel(ctx)
	// Teardown is one deferred unit: cancel unblocks the reader
	// goroutine's conn.Read (coder/websocket aborts the connection under
	// a read error), so any send on this connection must precede it — the
	// evicted outcome below releases it only after the abandoned round's
	// cancel frame has been written to the wire.
	teardown := func() { cancel(); c.close() }
	defer teardown()
	// The started round's id, carried by the variadic arm (empty without
	// it): names the abandoned round whose cancel the evicted outcome
	// writes below, on the live connection, before the return.
	cancelRound := ""
	if len(cancelOnEvicted) > 0 {
		cancelRound = cancelOnEvicted[0]
	}
	type frame struct {
		env handsServeEnvelope
		err error
	}
	readCh := make(chan frame, 1)
	go func() {
		for {
			env, err := c.readFrame(rctx)
			// Each send is guarded by the ride context: the ride can exit
			// through its own select (ctx done, worker stop) while an
			// undrained frame sits in the buffer, and after its return no
			// receiver exists — an unguarded send would block this
			// goroutine forever, one leak per occurrence on a long-lived
			// worker. cancel (deferred by the ride) is what unblocks
			// conn.Read; the guard is what unblocks the send.
			if err != nil {
				select {
				case readCh <- frame{err: err}:
				case <-rctx.Done():
				}
				return
			}
			select {
			case readCh <- frame{env: env}:
			case <-rctx.Done():
				return
			}
		}
	}()
	stop := workerStopChannel(ctx)
	for {
		select {
		case r := <-readCh:
			if r.err != nil {
				// A connection death is the daemon's death (its rounds die
				// with it) unless the caller is the one leaving — a context
				// cancel or a worker stop detach, they do not kill.
				if ctx.Err() != nil {
					return handsServeRideResult{outcome: handsRideDetached}
				}
				if stop != nil {
					select {
					case <-stop:
						return handsServeRideResult{outcome: handsRideDetached}
					default:
					}
				}
				return handsServeRideResult{outcome: handsRideLost, reason: r.err.Error()}
			}
			ev := r.env.Event
			if ev.Seq == -1 {
				if class, ok := handsServeRejectClass(ev); ok {
					switch class {
					case "duplicate":
						// The start met an existing round: the start's own
						// auto-attach (hands serve §5.1) replays and rides
						// it — adoption, not an error (a retried activity's
						// round id is stable).
						continue
					case "attached":
						// The client sends no attach beside the start (the
						// start auto-attaches the starting connection,
						// hands serve §5.1) and a second attach on one
						// connection is a typed reject, so this face should
						// never arrive — if one does, the connection is
						// already riding, exactly the state wanted. Live
						// past it.
						continue
					case "evicted":
						// The abandoned round's cancel must leave this
						// connection before the ride tears it down: the
						// deferred teardown cancels rctx, which unblocks the
						// reader's conn.Read — and coder/websocket aborts the
						// connection on a read error — so a cancel written
						// after the ride returned raced that teardown and
						// could be lost before the wire (the eviction-recovery
						// race: the daemon saw start, start and no cancel,
						// leaving the orphan unbounded). Send it here, on the
						// live connection, before the return; the caller only
						// closes a connection with nothing in flight. No
						// variadic arm, nothing to cancel (the caller did not
						// name a round) — the bare evicted outcome stands.
						if cancelRound != "" {
							if err := c.send(ctx, handsServeFrame{V: 1, Op: "cancel", RoundID: cancelRound}); err != nil {
								activityLogger(ctx).Warn("hands serve cancel of the evicted round failed", "round", cancelRound, "Error", err)
							}
						}
						return handsServeRideResult{outcome: handsRideEvicted, reason: ev.Payload.Reason}
					case "shutdown":
						return handsServeRideResult{outcome: handsRideShutdown, reason: ev.Payload.Reason}
					default:
						return handsServeRideResult{outcome: handsRideRejected, reason: ev.Payload.Reason}
					}
				}
				continue
			}
			// Fold the event: the jsonl body is what every downstream
			// parser already speaks (parseRoundOutput, agentAPIError — the
			// stdout scrape retired, the shapes did not).
			line, err := json.Marshal(ev)
			if err != nil {
				continue
			}
			*events = append(*events, ev)
			body.Write(line)
			body.WriteByte('\n')
			watcher.scanLine(line)
			if ev.Kind == "started" && ev.Payload.Session != "" && ev.Payload.Session != *session {
				*session = ev.Payload.Session
				if role != "" {
					recordSession(ctx, worktreePath, role, *session)
				}
			}
			switch ev.Kind {
			case "delivered", "partial", "failed":
				return handsServeRideResult{outcome: handsRideTerminal, event: ev}
			}
		case <-ctx.Done():
			return handsServeRideResult{outcome: handsRideDetached}
		case <-stop:
			return handsServeRideResult{outcome: handsRideDetached}
		}
	}
}

// The hands serve daemon's lifecycle constants. The probe bounds how long
// ensure waits for a fresh daemon to answer its socket; the stop grace
// bounds the deliberate SIGTERM→SIGKILL escalation (wipe and worktree
// cleanup); the sweep grace mirrors the worker daemon's WorkerStopTimeout
// drain (cmd/daedalus workerStopGrace — the same 30s, named locally
// because the worker's const lives in the command layer); the store wait
// bounds the evicted round's settle poll (the hands export staleness
// seam).
const (
	handsServeProbeTimeout = 10 * time.Second
	handsServeStopGrace    = 10 * time.Second
	handsServeSweepGrace   = 30 * time.Second
	handsServeStoreWait    = 30 * time.Second
)

func handsServeDir(worktreePath string) string {
	return filepath.Join(handsStateHome(worktreePath), ".config", "hands")
}

// legacyHandsScratchDir is the pre-rename scratch dir name
// (handsScratchDir's former spelling, retired for the unix socket
// path-length limit). Daemons spawned by a pre-upgrade worker keep their
// pid record and socket under it; the lifecycle paths consult the new .dh
// dir first and this one second — for reaping only. A fresh daemon always
// spawns in the new dir, and worktrees are per-run and ephemeral, so there
// is no store migration.
const legacyHandsScratchDir = ".daedalus-hands"

// handsLegacyServePidPath names the pid record a pre-upgrade worker wrote
// into the legacy scratch dir — the reaping fallback's only read.
func handsLegacyServePidPath(worktreePath string) string {
	return filepath.Join(worktreePath, legacyHandsScratchDir, ".config", "hands", "serve.pid")
}

// stopLegacyHandsServeDaemon reaps a daemon recorded by a pre-upgrade
// worker in the legacy scratch dir. Returns whether a recorded, live
// hands-serve daemon was stopped; a missing record, a recycled pid, or a
// survivor (the orphan sweep's business) reports false.
func stopLegacyHandsServeDaemon(worktreePath string) bool {
	rec, ok := readHandsServeRecord(handsLegacyServePidPath(worktreePath))
	if !ok || !isHandsServeDaemon(rec.PID) {
		return false
	}
	stopDaemonPid(rec.PID, handsServeStopGrace)
	_ = os.Remove(handsLegacyServePidPath(worktreePath))
	return !processAlive(rec.PID)
}

func handsServeSocketPath(worktreePath string) string {
	return filepath.Join(handsServeDir(worktreePath), "hands.sock")
}

func handsServePidPath(worktreePath string) string {
	return filepath.Join(handsServeDir(worktreePath), "serve.pid")
}

func handsServeLogPath(worktreePath string) string {
	return filepath.Join(handsServeDir(worktreePath), "serve.log")
}

// handsServeRecord is the pid file beside the socket: the daemon pid and
// the grant key of the jail it was spawned with (the canonical argv that
// produced it) — a later ensure whose grants differ recycles the daemon
// rather than running rounds under a stale jail. All of it lives in the
// worktree scratch, outside git's sight.
type handsServeRecord struct {
	PID int    `json:"pid"`
	Key string `json:"key"`
}

// isHandsServeArgv reports whether args is a hands serve command line —
// consecutive tokens, so flag position does not matter (the
// isDashForegroundArgv shape). The jailed daemon's ai-jail argv ends in
// "-- hands serve", so the top process matches whether ai-jail execs the
// daemon or holds it as a child.
func isHandsServeArgv(args []string) bool {
	for i, a := range args {
		if a == "hands" && i+1 < len(args) && args[i+1] == "serve" {
			return true
		}
	}
	return false
}

// isHandsServeDaemon reports whether pid is a live hands serve process —
// the pid-reuse guard for every record-driven signal: a recycled pid must
// never be terminated for its predecessor's sins.
func isHandsServeDaemon(pid int) bool {
	if pid <= 0 || pid == os.Getpid() {
		return false
	}
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
	if err != nil {
		return false
	}
	return isHandsServeArgv(strings.Split(string(bytes.TrimRight(data, "\x00")), "\x00"))
}

// processAlive is the pid-liveness poll (kill 0).
func processAlive(pid int) bool {
	return pid > 0 && syscall.Kill(pid, 0) == nil
}

// handsServeGrants composes the daemon jail's argv prefix and its grant
// key: the egress grant union — the primary provider face and the
// fallback provider's, derived first and in that fixed order, then the
// active round env's own endpoints. The provider faces are leg-stable,
// but the active env's contribution is not: its per-leg staged endpoints
// (the role-override chains — reviewer, dev, planner — and the metrics
// relay's loopback listener, which only the primary leg stages since
// fallbackEnv strips the relay roots) drift the key across legs, and the
// ensure recycles the daemon at those transitions — semantically
// required, since the jail must carry what its serving leg dials. Then
// the hands state mount, the jailed ai-memory option when armed, and the
// round's granted host folders. The key is the argv's hash; an ensure
// whose key differs from the running daemon's record recycles it.
// ponytail: an operator endpoint rotation that never touches the derived
// hosts (same URL, new credential) keeps the daemon — correct; a URL
// rotation changes the grants and recycles it — also correct. A fixed
// face whose egress cannot be derived is skipped (logged), not fatal —
// neither side's broken env may fail the other side's round; the broken
// leg surfaces at its own preflight instead. The active env's derivation
// stays fatal: it is the serving channel.
func handsServeGrants(ctx context.Context, worktreePath string, env []string, captureEndpoint string, folders []string) ([]string, string, error) {
	var hosts, privateHosts []string
	var ports []int
	addEgress := func(e []string) error {
		hs, phs, ps, err := jailEgressHosts(e, "hands", captureEndpoint)
		if err != nil {
			return err
		}
		for _, h := range hs {
			if !slices.Contains(hosts, h) {
				hosts = append(hosts, h)
			}
		}
		for _, h := range phs {
			if !slices.Contains(privateHosts, h) {
				privateHosts = append(privateHosts, h)
			}
		}
		for _, p := range ps {
			if !slices.Contains(ports, p) {
				ports = append(ports, p)
			}
		}
		return nil
	}
	// The two fixed provider faces derive first, in that order, and the
	// active env last: hosts collapse on first sight, so the provider
	// faces — the leg-stable part — come out identical whichever leg is
	// serving. The active leg env is derived from os.Environ() or
	// fallbackEnv() upstream, so on either leg the fixed faces already
	// carry its provider hosts; what the active env adds on top is its
	// per-leg staged endpoints — the role-override chains, and the
	// metrics relay's loopback listener when the primary leg staged it
	// (fallbackEnv strips the relay roots, so the fallback leg carries
	// none). Those endpoints drift the key across legs and recycle the
	// daemon at the transition — required, since the jail must carry
	// what its serving leg dials.
	if err := addEgress(os.Environ()); err != nil {
		activityLogger(ctx).Warn("hands serve: primary provider egress could not be derived; the daemon serves the fallback without it", "Error", err)
	}
	if fallbackConfigured() {
		if err := addEgress(fallbackEnv()); err != nil {
			activityLogger(ctx).Warn("hands serve: fallback provider egress could not be derived; the daemon serves the primary without it", "Error", err)
		}
	}
	if err := addEgress(env); err != nil {
		return nil, "", err
	}
	mounts, err := handsJailMounts(worktreePath)
	if err != nil {
		return nil, "", err
	}
	args := []string{"--worktree", "--no-save-config"}
	for _, h := range hosts {
		args = append(args, "--allow-host", h)
	}
	for _, h := range privateHosts {
		args = append(args, "--allow-private-host", h)
	}
	for _, p := range ports {
		args = append(args, "--forward-port", strconv.Itoa(p))
	}
	args = append(args, mounts...)
	if stateDir := os.Getenv(config.AIMemoryStateEnv); stateDir != "" {
		m, err := aiMemoryJailMounts(stateDir)
		if err != nil {
			return nil, "", err
		}
		args = append(args, m...)
	}
	fm, err := FolderMounts(worktreePath, folders)
	if err != nil {
		return nil, "", err
	}
	for _, m := range fm {
		if err := os.MkdirAll(m.Dest, 0o755); err != nil {
			return nil, "", fmt.Errorf("prepare folder mountpoint %s: %w", m.Dest, err)
		}
		args = append(args, "--rw-map", m.Source+":"+m.Dest)
	}
	// The .claude/settings* masks ride unconditionally — the same three
	// the one-shot round builder appends to every jailed argv (jailed.go):
	// the jail's home-dotdir passthrough mounts the operator's
	// ~/.claude/settings.json, whose env block carries provider
	// credentials, and the worktree's committed settings files ride the
	// --worktree mount — all readable inside this daemon sandbox and by
	// every child round it hosts. hands ignores .claude/, so this is a
	// surface fix (keep the operator's credential files out of the
	// sandbox), not a provider-precedence one: no Claude settings loader
	// runs here to honor that env block.
	home, err := os.UserHomeDir()
	if err != nil {
		return nil, "", fmt.Errorf("resolve home directory: %w", err)
	}
	args = append(args, "--mask", ".claude/settings.json",
		"--mask", ".claude/settings.local.json",
		"--mask", filepath.Join(home, ".claude", "settings.json"))
	key := fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(args, "\x00"))))
	return args, key, nil
}

// readHandsServeRecord loads the pid record; a missing or corrupt file is
// no record at all.
func readHandsServeRecord(pidFile string) (handsServeRecord, bool) {
	data, err := os.ReadFile(pidFile)
	if err != nil {
		return handsServeRecord{}, false
	}
	var rec handsServeRecord
	if err := json.Unmarshal(data, &rec); err != nil || rec.PID <= 0 {
		return handsServeRecord{}, false
	}
	return rec, true
}

// probeHandsServeSocket dials the daemon's socket until it answers or the
// window closes — the boot wait for a fresh spawn, the health check for a
// recorded one.
func probeHandsServeSocket(worktreePath string, within time.Duration) error {
	deadline := time.Now().Add(within)
	var last error
	for {
		c, err := dialHandsServe(context.Background(), handsServeSocketPath(worktreePath))
		if err == nil {
			c.close()
			return nil
		}
		last = err
		if time.Now().After(deadline) {
			return last
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// ensureHandsServeDaemon returns a live, grant-current daemon for the
// worktree: reusing a recorded one whose grants match, recycling one whose
// grants drifted or that never answers its socket, sweeping pid-less
// orphans, and spawning fresh otherwise. Deliberate kills here serve the
// daemon whose record names them; the sweep is the only pid-less toucher.
func ensureHandsServeDaemon(ctx context.Context, worktreePath string, env []string, captureEndpoint string, folders []string) (int, error) {
	args, key, err := handsServeGrants(ctx, worktreePath, env, captureEndpoint, folders)
	if err != nil {
		return 0, err
	}
	if err := os.MkdirAll(handsServeDir(worktreePath), 0o700); err != nil {
		return 0, fmt.Errorf("prepare hands serve state dir: %w", err)
	}
	pidFile := handsServePidPath(worktreePath)
	if rec, ok := readHandsServeRecord(pidFile); ok {
		if isHandsServeDaemon(rec.PID) {
			if probeHandsServeSocket(worktreePath, handsServeProbeTimeout) != nil {
				// Alive but never answered within the probe: wedged —
				// replace it.
				stopDaemonPid(rec.PID, handsServeStopGrace)
			} else if rec.Key == key {
				return rec.PID, nil
			} else {
				// Grant drift: the daemon's jail no longer matches what
				// rounds need (an endpoint rotation, a different folder
				// grant set) — recycle so the jail does.
				stopDaemonPid(rec.PID, handsServeStopGrace)
			}
		}
		os.Remove(pidFile)
	}
	sweepStaleHandsServeDaemon(ctx, worktreePath)
	return spawnHandsServeDaemon(ctx, worktreePath, env, args, key)
}

// spawnHandsServeDaemon starts the jailed daemon detached — its own
// process group, deliberately no killGroup sweep (the one spawn site that
// must not sweep), and deliberately not CommandContext: the daemon must
// outlive the spawning round's context, which is the detach-default
// ruling's whole premise. The pid lands in the record and the task log
// (the pgid line's forensics role) before the socket probe.
func spawnHandsServeDaemon(ctx context.Context, worktreePath string, env []string, grantArgs []string, key string) (int, error) {
	argv := append(append([]string{}, grantArgs...), "--", "hands", "serve")
	cmd := exec.Command("ai-jail", argv...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Dir = worktreePath
	cmd.Env = roundEnvAllowlist(env)
	logf, err := os.OpenFile(handsServeLogPath(worktreePath), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return 0, fmt.Errorf("open hands serve log: %w", err)
	}
	defer logf.Close()
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		return 0, fmt.Errorf("%w: hands serve daemon: %v", errAgentStart, err)
	}
	pid := cmd.Process.Pid
	// Reap the daemon whenever it exits — the spawning worker is the
	// parent, and an unreaped daemon is a zombie in its process table.
	go func() { _ = cmd.Wait() }()
	rec, _ := json.Marshal(handsServeRecord{PID: pid, Key: key})
	if err := os.WriteFile(handsServePidPath(worktreePath), rec, 0o600); err != nil {
		stopDaemonPid(pid, handsServeStopGrace)
		return 0, fmt.Errorf("record hands serve daemon pid: %w", err)
	}
	appendTaskLog(ctx, fmt.Sprintf("hands serve daemon started: worktree=%s pid=%d socket=%s",
		worktreePath, pid, handsServeSocketPath(worktreePath)), "")
	if err := probeHandsServeSocket(worktreePath, handsServeProbeTimeout); err != nil {
		stopDaemonPid(pid, handsServeStopGrace)
		os.Remove(handsServePidPath(worktreePath))
		return 0, fmt.Errorf("hands serve daemon (pid %d) never answered its socket: %w", pid, err)
	}
	return pid, nil
}

// stopDaemonPid stops a recorded daemon: SIGTERM for hands's own
// cooperative shutdown, a bounded wait, then SIGKILL to the whole process
// group — the group kill is what reaches the daemon's child rounds (D5),
// whose store hands repairs on the next resume.
func stopDaemonPid(pid int, grace time.Duration) {
	_ = syscall.Kill(pid, syscall.SIGTERM)
	deadline := time.Now().Add(grace)
	for time.Now().Before(deadline) && processAlive(pid) {
		time.Sleep(100 * time.Millisecond)
	}
	if processAlive(pid) {
		_ = syscall.Kill(-pid, syscall.SIGKILL)
	}
}

// StopHandsServeDaemon is the deliberate kill face (wipe and worktree
// cleanup): SIGTERM the recorded daemon pid, wait, escalate SIGKILL to the
// group. On a record miss it runs the orphan sweep — the metrics stop
// shape — so an unrecorded daemon does not survive a deliberate
// destruction. Reports whether a daemon was stopped.
func StopHandsServeDaemon(worktreePath string) (bool, error) {
	pidFile := handsServePidPath(worktreePath)
	rec, ok := readHandsServeRecord(pidFile)
	if !ok {
		// No record in the new .dh dir: reap a daemon the pre-upgrade
		// worker recorded in the legacy .daedalus-hands dir first, then
		// the pid-less orphan sweep (which also absorbs a legacy survivor
		// — its cmdline match is dir-independent).
		stopped := stopLegacyHandsServeDaemon(worktreePath)
		swept := sweepStaleHandsServeDaemon(context.Background(), worktreePath) > 0
		return stopped || swept, nil
	}
	os.Remove(pidFile)
	if !isHandsServeDaemon(rec.PID) {
		// Stale record — the pid was recycled; nothing managed to stop.
		return false, nil
	}
	stopDaemonPid(rec.PID, handsServeStopGrace)
	if processAlive(rec.PID) {
		return true, fmt.Errorf("hands serve daemon pid %d survived SIGKILL", rec.PID)
	}
	_ = os.Remove(handsServeSocketPath(worktreePath))
	return true, nil
}

// sweepStaleHandsServeDaemon absorbs pid-less hands serve daemons bound to
// this worktree — the crash-between-spawn-and-record window and worktrees
// recreated over a surviving daemon (the metrics orphan sweep's shape:
// SIGTERM, one workerStopGrace drain, then ignore-with-message; nothing
// here auto-SIGKILLs). Identification is deliberately precise: a hands
// serve argv AND this worktree's path in the command-line text — the
// spawn never emits the path as a standalone argv token (it rides inside
// the colon-joined --rw-map specs, and cmd.Dir sets cwd, which cmdline
// never shows), so the match is textual. Returns the count absorbed.
func sweepStaleHandsServeDaemon(ctx context.Context, worktreePath string) int {
	self := os.Getpid()
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0
	}
	var orphans []int
	for _, e := range entries {
		pid, perr := strconv.Atoi(e.Name())
		if perr != nil || pid == self {
			continue
		}
		data, rerr := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
		if rerr != nil {
			continue
		}
		fields := strings.Split(string(bytes.TrimRight(data, "\x00")), "\x00")
		if !isHandsServeArgv(fields) || !strings.Contains(string(data), worktreePath) {
			continue
		}
		orphans = append(orphans, pid)
	}
	absorbed := 0
	for _, pid := range orphans {
		if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
			continue
		}
		deadline := time.Now().Add(handsServeSweepGrace)
		for time.Now().Before(deadline) && processAlive(pid) {
			time.Sleep(200 * time.Millisecond)
		}
		if processAlive(pid) {
			activityLogger(ctx).Warn("hands serve daemon orphan ignored SIGTERM — still alive; kill it by hand",
				"pid", pid, "worktree", worktreePath)
			continue
		}
		absorbed++
		activityLogger(ctx).Info("absorbed hands serve daemon orphan (no pid record)",
			"pid", pid, "worktree", worktreePath)
	}
	return absorbed
}

// handsRoundID derives the caller-supplied round id a start frame pins:
// the scheduled activity's own id — stable across retries, so a retried
// round's start meets the duplicate-id reject and its attach adopts the
// running round — plus the provider leg tag that keeps a failover leg's
// round from colliding with the terminal-failed round it follows.
func handsRoundID(ctx context.Context, roundTag string) string {
	id := metricsActivityID(ctx)
	if id == "" {
		// Outside a real activity context (tests): a synthetic but
		// process-stable id keeps the handshake alive.
		id = fmt.Sprintf("hands-%d", os.Getpid())
	}
	return id + roundTag
}

// waitHandsStoreSettled polls the hands export staleness seam until the
// session exports again — the bounded wait between cancelling an evicted
// round and resuming its conversation (the store may be mid-repair; the
// resume is what heals it, and a timed-out wait proceeds to the resume
// that same way). A cancelled activity returns promptly instead of
// burning the window's tail.
func waitHandsStoreSettled(ctx context.Context, worktreePath, sessionID string) {
	deadline := time.Now().Add(handsServeStoreWait)
	for time.Now().Before(deadline) {
		if handsTranscriptExists(worktreePath, sessionID) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// stagedDialTarget renders a failed round's staged dial target (Q2→A: the
// minimal failure surface) — the post-staging provider base URL's scheme
// and host plus the model, e.g. "; dial http://maestro.local:8090 model
// qwen4" — sourced from the same round env the staging built, so the
// round-failed reason carries who was being dialed without opening any
// capture. The family resolution mirrors stageHandsProvider: any openai
// export selects the openai wire, the anthropic family serves otherwise.
// No staged URL (a public-default posture) and no model yields "" —
// nothing was staged to name — and an unparseable URL degrades to the
// model-only shape rather than guessing a host. The leading "; " is the
// join the failure wrap embeds.
func stagedDialTarget(env []string) string {
	base := envLookup(env, "OPENAI_BASE_URL")
	if base == "" {
		base = envLookup(env, "OPENAI_API_BASE")
	}
	model := envLookup(env, "OPENAI_MODEL")
	if base == "" && model == "" {
		base = envLookup(env, "ANTHROPIC_BASE_URL")
		model = envLookup(env, "ANTHROPIC_MODEL")
	}
	if base == "" && model == "" {
		return ""
	}
	out := "; dial"
	if u, err := url.Parse(base); err == nil && u.Host != "" {
		out += " " + u.Scheme + "://" + u.Host
	}
	if model != "" {
		out += " model " + model
	}
	return out
}

// runHandsServeRound is the hands branch of the jailed-round path: ensure
// the worktree daemon, stage the round's provider config (the daemon's
// child rounds read it through the rw mount at their own launch, so
// failover restaging works against a long-lived daemon), start the round
// through the socket, and ride the event frames to the terminal. No round
// process is waited on: a caller cancel or a worker stop disconnects and
// returns the detached outcome (ErrAgentDetached) while the round runs on
// under the daemon. The frames' jsonl rendering becomes the round's stdout
// — every downstream parser keeps its exact shape — and the watchdog
// classifications read the decoded events.
//
// The start frame's request body is hands's protocol.Request, not an argv
// transport (D1-D3): fresh rounds send an empty Session, resume rounds
// (evicted recovery, post-shutdown retry, a caller-level retry whose
// recorded conversation arrives via resumeSession — the argv channel
// agentResumeArgs composed is gone) send the conversation's session uuid
// or alias. The one-shot argv has no serve transport and is dropped
// here (rulings D4/D8): the `round`/`resume <id> --format json` heads are
// subcommand faces the wire has no channel for; --skip-tool-check is a
// parsed-but-never-consumed flag in hands — the CLI accepts it for the
// caller contract only, and the no-tool-call tolerance applies regardless —
// so dropping it loses nothing; the slim --sampler k=v knobs ride only
// `hands round`'s --sampler flag (never the config file, never the serve
// wire), so serve rounds run the serving provider's baked defaults. Do not
// re-add any of it to the frame — a stub speaking daedalus's own shape is
// the shipped regression this contract pin exists for; a hands-side
// sampler transport would be a separate hands-repo task. The extraArgs and
// agentArgs parameters stay in the signature for the shared jailed-round
// call face but carry nothing on this path — the session travels only in
// resumeSession and the request field.
func runHandsServeRound(ctx context.Context, env []string, role SessionRole, worktreePath, prompt string, folders []string, extraArgs []string, agentArgs []string, roundTag, resumeSession, captureEndpoint string) (jailResult, error) {
	start := time.Now()
	claimRound(ctx, worktreePath, "hands", role, "")
	if err := stageHandsProvider(env, worktreePath); err != nil {
		return jailResult{}, err
	}
	pid, err := ensureHandsServeDaemon(ctx, worktreePath, env, captureEndpoint, folders)
	if err != nil {
		return jailResult{}, err
	}
	baseRoundID := handsRoundID(ctx, roundTag)
	watcher := &handsCotWatcher{
		worktree: worktreePath,
		claim:    func(id string) { recordClaimSession(ctx, worktreePath, id) },
	}
	// Task-log round-start block: the daemon pid is the forensics face (the
	// pgid line's role for process rounds) — the round itself has no pid on
	// this worker, its id is what attach/cancel address.
	appendTaskLog(ctx, fmt.Sprintf("jailed hands round started: stage=%s worktree=%s round=%s daemon_pid=%d",
		role, worktreePath, baseRoundID, pid), "")

	var events []handsEvent
	var body strings.Builder
	session := ""
	currentID := baseRoundID
	currentSession := resumeSession
	reEnsured := false
	for attempt := 0; attempt < 4; attempt++ {
		c, err := dialHandsServe(ctx, handsServeSocketPath(worktreePath))
		if err != nil {
			// The daemon died between ensure and dial — one re-ensure,
			// then the round fails loud.
			if !reEnsured {
				reEnsured = true
				if _, eerr := ensureHandsServeDaemon(ctx, worktreePath, env, captureEndpoint, folders); eerr == nil {
					attempt--
					continue
				}
			}
			return jailResult{}, fmt.Errorf("hands serve dial: %w", err)
		}
		if err := c.send(ctx, handsServeFrame{V: 1, Op: "start", Request: &handsServeRequest{
			RoundID: currentID, Session: currentSession, Worktree: worktreePath,
			Prompt: prompt, Delivery: handsCliDelivery,
		}}); err != nil {
			c.close()
			return jailResult{}, fmt.Errorf("hands serve start %s: %w", currentID, err)
		}
		ride := rideHandsServeRound(ctx, c, role, worktreePath, watcher, &events, &body, &session, currentID)
		if ride.outcome == handsRideEvicted {
			// D4's store branch: cancel first — a still-running orphan's
			// only bound face (a finished round's cancel is a silent
			// no-op; both are intent-satisfied) — then settle the store
			// and resume the conversation, never over a live round.
			// The cancel already went out: the ride writes it on the
			// still-live connection before its own teardown fires (the
			// eviction-recovery race — a cancel written after the ride's
			// reader teardown raced the conn abort and could be lost
			// before the wire, leaving the orphan unbounded), and warns
			// there if the send failed. This close drops a connection
			// with nothing in flight.
			c.close()
			sid := session
			if sid == "" {
				if claim, ok := roundAttributionByID(ctx, worktreePath); ok && claim.SessionID != "" {
					sid = claim.SessionID
				}
			}
			if sid == "" && role != "" {
				sid, _ = recordedAgentSession(ctx, "hands", worktreePath, role)
			}
			if sid != "" {
				waitHandsStoreSettled(ctx, worktreePath, sid)
				currentSession = sid
			} else {
				// No conversation to resume (the round never reached its
				// started frame): a fresh round is the only path.
				currentSession = ""
			}
			currentID = baseRoundID + "-r"
			// The abandoned round's frames are not this round's outcome —
			// its terminal was the evicted reject, nothing observed. The
			// resumed round's stream is the whole classification input.
			events = nil
			body.Reset()
			continue
		}
		c.close()
		switch ride.outcome {
		case handsRideTerminal:
			res := jailResult{Stdout: body.String()}
			appendTaskLog(ctx, fmt.Sprintf("jailed hands round exited after %s",
				time.Since(start).Round(time.Second)), res.Stdout)
			// The watchdog classifications from the frames, the api-error
			// report from the rendered stream (the same parsers, the same
			// order, as the one-shot path).
			apiErr, apiErrKind := agentAPIError("hands", res.Stdout)
			if ride.event.Kind == "failed" {
				if stuck := handsWatchdogStuck(events); stuck != "" {
					return res, fmt.Errorf("%w: hands round died on a stuck kill: %s", ErrAgentStuck, stuck)
				}
				if noDeliver := handsWatchdogNoDeliver(events); noDeliver != "" {
					noDelErr := fmt.Errorf("%w: hands round died on a no-delivery kill: %s", ErrAgentNoDelivery, noDeliver)
					if captured := handsStrandedText(events); captured != "" &&
						!strings.Contains(captured, noDeliveryCaptureBegin) &&
						!strings.Contains(captured, noDeliveryCaptureEnd) {
						noDelErr = fmt.Errorf("%w\n%s\n%s\n%s", noDelErr,
							noDeliveryCaptureBegin, captured, noDeliveryCaptureEnd)
					}
					return res, noDelErr
				}
				if apiErr != "" {
					return res, apiReportError(apiErrKind, "hands", apiErr)
				}
				// Q2→A's minimal failure surface: the failed-event reason
				// names the staged dial target (scheme+host plus model), so
				// a 405-shaped egress death reads as "who was being dialed"
				// without opening any capture. The typed siblings above
				// (stuck, no-delivery, the api-error report) keep their wire
				// class and pinned text untouched.
				return res, fmt.Errorf("hands round %s ended on a failed event: %s%s",
					currentID, failureTail(res.Stdout), stagedDialTarget(env))
			}
			return res, nil
		case handsRideDetached:
			return jailResult{}, fmt.Errorf("%w: hands round %s detached after %s — the worker stopped while the round ran on under its worktree serve daemon; its terminal frame was left uncollected",
				ErrAgentDetached, currentID, time.Since(start).Round(time.Second))
		case handsRideLost:
			// The daemon died mid-round (a deliberate stop's group kill, a
			// crash): the round died with it — the killed face, the same
			// recovery contract as today.
			return jailResult{Stdout: body.String()}, fmt.Errorf("%w: hands serve daemon connection lost mid-round (%s): %s",
				ErrAgentKilled, currentID, ride.reason)
		case handsRideShutdown:
			// The daemon is going away: re-ensure (a fresh daemon knows no
			// rounds) and start over — resuming the recorded conversation
			// when the ride had already seen one. The lost daemon's frames
			// leave with it.
			if _, eerr := ensureHandsServeDaemon(ctx, worktreePath, env, captureEndpoint, folders); eerr != nil {
				return jailResult{}, fmt.Errorf("hands serve re-ensure after shutdown: %w", eerr)
			}
			events = nil
			body.Reset()
			if session != "" {
				currentSession = session
				currentID = baseRoundID + "-r"
			}
			continue
		default:
			return jailResult{Stdout: body.String()}, fmt.Errorf("hands serve rejected round %s: %s", currentID, ride.reason)
		}
	}
	return jailResult{Stdout: body.String()}, fmt.Errorf("hands serve round %s did not conclude after retries", baseRoundID)
}
