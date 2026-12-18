package activities

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// ---- The fake hands serve daemon -----------------------------------------
//
// hands rounds no longer run as one-shot jailed processes: they ride a
// per-worktree serve daemon over a websocket unix socket. The tests speak
// the pinned wire shapes to a fake daemon, never a hands build — the same
// posture the parsers' tests take. Two pieces:
//
//   - stubHandsServeDaemon installs a stubbed `ai-jail` whose body is the
//     test binary re-exec'd as the daemon (TestHandsServeHelperProcess):
//     it binds the worktree's socket path, logs every caller frame's raw
//     bytes to a transport log the test pins, and plays one script per
//     start ride. A start whose request body drifts from hands's pinned
//     protocol.Request shape — the shipped {round_id, args, stdin}
//     regression included — draws hands's own checkReq rejection instead
//     of a scripted ride. Running it through the real spawn path pins the
//     daemon's jail argv, the pid record, the socket probe, and reuse.
//   - startFakeServe is an in-process fake for the ride loop alone: no
//     spawn, no records — dial the socket directly and run
//     rideHandsServeRound against scripted frames.

// TestHandsServeHelperProcess is the daemon body the stubbed ai-jail
// execs. It is a helper process, never a test the suite runs for its own
// assertions: without the activation env the stub sets, it skips.
func TestHandsServeHelperProcess(t *testing.T) {
	if os.Getenv(daemonHelperEnv) == "" {
		t.Skip("hands serve daemon helper process")
	}
	runHandsServeHelper(t)
}

// TestHandsServeDummyProcess is the dummy body the process-liveness tests
// re-exec: a live child whose /proc cmdline the test controls, blocking
// until signaled. It is a helper process, never a test the suite runs for
// its own assertions: without the activation env the spawner sets, it
// skips.
func TestHandsServeDummyProcess(t *testing.T) {
	if os.Getenv(dummyProcEnv) == "" {
		t.Skip("hands serve dummy process body")
	}
	select {}
}

// dummyProcEnv activates the re-exec'd dummy body.
const dummyProcEnv = "DAEDALUS_TEST_HANDS_DUMMY"

// daemonHelperEnv activates the re-exec'd daemon helper. The stub script
// sets it explicitly at exec time: the round-env allow-list gate strips it
// from the spawn env, exactly like stubBin's STUB_LOG.
const daemonHelperEnv = "DAEDALUS_TEST_HANDS_SERVE"

// daemonScriptEnv / daemonTransportEnv carry the script file and the
// transport log into the helper, set alongside the activation env.
const (
	daemonScriptEnv    = "DAEDALUS_TEST_HANDS_SERVE_SCRIPT"
	daemonTransportEnv = "DAEDALUS_TEST_HANDS_SERVE_LOG"
)

// handsServeStep is one scripted daemon move. Exactly one field drives:
// Event emits {"op":"event","event":<raw>} verbatim — the tests author the
// raw event bytes, so the wire shapes stay pinned by the scripts, never by
// the helper's own typing; Close drops the connection without a close
// handshake (the death face); Hang blocks forever (a ride that never ends
// — the detach face); SleepMS parks before the next step.
type handsServeStep struct {
	Event   json.RawMessage `json:"event,omitempty"`
	Close   bool            `json:"close,omitempty"`
	Hang    bool            `json:"hang,omitempty"`
	SleepMS int             `json:"sleep_ms,omitempty"`
}

// handsServeRound is one scripted ride: the steps to play for a start
// whose round id carries the entry's leg tag. The tags matter because one
// test can ride more than one daemon process: a failover leg whose egress
// grants differ recycles the worktree daemon, and the recycled spawn
// plays its own entry, not the next one.
type handsServeRound struct {
	Tag   string           `json:"tag,omitempty"`
	Steps []handsServeStep `json:"steps,omitempty"`
}

// handsServeScript is one daemon-stub playbook: every process spawned
// from it starts with the entries unconsumed, and each start consumes
// the first unclaimed entry its round id's longest matching tag names.
type handsServeScript struct {
	Rounds []handsServeRound `json:"rounds"`
}

// handsServeScriptOf composes a playbook.
func handsServeScriptOf(rounds ...handsServeRound) handsServeScript {
	return handsServeScript{Rounds: rounds}
}

// round composes an untagged entry — the next ride in order plays it.
func round(steps ...handsServeStep) handsServeRound {
	return handsServeRound{Steps: steps}
}

// roundTagged composes one leg-tagged entry: it plays for a start whose
// round id carries the tag ("−fb" failover leg, "−r" evicted-recovery
// retry), preferred over untagged entries by the longest-suffix match.
func roundTagged(tag string, steps ...handsServeStep) handsServeRound {
	return handsServeRound{Tag: tag, Steps: steps}
}

// pickServeRound selects the entry a start rides: the unconsumed entry
// whose tag is the longest suffix of the round id, earliest first.
func pickServeRound(rounds []handsServeRound, consumed []bool, roundID string) int {
	best := -1
	bestLen := -1
	for i, r := range rounds {
		if consumed[i] || !strings.HasSuffix(roundID, r.Tag) || len(r.Tag) <= bestLen {
			continue
		}
		best = i
		bestLen = len(r.Tag)
	}
	return best
}

// stubHandsServeDaemon installs the stubbed ai-jail that serves as the
// worktree's hands serve daemon and returns the transport log path. The
// preamble is stubBin's (the jail argv lands in the invocation log the way
// the one-shot rounds' argv did); the body execs the test binary in daemon
// mode with the jail's own argv trailing — "-- hands serve" stays the
// cmdline tail the pid checks identify. The activation env travels in the
// exec line itself, immune to the spawn's round-env allow-list.
func stubHandsServeDaemon(t *testing.T, script handsServeScript) string {
	t.Helper()
	scriptPath := filepath.Join(t.TempDir(), "script.json")
	data, err := json.Marshal(script)
	if err != nil {
		t.Fatalf("marshal daemon script: %v", err)
	}
	if err := os.WriteFile(scriptPath, data, 0o600); err != nil {
		t.Fatalf("write daemon script: %v", err)
	}
	transport := filepath.Join(t.TempDir(), "transport.jsonl")
	bin, err := os.Executable()
	if err != nil {
		t.Fatalf("resolve test binary: %v", err)
	}
	body := fmt.Sprintf("%s=1 %s=%s %s=%s exec %s -test.run '^TestHandsServeHelperProcess$' -- \"$@\"",
		daemonHelperEnv,
		daemonScriptEnv, strconv.Quote(scriptPath),
		daemonTransportEnv, strconv.Quote(transport),
		strconv.Quote(bin))
	stubBin(t, "ai-jail", body)
	return transport
}

// runHandsServeHelper is the daemon body: bind the socket path derived
// from the cwd (the spawn sets cmd.Dir to the worktree), log every caller
// frame's raw bytes, play the script of the n-th start, and reject any
// start whose request body is not hands's pinned protocol.Request shape.
func runHandsServeHelper(t *testing.T) {
	data, err := os.ReadFile(os.Getenv(daemonScriptEnv))
	if err != nil {
		t.Fatalf("read daemon script: %v", err)
	}
	var script handsServeScript
	if err := json.Unmarshal(data, &script); err != nil {
		t.Fatalf("decode daemon script: %v", err)
	}
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("daemon cwd: %v", err)
	}
	socket := handsServeSocketPath(wd)
	if err := os.MkdirAll(filepath.Dir(socket), 0o700); err != nil {
		t.Fatalf("daemon state dir: %v", err)
	}
	// A dead predecessor's socket file must not block the bind — the same
	// posture a real daemon's boot takes.
	_ = os.Remove(socket)
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("bind daemon socket %s: %v", socket, err)
	}

	var mu sync.Mutex
	consumed := make([]bool, len(script.Rounds))
	logf := func(raw []byte) {
		mu.Lock()
		defer mu.Unlock()
		file, err := os.OpenFile(os.Getenv(daemonTransportEnv), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			return
		}
		defer file.Close()
		_, _ = file.Write(append(raw, '\n'))
	}

	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		ctx := r.Context()
		for {
			_, data, err := conn.Read(ctx)
			if err != nil {
				return
			}
			logf(data)
			var f handsServeFrame
			if err := json.Unmarshal(data, &f); err != nil {
				continue
			}
			if f.Op == "start" {
				// The shape gate (the contract pin's live face): hands
				// decodes the request as protocol.Request and checkReq
				// rejects an unpopulated worktree before any round
				// exists — the shipped {round_id, args, stdin} regression
				// decodes to exactly that face. The stub replays hands's
				// message instead of riding a script written for the
				// wrong wire, so a client regression fails here loudly.
				if !pinnedStartShape(data) {
					playServeSteps(conn, ctx, []handsServeStep{serveReject("loop: request.worktree is required").step()})
					continue
				}
				roundID := ""
				if f.Request != nil {
					roundID = f.Request.RoundID
				}
				mu.Lock()
				n := pickServeRound(script.Rounds, consumed, roundID)
				if n >= 0 {
					consumed[n] = true
				}
				mu.Unlock()
				if n >= 0 {
					playServeSteps(conn, ctx, script.Rounds[n].Steps)
				}
			}
		}
	})}
	if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
		t.Logf("hands serve helper exited: %v", err)
	}
	// The daemon only ever ends by its owner's signal; reaching here
	// uninvited is a harness failure shape, not a scripted one.
	os.Exit(0)
}

// playServeSteps plays one round's script on an accepted daemon-side
// connection, shared by both fakes.
func playServeSteps(conn *websocket.Conn, ctx context.Context, steps []handsServeStep) {
	for _, st := range steps {
		switch {
		case st.Event != nil:
			env, _ := json.Marshal(handsServeEnvelope{Op: "event"})
			var m map[string]json.RawMessage
			if err := json.Unmarshal(env, &m); err != nil {
				return
			}
			m["event"] = st.Event
			out, _ := json.Marshal(m)
			_ = conn.Write(ctx, websocket.MessageText, out)
		case st.Close:
			conn.CloseNow()
			return
		case st.Hang:
			select {}
		case st.SleepMS > 0:
			time.Sleep(time.Duration(st.SleepMS) * time.Millisecond)
		}
	}
}

// pinnedStartShape reports whether one raw caller frame's request body is
// hands's protocol.Request decode shape: every key it carries is one of
// the daemon's seven decoded fields, and `worktree` — the field hands's
// checkReq rejects an empty value of — is populated. The shipped
// regression (a start body of {round_id, args, stdin}) fails on both
// counts: `args` and `stdin` name no decoded field, and no worktree ever
// arrives.
func pinnedStartShape(rawFrame []byte) bool {
	var frame struct {
		Request map[string]json.RawMessage `json:"request"`
	}
	if err := json.Unmarshal(rawFrame, &frame); err != nil || frame.Request == nil {
		return false
	}
	for k := range frame.Request {
		switch k {
		case "round_id", "session", "worktree", "prompt", "system", "delivery", "budget":
		default:
			return false
		}
	}
	var worktree string
	if raw, ok := frame.Request["worktree"]; ok {
		if err := json.Unmarshal(raw, &worktree); err != nil || worktree == "" {
			return false
		}
	}
	return worktree != ""
}

// ---- event builders --------------------------------------------------------

// serveEvent is the raw event json a script step emits: one line of
// hands's own protocol, authored by the test.
type serveEvent string

func (e serveEvent) step() handsServeStep {
	return handsServeStep{Event: json.RawMessage(e)}
}

func serveStarted(seq int, session string) serveEvent {
	return serveEvent(fmt.Sprintf(`{"round_id":"r-1","seq":%d,"kind":"started","payload":{"session":%q}}`, seq, session))
}

func serveText(seq int, text string) serveEvent {
	return serveEvent(fmt.Sprintf(`{"round_id":"r-1","seq":%d,"kind":"text","payload":{"text":%q}}`, seq, text))
}

func serveUsage(seq int) serveEvent {
	return serveUsageFigures(seq, 10, 2, 0.01)
}

func serveUsageFigures(seq int, in, out int64, cost float64) serveEvent {
	return serveEvent(fmt.Sprintf(`{"round_id":"r-1","seq":%d,"kind":"usage","payload":{"input_tokens":%d,"output_tokens":%d,"cost_dollars":%v}}`, seq, in, out, cost))
}

func serveDelivered(seq int, summary string) serveEvent {
	return serveEvent(fmt.Sprintf(`{"round_id":"r-1","seq":%d,"kind":"delivered","payload":{"payload":{"summary":%q,"files_changed":["a.go"]}}}`, seq, summary))
}

func serveFailed(seq int, class, reason string) serveEvent {
	return serveEvent(fmt.Sprintf(`{"round_id":"r-1","seq":%d,"kind":"failed","payload":{"class":%q,"reason":%q}}`, seq, class, reason))
}

// serveReject builds the connection-local reject face: seq -1, class
// terminal, the daemon's message in the reason.
func serveReject(reason string) serveEvent {
	return serveEvent(fmt.Sprintf(`{"round_id":"","seq":-1,"kind":"failed","payload":{"class":"terminal","reason":%q}}`, reason))
}

// ---- transport log ---------------------------------------------------------

// readServeTransport parses the daemon's transport log: every caller
// frame's raw wire bytes, in order, decoded into the typed frame — the
// raw bytes are what the contract pin asserts key sets against, the typed
// decode pins handsServeFrame's shape (an omitted after_seq stays omitted
// — the nil pointer, -1 stays -1).
func readServeTransport(t *testing.T, log string) []handsServeFrame {
	t.Helper()
	data, err := os.ReadFile(log)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		t.Fatalf("read transport log %s: %v", log, err)
	}
	var frames []handsServeFrame
	for line := range strings.SplitSeq(string(data), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var f handsServeFrame
		if err := json.Unmarshal([]byte(line), &f); err != nil {
			t.Fatalf("decode transport frame %q: %v", line, err)
		}
		frames = append(frames, f)
	}
	return frames
}

// serveTransportRawLines parses the daemon's transport log into the raw
// wire lines — the exact bytes the client put on the socket, untyped, so
// the contract pin can assert key sets the typed decode would silently
// drop.
func serveTransportRawLines(t *testing.T, log string) []json.RawMessage {
	t.Helper()
	data, err := os.ReadFile(log)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		t.Fatalf("read transport log %s: %v", log, err)
	}
	var lines []json.RawMessage
	for line := range strings.SplitSeq(string(data), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		lines = append(lines, json.RawMessage(line))
	}
	return lines
}

// assertNoArgvTransport holds every start frame in a transport log to the
// serve wire's argv absence: the request body has no channel an argv
// transport can resurface in — `args` (the invented shape that never
// spoke a real daemon), `sampler` (ruling D8's dropped knobs) — so the
// dropped knobs stay visibly off the frames.
func assertNoArgvTransport(t *testing.T, log string) {
	t.Helper()
	sawStart := false
	for _, line := range serveTransportRawLines(t, log) {
		var frame struct {
			Op      string                     `json:"op"`
			Request map[string]json.RawMessage `json:"request"`
		}
		if err := json.Unmarshal(line, &frame); err != nil {
			t.Fatalf("decode transport line %s: %v", line, err)
		}
		if frame.Op != "start" {
			continue
		}
		sawStart = true
		for _, drifted := range []string{"args", "sampler"} {
			if _, ok := frame.Request[drifted]; ok {
				t.Errorf("start request carries %q — the serve wire has no argv transport", drifted)
			}
		}
	}
	if !sawStart {
		t.Fatal("transport log holds no start frame")
	}
}

// waitForTransportFrames polls the transport log until it holds n frames —
// the deterministic barrier for a cancel that must land mid-ride (after
// the handshake is on the daemon's side, while the ride waits in select).
func waitForTransportFrames(t *testing.T, log string, n int) []handsServeFrame {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if frames := readServeTransport(t, log); len(frames) >= n {
			return frames
		}
		if time.Now().After(deadline) {
			t.Fatalf("transport log %s never reached %d frames", log, n)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// ---- the in-process ride fake ----------------------------------------------

// fakeServeDaemon serves the pinned wire shapes in-process for the ride
// loop's tests: no spawn, no pid record — the test dials the socket and
// rides scripted frames. started closes the first time a ride's start
// frame lands on the daemon side, so a test can cancel while the ride
// waits in select.
type fakeServeDaemon struct {
	socket   string
	started  chan struct{}
	once     sync.Once
	mu       sync.Mutex
	consumed []bool
	script   []handsServeRound
}

func startFakeServe(t *testing.T, script ...[]handsServeStep) *fakeServeDaemon {
	t.Helper()
	socket := filepath.Join(t.TempDir(), "hands.sock")
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("bind fake daemon socket: %v", err)
	}
	var rounds []handsServeRound
	for _, steps := range script {
		rounds = append(rounds, handsServeRound{Steps: steps})
	}
	d := &fakeServeDaemon{socket: socket, started: make(chan struct{}), script: rounds, consumed: make([]bool, len(rounds))}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		ctx := r.Context()
		for {
			_, data, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var f handsServeFrame
			if err := json.Unmarshal(data, &f); err != nil {
				continue
			}
			if f.Op == "start" {
				d.once.Do(func() { close(d.started) })
				roundID := ""
				if f.Request != nil {
					roundID = f.Request.RoundID
				}
				d.mu.Lock()
				n := pickServeRound(d.script, d.consumed, roundID)
				if n >= 0 {
					d.consumed[n] = true
				}
				d.mu.Unlock()
				if n >= 0 {
					playServeSteps(conn, ctx, d.script[n].Steps)
				}
			}
		}
	})}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { srv.Close() })
	return d
}

// ---- dummy process helper --------------------------------------------------

// shortGitRepo is gitRepo rooted at a deliberately short temp path: the
// daemon's socket nests four dirs deep under the worktree
// (<wt>/.dh/.config/hands/hands.sock), and a unix socket path
// dies past the 108-byte sun_path limit — t.TempDir() under a subtest's
// long name sails right past it, while the production worktree paths
// (/home/.../worktrees/<queue>/<issue>) stay far under. The scratch dir
// name is handsScratchDir's ".dh" — three characters on purpose, the
// socket-length pin below fixes that budget.
func shortGitRepo(t *testing.T) string {
	t.Helper()
	base, err := os.MkdirTemp("", "hs")
	if err != nil {
		t.Fatalf("mkdir short base: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(base) })
	if out, err := exec.Command("git", "-C", base, "init", "-q").CombinedOutput(); err != nil {
		t.Fatalf("git init: %v: %s", err, out)
	}
	return base
}

// dummyProc is a live child whose /proc cmdline the tests control: the
// test binary re-exec'd with the tokens appended after the go-test flags —
// "hands serve" for a daemon-shaped cmdline, the worktree path for a
// sweep-shaped one. Every kill/stop/sweep face needs a real, killable,
// identifiable process; there is no honest way to fake /proc in-process.
type dummyProc struct {
	pid    int
	done   chan struct{}
	killed bool
}

func (d *dummyProc) cmdline() []string {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", d.pid))
	if err != nil {
		return nil
	}
	return strings.Split(string(bytes.TrimRight(data, "\x00")), "\x00")
}

func (d *dummyProc) kill(t *testing.T) {
	t.Helper()
	if d.killed {
		return
	}
	d.killed = true
	_ = syscall.Kill(d.pid, syscall.SIGKILL)
	select {
	case <-d.done:
	case <-time.After(5 * time.Second):
		t.Fatalf("dummy pid %d ignored SIGKILL", d.pid)
	}
}

// startDummyProcess starts the re-exec'd dummy and arms its cleanup.
func startDummyProcess(t *testing.T, args ...string) *dummyProc {
	t.Helper()
	bin, err := os.Executable()
	if err != nil {
		t.Fatalf("resolve test binary: %v", err)
	}
	argv := append([]string{"-test.run", "^TestHandsServeDummyProcess$"}, args...)
	cmd := exec.Command(bin, argv...)
	cmd.Env = append(os.Environ(), dummyProcEnv+"=1")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start dummy process: %v", err)
	}
	d := &dummyProc{pid: cmd.Process.Pid, done: make(chan struct{})}
	go func() { _ = cmd.Wait(); close(d.done) }()
	// The child must be up and /proc-visible before the test asserts on it.
	for i := 0; i < 100; i++ {
		if data, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", d.pid)); err == nil && len(data) > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Cleanup(func() { d.kill(t) })
	return d
}

// ---- pure-function pins ----------------------------------------------------

// TestHandsServeRejectClass pins the reject classification: the shape gate
// (seq -1, kind failed, class terminal) decides reject-hood, and the
// reason fragments decide the class — "duplicate" (and hands's real
// duplicate face "already used") is the adoption primitive, "no such
// round"/"no longer kept" with an evict/recover/store/re-drive fragment
// names the store recovery path, a bare "no such round" or "no longer
// kept" stays the unknown bucket, "shut" is the shutdown retry,
// "attached" the second-attach refusal — and an unrecognized reason stays
// a reject that fails the round loudly with the reason carried, never a
// silent anything.
func TestHandsServeRejectClass(t *testing.T) {
	cases := []struct {
		name  string
		event string
		want  string
		ok    bool
	}{
		{"duplicate adopt", `{"seq":-1,"kind":"failed","payload":{"class":"terminal","reason":"duplicate round id: already running"}}`, "duplicate", true},
		{"duplicate via already used", `{"seq":-1,"kind":"failed","payload":{"class":"terminal","reason":"serve: round_id already used: hands-42"}}`, "duplicate", true},
		{"evicted via evict", `{"seq":-1,"kind":"failed","payload":{"class":"terminal","reason":"no such round: evicted from the replay buffer"}}`, "evicted", true},
		{"evicted via recover", `{"seq":-1,"kind":"failed","payload":{"class":"terminal","reason":"no such round to recover"}}`, "evicted", true},
		{"evicted via store", `{"seq":-1,"kind":"failed","payload":{"class":"terminal","reason":"no such round in store"}}`, "evicted", true},
		{"evicted via re-drive", `{"seq":-1,"kind":"failed","payload":{"class":"terminal","reason":"serve: buffer is no longer kept — re-drive through its session UUID"}}`, "evicted", true},
		{"bare no-such-round stays unknown", `{"seq":-1,"kind":"failed","payload":{"class":"terminal","reason":"no such round"}}`, "unknown", true},
		{"bare no-longer-kept stays unknown", `{"seq":-1,"kind":"failed","payload":{"class":"terminal","reason":"round buffer no longer kept"}}`, "unknown", true},
		{"shutdown", `{"seq":-1,"kind":"failed","payload":{"class":"terminal","reason":"shutting down"}}`, "shutdown", true},
		{"second attach refused", `{"seq":-1,"kind":"failed","payload":{"class":"terminal","reason":"round already attached"}}`, "attached", true},
		{"unrecognized reason still a reject", `{"seq":-1,"kind":"failed","payload":{"class":"terminal","reason":"something entirely unexpected"}}`, "reject", true},
		{"wrong seq is not a reject", `{"seq":3,"kind":"failed","payload":{"class":"terminal","reason":"duplicate"}}`, "", false},
		{"wrong kind is not a reject", `{"seq":-1,"kind":"delivered","payload":{"class":"terminal","reason":"duplicate"}}`, "", false},
		{"wrong class is not a reject", `{"seq":-1,"kind":"failed","payload":{"class":"stuck","reason":"duplicate"}}`, "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var ev handsEvent
			if err := json.Unmarshal([]byte(c.event), &ev); err != nil {
				t.Fatalf("decode: %v", err)
			}
			got, ok := handsServeRejectClass(ev)
			if got != c.want || ok != c.ok {
				t.Errorf("handsServeRejectClass(%s) = (%q, %v), want (%q, %v)", c.event, got, ok, c.want, c.ok)
			}
		})
	}
}

// TestHandsEventsFromStream pins the stream decoder: one json event per
// line — the `hands round --format json` shape the serve socket replays —
// decoded in order, undecodable lines skipped (the parsers' standing
// tolerance), an empty stream empty.
func TestHandsEventsFromStream(t *testing.T) {
	stream := strings.Join([]string{
		`{"round_id":"r-1","seq":0,"kind":"started","payload":{"session":"s-1"}}`,
		"not json at all",
		`{"round_id":"r-1","seq":1,"kind":"text","payload":{"text":"prose"}}`,
		`{"seq":2,"kind":"failed","payload":{"class":"stuck","reason":"silent"}}`,
	}, "\n") + "\n"
	events := handsEventsFromStream(stream)
	if len(events) != 3 {
		t.Fatalf("handsEventsFromStream decoded %d events, want 3 (the junk line skipped)", len(events))
	}
	if events[0].Payload.Session != "s-1" || events[1].Payload.Text != "prose" || events[2].Payload.Class != "stuck" {
		t.Errorf("decoded events drifted: %+v", events)
	}
	if got := handsEventsFromStream(""); got != nil {
		t.Errorf("handsEventsFromStream(\"\") = %v, want nil", got)
	}
}

// TestIsHandsServeArgv pins the daemon identification: consecutive
// "hands", "serve" tokens anywhere in the argv — flag position irrelevant,
// the jailed daemon's argv ends in "-- hands serve" whether ai-jail execs
// the daemon or holds it as a child — and near misses (the round argv, a
// flag between the words, the words apart or reversed) never match.
func TestIsHandsServeArgv(t *testing.T) {
	cases := []struct {
		args []string
		want bool
	}{
		{[]string{"ai-jail", "--worktree", "--", "hands", "serve"}, true},
		{[]string{"hands", "serve"}, true},
		{[]string{"--rw-map", "/w/.dh/.config/hands:/home/x/.config/hands", "--", "hands", "serve"}, true},
		{[]string{"hands", "--verbose", "serve"}, false},
		{[]string{"serve", "hands"}, false},
		{[]string{"hands"}, false},
		{[]string{"hands", "round", "--format", "json"}, false},
		{nil, false},
	}
	for _, c := range cases {
		if got := isHandsServeArgv(c.args); got != c.want {
			t.Errorf("isHandsServeArgv(%v) = %v, want %v", c.args, got, c.want)
		}
	}
}

// TestIsHandsServeDaemon pins the pid-reuse guard: only a live process
// whose cmdline is a hands serve command line counts — the test's own pid
// never does, a dead or nonexistent pid never does, and a live process
// without the argv never does. The live faces ride a re-exec'd dummy whose
// cmdline carries "hands serve" — the only honest way to hold a matching
// /proc entry in a unit test.
func TestIsHandsServeDaemon(t *testing.T) {
	if isHandsServeDaemon(0) || isHandsServeDaemon(-3) {
		t.Error("nonpositive pids must never read as a daemon")
	}
	if isHandsServeDaemon(os.Getpid()) {
		t.Error("the test process itself must never read as a daemon")
	}
	if isHandsServeDaemon(999999999) {
		t.Error("a pid with no /proc entry must never read as a daemon")
	}
	dummy := startDummyProcess(t, "hands", "serve")
	if !isHandsServeDaemon(dummy.pid) {
		t.Errorf("dummy daemon pid %d (cmdline %v) must read as a hands serve daemon", dummy.pid, dummy.cmdline())
	}
	sleeper := startDummyProcess(t, "sleep", "300")
	if isHandsServeDaemon(sleeper.pid) {
		t.Errorf("sleeper pid %d (cmdline %v) must not read as a hands serve daemon", sleeper.pid, sleeper.cmdline())
	}
}

// TestProcessAlive pins the liveness poll: the test process and a live
// child are alive; a reaped dead child is not; nonpositive pids never are.
func TestProcessAlive(t *testing.T) {
	if !processAlive(os.Getpid()) {
		t.Error("the test process must read alive")
	}
	dummy := startDummyProcess(t, "hands", "serve")
	if !processAlive(dummy.pid) {
		t.Errorf("live dummy pid %d must read alive", dummy.pid)
	}
	dummy.kill(t)
	if processAlive(dummy.pid) {
		t.Errorf("reaped dummy pid %d must read dead", dummy.pid)
	}
	if processAlive(-1) || processAlive(0) {
		t.Error("nonpositive pids must read dead")
	}
}

// TestHandsRoundID pins the caller-supplied round id: the process-stable
// synthetic "hands-<pid>" outside a real activity context (the unit
// tests' shape), with the provider leg tag appended verbatim — the tag
// that keeps a failover leg's round from colliding with the
// terminal-failed round it follows.
func TestHandsRoundID(t *testing.T) {
	id := handsRoundID(context.Background(), "")
	if id != fmt.Sprintf("hands-%d", os.Getpid()) {
		t.Errorf("handsRoundID() = %q, want the synthetic process-stable id hands-%d", id, os.Getpid())
	}
	if got := handsRoundID(context.Background(), "-fb"); got != id+"-fb" {
		t.Errorf("handsRoundID(-fb) = %q, want %q (base plus the leg tag)", got, id+"-fb")
	}
}

// TestReadHandsServeRecord pins the pid record's gate: a missing file, a
// corrupt file, and a nonpositive pid are all no record at all — only a
// decoded record with a real pid counts, because every record-driven
// signal decision stands on it.
func TestReadHandsServeRecord(t *testing.T) {
	file := filepath.Join(t.TempDir(), "serve.pid")
	if _, ok := readHandsServeRecord(file); ok {
		t.Error("a missing record file must read as no record")
	}
	if err := os.WriteFile(file, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, ok := readHandsServeRecord(file); ok {
		t.Error("a corrupt record file must read as no record")
	}
	if err := os.WriteFile(file, []byte(`{"pid":0,"key":"k"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, ok := readHandsServeRecord(file); ok {
		t.Error("a nonpositive pid must read as no record")
	}
	if err := os.WriteFile(file, []byte(`{"pid":4321,"key":"abc"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	rec, ok := readHandsServeRecord(file)
	if !ok || rec.PID != 4321 || rec.Key != "abc" {
		t.Errorf("readHandsServeRecord = (%+v, %v), want the planted record", rec, ok)
	}
}

// ---- StopHandsServeDaemon --------------------------------------------------

// TestStopHandsServeDaemon pins the deliberate kill face by its outcomes:
// a record miss (nothing to stop, the sweep finds no orphan) and a stale
// record (the pid was recycled — nothing managed to stop, nothing is
// signalled) both report stopped=false and clear the record; a live
// recorded daemon is SIGTERMed to death, its record and socket file going
// with it, and the stop is reported.
func TestStopHandsServeDaemon(t *testing.T) {
	plantRecord := func(t *testing.T, wt, content string) string {
		t.Helper()
		pidFile := handsServePidPath(wt)
		if err := os.MkdirAll(filepath.Dir(pidFile), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(pidFile, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return pidFile
	}

	t.Run("record miss sweeps and reports nothing", func(t *testing.T) {
		wt := t.TempDir()
		stopped, err := StopHandsServeDaemon(wt)
		if err != nil || stopped {
			t.Errorf("StopHandsServeDaemon(no record) = (%v, %v), want (false, nil)", stopped, err)
		}
	})

	t.Run("stale record stops nothing and clears itself", func(t *testing.T) {
		wt := t.TempDir()
		pidFile := plantRecord(t, wt, `{"pid":999999999,"key":"k"}`)
		stopped, err := StopHandsServeDaemon(wt)
		if err != nil || stopped {
			t.Errorf("StopHandsServeDaemon(stale record) = (%v, %v), want (false, nil)", stopped, err)
		}
		if _, err := os.Stat(pidFile); !os.IsNotExist(err) {
			t.Errorf("stale record survived the stop (stat err = %v), want it removed", err)
		}
	})

	t.Run("corrupt record falls to the sweep path", func(t *testing.T) {
		wt := t.TempDir()
		plantRecord(t, wt, "garbage")
		stopped, err := StopHandsServeDaemon(wt)
		if err != nil || stopped {
			t.Errorf("StopHandsServeDaemon(corrupt record) = (%v, %v), want (false, nil)", stopped, err)
		}
	})

	t.Run("live recorded daemon dies with its record and socket", func(t *testing.T) {
		wt := t.TempDir()
		dummy := startDummyProcess(t, "hands", "serve")
		pidFile := plantRecord(t, wt, fmt.Sprintf(`{"pid":%d,"key":"k"}`, dummy.pid))
		socket := handsServeSocketPath(wt)
		if err := os.MkdirAll(filepath.Dir(socket), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(socket, []byte(""), 0o600); err != nil {
			t.Fatal(err)
		}

		stopped, err := StopHandsServeDaemon(wt)
		if err != nil || !stopped {
			t.Errorf("StopHandsServeDaemon(live daemon) = (%v, %v), want (true, nil)", stopped, err)
		}
		select {
		case <-dummy.done:
		case <-time.After(5 * time.Second):
			t.Fatalf("recorded daemon pid %d survived the stop", dummy.pid)
		}
		if _, err := os.Stat(pidFile); !os.IsNotExist(err) {
			t.Errorf("pid record survived the stop (stat err = %v)", err)
		}
		if _, err := os.Stat(socket); !os.IsNotExist(err) {
			t.Errorf("socket file survived the stop (stat err = %v)", err)
		}
	})
}

// TestStopHandsServeDaemonSweepsOrphan pins the record-miss sweep's
// identification: a live pid-less daemon bound to this worktree — a hands
// serve argv AND the worktree path in the command line — is absorbed
// (SIGTERM to death) and reported; another worktree's daemon and any
// process merely carrying the path are left alone.
func TestStopHandsServeDaemonSweepsOrphan(t *testing.T) {
	wt := t.TempDir()

	t.Run("absorbs this worktree's orphan", func(t *testing.T) {
		dummy := startDummyProcess(t, "hands", "serve", wt)
		stopped, err := StopHandsServeDaemon(wt)
		if err != nil || !stopped {
			t.Errorf("StopHandsServeDaemon(orphan) = (%v, %v), want (true, nil)", stopped, err)
		}
		select {
		case <-dummy.done:
		case <-time.After(5 * time.Second):
			t.Fatalf("orphan daemon pid %d survived the sweep", dummy.pid)
		}
	})

	t.Run("leaves another worktree's daemon alone", func(t *testing.T) {
		dummy := startDummyProcess(t, "hands", "serve", t.TempDir())
		stopped, err := StopHandsServeDaemon(wt)
		if err != nil || stopped {
			t.Errorf("StopHandsServeDaemon(other tree's daemon) = (%v, %v), want (false, nil)", stopped, err)
		}
		select {
		case <-dummy.done:
			t.Error("another worktree's daemon was killed by this worktree's sweep")
		case <-time.After(300 * time.Millisecond):
		}
	})

	t.Run("leaves a non-daemon carrying the path alone", func(t *testing.T) {
		dummy := startDummyProcess(t, "editor", wt)
		stopped, err := StopHandsServeDaemon(wt)
		if err != nil || stopped {
			t.Errorf("StopHandsServeDaemon(non-daemon) = (%v, %v), want (false, nil)", stopped, err)
		}
		select {
		case <-dummy.done:
			t.Error("a process that is no hands serve daemon was killed by the sweep")
		case <-time.After(300 * time.Millisecond):
		}
	})
}

// ---- ensureHandsServeDaemon ------------------------------------------------

// TestEnsureHandsServeDaemon pins the record-driven reuse/recycle
// decisions: a live, socket-answering daemon with a matching grant key is
// reused untouched; one whose recorded key drifted from the grants the
// rounds now need is recycled (stopped, respawned fresh); a spawn whose
// jailer cannot start fails the ensure loudly. The daemons here are the
// stubbed ai-jail helper through the real spawn path.
func TestEnsureHandsServeDaemon(t *testing.T) {
	handsNoDeliveryRoundEnv(t)
	env := append([]string{}, os.Environ()...)

	t.Run("reuses a live key-matching daemon", func(t *testing.T) {
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })
		stubHandsServeDaemon(t, handsServeScriptOf())
		pid1, err := ensureHandsServeDaemon(context.Background(), wt, env, "", nil)
		if err != nil {
			t.Fatalf("ensure: %v", err)
		}
		pid2, err := ensureHandsServeDaemon(context.Background(), wt, env, "", nil)
		if err != nil {
			t.Fatalf("second ensure: %v", err)
		}
		if pid1 != pid2 {
			t.Errorf("second ensure returned pid %d, want the recorded daemon %d reused", pid2, pid1)
		}
		if !processAlive(pid1) {
			t.Errorf("reused daemon pid %d died", pid1)
		}
	})

	t.Run("recycles a grant-drifted daemon", func(t *testing.T) {
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })
		stubHandsServeDaemon(t, handsServeScriptOf(round(), round()))
		pid1, err := ensureHandsServeDaemon(context.Background(), wt, env, "", nil)
		if err != nil {
			t.Fatalf("ensure: %v", err)
		}
		// Forge the drift: the running daemon's record no longer matches
		// what the grants derive (an endpoint rotation's face).
		pidFile := handsServePidPath(wt)
		if err := os.WriteFile(pidFile, []byte(fmt.Sprintf(`{"pid":%d,"key":"rotated"}`, pid1)), 0o600); err != nil {
			t.Fatal(err)
		}
		pid2, err := ensureHandsServeDaemon(context.Background(), wt, env, "", nil)
		if err != nil {
			t.Fatalf("ensure after drift: %v", err)
		}
		if pid2 == pid1 {
			t.Errorf("drifted daemon pid %d was reused, want a fresh spawn", pid2)
		}
		if processAlive(pid1) {
			t.Errorf("drifted daemon pid %d survived the recycle", pid1)
		}
		rec, ok := readHandsServeRecord(pidFile)
		if !ok || rec.PID != pid2 {
			t.Errorf("record after recycle = (%+v, %v), want the fresh daemon's", rec, ok)
		}
	})

	t.Run("fails loud when the jailer cannot start", func(t *testing.T) {
		wt := shortGitRepo(t)
		t.Setenv("PATH", t.TempDir())
		_, err := ensureHandsServeDaemon(context.Background(), wt, env, "", nil)
		if !errors.Is(err, errAgentStart) {
			t.Fatalf("ensure without ai-jail = %v, want the errAgentStart wrap", err)
		}
	})
}

// ---- rideHandsServeRound ---------------------------------------------------

// rideScript drives one ride against the in-process fake: dial, send the
// pinned start frame (hands's protocol.Request shape — the client sends
// no attach beside it), and run rideHandsServeRound to its outcome.
// Returns the outcome beside everything it folds: the events, the body,
// the recorded session, the watcher's claims, and the watcher's worktree
// (where its mirrors land).
func rideScript(t *testing.T, roundID string, script []handsServeStep) (
	handsServeRideResult, []handsEvent, *strings.Builder, string, []string, string,
) {
	t.Helper()
	d := startFakeServe(t, script)
	c, err := dialHandsServe(context.Background(), d.socket)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(c.close)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	watcherTree := t.TempDir()
	if err := c.send(ctx, handsServeFrame{V: 1, Op: "start", Request: &handsServeRequest{
		RoundID: roundID, Worktree: watcherTree, Prompt: "the prompt",
	}}); err != nil {
		t.Fatalf("send start: %v", err)
	}
	events := &[]handsEvent{}
	var body strings.Builder
	session := ""
	var claims []string
	watcher := &handsCotWatcher{
		worktree: watcherTree,
		claim:    func(id string) { claims = append(claims, id) },
	}
	ride := rideHandsServeRound(ctx, c, "", watcherTree, watcher, events, &body, &session)
	return ride, *events, &body, session, claims, watcherTree
}

// TestRideHandsServeRoundTerminal pins the ride's happy end: a terminal
// event ends the ride with every real frame folded — the events slice,
// the jsonl body the downstream parsers speak (a byte-level round-trip of
// the frames), the session recorded the moment its started frame lands
// (the watcher's claim with it), and the cot watcher mirrored last-wins.
func TestRideHandsServeRoundTerminal(t *testing.T) {
	ride, events, body, session, claims, watcherTree := rideScript(t, "r-ride-1", []handsServeStep{
		serveStarted(0, "sess-ride-1").step(),
		serveText(1, "the prose turn").step(),
		serveUsage(2).step(),
		serveDelivered(3, "the deliverable").step(),
	})
	if ride.outcome != handsRideTerminal {
		t.Fatalf("ride outcome = %v, want handsRideTerminal (reason %q)", ride.outcome, ride.reason)
	}
	if ride.event.Kind != "delivered" || ride.event.Seq != 3 {
		t.Errorf("terminal event = %+v, want the delivered frame", ride.event)
	}
	if len(events) != 4 {
		t.Fatalf("folded %d events, want all 4 real frames", len(events))
	}
	if session != "sess-ride-1" {
		t.Errorf("session = %q, want sess-ride-1 recorded at its started frame", session)
	}
	if len(claims) != 1 || claims[0] != "sess-ride-1" {
		t.Errorf("claims = %v, want the one started frame claimed", claims)
	}
	// The body is the parsers' face: re-decoding it must yield the same
	// frames the ride folded — the one-shot scrape's parsers consume this
	// jsonl unchanged.
	if got := handsEventsFromStream(body.String()); len(got) != 4 || got[3].Kind != "delivered" {
		t.Errorf("ride body round-trip = %d events, want the 4 folded frames", len(got))
	}
	// The cot watcher rode the frames: the delivered summary overwrites the
	// text event's prose — last-wins, the one-shot tee's exact semantics.
	mirror, err := os.ReadFile(filepath.Join(HandsSessionsDir(watcherTree), "sess-ride-1.txt"))
	if err != nil {
		t.Fatalf("read the hands mirror: %v", err)
	}
	if got := string(mirror); got != "the deliverable" {
		t.Errorf("hands mirror = %q, want the delivery prose last-wins", got)
	}
}

// TestRideHandsServeRoundDetached pins the detach primitive: the caller's
// context dies (a worker restart's face) while the round is live — the
// ride disconnects and reports detached, having killed nothing.
func TestRideHandsServeRoundDetached(t *testing.T) {
	t.Helper()
	d := startFakeServe(t, []handsServeStep{{Hang: true}})
	c, err := dialHandsServe(context.Background(), d.socket)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(c.close)
	ctx, cancel := context.WithCancel(context.Background())
	if err := c.send(ctx, handsServeFrame{V: 1, Op: "start", Request: &handsServeRequest{RoundID: "r-detach"}}); err != nil {
		t.Fatalf("send start: %v", err)
	}
	events := &[]handsEvent{}
	var body strings.Builder
	session := ""

	done := make(chan handsServeRideResult, 1)
	go func() {
		done <- rideHandsServeRound(ctx, c, "", t.TempDir(), &handsCotWatcher{worktree: t.TempDir()}, events, &body, &session)
	}()
	select {
	case <-d.started:
	case <-time.After(5 * time.Second):
		t.Fatal("the daemon never saw the start")
	}
	cancel()
	select {
	case ride := <-done:
		if ride.outcome != handsRideDetached {
			t.Errorf("ride outcome = %v, want handsRideDetached", ride.outcome)
		}
		if len(*events) != 0 {
			t.Errorf("detached ride folded %d events, want none", len(*events))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the ride ignored the caller cancel")
	}
}

// TestRideHandsServeRoundLost pins the death face: the daemon's
// connection dies with no cancel behind it — a deliberate stop's group
// kill, a crash — and the ride reports lost with the connection error's
// text, keeping every frame that landed before the death.
func TestRideHandsServeRoundLost(t *testing.T) {
	ride, events, _, session, claims, _ := rideScript(t, "r-lost", []handsServeStep{
		serveStarted(0, "sess-lost").step(),
		handsServeStep{Close: true},
	})
	if ride.outcome != handsRideLost {
		t.Fatalf("ride outcome = %v, want handsRideLost (reason %q)", ride.outcome, ride.reason)
	}
	if ride.reason == "" {
		t.Error("lost ride carries no reason, want the connection error's text")
	}
	if len(events) != 1 || events[0].Payload.Session != "sess-lost" {
		t.Errorf("folded events = %+v, want the started frame that landed before the death", events)
	}
	if session != "sess-lost" || len(claims) != 1 {
		t.Errorf("session %q claims %v, want the pre-death started frame recorded", session, claims)
	}
}

// TestRideHandsServeRoundRejects pins the reject routing: evicted names
// the store recovery path (its frames never fold — the abandoned round is
// not this ride's outcome), shutting-down is the caller-level retry, an
// unrecognized reject fails loudly with its reason, a seq -1 frame that is
// not a reject shape at all is ignored outright (the ride lives on to the
// real frames), the duplicate round id is adoption (the start's own
// auto-attach replay rides the existing round to its terminal), and the
// "already attached" refusal — a face the client's no-attach start should
// never draw, but hands types it — never fails a ride: the connection is
// already riding, exactly the state wanted, and the ride lives past it.
func TestRideHandsServeRoundRejects(t *testing.T) {
	t.Run("evicted keeps the abandon out of the fold", func(t *testing.T) {
		ride, events, _, _, _, _ := rideScript(t, "r-evict", []handsServeStep{
			serveText(0, "abandoned prose").step(),
			serveReject("no such round: evicted from the store").step(),
		})
		if ride.outcome != handsRideEvicted {
			t.Fatalf("ride outcome = %v, want handsRideEvicted (reason %q)", ride.outcome, ride.reason)
		}
		if ride.reason != "no such round: evicted from the store" {
			t.Errorf("evicted reason = %q, want the daemon's message carried", ride.reason)
		}
		if len(events) != 1 || events[0].Kind != "text" {
			t.Errorf("folded events = %+v, want the pre-reject text alone (the reject never folds)", events)
		}
	})

	t.Run("shutdown", func(t *testing.T) {
		ride, _, _, _, _, _ := rideScript(t, "r-shut", []handsServeStep{
			serveReject("the daemon is shutting down").step(),
		})
		if ride.outcome != handsRideShutdown {
			t.Fatalf("ride outcome = %v, want handsRideShutdown (reason %q)", ride.outcome, ride.reason)
		}
	})

	t.Run("unrecognized reject fails loudly", func(t *testing.T) {
		ride, _, _, _, _, _ := rideScript(t, "r-reject", []handsServeStep{
			serveReject("something entirely unexpected").step(),
		})
		if ride.outcome != handsRideRejected {
			t.Fatalf("ride outcome = %v, want handsRideRejected", ride.outcome)
		}
		if ride.reason != "something entirely unexpected" {
			t.Errorf("reject reason = %q, want it carried verbatim", ride.reason)
		}
	})

	t.Run("non-reject seq -1 frames are ignored", func(t *testing.T) {
		ride, events, _, _, _, _ := rideScript(t, "r-skip", []handsServeStep{
			serveFailed(-1, "stuck", "a seq -1 frame that is no reject shape").step(),
			serveStarted(0, "sess-skip").step(),
			serveDelivered(1, "done").step(),
		})
		if ride.outcome != handsRideTerminal {
			t.Fatalf("ride outcome = %v, want the ride to live past the odd frame", ride.outcome)
		}
		if len(events) != 2 {
			t.Errorf("folded %d events, want the two real frames (the seq -1 frame never folds)", len(events))
		}
	})

	t.Run("duplicate round id is adoption", func(t *testing.T) {
		ride, _, _, session, _, _ := rideScript(t, "r-dup", []handsServeStep{
			serveReject("duplicate round id: already running").step(),
			serveStarted(0, "sess-adopted").step(),
			serveDelivered(1, "replayed").step(),
		})
		if ride.outcome != handsRideTerminal {
			t.Fatalf("ride outcome = %v, want the ride to adopt and reach the replayed terminal", ride.outcome)
		}
		if session != "sess-adopted" {
			t.Errorf("session = %q, want the replayed started frame recorded", session)
		}
	})

	t.Run("already attached refusal never fails the ride", func(t *testing.T) {
		// The client sends no attach beside the start (the start
		// auto-attaches the starting connection, hands serve §5.1), so
		// this face should never arrive — but hands types the second
		// attach on one connection, and a daemon that sends it names a
		// connection already riding, exactly the state wanted. The ride
		// must live past it and reach the round's own terminal.
		ride, events, _, session, _, _ := rideScript(t, "r-auto", []handsServeStep{
			serveReject("serve: already attached to round r-auto").step(),
			serveStarted(0, "sess-auto").step(),
			serveDelivered(1, "rode past the refusal").step(),
		})
		if ride.outcome != handsRideTerminal {
			t.Fatalf("ride outcome = %v, want the ride to live past the auto-attach refusal", ride.outcome)
		}
		if len(events) != 2 || events[0].Payload.Session != "sess-auto" {
			t.Errorf("folded events = %+v, want the two real frames alone (the refusal never folds)", events)
		}
		if session != "sess-auto" {
			t.Errorf("session = %q, want the started frame recorded after the refusal", session)
		}
	})
}

// ---- runHandsServeRound: the serve faces the one-shot path never had ----

// TestHandsRoundDetachesOnCallerCancel pins the detach-default ruling at
// the round boundary: a caller cancel mid-ride (a worker restart's face)
// returns ErrAgentDetached — no kill, no remediation family — while the
// daemon and its round keep running, the terminal frame left uncollected.
// The handshake is awaited on the daemon's transport before the cancel, so
// the ride is deterministically in select when it lands.
func TestHandsRoundDetachesOnCallerCancel(t *testing.T) {
	handsNoDeliveryRoundEnv(t)
	wt := shortGitRepo(t)
	t.Cleanup(func() { StopHandsServeDaemon(wt) })
	transport := stubHandsServeDaemon(t, handsServeScriptOf(
		round(
			handsServeStep{Hang: true},
		),
	))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := RunJailedAgentActivity(ctx, AgentRunInput{WorktreePath: wt, Prompt: "plan the work"})
		done <- err
	}()
	waitForTransportFrames(t, transport, 1) // the start frame is on the daemon's side
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, ErrAgentDetached) {
			t.Fatalf("error = %v, want ErrAgentDetached", err)
		}
		if errors.Is(err, ErrAgentKilled) || errors.Is(err, ErrAPIExhausted) {
			t.Errorf("error %v rides a remediation family, want the bare detached face — a retry here would drive the conversation while the daemon drives it", err)
		}
		if !strings.Contains(err.Error(), "uncollected") {
			t.Errorf("error %q should name the uncollected terminal frame", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the round ignored the caller cancel")
	}
	// The round survived the detach: the daemon is still on record, still
	// alive — `daedalus continue` resumes from the preserved tree.
	rec, ok := readHandsServeRecord(handsServePidPath(wt))
	if !ok || !processAlive(rec.PID) {
		t.Errorf("daemon after detach: record (%+v, %v), want it alive — the round was left running, never killed", rec, ok)
	}
}

// TestHandsRoundEvictedRecoversFresh pins the evicted round's store
// branch: the reject ends the ride, a cancel of the abandoned round goes
// out before the client leaves, and the retry runs as a fresh round under
// a "-r"-suffixed id — the abandoned frames never folding into the
// outcome. No session is on record (the round died before its started
// frame), so no resume is attempted.
func TestHandsRoundEvictedRecoversFresh(t *testing.T) {
	handsNoDeliveryRoundEnv(t)
	wt := shortGitRepo(t)
	t.Cleanup(func() { StopHandsServeDaemon(wt) })
	transport := stubHandsServeDaemon(t, handsServeScriptOf(
		round(
			serveText(0, "abandoned prose").step(),
			serveReject("no such round: evicted from the store").step(),
		),
		roundTagged("-r",
			serveStarted(0, "sess-evicted-2").step(),
			serveDelivered(1, "the real outcome").step(),
		),
	))

	res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "plan the work",
	})
	if err != nil {
		t.Fatalf("round after eviction: %v", err)
	}
	if res.Text != "the real outcome" {
		t.Errorf("res.Text = %q, want the retry's delivery — the abandoned round's prose must never fold into the outcome", res.Text)
	}
	if res.SessionID != "sess-evicted-2" {
		t.Errorf("res.SessionID = %q, want the retry's session", res.SessionID)
	}
	// The poll is the synchronization, not the assertion: the client's
	// cancel send is a synchronous conn.Write that completes before the
	// round proceeds to the retry, but the stub daemon logs the frame when
	// its read loop picks it up — under -race scheduling that lands after
	// the whole retry ride is done, so a single read raced the log (the
	// two-frame flake master CI caught). Waiting for the third frame
	// bounds the wait; the exact count below stays strict — the abandoned
	// ride must contribute no further frames.
	frames := waitForTransportFrames(t, transport, 3)
	if len(frames) != 3 {
		t.Fatalf("transport holds %d frames, want start, cancel, start", len(frames))
	}
	base := frames[0].Request.RoundID
	if frames[0].Op != "start" {
		t.Errorf("first frame = %s, want the round's start", frames[0].Op)
	}
	if frames[1].Op != "cancel" || frames[1].RoundID != base {
		t.Errorf("evicted branch frame = %s (round %q), want the abandoned round cancelled first", frames[1].Op, frames[1].RoundID)
	}
	if frames[2].Op != "start" || frames[2].Request == nil || frames[2].Request.RoundID != base+"-r" {
		t.Errorf("retry start = %s (round %v), want the -r-suffixed fresh round", frames[2].Op, frames[2].Request)
	}
	if frames[2].Request.Session != "" {
		t.Errorf("retry session = %q, want empty — the round died before its started frame, no conversation to resume", frames[2].Request.Session)
	}
}

// TestHandsRoundShutdownRetriesOnTheSameDaemon pins the shutdown reject's
// caller-level retry: the daemon going away re-ensures — and a daemon
// still answering its socket with a matching grant key is reused, not
// respawned — then the round starts over fresh on the same process.
func TestHandsRoundShutdownRetriesOnTheSameDaemon(t *testing.T) {
	handsNoDeliveryRoundEnv(t)
	wt := shortGitRepo(t)
	t.Cleanup(func() { StopHandsServeDaemon(wt) })
	log := newStubLog(t)
	transport := stubHandsServeDaemon(t, handsServeScriptOf(
		round(
			serveReject("the daemon is shutting down").step(),
		),
		round(
			serveStarted(0, "sess-shutdown-2").step(),
			serveDelivered(1, "delivered after the retry").step(),
		),
	))

	res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "plan the work",
	})
	if err != nil {
		t.Fatalf("round after shutdown reject: %v", err)
	}
	if res.Text != "delivered after the retry" {
		t.Errorf("res.Text = %q, want the retry ride's delivery", res.Text)
	}
	calls := readCalls(t, log)
	if len(calls) != 1 {
		t.Errorf("ai-jail called %d times, want 1 — the shutdown retry re-ensures onto the still-answering daemon, it never respawns", len(calls))
	}
	frames := readServeTransport(t, transport)
	if len(frames) != 2 {
		t.Fatalf("transport holds %d frames, want two start frames", len(frames))
	}
	if frames[0].Op != "start" || frames[1].Op != "start" {
		t.Errorf("frames = %s,%s, want start/start", frames[0].Op, frames[1].Op)
	}
	// No session was on record when the reject landed, so the retry is a
	// fresh round under the same id, not a resume.
	if frames[1].Request.RoundID != frames[0].Request.RoundID {
		t.Errorf("retry round id = %q, want the same base id (nothing to resume)", frames[1].Request.RoundID)
	}
}

// ---- the start-frame contract pin -------------------------------------------

// serveStartFrame returns the one start frame's raw wire line from a
// transport log — the exact bytes the client composed, before any typed
// decode could drop a drifted field.
func serveStartFrame(t *testing.T, log string) json.RawMessage {
	t.Helper()
	var starts []json.RawMessage
	for _, line := range serveTransportRawLines(t, log) {
		var f struct {
			Op string `json:"op"`
		}
		if err := json.Unmarshal(line, &f); err != nil {
			t.Fatalf("decode transport line %s: %v", line, err)
		}
		if f.Op == "start" {
			starts = append(starts, line)
		}
	}
	if len(starts) != 1 {
		t.Fatalf("transport holds %d start frames, want the one fresh round's", len(starts))
	}
	return starts[0]
}

// assertProtocolRequestPin holds one raw start frame to hands's recorded
// wire contract: a strict decode (unknown fields refuse — the shipped
// {round_id, args, stdin} regression's exact face), every present key one
// of the daemon's seven decoded fields with the always-on six present,
// worktree and prompt populated (the field whose emptiness killed every
// serve round before the fix), and the delivery contract byte-identical
// to hands's cliDelivery().
func assertProtocolRequestPin(t *testing.T, start json.RawMessage, wantWorktree, wantPrompt string) handsServeFrame {
	t.Helper()

	// The strict decode: hands decodes the request as protocol.Request;
	// any field it does not know (args, stdin, anything invented later)
	// decodes empty daemon-side and dies in checkReq — so the pin refuses
	// it client-side instead of shipping it.
	dec := json.NewDecoder(bytes.NewReader(start))
	dec.DisallowUnknownFields()
	var f handsServeFrame
	if err := dec.Decode(&f); err != nil {
		t.Fatalf("strict decode of the start frame %s: %v — the request body drifted from hands's protocol.Request", start, err)
	}

	var frame struct {
		Request json.RawMessage `json:"request"`
	}
	if err := json.Unmarshal(start, &frame); err != nil {
		t.Fatalf("decode start frame %s: %v", start, err)
	}
	if len(frame.Request) == 0 {
		t.Fatalf("start frame %s carries no request body", start)
	}
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(frame.Request, &keys); err != nil {
		t.Fatalf("decode request body %s: %v", frame.Request, err)
	}
	for _, drifted := range []string{"args", "stdin"} {
		if _, ok := keys[drifted]; ok {
			t.Errorf("start request carries %q — the invented argv transport that never spoke a real hands daemon", drifted)
		}
	}
	pinned := map[string]bool{
		"round_id": true, "session": true, "worktree": true, "prompt": true,
		"system": true, "delivery": true, "budget": true,
	}
	for k := range keys {
		if !pinned[k] {
			t.Errorf("start request key %q is outside hands's protocol.Request key set", k)
		}
	}
	for k, what := range map[string]string{
		"round_id": "the id attach/cancel address",
		"session":  "empty means a fresh conversation",
		"worktree": "the field whose emptiness killed every serve round",
		"prompt":   "hands owns no task prompts",
		"delivery": "the closing tool contract",
		"budget":   "the opt-in token cap (zero = unlimited)",
	} {
		if _, ok := keys[k]; !ok {
			t.Errorf("start request lacks %q (%s)", k, what)
		}
	}

	if f.Request == nil {
		t.Fatalf("start frame %s typed-decoded to no request", start)
	}
	var req struct {
		RoundID  string `json:"round_id"`
		Session  string `json:"session"`
		Worktree string `json:"worktree"`
		Prompt   string `json:"prompt"`
		Delivery struct {
			Name   string          `json:"name"`
			Schema json.RawMessage `json:"schema"`
		} `json:"delivery"`
		Budget struct {
			MaxTokens int64 `json:"max_tokens"`
		} `json:"budget"`
	}
	if err := json.Unmarshal(frame.Request, &req); err != nil {
		t.Fatalf("decode request body: %v", err)
	}
	if req.Worktree != wantWorktree {
		t.Errorf("start worktree = %q, want the round's worktree %q populated", req.Worktree, wantWorktree)
	}
	if req.Prompt != wantPrompt {
		t.Errorf("start prompt = %q, want the round's prompt %q populated", req.Prompt, wantPrompt)
	}
	if req.Delivery.Name != "deliver" {
		t.Errorf("start delivery.name = %q, want hands's one-shot deliver tool", req.Delivery.Name)
	}
	var wantSchema = json.RawMessage(`{
  "type": "object",
  "required": ["summary"],
  "properties": {
    "summary": {"type": "string", "description": "What this round did and found, for the caller."},
    "files_changed": {"type": "array", "items": {"type": "string"}, "description": "Worktree-relative paths this round created or edited."},
    "content": {"type": "string", "description": "The full deliverable this round produced, verbatim — the plan, the parsed output, the artifact text. Omit only when the round produced no deliverable beyond its work."}
  }
}`)
	// The wire compacts RawMessage values on marshal — hands's decoder
	// sees the compacted bytes, so the pin compares against the recorded
	// literal compacted the same way (content-exact, whitespace-free).
	var compacted bytes.Buffer
	if err := json.Compact(&compacted, wantSchema); err != nil {
		t.Fatalf("compact the recorded schema: %v", err)
	}
	if !bytes.Equal(req.Delivery.Schema, compacted.Bytes()) {
		t.Errorf("start delivery.schema drifted from hands's cliDelivery() bytes:\n got %s\nwant %s", req.Delivery.Schema, compacted.String())
	}
	if req.Budget.MaxTokens != 0 {
		t.Errorf("start budget.max_tokens = %d, want 0 — the one-shot path set no cap", req.Budget.MaxTokens)
	}
	return f
}

// TestHandsServeStartFrameContract is the regression pin for the shipped
// wire drift: daedalus's serve client once composed a start body of its
// own invention ({round_id, args, stdin}), hands decoded the same field
// as protocol.Request, and every serve round died on "loop:
// request.worktree is required" before any model call. Both sides of the
// old test boundary shared the wrong struct, so no test ever crossed a
// real wire. This pin reads the raw bytes the client puts on the socket
// and holds them to hands's recorded shapes (task record D6): a fresh
// round sends the seven-field request with worktree and prompt populated,
// a resume round carries the conversation in `session` — never in an argv
// transport — and the stubbed daemon rejects any start whose body is not
// the pinned shape, so the shipped composition fails loudly instead of
// riding a script written for the wrong wire.
func TestHandsServeStartFrameContract(t *testing.T) {
	t.Run("a fresh round's start speaks protocol.Request", func(t *testing.T) {
		handsNoDeliveryRoundEnv(t)
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })
		transport := stubHandsServeDaemon(t, handsServeScriptOf(round(
			serveStarted(0, "sess-pin-fresh").step(),
			serveDelivered(1, "delivered on the pinned shape").step(),
		)))

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "plan the work",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		start := serveStartFrame(t, transport)
		f := assertProtocolRequestPin(t, start, wt, "plan the work")
		if f.V != 1 || f.Request.RoundID != fmt.Sprintf("hands-%d", os.Getpid()) {
			t.Errorf("start frame = v%d round %q, want a v1 frame with the synthetic process-stable id", f.V, f.Request.RoundID)
		}
		if f.Request.Session != "" {
			t.Errorf("fresh start session = %q, want empty (a fresh conversation)", f.Request.Session)
		}
	})

	t.Run("a resume round carries the conversation in session", func(t *testing.T) {
		handsNoDeliveryRoundEnv(t)
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })
		// The evicted branch settles the store before resuming: the
		// staleness seam shells `hands export` for the session — a stub
		// keeps the settle wait instant and off the real store.
		stubBin(t, "hands", "exit 0")
		// The evicted round's recovery is the resume mapping's ride: the
		// abandoned round reached its started frame, so the retry resumes
		// its conversation — in the request's session field, not in any
		// precomposed argv.
		transport := stubHandsServeDaemon(t, handsServeScriptOf(
			round(
				serveStarted(0, "sess-pin-resume").step(),
				serveReject("no such round: evicted from the store").step(),
			),
			roundTagged("-r",
				serveStarted(0, "sess-pin-resume-2").step(),
				serveDelivered(1, "delivered on the resume").step(),
			),
		))

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "plan the work",
		}); err != nil {
			t.Fatalf("round after eviction: %v", err)
		}

		var starts []json.RawMessage
		for _, line := range serveTransportRawLines(t, transport) {
			var f struct {
				Op string `json:"op"`
			}
			if err := json.Unmarshal(line, &f); err != nil {
				t.Fatalf("decode transport line %s: %v", line, err)
			}
			if f.Op == "start" {
				starts = append(starts, line)
			}
		}
		if len(starts) != 2 {
			t.Fatalf("transport holds %d start frames, want the abandoned round and its resume", len(starts))
		}
		var ids struct {
			Request struct {
				RoundID string `json:"round_id"`
			} `json:"request"`
		}
		if err := json.Unmarshal(starts[0], &ids); err != nil {
			t.Fatalf("decode first start: %v", err)
		}
		f := assertProtocolRequestPin(t, starts[1], wt, "plan the work")
		if f.Request.RoundID != ids.Request.RoundID+"-r" {
			t.Errorf("resume round id = %q, want %q (the abandoned round's id suffixed -r)", f.Request.RoundID, ids.Request.RoundID+"-r")
		}
		if f.Request.Session != "sess-pin-resume" {
			t.Errorf("resume session = %q, want the abandoned round's conversation sess-pin-resume", f.Request.Session)
		}
	})
}

// TestHandsRoundFailureNamesDialTarget pins the Q2→A minimal failure
// surface at the round boundary: the failed-event wrap appends the round's
// staged dial target — the post-staging provider base URL's scheme+host
// plus the model — so a 405-shaped egress death reads as "who was being
// dialed" without opening any capture. The staged env is the issue's own
// wall shape: a plain-http self-host URL on the openai wire, the shape
// whose first model call the CONNECT-only proxy answers 405. The failed
// event's class and reason carry no retriable, watchdog, or auth signature
// (405 is in no reroute vocabulary), so the plain wrap is the path taken.
func TestHandsRoundFailureNamesDialTarget(t *testing.T) {
	scrubBugFilingEnv(t)
	fakeHome(t)
	t.Setenv("DAEDALUS_AGENT", "hands")
	t.Setenv("OPENAI_BASE_URL", "http://maestro.example:8090/v1")
	t.Setenv("OPENAI_API_KEY", "sk-local")
	t.Setenv("OPENAI_MODEL", "qwen4")
	wt := shortGitRepo(t)
	t.Cleanup(func() { StopHandsServeDaemon(wt) })
	stubHandsServeDaemon(t, handsServeScriptOf(round(
		serveStarted(0, "sess-dial-1").step(),
		serveFailed(1, "egress", "the egress proxy answered 405 to a plain-http dial").step(),
	)))

	_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "plan the work",
	})
	if err == nil {
		t.Fatal("failed-event round: nil error, want the failure wrap")
	}
	if !strings.Contains(err.Error(), "ended on a failed event") {
		t.Errorf("error %q lost the failed-event wrap", err)
	}
	if want := "; dial http://maestro.example:8090 model qwen4"; !strings.Contains(err.Error(), want) {
		t.Errorf("error %q must carry the staged dial target %q — the reason names who was being dialed", err, want)
	}
}

// TestStagedDialTarget pins the dial-target renderer's resolution rules:
// the openai family wins whenever any openai export rides (the legacy
// OPENAI_API_BASE spelling included), the anthropic family serves only
// when no openai export does, a URL that parses names scheme+host, an
// unparseable URL degrades to the model-only shape, and nothing staged
// yields "" — nothing was staged to name.
func TestStagedDialTarget(t *testing.T) {
	cases := []struct {
		name string
		env  []string
		want string
	}{
		{"base url and model", []string{"OPENAI_BASE_URL=https://selfhost.example/v1", "OPENAI_MODEL=glm"}, "; dial https://selfhost.example model glm"},
		{"the legacy api-base spelling serves", []string{"OPENAI_API_BASE=http://legacy.example:8090/v1", "OPENAI_MODEL=qwen4"}, "; dial http://legacy.example:8090 model qwen4"},
		{"the anthropic family serves without openai exports", []string{"ANTHROPIC_BASE_URL=http://relay.example/v1", "ANTHROPIC_MODEL=claude-x"}, "; dial http://relay.example model claude-x"},
		{"an unparseable url degrades to the model-only shape", []string{"OPENAI_API_BASE=not-a-url", "OPENAI_MODEL=m"}, "; dial model m"},
		{"model alone still names the model", []string{"OPENAI_MODEL=m"}, "; dial model m"},
		{"nothing staged yields nothing", nil, ""},
	}
	for _, tc := range cases {
		if got := stagedDialTarget(tc.env); got != tc.want {
			t.Errorf("%s: stagedDialTarget = %q, want %q", tc.name, got, tc.want)
		}
	}
}

// TestMakefileTestCoverageRecipeRaceTrue pins the suite gate's command
// face to master CI's (2026-12-16 ruling): the daedalus gate resolves the
// repo's own composition through detectedTestCommand → `make test` →
// test-coverage, while CI (`.github/workflows/ci.yml`) runs
// `go test -race -coverprofile=coverage.out ./...` — and before the
// alignment the gate's face carried no -race and no -count=1, so a
// cache-replayed, race-blind pass (the gate log's `ok ... (cached)`)
// read as green while a -race-only failure (`TestHandsRoundEvicted-
// RecoversFresh`) sat on master. The recipe must carry both flags so
// gate-green means CI-green; a silent recipe edit re-diverging the faces
// fails here instead of landing race-blind evidence again.
func TestMakefileTestCoverageRecipeRaceTrue(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "Makefile"))
	if err != nil {
		t.Fatalf("read Makefile: %v", err)
	}
	lines := strings.Split(string(data), "\n")
	var recipe []string
	inTarget := false
	for _, line := range lines {
		if strings.HasPrefix(line, "test-coverage:") {
			inTarget = true
			recipe = append(recipe, line) // a same-line recipe (or continuation) still counts
			continue
		}
		if inTarget {
			if strings.HasPrefix(line, "\t") {
				recipe = append(recipe, line) // the rule's recipe lines, until the rule ends
				continue
			}
			break
		}
	}
	if len(recipe) == 0 {
		t.Fatal("Makefile declares no test-coverage: target — the suite gate resolves make test through it and would find nothing to run")
	}
	// make joins a rule's recipe lines with a space, and backslash
	// continuations fold the same way; compare against that join so the
	// pin holds whichever shape the recipe is written in.
	joined := strings.Join(recipe, " ")
	if !strings.Contains(joined, "-race") || !strings.Contains(joined, "-count=1") {
		t.Errorf("test-coverage recipe %q lacks -race or -count=1 — the gate's face diverged from master CI's (`go test -race -coverprofile=coverage.out ./...`): a cached, race-blind pass would read as gate-green again", joined)
	}
	if !strings.Contains(joined, "coverprofile=coverage.out") || !strings.Contains(joined, "./...") {
		t.Errorf("test-coverage recipe %q is not the CI shape (go test -race -count=1 -coverprofile=coverage.out ./...)", joined)
	}
}

// TestHandsServeSocketPathBudget pins the socket path-length budget (dev
// item 9's length pin): handsScratchDir's ".dh" keeps a representative
// production worktree's serve socket within the unix socket path limit
// (sun_path holds 108 bytes including the NUL terminator, so 107 path
// bytes is the hard ceiling). The fixture is a 34-character issue id
// under a typical $HOME-shaped prefix — exactly the shape that shipped
// the overflow with the previous 14-character scratch dir name (retired):
// the ".dh" socket runs 103 bytes, the retired name's socket 115 (the
// socket suffix grows 29 → 41 bytes) — past the ceiling — so this pin
// fails on any revert to the longer name and passes with ".dh".
func TestHandsServeSocketPathBudget(t *testing.T) {
	issueID := "issue-freshness-wedge-continuation"
	if len(issueID) < 30 {
		t.Fatalf("fixture issue id %q is %d characters, want the 30+ class that overflowed", issueID, len(issueID))
	}
	wt := filepath.Join("/home/hugo", ".daedalus", "worktrees", "daedalus", issueID)
	// The fixture must sit inside the bite window: short enough that the
	// ".dh" socket stays under the ceiling, long enough that the retired
	// name pushes it past (worktree bytes > 66 is the legacy overflow
	// threshold; ≤ 78 is the ".dh" budget).
	if len(wt) <= 66 || len(wt) > 78 {
		t.Fatalf("fixture worktree path %q is %d bytes, want the (66, 78] bite window", wt, len(wt))
	}
	socket := handsServeSocketPath(wt)
	if len(socket) > 107 {
		t.Errorf("handsServeSocketPath(%q) = %q (%d bytes) — past the 107-byte unix socket path ceiling; every serve round on such a worktree fails to bind", wt, socket, len(socket))
	}
}
