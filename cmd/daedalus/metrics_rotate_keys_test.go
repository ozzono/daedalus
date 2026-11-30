package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/metricsrelay"
)

// The --rotate-keys flag's pins: the parse-level dash scoping (the flag
// rides the dash boot's argv through start and restart, and is refused on
// every other subcommand — the record-driven dash faces included — rather
// than silently dropped), the dispatch hops that carry it (main building
// the start spawn's child flags from the parsed flag, and handing it to
// the foreground daemon), and the boots those hops feed — the child argv
// the daemon re-executes with, and a pooled boot whose managed acquire
// serves by the window drain only because the flag rode the whole way.

// TestParseFlagsRotateKeys pins --rotate-keys' scoping: it parses into
// rotateKeys from anywhere on a dash line (the boot faces — bare dash,
// start, restart, foreground), defaults off, and on every other
// subcommand it is rejected at parse time with the exact diagnostic — a
// flag the subcommand would parse and drop must fail loud, the same
// posture as -p/--prefix's run-only sweep.
func TestParseFlagsRotateKeys(t *testing.T) {
	t.Run("accepted on the dash boot faces", func(t *testing.T) {
		for _, c := range []struct {
			args     []string
			wantRest []string
		}{
			{[]string{"dash", "--rotate-keys"}, []string{"dash"}},
			{[]string{"--rotate-keys", "dash"}, []string{"dash"}},
			{[]string{"dash", "foreground", "--rotate-keys"}, []string{"dash", "foreground"}},
			{[]string{"--rotate-keys", "dash", "start"}, []string{"dash", "start"}},
			// A global flag: it parses from anywhere, config path included.
			{[]string{"-c", "cfg.yaml", "dash", "restart", "--rotate-keys"}, []string{"dash", "restart"}},
		} {
			f, rest, err := parseFlags(c.args)
			if err != nil {
				t.Errorf("parseFlags(%v): %v", c.args, err)
				continue
			}
			if !f.rotateKeys {
				t.Errorf("parseFlags(%v) rotateKeys = false, want true", c.args)
			}
			if !reflect.DeepEqual(rest, c.wantRest) {
				t.Errorf("parseFlags(%v) rest = %v, want %v", c.args, rest, c.wantRest)
			}
		}
	})

	t.Run("defaults off", func(t *testing.T) {
		if f, _, err := parseFlags([]string{"dash", "foreground"}); err != nil || f.rotateKeys {
			t.Errorf("parseFlags(dash foreground) = (rotateKeys %v, %v), want (false, nil)", f.rotateKeys, err)
		}
	})

	t.Run("rejected on every other subcommand", func(t *testing.T) {
		const rejection = "--rotate-keys only applies to daedalus dash"
		for _, args := range [][]string{
			{"run", "--rotate-keys", "/repo", "42", "do it"},
			{"--rotate-keys", "run", "/repo", "42", "do it"},
			{"worker", "start", "--rotate-keys"},
			{"worker", "restart", "all", "--rotate-keys"},
			{"list", "--rotate-keys"},
			{"wipe", "--rotate-keys", "wf-1"},
			{"continue", "--rotate-keys", "wf-1", "resume it"},
			{"guide", "--rotate-keys", "wf-1", "hello"},
			{"log", "--rotate-keys", "wf-1"},
			{"init", "--rotate-keys"},
			// The record-driven dash faces (the third arm of the sweep,
			// the same isMetricsRecordRead test -c uses) and the bare flag
			// with no subcommand at all: every non-boot face rejects, none
			// silently drops.
			{"dash", "status", "--rotate-keys"},
			{"dash", "stop", "--rotate-keys"},
			{"dash", "list", "--rotate-keys"},
			{"--rotate-keys"},
		} {
			if _, _, err := parseFlags(args); err == nil || err.Error() != rejection {
				t.Errorf("parseFlags(%v) err = %v, want %q", args, err, rejection)
			}
		}
	})
}

// rotateKeysArgvConfig writes the daemon-start config shape (sqlite
// storage at an explicit path) and loads it — the same face
// TestMetricsStartReexecArgv boots, so the two argv pins stay comparable.
func rotateKeysArgvConfig(t *testing.T) (config.Config, string) {
	t.Helper()
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	raw := "agent: claude\nmetrics:\n  enabled: false\n  storage_path: " +
		filepath.Join(t.TempDir(), "metrics.db") + "\ntemporal:\n  task_queue: daedalus\n"
	if err := os.WriteFile(cfgPath, []byte(raw), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	return cfg, cfgPath
}

// TestMetricsStartReexecRotateKeys pins the detached child's argv:
// `dash start --rotate-keys` re-executes `dash foreground -c <path>
// --rotate-keys` — the boot flag survives the re-exec, or an operator's
// invoking flag would silently no-op. The observable argv is the child's
// real one, printed into the daemon log by the reexecDumpArgsEnv branch
// of TestMain (the child is this test binary; its stdout is the log).
func TestMetricsStartReexecRotateKeys(t *testing.T) {
	useDaemonDir(t)
	t.Setenv(reexecDumpArgsEnv, "1")
	cfg, cfgPath := rotateKeysArgvConfig(t)
	out := captureStdout(t, func() {
		if err := metricsStart(cfg, cfgPath, false, false, "--rotate-keys"); err != nil {
			t.Errorf("metricsStart: %v", err)
		}
	})
	if !strings.Contains(out, "metrics daemon started") {
		t.Fatalf("start output %q should report a started daemon", out)
	}
	pidFile, logFile, _ := metricsPaths()
	argv := daemonArgv(t, logFile)
	want := []string{"dash", "foreground", "-c", cfgPath, "--rotate-keys"}
	if !reflect.DeepEqual(argv, want) {
		t.Errorf("daemon argv = %v, want %v", argv, want)
	}
	// The spawn released the child; with the argv pinned, gather its exit
	// — the same hygiene TestMetricsStartReexecArgv keeps, so no phantom
	// daemon argv survives into the orphan sweep's view.
	reapSpawnedDaemon(t, pidFile)
}

// TestMetricsRestartReexecRotateKeys pins the restart path's forwarding:
// `dash restart --rotate-keys` cycles the daemon and hands the fresh
// child the same flag — restart revives with the invoking boot posture,
// not a plain one. The child is defused by the argv dump and reaped like
// every spawned-daemon test.
func TestMetricsRestartReexecRotateKeys(t *testing.T) {
	useDaemonDir(t)
	t.Setenv(reexecDumpArgsEnv, "1")
	cfg, cfgPath := rotateKeysArgvConfig(t)
	out := captureStdout(t, func() {
		if err := metricsRestart(cfg, cfgPath, false, false, "--rotate-keys"); err != nil {
			t.Errorf("metricsRestart: %v", err)
		}
	})
	if !strings.Contains(out, "metrics daemon started") {
		t.Fatalf("restart output %q should report a started daemon", out)
	}
	pidFile, logFile, _ := metricsPaths()
	argv := daemonArgv(t, logFile)
	want := []string{"dash", "foreground", "-c", cfgPath, "--rotate-keys"}
	if !reflect.DeepEqual(argv, want) {
		t.Errorf("daemon argv = %v, want %v", argv, want)
	}
	reapSpawnedDaemon(t, pidFile)
}

// TestMainDashStartDispatchesRotateKeys pins the dispatch hop the direct
// metricsStart calls above bypass: main builds the child flags from the
// parsed --rotate-keys and hands them to metricsStart, so a dispatched
// `dash start --rotate-keys` re-executes the daemon with the flag on its
// argv. A dropped construction there silently boots every real start
// plain while the direct-spawn pins above (fed a literal flag) stay
// green. The child is defused by the argv dump and reaped like every
// spawned-daemon test.
func TestMainDashStartDispatchesRotateKeys(t *testing.T) {
	useDaemonDir(t)
	t.Setenv(reexecDumpArgsEnv, "1")
	_, cfgPath := rotateKeysArgvConfig(t)

	args := os.Args
	os.Args = []string{"daedalus", "-c", cfgPath, "dash", "start", "--rotate-keys"}
	defer func() { os.Args = args }()
	out := captureStdout(t, main)
	if !strings.Contains(out, "metrics daemon started") {
		t.Fatalf("start output %q should report a started daemon", out)
	}
	pidFile, logFile, _ := metricsPaths()
	argv := daemonArgv(t, logFile)
	want := []string{"dash", "foreground", "-c", cfgPath, "--rotate-keys"}
	if !reflect.DeepEqual(argv, want) {
		t.Errorf("daemon argv = %v, want %v", argv, want)
	}
	reapSpawnedDaemon(t, pidFile)
}

// bootRotateToken is the boot test's stand-in registration secret: it
// rides the registration and the keyed round's attribution tail — the
// pair the relay's restore gate matches, an arbitrary constant otherwise.
const bootRotateToken = "0123456789abcdef0123456789abcdef"

// TestMainDashForegroundRotateKeysBoot pins the foreground face of the
// boot glue end to end: `dash foreground --rotate-keys` dispatched
// through main rides the parsed flag into runMetricsDaemon's
// WithRotateKeys, so the booted daemon's managed pool serves by the
// window drain — a managed round through the live relay draws the key
// nearest its declared quota boundary where the tier/LRU ladder would
// have drawn the stalest. The dispatch hop and the relay wiring are
// serially composed on this one path: a dropped pass-through at either
// silently reverts the boot to the ladder, and the seeded enrollment
// below (the stalest key farthest from refill) makes that regression
// visible on the credential the upstream receives.
func TestMainDashForegroundRotateKeysBoot(t *testing.T) {
	useDaemonDir(t)
	uiPort := freeTCPPort(t)
	relayPort := freeTCPPort(t)
	for relayPort == uiPort { // sequential claims may collide — config validation would exit
		relayPort = freeTCPPort(t)
	}
	dbPath := filepath.Join(t.TempDir(), "metrics.db")

	// The stub upstream records the credential each forward carries —
	// the observable the rotation displaces.
	var mu sync.Mutex
	var creds []string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		creds = append(creds, r.Header.Get("Authorization"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"model":"m","choices":[{"message":{"content":"pong"}}]}`))
	}))
	defer up.Close()

	// Seed the store the boot opens: two tier-2 keys, the ladder's head
	// (the stalest last-used) farthest from its refill, the other nearest
	// it. Only the window drain serves "near" — only a boot that wired
	// the flag reaches the window drain.
	now := time.Now()
	seed, err := metricsrelay.OpenStore(dbPath, 0, "")
	if err != nil {
		t.Fatalf("open seed store: %v", err)
	}
	far := metricsrelay.ManagedKey{Alias: "far", Wire: metricsrelay.WireOpenAI, URL: up.URL,
		Key: "sk-boot-far", Enabled: true, Tier: 2,
		QuotaWindow: "24h", QuotaResetTimestamp: now.Add(10 * time.Hour), LastUsed: now.Add(-2 * time.Hour)}
	near := metricsrelay.ManagedKey{Alias: "near", Wire: metricsrelay.WireOpenAI, URL: up.URL,
		Key: "sk-boot-near", Enabled: true, Tier: 2,
		QuotaWindow: "24h", QuotaResetTimestamp: now.Add(time.Hour), LastUsed: now.Add(-time.Hour)}
	if err := seed.PutKey(far); err != nil {
		t.Fatalf("PutKey(far): %v", err)
	}
	if err := seed.PutKey(near); err != nil {
		t.Fatalf("PutKey(near): %v", err)
	}
	if err := seed.Close(); err != nil {
		t.Fatalf("close seed store: %v", err)
	}

	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	raw := "agent: claude\nmetrics:\n  enabled: false\n  port: " + strconv.Itoa(uiPort) +
		"\n  relay_port: " + strconv.Itoa(relayPort) + "\n  storage_path: " + dbPath +
		"\ntemporal:\n  task_queue: daedalus\n"
	if err := os.WriteFile(cfgPath, []byte(raw), 0o644); err != nil {
		t.Fatal(err)
	}

	args := os.Args
	os.Args = []string{"daedalus", "-c", cfgPath, "dash", "foreground", "--rotate-keys"}
	defer func() { os.Args = args }()
	done := make(chan string, 1)
	go func() { done <- captureStdout(t, main) }()

	// The dashboard listener comes up last, after the relay is serving —
	// its answer is the boot-complete signal, the same one the bind tests
	// wait on.
	dashAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(uiPort))
	deadline := time.Now().Add(10 * time.Second)
	for !dialTCP(dashAddr) {
		if time.Now().After(deadline) {
			syscall.Kill(syscall.Getpid(), syscall.SIGTERM)
			t.Fatalf("the dashboard never answered on %s — the boot failed before serving", dashAddr)
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond) // past the daemon's signal.Notify

	// Register the pooled worker and stage one managed round through the
	// live relay — the TestManagedProxyEndToEnd recipe aimed at the
	// booted daemon instead of a test-wired pool.
	root := fmt.Sprintf("http://127.0.0.1:%d", relayPort)
	reg := map[string]any{
		"worker":    "w-boot",
		"queue":     "q7",
		"upstreams": map[string]string{metricsrelay.WireOpenAI: up.URL + "/v1"},
		"managed":   map[string]string{metricsrelay.WireOpenAI: "pool"},
		"priority":  3,
		"token":     bootRotateToken,
	}
	data, err := json.Marshal(reg)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := metricsHTTP.Post(root+"/register", "application/json", bytes.NewReader(data))
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("register status = %d, want 204", resp.StatusCode)
	}

	stagedURL := metricsrelay.StagedBase(root, "w-boot", metricsrelay.WireOpenAI, up.URL+"/v1")
	req, err := http.NewRequest(http.MethodPost, stagedURL+"/chat/completions",
		bytes.NewReader([]byte(`{"model":"m"}`)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer task-boot-role-dev-round-1-rk-"+bootRotateToken)
	resp, err = metricsHTTP.Do(req)
	if err != nil {
		t.Fatalf("managed round: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("managed round status = %d, want the upstream's 200 through", resp.StatusCode)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(creds) != 1 || creds[0] != "Bearer sk-boot-near" {
		t.Errorf("upstream credentials = %v, want exactly %q — the nearer boundary served over the ladder's stalest head",
			creds, "Bearer sk-boot-near")
	}

	syscall.Kill(syscall.Getpid(), syscall.SIGTERM)
	for retry := 0; retry < 2; retry++ {
		select {
		case <-done:
			return
		case <-time.After(2 * time.Second):
			syscall.Kill(syscall.Getpid(), syscall.SIGTERM)
		}
	}
	t.Fatal("the daemon ignored SIGTERM")
}
