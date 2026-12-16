// The `daedalus dash` daemon: the host-global host of the metrics relay
// (internal/metricsrelay) and the dashboard surface. Lifecycle mirrors the
// worker daemon's — pid/log/status files in the same daemon dir, keyed
// "metrics-*" so the worker roster's worker-* globs never match them. Its
// serving config (ports) is read from the host context at start time
// (Q15: global daemon, per-project switch). Two listeners (Q17): the relay
// bound to 127.0.0.1 on metrics.relay_port — physically unreachable
// off-host — and the UI mux on metrics.port bound to the LAN with no auth
// (an accepted posture: any LAN peer can read all run data and start
// runs). The dashboard views (ui.go — htmx-ui pt2) serve the decided
// route map (Q14) off that mux: /metrics is the daemon's own aggregates
// view over the relay ledger, and the golens-metrics embed (golens.go)
// mounts its dashboard at /full-metrics — its HTML's absolute /metrics/*
// paths serve beside the daemon's exact routes — fed per append from the
// ledger.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/metricsrelay"
	"github.com/ozzono/daedalus/internal/version"
	"golang.org/x/term"
)

// metricsRegistrationTTL is how long a worker's registration serves staged
// paths past its last refresh; metricsHeartbeatInterval re-registers well
// inside it, so an expired entry means a dead worker.
const (
	metricsRegistrationTTL   = time.Minute
	metricsHeartbeatInterval = 15 * time.Second
)

// metricsDBPath resolves the shared metrics database: config
// metrics.storage_path when set, else ~/.config/daedalus/metrics.db — the
// config home the config search order already ends at, holding the config
// plus all durable metrics state (relay ledger rows, model prices, the
// golens roll-ups and layout document) in one file. The default path's
// parent directory is created here, the one resolution both the ledger
// store and the golens registry route through; a custom storage_path's
// parent stays the operator's.
func metricsDBPath(cfg config.Config) (string, error) {
	if p := cfg.Metrics.StoragePath; p != "" {
		return p, nil
	}
	// No HOME degrades to the daemon dir — the same fallback TaskLogDir
	// applies (which lands on the old /tmp/daedalus there) — so a
	// HOME-less host boots the metrics daemon with the pre-diff volatile
	// layout rather than failing every start.
	dir := daemonDir
	if home, err := os.UserHomeDir(); err == nil {
		dir = filepath.Join(home, ".config", "daedalus")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	return filepath.Join(dir, "metrics.db"), nil
}

// openDashStore opens the metrics store under the boot password — the
// re-exec transport (config.DashKeyEnv) `dash start`/`restart` handed
// this process. The variable is dropped from the environment right
// after: the daemon never needs it again, and one copy fewer in
// /proc/<pid>/environ is the posture. Empty means no password was given —
// an unciphered boot, or the locked one (--no-auth) the Keys screen can
// unlock in place.
func openDashStore(path string, maxAge time.Duration) (*metricsrelay.Store, error) {
	pw := os.Getenv(config.DashKeyEnv)
	os.Unsetenv(config.DashKeyEnv)
	return metricsrelay.OpenStore(path, maxAge, pw)
}

// ledgerMaxAge resolves the ledger's retention horizon: the configured
// metrics.ledger_max_age (an explicit 0s keeps every row forever), else
// the default.
func ledgerMaxAge(cfg config.Config) time.Duration {
	if cfg.Metrics.LedgerMaxAge != nil {
		return *cfg.Metrics.LedgerMaxAge
	}
	return config.DefaultLedgerMaxAge
}

// decisionManagedOverride reads the dash-managed Decision API entry for
// the worker boot's env assembly (D7/D8): when the shared sqlite store
// holds the decision row — the wire decision row under the reserved
// alias; a legacy pool entry that merely borrowed the alias is not
// adopted — and this process can read it, the row's url/model/key return
// as the effective verdict config — ok true — and the boot exports them
// over the config's section. A worker holds no dash password, so the
// read opens the store passwordless: a plaintext store reads, a sealed
// one boots locked here and the config section stands — the same refusal
// face the relay's key serving has on a locked boot (D9's lock semantics
// are store-wide, not per surface). No metrics (or memory mode: no file),
// no store file yet, or any read error keeps the config section alone;
// the errors are boot-log quiet — the config fallback is a supported
// posture, not a failure.
func decisionManagedOverride(cfg config.Config) (vr config.VerdictRepairConfig, ok bool) {
	if !cfg.MetricsEnabled() || cfg.Metrics.StorageBackend == "memory" {
		return config.VerdictRepairConfig{}, false
	}
	path, err := metricsDBPath(cfg)
	if err != nil {
		return config.VerdictRepairConfig{}, false
	}
	if _, err := os.Stat(path); err != nil {
		return config.VerdictRepairConfig{}, false // no store file yet — nothing stored, config stands
	}
	store, err := metricsrelay.OpenStore(path, 0)
	if err != nil {
		log.Printf("worker boot: read the managed decision entry: %v", err)
		return config.VerdictRepairConfig{}, false
	}
	defer store.Close()
	if store.Locked() {
		return config.VerdictRepairConfig{}, false
	}
	k, found, err := store.Key(metricsrelay.DecisionAlias)
	if err != nil || !found || k.Wire != metricsrelay.WireDecision {
		return config.VerdictRepairConfig{}, false
	}
	vr = config.VerdictRepairConfig{URL: k.URL, Key: k.Key}
	if len(k.Models) > 0 {
		vr.Model = k.Models[0] // the decision model rides the row's one-entry model list
	}
	return vr, true
}

// metricsHTTP bounds every CLI-side call into the daemon — the ledger read
// and the worker's registration/heartbeat, both on the loopback listener.
// The client default (no timeout) would hang the worker boot or the CLI
// indefinitely on a daemon that accepts but never answers.
var metricsHTTP = &http.Client{Timeout: 10 * time.Second}

// metricsActions lists the `metrics` subcommands, in the order the unknown-
// action diagnostic names them — shared by that diagnostic and the shell
// completion's candidates, like workerActions.
var metricsActions = []string{"start", "stop", "restart", "status", "list", "foreground"}

// metricsPaths returns the daemon's runtime file paths, keyed "metrics-"
// (the worker files' "worker-" prefix is glob-matched by the worker roster
// and the pid sweep, which must never see the metrics daemon).
func metricsPaths() (pidFile, logFile, statusFile string) {
	return filepath.Join(daemonDir, "metrics.pid"),
		filepath.Join(daemonDir, "metrics.log"),
		filepath.Join(daemonDir, "metrics.status")
}

// isMetricsRecordRead reports whether args spell one of the record-driven
// dash invocations — `dash status`, `dash stop`, `dash list` (the metrics
// spelling included): they read the daemon's pid file alone and must not
// depend on whatever the invoking directory resolves to (isWorkerStatus's
// counterpart). list is among them because the ledger lives in the daemon
// process; its endpoint is the daemon's published port, never this
// invocation's config. Trailing flags are tolerated (`dash list --worker
// w --page 2`) — flags.go uses
// this to exempt the form from -c; extra positionals for status and stop
// are rejected by the dispatch arity guard, unknown flags by their parsers.
func isMetricsRecordRead(args []string) bool {
	return len(args) >= 2 && (args[0] == "dash" || args[0] == "metrics") &&
		(args[1] == "status" || args[1] == "stop" || args[1] == "list")
}

// metricsRelayEndpoint returns the live daemon's relay endpoint from its
// published status file — the ports a running daemon serves are its start
// config's, not necessarily this invocation's. The second result is false
// when no daemon is live or its record is unreadable; there is then no
// endpoint to dial and callers say so.
func metricsRelayEndpoint() (string, bool) {
	pidFile, _, statusFile := metricsPaths()
	pid, ok := readLivePid(pidFile)
	if !ok {
		return "", false
	}
	data, err := os.ReadFile(statusFile)
	if err != nil {
		return "", false
	}
	var st metricsStatusDoc
	if json.Unmarshal(data, &st) != nil || st.PID != pid || st.RelayPort <= 0 {
		return "", false
	}
	return fmt.Sprintf("http://127.0.0.1:%d", st.RelayPort), true
}

// metricsGateCheck is the Q12 boot gate: with metrics enabled, a worker
// requires the host metrics daemon. Probes the relay listener and fails
// fast naming the port and the remedy — a worker never runs with staged
// URLs pointing at a relay it never verified. Host-side reachability only,
// per the design: a future jail that unshares the network surfaces later
// as round-level dial errors (the accepted mid-flight behavior).
func metricsGateCheck(cfg config.Config) error {
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(cfg.Metrics.RelayPort))
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		return fmt.Errorf("metrics enabled but the metrics daemon is not reachable on %s — start it with `daedalus dash start`", addr)
	}
	conn.Close()
	return nil
}

// metricsStart launches the metrics daemon as a detached process — the
// worker daemon's start shape (spawnDaemon): re-exec `dash foreground`,
// redirected into the metrics log, write the pid file. The no-auth flag is
// the --no-auth skip (locked boot); resetPw is --reset-pw: the new dash
// password is prompted twice in this parent, the store is reset/sealed
// here before the child boots, and the password travels to the child as
// config.DashKeyEnv — never a flag, never on argv. childFlags are the
// extra boot flags the child re-parses on its own argv (today only
// --rotate-keys): a detached daemon's options must survive the re-exec,
// or the invoking flag would silently no-op.
func metricsStart(cfg config.Config, configPath string, noAuth, resetPw bool, childFlags ...string) error {
	pidFile, logFile, _ := metricsPaths()
	if pid, ok := readLivePid(pidFile); ok {
		return fmt.Errorf("already running (pid %d) — use 'daedalus dash restart' or 'stop'", pid)
	}
	// resetPw seals (or re-seals) the store in this parent before the
	// child boots; remember whether the db existed to pick the logline.
	created := false
	if resetPw {
		dbPath, err := metricsDBPath(cfg)
		if err != nil {
			return err
		}
		if _, err := os.Stat(dbPath); err != nil {
			created = errors.Is(err, os.ErrNotExist)
		}
	}
	pw, err := resolveDashPassword(cfg, noAuth, resetPw)
	if err != nil {
		return err
	}
	var childEnv []string
	if pw != "" {
		// The dash key rides the child's environment alone (the spawn
		// scrub drops any stale ambient copy): never on argv, never in
		// this process's environ, never logged.
		childEnv = []string{config.DashKeyEnv + "=" + pw}
	}
	childArgs := append([]string{"dash", "foreground", "-c", configPath}, childFlags...)
	pid, err := spawnDaemonEnv(pidFile, logFile, childEnv, childArgs...)
	if err != nil {
		return err
	}
	if resetPw {
		if created {
			fmt.Println("metrics store created and sealed under the new password")
		} else {
			fmt.Println("metrics store reset — stored keys were wiped")
		}
	}
	fmt.Printf("metrics daemon started (pid %d)\n", pid)
	fmt.Printf("  relay:     127.0.0.1:%d\n", cfg.Metrics.RelayPort)
	fmt.Printf("  dashboard: :%d\n", cfg.Metrics.Port)
	fmt.Printf("  log:       %s\n", logFile)
	fmt.Printf("  stop:      daedalus dash stop\n")
	return nil
}

// resolveDashPassword resolves the dash key (password) for the daemon
// child per the boot matrix. With --reset-pw it prompts the new password
// twice (hidden, mismatch and blank refuse loud), resets the store in this
// parent through metricsrelay.ResetPassword (memory mode and non-TTY
// refuse loud first), and returns the password for the DashKeyEnv
// transport — reset never asks for the old password. Otherwise: a sealed
// store prompts to unlock — a wrong password retries at the prompt via the
// verifier, a blank answer aborts; a store with no sealed row prompts on a
// terminal only, where blank boots plaintext and a typed password sets one
// at the child's boot; a non-terminal stdin (scripts) skips the ask on an
// unsealed store and fails loud with the remedy on a sealed one. --no-auth
// skips the whole matrix (the locked boot), and memory mode has no store:
// no prompt ever. The answer never touches argv and is never logged.
func resolveDashPassword(cfg config.Config, noAuth, resetPw bool) (string, error) {
	if resetPw {
		if cfg.Metrics.StorageBackend == "memory" {
			return "", fmt.Errorf("memory mode has no store to reset")
		}
		if !term.IsTerminal(int(os.Stdin.Fd())) {
			return "", fmt.Errorf("--reset-pw needs a terminal — enter the new dash password interactively")
		}
		dbPath, err := metricsDBPath(cfg)
		if err != nil {
			return "", err
		}
		fmt.Print("new dash password: ")
		pw1, err := term.ReadPassword(int(os.Stdin.Fd()))
		fmt.Println()
		if err != nil {
			return "", fmt.Errorf("read the new dash password: %v", err)
		}
		if string(pw1) == "" {
			return "", fmt.Errorf("a blank password never seals the store — enter one")
		}
		fmt.Print("retype the new dash password: ")
		pw2, err := term.ReadPassword(int(os.Stdin.Fd()))
		fmt.Println()
		if err != nil {
			return "", fmt.Errorf("read the new dash password: %v", err)
		}
		if string(pw1) != string(pw2) {
			return "", fmt.Errorf("the new dash password does not match — try again")
		}
		if err := metricsrelay.ResetPassword(dbPath, string(pw1)); err != nil {
			return "", err
		}
		return string(pw1), nil
	}
	if noAuth || cfg.Metrics.StorageBackend == "memory" {
		return "", nil
	}
	dbPath, err := metricsDBPath(cfg)
	if err != nil {
		return "", err
	}
	sealed, err := metricsrelay.Sealed(dbPath)
	if err != nil {
		return "", err
	}
	tty := term.IsTerminal(int(os.Stdin.Fd()))
	if !sealed && !tty {
		// A fresh store under a script cannot be asked: boot plaintext
		// (the pre-dash-key behavior) rather than fail the start.
		return "", nil
	}
	for {
		if !tty {
			return "", fmt.Errorf("the metrics store is password-protected — enter the dash password from a terminal, or pass --no-auth for a locked boot")
		}
		fmt.Print("dash password (blank on a fresh store boots plaintext): ")
		pw, err := term.ReadPassword(int(os.Stdin.Fd()))
		fmt.Println()
		if err != nil {
			if !sealed {
				return "", nil
			}
			return "", fmt.Errorf("read the dash password: %v — the store is password-protected: run from a terminal, or pass --no-auth for a locked boot", err)
		}
		answer := string(pw)
		if !sealed {
			return answer, nil
		}
		if answer == "" {
			return "", fmt.Errorf("aborted — the store is password-protected: enter the dash password, or pass --no-auth for a locked boot")
		}
		if err := metricsrelay.VerifyPassword(dbPath, answer); err != nil {
			if !errors.Is(err, metricsrelay.ErrWrongPassword) {
				// A verifier that cannot be read or parsed (truncated,
				// foreign row, deleted mid-prompt) never opens by
				// retyping the password — abort naming the cause.
				return "", fmt.Errorf("check the dash password: %w", err)
			}
			fmt.Println("  wrong password — try again (blank aborts)")
			continue
		}
		return answer, nil
	}
}

// metricsStop terminates the daemon — the worker stop shape (SIGTERM, 30s
// poll, pid file cleared). Record-driven: no config involved. On a
// pid-file miss the orphan sweep below runs first: a live `dash foreground`
// daemon with no record is absorbed with the same grace, so stop brings
// the daemon down and restart reaches a free port instead of dying on the
// orphan's held listeners.
func metricsStop() error {
	pidFile, logFile, _ := metricsPaths()
	pid, ok := readLivePid(pidFile)
	if !ok {
		os.Remove(pidFile)
		absorbed, err := absorbOrphanDash()
		if err != nil {
			return err
		}
		if absorbed > 0 {
			return nil
		}
		fmt.Println("metrics daemon not running")
		return nil
	}
	if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
		return fmt.Errorf("signal pid %d: %w", pid, err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := readLivePid(pidFile); !ok {
			break
		}
		if !pidAlive(pid) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if pidAlive(pid) {
		// Still alive after the grace: the daemon owns the pid file — leave it.
		return fmt.Errorf("pid %d still alive after 30s — it may need SIGKILL; log: %s", pid, logFile)
	}
	removePidFileFor(pidFile, pid)
	fmt.Printf("metrics daemon stopped (pid %d)\n", pid)
	return nil
}

// absorbOrphanDash reaps pid-file-less `dash foreground` daemons —
// sweepStaleWorkers' shape retargeted at the dash, the orphan class the
// pid-file lifecycle is blind to: a replaced binary's daemon keeps serving
// with no record, invisible to stop and status, while a fresh start dies
// on its held ports. It runs only behind the caller's live-pid-file miss,
// so a candidate the pid file still names is managed and never reaches
// here. Identification is deliberately precise — the invoking binary's
// basename AND a consecutive "dash foreground" argv (the daemon's re-exec
// shape, metricsStart's spawnDaemon args), own pid skipped — so a `worker
// foreground` process or any non-daedalus process is never touched. Each
// match gets the sweep's semantics: SIGTERM, one workerStopGrace drain
// watched through pidAlive, survivors named loudly and left alive —
// nothing here auto-SIGKILLs. Returns the count absorbed; an error names a
// survivor and leaves the daemon up. Best-effort: a candidate whose /proc
// entries cannot be read is skipped.
func absorbOrphanDash() (int, error) {
	self := os.Getpid()
	ownExe, err := os.Executable()
	if err != nil {
		return 0, nil
	}
	ownName := filepath.Base(strings.TrimSuffix(ownExe, deletedExeSuffix))
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0, nil
	}
	var orphans []int
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid == self {
			continue
		}
		exe, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
		if err != nil || filepath.Base(strings.TrimSuffix(exe, deletedExeSuffix)) != ownName {
			continue
		}
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
		if err != nil {
			continue
		}
		args := strings.Split(string(bytes.TrimRight(data, "\x00")), "\x00")
		if !isDashForegroundArgv(args) {
			continue
		}
		orphans = append(orphans, pid)
	}
	_, logFile, _ := metricsPaths()
	absorbed := 0
	var survivors []int
	for _, pid := range orphans {
		if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
			continue
		}
		deadline := time.Now().Add(workerStopGrace)
		for time.Now().Before(deadline) && pidAlive(pid) {
			time.Sleep(200 * time.Millisecond)
		}
		if pidAlive(pid) {
			fmt.Printf("metrics daemon orphan pid %d ignored SIGTERM — still alive after %s; kill it by hand\n", pid, workerStopGrace)
			survivors = append(survivors, pid)
			continue
		}
		absorbed++
		fmt.Printf("metrics daemon orphan absorbed (pid %d) — was running with no pid file\n", pid)
	}
	if len(survivors) > 0 {
		names := make([]string, len(survivors))
		for i, pid := range survivors {
			names[i] = strconv.Itoa(pid)
		}
		return absorbed, fmt.Errorf("orphaned metrics daemon pid(s) %s still alive after %s — it may need SIGKILL; log: %s",
			strings.Join(names, ", "), workerStopGrace, logFile)
	}
	return absorbed, nil
}

// isDashForegroundArgv reports whether args is a `dash foreground` command
// line — the metrics daemon's re-exec shape (metricsStart's spawnDaemon
// args). Consecutive tokens, so flag position does not matter — and a
// `worker foreground` line never matches.
func isDashForegroundArgv(args []string) bool {
	for i, a := range args {
		if a == "dash" && i+1 < len(args) && args[i+1] == "foreground" {
			return true
		}
	}
	return false
}

// metricsRestart cycles the daemon with the invoking command's config —
// the serving ports re-read from disk on every restart, like the worker's.
// no-auth is --no-auth (locked boot); reset-pw is --reset-pw (seal fresh
// in the parent before the child starts). childFlags pass through to the
// fresh child's argv, exactly as metricsStart spawns them.
func metricsRestart(cfg config.Config, configPath string, noAuth, resetPw bool, childFlags ...string) error {
	if err := metricsStop(); err != nil {
		return err
	}
	return metricsStart(cfg, configPath, noAuth, resetPw, childFlags...)
}

// metricsStatusDoc is the JSON document the daemon publishes to
// metrics.status — the worker status file's counterpart, rewritten on the
// same ticker so readers can spot a dead daemon's stale file.
type metricsStatusDoc struct {
	PID       int       `json:"pid"`
	Updated   time.Time `json:"updated"`
	Version   string    `json:"version,omitempty"`
	UIPort    int       `json:"ui_port"`
	RelayPort int       `json:"relay_port"`
}

// metricsStatus reports the daemon's liveness from the pid file plus the
// serving ports from its published status file. Record-driven: no config.
func metricsStatus() error {
	pidFile, logFile, statusFile := metricsPaths()
	pid, ok := readLivePid(pidFile)
	if !ok {
		os.Remove(pidFile)
		fmt.Println("metrics daemon not running")
		return nil
	}
	fmt.Printf("metrics daemon running (pid %d)\n", pid)
	if data, err := os.ReadFile(statusFile); err == nil {
		var st metricsStatusDoc
		if json.Unmarshal(data, &st) == nil && st.PID == pid {
			fmt.Printf("  relay:     127.0.0.1:%d\n", st.RelayPort)
			fmt.Printf("  dashboard: :%d\n", st.UIPort)
			fmt.Printf("  version:   %s (status updated %s ago)\n",
				st.Version, time.Since(st.Updated).Round(time.Second))
		}
	}
	fmt.Printf("  log:       %s\n", logFile)
	return nil
}

// runMetricsDaemon is the foreground process: the relay listener, the UI
// mux, the status publisher, and a signal-driven shutdown. In-flight
// requests are not drained — the lifecycle contract is the worker's.
// The optional rotateKeys variadic carries the --rotate-keys boot flag —
// the detached child and an operator's foreground run alike pass it, the
// zero-arg face (the tests' and the plain boot's) keeps today's ordering.
func runMetricsDaemon(cfg config.Config, rotateKeys ...bool) error {
	// The ledger's home: sqlite mode (the default) persists the rows to
	// the shared metrics database — the same file the golens roll-ups and
	// the price table use; memory mode keeps them in-process, no file at
	// all (storage_backend: memory is the decided no-disk posture).
	ledger := &metricsrelay.Ledger{}
	var pstore *priceStore
	var pool *metricsrelay.Pool
	if cfg.Metrics.StorageBackend != "memory" {
		path, err := metricsDBPath(cfg)
		if err != nil {
			return fmt.Errorf("resolve metrics db: %w", err)
		}
		store, err := openDashStore(path, ledgerMaxAge(cfg))
		if err != nil {
			return fmt.Errorf("open metrics ledger: %w", err)
		}
		defer store.Close()
		ledger = metricsrelay.NewLedger(store)
		// The managed key pool rides the same store (its tables live beside
		// the ledger's) — sqlite mode only: memory mode has no file for the
		// entries, dry state, and assignments to persist, so no pool wires
		// and every pool face answers off (a managed worker's rounds then
		// get the loud pool_error refusal, never a silent bypass).
		pool = metricsrelay.NewPool(store)
		// The model price table's own connection to the same file — each
		// owner opens its own, the module's coexistence shape.
		pstore, err = openPriceStore(path)
		if err != nil {
			return fmt.Errorf("open model prices: %w", err)
		}
		defer pstore.Close()
		if store.Locked() {
			fmt.Printf("metrics: key store locked (booted without the dash password) — workers cannot spend keys until it is unlocked on the Keys screen\n")
		}
	}

	// The golens-metrics embed: the /full-metrics dashboard and the sqlite
	// retention behind it. Boot fails loudly when it cannot start — a
	// daemon serving the dashboards but not the feed half would lie by
	// omission (an unwritable db is the ordinary failure). Started before
	// the relay so the observer below is installed before the first
	// Append can land.
	gl, err := startGolens(cfg)
	if err != nil {
		return fmt.Errorf("start golens metrics: %w", err)
	}
	defer gl.Close()
	// The dashboard server is built first: the feed below reads its price
	// snapshot for the per-model cost counters.
	uiSrv := newUIServer(cfg, ledger, gl, pstore)
	registry := metricsrelay.NewRegistry(metricsRegistrationTTL)
	// The keys screen reads the pool in-process (D21): the pool object for
	// the runtime faces, the store handle for the persistent half, the
	// registry for the workers' registered aliases (the D18 collision
	// warning's source). All nil in memory mode — the screen renders its
	// not-wired face. The wiring precedes the layout sync below: that sync
	// places the managed keys/Seats bands from the store handle, and its
	// merge drops any daedalus- section the want set lacks — run before the
	// wiring, it would strip the bands an earlier save had placed.
	uiSrv.pool, uiSrv.registry = pool, registry
	if pool != nil {
		uiSrv.mstore = pool.Store()
	}
	// The feed: every request lands in the registry as it lands in the
	// ledger — same goroutine, non-blocking — so a mount without data
	// cannot exist.
	ledger.SetOnAppend(func(e metricsrelay.Entry) { uiSrv.feedGolensEntry(e) })
	// The sectioned layout: slice metrics registered from the boot
	// vocabulary and the persisted document synced to it — before the
	// relay serves, so the first dashboard open meets the bands in place.
	uiSrv.golensSyncLayout()

	relayOpts := []metricsrelay.Option{}
	if pool != nil {
		relayOpts = append(relayOpts, metricsrelay.WithPool(pool))
	}
	// --rotate-keys: the window-drain ordering rides the boot flag into
	// the pool — off (the default), the relay wires exactly as before.
	if len(rotateKeys) > 0 && rotateKeys[0] {
		relayOpts = append(relayOpts, metricsrelay.WithRotateKeys(true))
	}
	relay, err := metricsrelay.Start(cfg.Metrics.RelayPort, ledger, registry, relayOpts...)
	if err != nil {
		return fmt.Errorf("start relay: %w", err)
	}
	defer relay.Close()

	// The pool orchestration loop (P3): assignments, revival admissions,
	// asleep-worker wakeups, wedge detection — one goroutine for the
	// daemon's life, stopped with it. No pool wired (memory mode), no
	// loop: there is nothing to orchestrate.
	stopOrch := make(chan struct{})
	defer close(stopOrch)
	if pool != nil {
		go runPoolOrchestrator(poolOrchestrator{
			pool:     pool,
			registry: registry,
			cfg:      cfg,
		}, stopOrch)
	}

	// The UI mux serves all interfaces by default — the Q17 posture:
	// the empty bind dials ":port", Go's wildcard, so the dashboard
	// answers on loopback (127.0.0.1 and ::1 — Firefox resolves
	// localhost to ::1 first) and the LAN alike. metrics.bind pins the
	// listener to an explicit host for operators who want loopback-only;
	// the relay stays loopback-only with its bearer gate either way. The
	// serving posture around the managed-key CRUD is revisited by the
	// future whole-tool-access task. The dashboard (ui.go, htmx-ui pt2)
	// owns the route map; every walk it renders reads the serving config
	// below.
	dashAddr := ":" + strconv.Itoa(cfg.Metrics.Port)
	if dashHost := cfg.Metrics.Bind; dashHost != "" {
		dashAddr = net.JoinHostPort(dashHost, strconv.Itoa(cfg.Metrics.Port))
	}
	ui, err := net.Listen("tcp", dashAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w (the metrics.port and metrics.bind knobs name this listener)", dashAddr, err)
	}
	srv := &http.Server{Handler: uiSrv.routes(), ReadHeaderTimeout: 30 * time.Second}
	go func() {
		if err := srv.Serve(ui); err != http.ErrServerClosed {
			fmt.Printf("metrics: dashboard serve: %v\n", err)
		}
	}()

	fmt.Printf("daedalus dash %s starting %s (relay 127.0.0.1:%d, dashboard %s)\n",
		version.String(), time.Now().Format(time.RFC3339), cfg.Metrics.RelayPort, dashAddr)
	stopPublish := make(chan struct{})
	defer close(stopPublish)
	go publishMetricsStatus(cfg, stopPublish)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	srv.Close()
	return nil
}

// publishMetricsStatus rewrites the daemon's status file on the worker's
// publish cadence — best-effort, write-then-rename, so a reader never sees
// a torn file.
func publishMetricsStatus(cfg config.Config, stop <-chan struct{}) {
	if err := os.MkdirAll(daemonDir, 0o755); err != nil {
		return
	}
	_, _, statusFile := metricsPaths()
	write := func() {
		data, err := json.Marshal(metricsStatusDoc{
			PID:       os.Getpid(),
			Updated:   time.Now().UTC(),
			Version:   version.String(),
			UIPort:    cfg.Metrics.Port,
			RelayPort: cfg.Metrics.RelayPort,
		})
		if err != nil {
			return
		}
		tmp := statusFile + ".tmp"
		if err := os.WriteFile(tmp, data, 0o644); err != nil {
			return
		}
		_ = os.Rename(tmp, statusFile)
	}
	write()
	ticker := time.NewTicker(statusPublishInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			write()
		}
	}
}

// runMetricsList is the CLI ledger read path: the live daemon's /ledger
// endpoint, newest first, one page at a time, optional worker filter,
// table or --json. The ledger lives in the daemon process (sqlite or
// memory — the CLI never reads the db itself), so the endpoint comes from
// its published status file — no config involved.
func runMetricsList(args []string) error {
	worker, page, jsonOut := "", 1, false
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--json":
			jsonOut = true
		case a == "--table": // the default output, accepted for explicitness
		case a == "--worker":
			if i+1 >= len(args) {
				return fmt.Errorf("%s requires a value", a)
			}
			i++
			worker = args[i]
		case strings.HasPrefix(a, "--worker="):
			worker = strings.TrimPrefix(a, "--worker=")
		case a == "--page":
			if i+1 >= len(args) {
				return fmt.Errorf("%s requires a value", a)
			}
			i++
			n, err := strconv.Atoi(args[i])
			if err != nil || n < 1 {
				return fmt.Errorf("--page wants a positive page number, got %q", args[i])
			}
			page = n
		case strings.HasPrefix(a, "--page="):
			v := strings.TrimPrefix(a, "--page=")
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 {
				return fmt.Errorf("--page wants a positive page number, got %q", v)
			}
			page = n
		default:
			return fmt.Errorf("unknown dash list flag %q (--worker, --page, --json, --table)", a)
		}
	}
	root, ok := metricsRelayEndpoint()
	if !ok {
		return fmt.Errorf("the metrics daemon is not running — start it with `daedalus dash start`")
	}
	resp, err := metricsHTTP.Get(root + fmt.Sprintf("/ledger?worker=%s&page=%d", url.QueryEscape(worker), page))
	if err != nil {
		return fmt.Errorf("the metrics daemon is not reachable on %s (%v)", root, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("ledger query failed (%s): %s", resp.Status, strings.TrimSpace(string(b)))
	}
	var doc struct {
		Total    int                  `json:"total"`
		Page     int                  `json:"page"`
		PageSize int                  `json:"page_size"`
		Entries  []metricsrelay.Entry `json:"entries"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
		return fmt.Errorf("read ledger response: %w", err)
	}
	if jsonOut {
		data, err := json.MarshalIndent(doc, "", "  ")
		if err != nil {
			return err
		}
		fmt.Println(string(data))
		return nil
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintf(w, "METRICS LEDGER — %d entr%s, page %d (page size %d)%s\n\n",
		doc.Total, pluralY(doc.Total), doc.Page, doc.PageSize, workerFilterNote(worker))
	fmt.Fprintln(w, "TIME\tWORKER\tTASK\tROLE\tROUND\tMODEL\tSRC\tIN\tOUT\tCACHE R/W\tMS\tSTATUS")
	for _, e := range doc.Entries {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%d\t%d\t%d/%d\t%d\t%d\n",
			e.At.Local().Format("15:04:05"), cellText(e.Worker), cellText(e.Task), cellText(e.Role), cellText(e.Round), cellText(e.Model), cellText(e.Source),
			e.InputTokens, e.OutputTokens, e.CacheReadTokens, e.CacheWriteTokens,
			e.DurationMS, e.Status)
	}
	w.Flush()
	return nil
}

// cellText makes an upstream-controlled string safe for a table cell: a
// tab would forge columns and a newline forge rows in the operator's
// terminal, so control characters render as '?' (--json escapes
// correctly on its own). The numeric columns need none of this.
func cellText(s string) string {
	return strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return '?'
		}
		return r
	}, s)
}

func pluralY(n int) string {
	if n == 1 {
		return "y"
	}
	return "ies"
}

func workerFilterNote(worker string) string {
	if worker == "" {
		return ""
	}
	return ", worker " + worker
}

// metricsRegister posts this worker's upstream mapping to the daemon's
// relay — the registration half of the staged-path contract (Q16): the
// relay resolves staged paths against it and, when a keyed round presents
// the registration's secret token, restores the real credential the
// round's synthetic attribution key displaced. Token is the process's
// single mint (runWorker makes it once before the first registration and
// passes it here for both the body and the Setenv) — sent with the
// registration, answered with a bare 204, never echoed back, so no
// listener caller can harvest it by re-registering the name, and a name
// collision without it fails here at boot. Because every call presents
// the same secret, the heartbeat refreshes the live registration instead
// of colliding with it, and rounds staged at boot stay valid for the
// process's life. Upstreams and keys are read from this process's
// environment — the same values the per-round staging
// (activities.metricsRelayEnv) reads, so what the relay restores is
// exactly what staging displaced. The alias map (cfg's provider key_alias
// — a display label for metrics grouping, never an env export) rides the
// same registration on the wire the provider type names, keyed wires only:
// a keyless section's pass-through usage labels as nothing. Called once at
// boot (fail the start when the working listener refuses the endpoint) and
// refreshed on the heartbeat ticker.
//
// The pool extension (config managed_key): a worker whose config enrolls a
// wire in the managed key pool adds that wire's pool marker and its
// consumer priority to the same registration, and registers no real key
// for the wire (the pool owns the credential; an ambient key never leaks
// past the enrollment). A config that enrolls nothing marshals the exact
// pre-pool body, byte for byte.
func metricsRegister(cfg config.Config, root, token string) error {
	upstreams := map[string]string{}
	keys := map[string]string{}
	aliases := map[string]string{}
	// The managed-key enrollment (config managed_key): per enrolled wire,
	// the registration carries the pool marker and this deployment's
	// consumer priority, and — because the pool owns the credential — no
	// local real key. A managed section configures no base URL, and the
	// ambient environment must not leak one (or a real key) past the
	// enrollment, so the wire's upstream below is overridden to the relay
	// root itself: the registry only needs the wire staged (the relay
	// refuses a marker on an unstaged wire), and the legacy path's
	// scheme/host never applies to a managed round — the serving pool
	// entry's origin is dialed instead.
	managed := cfg.ManagedWires()
	if v := os.Getenv("ANTHROPIC_BASE_URL"); v != "" {
		upstreams["anthropic"] = v
		if k := os.Getenv("ANTHROPIC_API_KEY"); k != "" {
			keys["anthropic"] = k
		}
	}
	if v := os.Getenv("OPENAI_BASE_URL"); v != "" {
		upstreams["openai"] = v
		if k := os.Getenv("OPENAI_API_KEY"); k != "" {
			keys["openai"] = k
		}
	} else if v := os.Getenv("OPENAI_API_BASE"); v != "" {
		upstreams["openai"] = v
		if k := os.Getenv("OPENAI_API_KEY"); k != "" {
			keys["openai"] = k
		}
	}
	for wire := range managed {
		upstreams[wire] = root
		delete(keys, wire)
	}
	if cfg.Provider != nil && cfg.Provider.KeyAlias != "" {
		// The alias labels this section's key, so it rides only a wire
		// carrying a registered key: a keyless section (unset-means-inherit)
		// makes every entry on the wire pass-through usage of ambient
		// credentials, and stamping those with the label would attribute
		// usage to a key that was never dialed. Implies staged — keys only
		// fill for staged wires.
		if keys[cfg.Provider.Type] != "" {
			aliases[cfg.Provider.Type] = cfg.Provider.KeyAlias
		}
	}
	if len(upstreams) == 0 {
		// No provider base URL configured: the per-round staging rewrites
		// nothing (rounds dial their CLI defaults) and the relay has
		// nothing to route — the documented per-CLI-wiring coverage limit.
		fmt.Printf("metrics relay: no provider base URL configured — nothing registered; rounds dial their CLI defaults and stay invisible to the ledger\n")
		return nil
	}
	body := map[string]any{
		"worker":    cfg.WorkerName(),
		"queue":     cfg.Temporal.TaskQueue,
		"upstreams": upstreams,
		"keys":      keys,
		"aliases":   aliases,
		"token":     token,
	}
	if len(managed) > 0 {
		// The pool extension, on opted-in workers only: a legacy
		// registration's body stays byte-identical to the pre-pool shape.
		body["managed"] = managed
		body["priority"] = cfg.ConsumerPriority()
		// The resolved slim.final_review gate rides beside them (nil →
		// true): the relay sends final-review rounds to the dev key class
		// when the gate is closed — the worker-side gate semantics,
		// mirrored relay-side for pool wires.
		finalReview := true
		if cfg.Slim.FinalReview != nil {
			finalReview = *cfg.Slim.FinalReview
		}
		body["final_review"] = finalReview
	}
	data, err := json.Marshal(body)
	if err != nil { // unreachable: map of marshalable values
		return err
	}
	resp, err := metricsHTTP.Post(root+"/register", "application/json", bytes.NewReader(data))
	if err != nil {
		// The transport face of a relay that is down or restarting — the
		// daemon answered nothing. Wrapped with errRelayUnavailable so the
		// boot retry belt can tell it from a live relay's refusals.
		return fmt.Errorf("post to the metrics relay at %s: %w: %w", root, errRelayUnavailable, err)
	}
	defer resp.Body.Close()
	// A daemon older than the token handshake mints server-side and echoes
	// the secret in a 200 body — refused: this worker's staged rounds would
	// present a token that daemon never stored.
	if resp.StatusCode == http.StatusOK {
		return fmt.Errorf("the metrics daemon is older than this worker (server-minted registration token) — restart it (`daedalus dash restart`)")
	}
	if resp.StatusCode == http.StatusConflict {
		// A live registration holds this name. Either this worker restarted
		// inside the registration TTL (the legitimate face — the dead
		// process's entry lingers up to a minute) or another process
		// squatted the name; neither can be told apart from here, and both
		// clear the same way, so name the remedy. errRegistrationConflict rides
		// the error so the boot caller can retry the documented wait away
		// instead of exiting (the heartbeat caller just logs and retries on
		// its next tick).
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("registration refused (%s): %s — a worker restarted inside the registration TTL hits this; wait for the old registration to lapse (up to a minute) and restart, or clear it now with `daedalus dash restart`: %w", resp.Status, strings.TrimSpace(string(b)), errRegistrationConflict)
	}
	if resp.StatusCode >= http.StatusInternalServerError {
		// A 5xx is the relay answering while unable to serve — a daemon
		// mid-restart — so it rides the retryable class beside the
		// transport failures (see errRelayUnavailable).
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("registration refused (%s): %s: %w", resp.Status, strings.TrimSpace(string(b)), errRelayUnavailable)
	}
	if resp.StatusCode != http.StatusNoContent {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("registration refused (%s): %s", resp.Status, strings.TrimSpace(string(b)))
	}
	if err := os.Setenv(config.MetricsRelayTokenEnv, token); err != nil {
		return fmt.Errorf("set %s: %w", config.MetricsRelayTokenEnv, err)
	}
	return nil
}

// metricsDeregister removes worker's registration from the relay — the
// graceful exit's half of the registration handshake, metricsRegister's
// counterpart. A registration cleared before the process dies lets the
// next boot of the same name register on its first attempt instead of
// waiting out the ghost's TTL (the 409 delayed boot), so every path that
// leaves a ghost avoidably — the drain restart's exec (its defers never
// run) and the graceful-drain stop — calls this synchronously first.
// Authenticated with the registering process's own token: a ghost from a
// SIGKILLed process cannot present one and still ages out through the TTL,
// which is exactly the recovery the boot retry belt
// (metricsRegisterBootRetry) remains for. A missing registration
// deregisters nothing and succeeds — idempotent for the shutdown paths
// that can hand the token over twice (drain shutdown and pre-exec), and
// correct for a boot that never registered. Best-effort by contract:
// callers log a failure and proceed with the exit.
func metricsDeregister(root, worker, token string) error {
	if root == "" || token == "" {
		return nil
	}
	body, err := json.Marshal(map[string]string{"worker": worker, "token": token})
	if err != nil { // unreachable: map of marshalable values
		return err
	}
	resp, err := metricsHTTP.Post(root+"/deregister", "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent {
		return nil
	}
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	return fmt.Errorf("deregistration refused (%s): %s", resp.Status, strings.TrimSpace(string(b)))
}

// errRegistrationConflict marks the relay's 409: a registration still
// holds the worker name — a dead process's entry lingering inside the TTL,
// or a live squatter, indistinguishable client-side.
var errRegistrationConflict = errors.New("registration conflict")

// errRelayUnavailable marks a registration attempt the relay could not
// answer at all — a transport failure (the daemon is down or restarting)
// or a 5xx refusal from a daemon mid-restart. The boot retry belt treats
// it as the retryable class; every other refusal (a live relay answering
// 4xx or the server-minted-token face) is permanent and returns at once.
var errRelayUnavailable = errors.New("relay unavailable")

// metricsBootRelayAttempts and metricsBootRelayBackoff bound the boot
// registration's unreachable-relay retry: a relay that is briefly down or
// restarting when its worker boots used to fail the boot on the first
// refused dial. Five attempts one second apart — a handful of tries over
// seconds, the cheap patience a loopback dial affords — absorb a relay
// coming back up beside its worker, and past the budget the boot fails
// naming the relay URL and the attempts made. ponytail: fixed spacing, no
// exponential curve — five loopback POSTs need a bound, not a schedule.
const (
	metricsBootRelayAttempts = 5
	metricsBootRelayBackoff  = 1 * time.Second
)

// metricsRegistrationRetryWait bounds the boot registration's conflict
// retry: restarting inside the registration TTL used to exit the worker
// while the dead process's entry lingered (up to the TTL past its last
// heartbeat), bricking it for the same window the entry needed to lapse.
// Boot retries instead until the entry can have lapsed — TTL plus two
// heartbeat intervals of margin — turning the boot failure into a delayed
// boot. Bounded, not open-ended: a live squatter or a still-draining
// predecessor cannot be told apart from the dead face, so past the budget
// the boot fails with the same remedy text as before.
const metricsRegistrationRetryWait = metricsRegistrationTTL + 2*metricsHeartbeatInterval

// metricsRegisterBootRetry wraps metricsRegister for the boot call only —
// the heartbeat call site must not use it (a conflict there is logged and
// left to the next tick). Two bounded belts on one call: a relay that is
// unreachable or restarting at worker start (errRelayUnavailable — a
// refused dial or a 5xx) is retried metricsBootRelayAttempts times
// metricsBootRelayBackoff apart, and a live relay's name conflict retries
// on the conflict budget (metricsRegistrationRetryWait) as before — the
// conflict retry passes through the unreachable belt unchanged whenever
// the relay dies mid-wait, picking the belt back up on the next outer
// attempt. Any other refusal (a live relay's 4xx, the server-minted-token
// face) is permanent and returns at once. When the unreachable belt
// lapses, the error names the relay URL and the attempts made; the
// remedy text for a conflict prints once, so the boot log carries the
// reason without spamming the wait.
// ponytail: fixed tick, no backoff curve — the attempts are cheap loopback
// POSTs and the budgets are the bounds that matter.
func metricsRegisterBootRetry(cfg config.Config, root, token string) error {
	var err error
	for attempt := 1; ; attempt++ {
		err = metricsRegisterConflictRetry(cfg, root, token)
		if err == nil || !errors.Is(err, errRelayUnavailable) || attempt >= metricsBootRelayAttempts {
			break
		}
		time.Sleep(metricsBootRelayBackoff)
	}
	if errors.Is(err, errRelayUnavailable) {
		return fmt.Errorf("the metrics relay at %s stayed unreachable across %d boot registration attempts: %w",
			root, metricsBootRelayAttempts, err)
	}
	return err
}

// metricsRegisterConflictRetry is the boot registration's inner belt: on
// a registration conflict it retries on a fixed two-second tick until the
// conflict budget lapses. Every other outcome — success included —
// returns to the caller as-is, so the outer unreachable belt sees the
// errRelayUnavailable face and the boot caller sees every permanent
// refusal unmasked.
func metricsRegisterConflictRetry(cfg config.Config, root, token string) error {
	deadline := time.Now().Add(metricsRegistrationRetryWait)
	retrying := false
	for {
		err := metricsRegister(cfg, root, token)
		if err == nil || !errors.Is(err, errRegistrationConflict) || time.Now().After(deadline) {
			return err
		}
		if !retrying {
			retrying = true
			fmt.Printf("metrics relay: %v — retrying boot registration for up to %s while the old registration lapses\n", err, metricsRegistrationRetryWait)
		}
		time.Sleep(2 * time.Second)
	}
}
