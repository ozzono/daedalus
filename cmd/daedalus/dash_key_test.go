package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/metricsrelay"
)

// The dash key's pins: the boot matrix behind `dash start`/`restart`
// (resolveDashPassword), the re-exec transport (openDashStore +
// spawnDaemonEnv — the password rides the child's environment alone), the
// --no-auth skip at the dispatch grammar and at the start path, and the
// daemon's locked-boot announcement. The prompt's tty face
// (term.ReadPassword) needs a terminal and is not exercised — every
// non-terminal branch of the matrix is.

// useNullStdin points os.Stdin at the null device for this test: the boot
// matrix's non-terminal face, deterministic under any suite runner.
func useNullStdin(t *testing.T) {
	t.Helper()
	saved := os.Stdin
	f, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatalf("open %s: %v", os.DevNull, err)
	}
	os.Stdin = f
	t.Cleanup(func() {
		os.Stdin = saved
		f.Close()
	})
}

// seedBoxedMetricsDB enrolls one key over an unciphered boot at path and
// seals the box under password — the standing boxed store the matrix tests
// start from. The store is closed before it returns.
func seedBoxedMetricsDB(t *testing.T, path, password string) {
	t.Helper()
	s, err := metricsrelay.OpenStore(path, 0)
	if err != nil {
		t.Fatalf("open the seeding store: %v", err)
	}
	if err := s.PutKey(metricsrelay.ManagedKey{Alias: "k-dash", Wire: metricsrelay.WireAnthropic,
		URL: "http://127.0.0.1:9101", Key: "sk-dash-material", Tier: 2, Enabled: true}); err != nil {
		t.Fatalf("PutKey: %v", err)
	}
	if err := s.SetPassword(password, false); err != nil {
		t.Fatalf("SetPassword: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close the seeding store: %v", err)
	}
}

// TestResolveDashPasswordBootMatrix pins the non-terminal half of the boot
// matrix: the --no-auth skip and memory mode answer blank on any store, a
// boxless store under a script boots unciphered (the pre-dash-key
// behavior), and a boxed one fails loud naming the remedy — never a prompt
// a script cannot answer.
func TestResolveDashPasswordBootMatrix(t *testing.T) {
	useNullStdin(t)

	t.Run("the no-auth skip answers blank on any store", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		seedBoxedMetricsDB(t, path, "op-matrix-passphrase")
		cfg := config.Config{}
		cfg.Metrics.StoragePath = path
		pw, err := resolveDashPassword(cfg, true, false)
		if err != nil || pw != "" {
			t.Errorf("resolveDashPassword(--no-auth, boxed) = (%q, %v), want the blank skip", pw, err)
		}
	})

	t.Run("memory mode is never asked", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		seedBoxedMetricsDB(t, path, "op-matrix-passphrase")
		cfg := config.Config{}
		cfg.Metrics.StoragePath = path
		cfg.Metrics.StorageBackend = "memory"
		pw, err := resolveDashPassword(cfg, false, false)
		if err != nil || pw != "" {
			t.Errorf("resolveDashPassword(memory, boxed) = (%q, %v), want the blank skip", pw, err)
		}
	})

	t.Run("a boxless store under a script boots unciphered", func(t *testing.T) {
		cfg := config.Config{}
		cfg.Metrics.StoragePath = filepath.Join(t.TempDir(), "metrics.db")
		pw, err := resolveDashPassword(cfg, false, false)
		if err != nil || pw != "" {
			t.Errorf("resolveDashPassword(boxless, non-tty) = (%q, %v), want the unciphered boot", pw, err)
		}
	})

	t.Run("a boxed store under a script fails loud with the remedy", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		seedBoxedMetricsDB(t, path, "op-matrix-passphrase")
		cfg := config.Config{}
		cfg.Metrics.StoragePath = path
		pw, err := resolveDashPassword(cfg, false, false)
		if err == nil {
			t.Fatal("resolveDashPassword(boxed, non-tty) = nil error, want the loud refusal")
		}
		if pw != "" {
			t.Errorf("resolveDashPassword returned %q alongside the error, want blank", pw)
		}
		if !strings.Contains(err.Error(), "--no-auth") {
			t.Errorf("the refusal %q does not name the --no-auth remedy", err)
		}
	})
}

// TestOpenDashStoreDropsTheKeyEnv pins the transport's read face: the boot
// password is taken from config.DashKeyEnv and the variable is dropped from
// the environment in the same breath — the daemon never carries it past the
// open.
func TestOpenDashStoreDropsTheKeyEnv(t *testing.T) {
	t.Run("the password unlocks a boxed store and vanishes", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		seedBoxedMetricsDB(t, path, "op-transport-passphrase")
		t.Setenv(config.DashKeyEnv, "op-transport-passphrase")

		s, err := openDashStore(path, 0)
		if err != nil {
			t.Fatalf("openDashStore: %v", err)
		}
		defer s.Close()
		if s.Locked() {
			t.Error("the store booted locked under a set DashKeyEnv — the transport did not deliver")
		}
		if got, found, err := s.Key("k-dash"); err != nil || !found || got.Key != "sk-dash-material" {
			t.Errorf("Key through the transport = (%+v, %v, %v), want the enrolled key served", got, found, err)
		}
		if got := os.Getenv(config.DashKeyEnv); got != "" {
			t.Errorf("%s = %q after the open, want it dropped from the environment", config.DashKeyEnv, got)
		}
	})

	t.Run("an empty value boots unciphered on a fresh store", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		t.Setenv(config.DashKeyEnv, "")

		s, err := openDashStore(path, 0)
		if err != nil {
			t.Fatalf("openDashStore: %v", err)
		}
		defer s.Close()
		if s.Locked() || s.HasPassword() {
			t.Error("an empty DashKeyEnv boxed a fresh store — blank must boot unciphered")
		}
	})
}

// TestSpawnDaemonEnvCarriesTheDashKey pins the spawn's transport face: the
// extra environment entries are the one channel past the worker-var scrub —
// a fresh value lands in the child's environment, and a stale ambient copy
// is dropped when this boot carries none (a shell export must never unlock
// a boot answered blank or skipped).
func TestSpawnDaemonEnvCarriesTheDashKey(t *testing.T) {
	reset := daemonDir
	daemonDir = t.TempDir()
	t.Cleanup(func() { daemonDir = reset })

	// spawnAndDump re-execs this binary as a daemon child that reports its
	// DAEDALUS_DASH_KEY into the daemon log and exits; want is the exact
	// NAME=value line the log must carry. The log is polled with
	// strings.Contains, so want must run to the line's newline terminator —
	// a bare "NAME=" prefix would also match the leak "NAME=value".
	spawnAndDump := func(t *testing.T, extra []string, want string) {
		t.Helper()
		dir := t.TempDir()
		pidFile := filepath.Join(dir, "spawn.pid")
		logFile := filepath.Join(dir, "spawn.log")
		t.Setenv(reexecDumpEnvVarsEnv, config.DashKeyEnv)
		t.Setenv(config.DashKeyEnv, "stale-ambient-copy")
		pid, err := spawnDaemonEnv(pidFile, logFile, extra)
		if err != nil {
			t.Fatalf("spawnDaemonEnv: %v", err)
		}
		// The dump child exits after printing; gather its exit so no
		// phantom lingers for a later stop's orphan sweep.
		go func() {
			deadline := time.Now().Add(10 * time.Second)
			for {
				var ws syscall.WaitStatus
				rpid, err := syscall.Wait4(pid, &ws, syscall.WNOHANG, nil)
				if rpid == pid || err == syscall.ECHILD {
					return
				}
				if time.Now().After(deadline) {
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		}()
		deadline := time.Now().Add(10 * time.Second)
		for {
			if data, err := os.ReadFile(logFile); err == nil && strings.Contains(string(data), want) {
				return
			}
			if time.Now().After(deadline) {
				data, _ := os.ReadFile(logFile)
				t.Fatalf("the daemon log never reported %q; got:\n%s", want, data)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}

	t.Run("the fresh value is the one that lands", func(t *testing.T) {
		spawnAndDump(t, []string{config.DashKeyEnv + "=fresh-boot-key"},
			config.DashKeyEnv+"=fresh-boot-key")
	})

	t.Run("a boot without the key inherits no stale copy", func(t *testing.T) {
		// The trailing newline rejects the stale-suffix line: the scrub
		// working means the dump line ends right after the equals sign.
		spawnAndDump(t, nil, config.DashKeyEnv+"=\n")
	})
}

// TestDashStartBootMatrix pins the start path end to end, in-process: a
// boxed store refuses a non-terminal start naming the remedy (no spawn, no
// pid file), --no-auth skips the ask and starts, and a boxless store starts
// unciphered without a box.
func TestDashStartBootMatrix(t *testing.T) {
	t.Run("a boxed store refuses a scripted start without the flag", func(t *testing.T) {
		dir := useDaemonDir(t)
		noDaemonSpawn(t)
		path := filepath.Join(dir, "metrics.db")
		seedBoxedMetricsDB(t, path, "op-start-passphrase")
		cfg := config.Config{}
		cfg.Metrics.StoragePath = path
		useNullStdin(t)

		err := metricsStart(cfg, filepath.Join(dir, "config.yaml"), false, false)
		if err == nil || !strings.Contains(err.Error(), "--no-auth") {
			t.Fatalf("metricsStart(boxed, non-tty) = %v, want the refusal naming the remedy", err)
		}
		pidFile, _, _ := metricsPaths()
		if _, err := os.Stat(pidFile); !os.IsNotExist(err) {
			t.Errorf("the refused start left %s behind — the refusal must precede any spawn", pidFile)
		}
	})

	t.Run("the no-auth skip starts the daemon", func(t *testing.T) {
		dir := useDaemonDir(t)
		noDaemonSpawn(t)
		path := filepath.Join(dir, "metrics.db")
		seedBoxedMetricsDB(t, path, "op-start-passphrase")
		cfg := config.Config{}
		cfg.Metrics.StoragePath = path

		captureStdout(t, func() {
			if err := metricsStart(cfg, filepath.Join(dir, "config.yaml"), true, false); err != nil {
				t.Errorf("metricsStart(boxed, --no-auth): %v", err)
			}
		})
		pidFile, _, _ := metricsPaths()
		reapSpawnedDaemon(t, pidFile)
	})

	t.Run("a boxless store boots unciphered under a script", func(t *testing.T) {
		dir := useDaemonDir(t)
		noDaemonSpawn(t)
		path := filepath.Join(dir, "metrics.db")
		cfg := config.Config{}
		cfg.Metrics.StoragePath = path
		useNullStdin(t)

		captureStdout(t, func() {
			if err := metricsStart(cfg, filepath.Join(dir, "config.yaml"), false, false); err != nil {
				t.Errorf("metricsStart(boxless, non-tty): %v", err)
			}
		})
		pidFile, _, _ := metricsPaths()
		reapSpawnedDaemon(t, pidFile)
		if sealed, _ := metricsrelay.Sealed(path); sealed {
			t.Error("a scripted start of a boxless store sealed the store — blank boots unciphered")
		}
	})
}

// TestDashNoAuthArgvGrammar pins the dispatch grammar around --no-auth:
// start and restart accept it (spelled either way) and reach the next stage,
// while any other word stays a grammar error and the record-driven actions
// do not tolerate the flag at all. The config resolution precedes the
// dispatch, so the faces split: the accepted-flag invocations run
// configless — their passing the guard surfaces as the config-load failure —
// and the rejected invocations sit in a directory with a resolvable config,
// so the grammar error, not the config one, is what fires.
func TestDashNoAuthArgvGrammar(t *testing.T) {
	t.Run("the flag is accepted on start and restart", func(t *testing.T) {
		t.Setenv("HOME", t.TempDir()) // no ~/.config/daedalus/config.yaml — the premise
		empty := t.TempDir()
		for _, args := range [][]string{
			{"dash", "start", "--no-auth"},
			{"metrics", "restart", "--no-auth"},
		} {
			_, stderr, code := runMainIn(t, empty, args...)
			if code != 1 {
				t.Errorf("daedalus %v exit = %d, want 1", args, code)
			}
			if !strings.Contains(stderr, "no config found") || strings.Contains(stderr, "takes no arguments") {
				t.Errorf("daedalus %v stderr = %q, want the config-load failure — the guard must accept the flag", args, stderr)
			}
		}
	})

	t.Run("a foreign word stays a grammar error", func(t *testing.T) {
		t.Setenv("HOME", t.TempDir())
		cfgPath := writeQueueConfig(t, "daedalus")
		dir := filepath.Dir(cfgPath) // ./config.yaml resolves, so the guard is what fires
		for _, c := range []struct {
			args    []string
			wantErr string
		}{
			{[]string{"dash", "start", "bogus"}, "dash start takes no arguments beyond --no-auth"},
			{[]string{"dash", "restart", "--no-auth", "bogus"}, "dash restart takes no arguments beyond --no-auth"},
		} {
			_, stderr, code := runMainIn(t, dir, c.args...)
			if code != 1 {
				t.Errorf("daedalus %v exit = %d, want 1", c.args, code)
			}
			if !strings.Contains(stderr, c.wantErr) {
				t.Errorf("daedalus %v stderr = %q, want it to contain %q", c.args, stderr, c.wantErr)
			}
		}
	})

	t.Run("the other actions do not tolerate the flag", func(t *testing.T) {
		t.Setenv("HOME", t.TempDir())
		empty := t.TempDir()
		for _, c := range []struct {
			args    []string
			wantErr string
		}{
			{[]string{"dash", "status", "--no-auth"}, "dash status takes no arguments"},
			{[]string{"metrics", "stop", "--no-auth"}, "dash stop takes no arguments"},
		} {
			_, stderr, code := runMainIn(t, empty, c.args...)
			if code != 1 {
				t.Errorf("daedalus %v exit = %d, want 1", c.args, code)
			}
			if !strings.Contains(stderr, c.wantErr) {
				t.Errorf("daedalus %v stderr = %q, want it to contain %q", c.args, stderr, c.wantErr)
			}
		}
	})
}

// TestRunMetricsDaemonLockedBoot pins the daemon's locked face live: over a
// boxed store booted without the password the daemon still serves — the
// dashboard renders the locked Keys screen, no key data — and announces the
// lock in its boot output; the passworded boot through the transport serves
// the enrolled key with no announcement.
func TestRunMetricsDaemonLockedBoot(t *testing.T) {
	const password = "op-daemon-passphrase"

	boot := func(t *testing.T, withKeyEnv bool, probe func(body string)) string {
		t.Helper()
		dir := useDaemonDir(t)
		path := filepath.Join(dir, "metrics.db")
		seedBoxedMetricsDB(t, path, password)
		uiPort, relayPort := freeTCPPort(t), freeTCPPort(t)
		cfg := config.Config{}
		cfg.Metrics.StoragePath = path
		cfg.Metrics.Port = uiPort
		cfg.Metrics.RelayPort = relayPort
		if withKeyEnv {
			t.Setenv(config.DashKeyEnv, password)
		}

		out := runDashUntilServing(t, cfg, uiPort, func() {
			resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/keys", uiPort))
			if err != nil {
				t.Errorf("GET /keys: %v", err)
				return
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Errorf("read /keys: %v", err)
				return
			}
			probe(string(body))
		})
		return out
	}

	t.Run("a locked boot announces itself and hides the keys", func(t *testing.T) {
		out := boot(t, false, func(body string) {
			for _, want := range []string{"Key store locked", "Unlock the key store", `hx-post="/keys/unlock"`} {
				if !strings.Contains(body, want) {
					t.Errorf("the locked Keys screen lost %q", want)
				}
			}
			if strings.Contains(body, "k-dash") {
				t.Error("the locked Keys screen served the enrolled key's row")
			}
		})
		if !strings.Contains(out, "key store locked") {
			t.Errorf("daemon boot output =\n%s\nwant the locked announcement", out)
		}
	})

	t.Run("the passworded boot serves the keys", func(t *testing.T) {
		out := boot(t, true, func(body string) {
			if strings.Contains(body, "Key store locked") || strings.Contains(body, "Unlock the key store") {
				t.Errorf("the passworded Keys screen rendered a locked face:\n%s", body)
			}
			if !strings.Contains(body, "k-dash") {
				t.Error("the passworded Keys screen did not serve the enrolled key's row")
			}
		})
		if strings.Contains(out, "key store locked") {
			t.Errorf("daemon boot output =\n%s\nannounced a lock under the delivered password", out)
		}
	})
}
