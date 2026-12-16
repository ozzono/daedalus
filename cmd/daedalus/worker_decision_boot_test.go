package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/metricsrelay"
)

// The worker boot's Decision API override (D7/D8): the dash-managed entry
// (alias verdict_repair, wire decision) is the whole effective verdict
// config when the shared store serves it — a worker holds no dash
// password, so the read opens the store passwordless (a plaintext store
// reads; a sealed one boots locked and the config section stands). The
// boot then exports the entry's values over the config's verdict_repair
// section, an absent field unset.

// seedDecisionStore seeds a metrics store holding the decision entry (with
// the key when set) and one pool key beside it, closing nothing — the
// caller owns the file's lifecycle.
func seedDecisionStore(t *testing.T, path, rawURL, model, key string) {
	t.Helper()
	store, err := metricsrelay.OpenStore(path, 0)
	if err != nil {
		t.Fatalf("open the seeding store: %v", err)
	}
	k := metricsrelay.ManagedKey{
		Alias: metricsrelay.DecisionAlias, Wire: metricsrelay.WireDecision,
		URL: rawURL, Models: []string{model}, Key: key, Tier: 1, Enabled: true,
	}
	if err := store.PutKey(k); err != nil {
		t.Fatalf("PutKey(decision): %v", err)
	}
	if err := store.PutKey(metricsrelay.ManagedKey{Alias: "k-pool", Wire: metricsrelay.WireAnthropic,
		URL: "http://127.0.0.1:9101", Key: "sk-pool", Tier: 2, Enabled: true}); err != nil {
		t.Fatalf("PutKey(pool): %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close the seeding store: %v", err)
	}
}

// bootCfg is the metrics-on config reading the shared store at path.
func bootCfg(path string) config.Config {
	return config.Config{Metrics: config.MetricsConfig{StoragePath: path}}
}

func TestDecisionManagedOverride(t *testing.T) {
	t.Run("the entry is the effective config", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		seedDecisionStore(t, path, "http://127.0.0.1:11434/v1", "tev1:latest", "sk-decision-material")
		vr, ok := decisionManagedOverride(bootCfg(path))
		if !ok {
			t.Fatal("decisionManagedOverride = not ok, want the stored entry served")
		}
		if vr.URL != "http://127.0.0.1:11434/v1" || vr.Model != "tev1:latest" || vr.Key != "sk-decision-material" {
			t.Errorf("override = %+v, want the entry's url/model/key (the model rides the row's one-entry model list)", vr)
		}
	})

	t.Run("a keyless entry serves url and model alone", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		seedDecisionStore(t, path, "http://127.0.0.1:11434/v1", "tev1:latest", "")
		vr, ok := decisionManagedOverride(bootCfg(path))
		if !ok {
			t.Fatal("decisionManagedOverride = not ok, want the keyless entry served (the key is optional, D10)")
		}
		if vr.URL == "" || vr.Model == "" || vr.Key != "" {
			t.Errorf("override = %+v, want url/model carried and no key", vr)
		}
	})

	t.Run("a locked store keeps the config standing", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		seedDecisionStore(t, path, "http://127.0.0.1:11434/v1", "tev1:latest", "sk-decision-material")
		store, err := metricsrelay.OpenStore(path, 0)
		if err != nil {
			t.Fatalf("reopen the store: %v", err)
		}
		if err := store.SetPassword("op-decision-passphrase", false); err != nil {
			t.Fatalf("SetPassword: %v", err)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("close the sealed store: %v", err)
		}
		// The worker's passwordless read boots the sealed store locked: the
		// override stays off and the config's section stands (D9's lock
		// semantics are store-wide).
		if vr, ok := decisionManagedOverride(bootCfg(path)); ok {
			t.Errorf("decisionManagedOverride(sealed) = (%+v, true), want not ok", vr)
		}
	})

	t.Run("a store without the entry overrides nothing", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		store, err := metricsrelay.OpenStore(path, 0)
		if err != nil {
			t.Fatalf("open the store: %v", err)
		}
		if err := store.PutKey(metricsrelay.ManagedKey{Alias: "k-pool", Wire: metricsrelay.WireAnthropic,
			URL: "http://127.0.0.1:9101", Key: "sk-pool", Tier: 2, Enabled: true}); err != nil {
			t.Fatalf("PutKey(pool): %v", err)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("close the store: %v", err)
		}
		if vr, ok := decisionManagedOverride(bootCfg(path)); ok {
			t.Errorf("decisionManagedOverride(pool only) = (%+v, true), want not ok", vr)
		}
	})

	t.Run("no store file yet keeps the config standing", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "absent.db")
		if vr, ok := decisionManagedOverride(bootCfg(path)); ok {
			t.Errorf("decisionManagedOverride(no file) = (%+v, true), want not ok — nothing stored, config stands", vr)
		}
	})

	t.Run("metrics off overrides nothing", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		seedDecisionStore(t, path, "http://127.0.0.1:11434/v1", "tev1:latest", "sk-decision-material")
		cfg := bootCfg(path)
		cfg.Metrics.Enabled = boolPtr(false)
		if vr, ok := decisionManagedOverride(cfg); ok {
			t.Errorf("decisionManagedOverride(metrics off) = (%+v, true), want not ok", vr)
		}
	})

	t.Run("memory mode overrides nothing", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		seedDecisionStore(t, path, "http://127.0.0.1:11434/v1", "tev1:latest", "sk-decision-material")
		cfg := bootCfg(path)
		cfg.Metrics.StorageBackend = "memory"
		if vr, ok := decisionManagedOverride(cfg); ok {
			t.Errorf("decisionManagedOverride(memory) = (%+v, true), want not ok", vr)
		}
	})
}

// TestRunWorkerDecisionEnvExports pins the boot's export block (D7/D8):
// when the managed entry serves, the stored row is the whole config —
// url, model, and the optional key re-export from it over both the
// config's section and a stale shell export, an absent field unset — and
// with no entry the config's section is the fallback. runWorker is driven
// to its first failure (the dead relay's boot gate, which the exports
// precede) purely to observe them.
func TestRunWorkerDecisionEnvExports(t *testing.T) {
	restoreProcessEnv(t, config.VerdictRepairURLEnv, config.VerdictRepairModelEnv, config.VerdictRepairKeyEnv)
	fallback := config.VerdictRepairConfig{URL: "http://config.example/v1", Model: "config-model", Key: "CONFIGKEY123456"}
	boot := func(t *testing.T, path string) {
		t.Helper()
		cfg := bootCfg(path)
		cfg.Metrics.RelayPort = 1 // the dead relay: the boot gate fails after the exports
		cfg.VerdictRepair = fallback
		if err := runWorker(cfg, ""); err == nil || !strings.Contains(err.Error(), "daedalus dash start") {
			t.Fatalf("runWorker = %v, want the relay boot gate", err)
		}
	}

	t.Run("a saved entry exports over the config section and a stale export", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		seedDecisionStore(t, path, "http://managed.example/v1", "managed-model", "MANAGEDKEY789")
		t.Setenv(config.VerdictRepairURLEnv, "stale-url")
		t.Setenv(config.VerdictRepairModelEnv, "stale-model")
		t.Setenv(config.VerdictRepairKeyEnv, "stale-key")
		boot(t, path)
		for name, want := range map[string]string{
			config.VerdictRepairURLEnv:   "http://managed.example/v1",
			config.VerdictRepairModelEnv: "managed-model",
			config.VerdictRepairKeyEnv:   "MANAGEDKEY789",
		} {
			if got := os.Getenv(name); got != want {
				t.Errorf("%s = %q, want the managed entry's %q", name, got, want)
			}
		}
	})

	t.Run("a keyless entry unsets the key over a stale export", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		seedDecisionStore(t, path, "http://managed.example/v1", "managed-model", "")
		t.Setenv(config.VerdictRepairKeyEnv, "stale-key")
		boot(t, path)
		if got := os.Getenv(config.VerdictRepairURLEnv); got != "http://managed.example/v1" {
			t.Errorf("%s = %q, want the managed entry's url", config.VerdictRepairURLEnv, got)
		}
		if got := os.Getenv(config.VerdictRepairKeyEnv); got != "" {
			t.Errorf("%s = %q, want it unset — the entry without a key re-exports no Bearer material", config.VerdictRepairKeyEnv, got)
		}
	})

	t.Run("no entry leaves the config section as the fallback", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		seedPoolOnlyStore(t, path)
		boot(t, path)
		for name, want := range map[string]string{
			config.VerdictRepairURLEnv:   fallback.URL,
			config.VerdictRepairModelEnv: fallback.Model,
			config.VerdictRepairKeyEnv:   fallback.Key,
		} {
			if got := os.Getenv(name); got != want {
				t.Errorf("%s = %q, want the config's fallback %q", name, got, want)
			}
		}
	})
}

// seedPoolOnlyStore seeds a metrics store holding only a pool key — the
// shared store without a Decision API entry.
func seedPoolOnlyStore(t *testing.T, path string) {
	t.Helper()
	store, err := metricsrelay.OpenStore(path, 0)
	if err != nil {
		t.Fatalf("open the seeding store: %v", err)
	}
	if err := store.PutKey(metricsrelay.ManagedKey{Alias: "k-pool", Wire: metricsrelay.WireAnthropic,
		URL: "http://127.0.0.1:9101", Key: "sk-pool", Tier: 2, Enabled: true}); err != nil {
		t.Fatalf("PutKey(pool): %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close the seeding store: %v", err)
	}
}

// TestRunWorkerVerdictRepairBootLine pins the boot's armed-state line: the
// verdict-repair env is exported here and never re-read — no hot reload —
// so the worker states its armed state once at boot, values only (the key
// never rides the line), naming the reason an off boot stayed off: a dash
// Decision API entry that overrides unset, or simply no config. runWorker
// is driven to the dead relay's boot gate to observe the line.
func TestRunWorkerVerdictRepairBootLine(t *testing.T) {
	restoreProcessEnv(t, config.VerdictRepairURLEnv, config.VerdictRepairModelEnv, config.VerdictRepairKeyEnv)

	boot := func(t *testing.T, cfg config.Config) string {
		t.Helper()
		cfg.Metrics.RelayPort = 1 // the dead relay: the boot gate fails after the boot line
		var out string
		var err error
		out = captureStdout(t, func() {
			err = runWorker(cfg, "")
		})
		if err == nil || !strings.Contains(err.Error(), "daedalus dash start") {
			t.Fatalf("runWorker = %v, want the relay boot gate", err)
		}
		return out
	}

	t.Run("armed names the endpoint and model, never the key", func(t *testing.T) {
		t.Setenv(config.VerdictRepairURLEnv, "http://repair.example/v1")
		t.Setenv(config.VerdictRepairModelEnv, "tev1:latest")
		t.Setenv(config.VerdictRepairKeyEnv, "SECRETKEY123456")
		out := boot(t, config.Config{})
		if want := "worker boot: verdict repair armed (url http://repair.example/v1, model tev1:latest)"; !strings.Contains(out, want) {
			t.Errorf("boot output %q lacks %q — an armed boot must state its endpoint and model", out, want)
		}
		if strings.Contains(out, "SECRETKEY123456") {
			t.Errorf("boot output %q leaks the key material — values only on the boot line", out)
		}
		if strings.Contains(out, "verdict repair off") {
			t.Errorf("boot output %q carries an off line beside the armed one", out)
		}
	})

	t.Run("a dash override unset by the entry names the override", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		// The entry with no model: the row is the whole effective config,
		// and its empty model unsets DAEDALUS_VERDICT_REPAIR_MODEL — the
		// layer's own on-rule is url+model, so the boot reads off.
		seedDecisionStore(t, path, "http://127.0.0.1:11434/v1", "", "")
		// A stale shell export must not read as armed — the entry is the
		// whole effective config, and its empty field unsets the env.
		t.Setenv(config.VerdictRepairModelEnv, "")
		out := boot(t, bootCfg(path))
		if want := "worker boot: verdict repair off — overridden unset by the dash Decision API entry"; !strings.Contains(out, want) {
			t.Errorf("boot output %q lacks %q", out, want)
		}
		if strings.Contains(out, "not configured in config") || strings.Contains(out, "armed") {
			t.Errorf("boot output %q misnames an overridden-unset boot", out)
		}
	})

	t.Run("an unconfigured boot names the config", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		seedPoolOnlyStore(t, path)
		t.Setenv(config.VerdictRepairURLEnv, "")
		t.Setenv(config.VerdictRepairModelEnv, "")
		out := boot(t, bootCfg(path))
		if want := "worker boot: verdict repair off — not configured in config"; !strings.Contains(out, want) {
			t.Errorf("boot output %q lacks %q", out, want)
		}
		if strings.Contains(out, "overridden unset") || strings.Contains(out, "armed") {
			t.Errorf("boot output %q misnames an unconfigured boot", out)
		}
	})
}

// TestProbeVerdictRepairBoot pins the boot-time verdict_repair probe
// (Q3→A): an armed layer (url and model staged — the repairConfigured
// rule) dials its endpoint once through ProbeDecisionEndpoint and warns
// on a non-live answer, the boot proceeding regardless — the repair
// contract is fail-open, so a dead endpoint degrades rounds instead of
// dooming them. An unconfigured layer dials nothing and prints no
// warning. The key rides the Authorization header, never the line.
func TestProbeVerdictRepairBoot(t *testing.T) {
	restoreProcessEnv(t, config.VerdictRepairURLEnv, config.VerdictRepairModelEnv, config.VerdictRepairKeyEnv, config.VerdictRepairPathEnv)
	// The request path's presence rule must resolve to the legacy
	// /systemone append: absent means appended, present means literal.
	os.Unsetenv(config.VerdictRepairPathEnv)

	// probeStub answers the decision path with the given status and body
	// and counts every request, so the unconfigured case can assert the
	// probe never dialed. The staged env points at the returned URL.
	probeStub := func(t *testing.T, status int, body string) (srvURL string, requests *int, lastPath *string) {
		t.Helper()
		var n int
		var path string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n++
			path = r.URL.Path
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
		}))
		t.Cleanup(srv.Close)
		return srv.URL, &n, &path
	}

	t.Run("an unconfigured layer probes nothing and stays silent", func(t *testing.T) {
		_, requests, _ := probeStub(t, http.StatusBadRequest, "never dialed")
		t.Setenv(config.VerdictRepairURLEnv, "")
		t.Setenv(config.VerdictRepairModelEnv, "")
		out := captureStdout(t, func() {
			probeVerdictRepairBoot()
		})
		if strings.Contains(out, "WARNING") {
			t.Errorf("an unconfigured layer printed %q — the off layer is not a failure worth a line", out)
		}
		if *requests != 0 {
			t.Errorf("the stub saw %d requests, want the unconfigured layer to dial nothing", *requests)
		}
	})

	t.Run("a 400 warns and the boot continues", func(t *testing.T) {
		srvURL, requests, lastPath := probeStub(t, http.StatusBadRequest, "no classify here")
		t.Setenv(config.VerdictRepairURLEnv, srvURL)
		t.Setenv(config.VerdictRepairModelEnv, "tev1:latest")
		out := captureStdout(t, func() {
			probeVerdictRepairBoot()
		})
		if *requests != 1 {
			t.Errorf("the stub saw %d requests, want the boot's single probe", *requests)
		}
		if *lastPath != "/systemone" {
			t.Errorf("probe path = %q, want the decision path the repair call rides", *lastPath)
		}
		for _, want := range []string{"WARNING", "probe failed", srvURL, "tev1:latest", "status 400"} {
			if !strings.Contains(out, want) {
				t.Errorf("boot output %q lacks %q — the warning names what failed, the key never on the line", out, want)
			}
		}
	})

	t.Run("a live answer stays silent", func(t *testing.T) {
		srvURL, requests, _ := probeStub(t, http.StatusOK, `{"answers":{"verdict":{"type":"choice","choice":"APPROVED","confidence":0.9}}}`)
		t.Setenv(config.VerdictRepairURLEnv, srvURL)
		t.Setenv(config.VerdictRepairModelEnv, "tev1:latest")
		out := captureStdout(t, func() {
			probeVerdictRepairBoot()
		})
		if *requests != 1 {
			t.Errorf("the stub saw %d requests, want the boot's single probe on the decision path", *requests)
		}
		if strings.Contains(out, "WARNING") {
			t.Errorf("a live endpoint printed %q — a live probe warns nothing", out)
		}
	})
}
