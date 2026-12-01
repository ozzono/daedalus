package main

import (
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
