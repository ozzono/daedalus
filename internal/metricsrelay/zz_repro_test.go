package metricsrelay

import (
	"path/filepath"
	"testing"
)

func TestReproSeedThenOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	s, err := OpenStore(path, 0)
	if err != nil {
		t.Fatalf("open seed: %v", err)
	}
	if err := s.PutKey(ManagedKey{Alias: "k-dash", Wire: WireAnthropic, URL: "http://127.0.0.1:9101", Key: "sk-dash-material", Tier: 2, Enabled: true}); err != nil {
		t.Fatalf("PutKey: %v", err)
	}
	if err := s.SetPassword("op-transport-passphrase", false); err != nil {
		t.Fatalf("SetPassword: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	s2, err := OpenStore(path, 0, "op-transport-passphrase")
	if err != nil {
		t.Fatalf("open dash: %v", err)
	}
	defer s2.Close()
	if s2.Locked() {
		t.Error("locked")
	}
	k, found, err := s2.Key("k-dash")
	if err != nil || !found || k.Key != "sk-dash-material" {
		t.Errorf("Key = (%+v, %v, %v)", k, found, err)
	}
}
