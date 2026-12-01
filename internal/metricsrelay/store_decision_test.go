package metricsrelay

import (
	"testing"
)

// The Decision API entry's store faces (D5/D12): the dash's verdict_repair
// row rides the same managed_keys surface as the pool keys — PutKey/Key
// under the alias verdict_repair, wire decision — but it is never
// pool-acquirable: the pool's scan lists and the wire staging never see
// it, its url stores verbatim (no generation-tail trim), and its key is
// optional (D10 — the repair layer's own on-rule is url+model).

func TestDecisionEntryRoundTrip(t *testing.T) {
	s := openTempStore(t, 0)

	in := ManagedKey{
		Alias: DecisionAlias, Wire: WireDecision,
		URL: "http://127.0.0.1:11434/v1", Models: []string{"tev1:latest"},
		Tier: 1, Enabled: true,
	}
	// A keyless decision entry stores — the one wire whose row may carry
	// no material (every pool key is refused without one).
	if err := s.PutKey(in); err != nil {
		t.Fatalf("PutKey(decision, keyless): %v", err)
	}
	got, found, err := s.Key(DecisionAlias)
	if err != nil || !found {
		t.Fatalf("Key(%s) = (%+v, %v, %v), want the stored decision row", DecisionAlias, got, found, err)
	}
	if got.Alias != DecisionAlias || got.Wire != WireDecision || got.URL != in.URL || got.Key != "" {
		t.Errorf("decision row = %+v, want the alias/wire/url carried and the key optional-empty", got)
	}
	if len(got.Models) != 1 || got.Models[0] != "tev1:latest" {
		t.Errorf("decision row models = %v, want [tev1:latest] — the decision model rides the row's one-entry model list", got.Models)
	}

	// A keyed decision entry stores its material like any other row.
	in.Key = "sk-decision-material"
	if err := s.PutKey(in); err != nil {
		t.Fatalf("PutKey(decision, keyed): %v", err)
	}
	if got, _, _ := s.Key(DecisionAlias); got.Key != "sk-decision-material" {
		t.Errorf("decision row key = %q, want the keyed entry stored", got.Key)
	}
}

func TestDecisionEntryURLStaysVerbatim(t *testing.T) {
	// The decision url is the /v1 base the repair call appends /systemone
	// beside: only the trailing slash trims — the /v1 slot itself and even
	// a generation-looking tail stay as typed (the pool wires' smart trim
	// is chat/messages-shaped, never decision-shaped).
	if got, want := NormalizeEntryURL(WireDecision, "http://127.0.0.1:11434/v1/"), "http://127.0.0.1:11434/v1"; got != want {
		t.Errorf("NormalizeEntryURL(decision, trailing /) = %q, want the slash alone trimmed", got)
	}
	for _, raw := range []string{
		"http://127.0.0.1:11434/v1",
		"http://127.0.0.1:11434/v1/messages",
		"http://u.example/api/paas/v4/chat/completions",
	} {
		if got := NormalizeEntryURL(WireDecision, raw); got != raw {
			t.Errorf("NormalizeEntryURL(decision, %q) = %q, want it stored verbatim", raw, got)
		}
	}
}

func TestDecisionRowStaysOutOfThePool(t *testing.T) {
	s := openTempStore(t, 0)
	if err := s.PutKey(ManagedKey{Alias: "k-pool", Wire: WireAnthropic,
		URL: "http://127.0.0.1:9101", Key: "sk-pool-material", Tier: 2, Enabled: true}); err != nil {
		t.Fatalf("PutKey(pool): %v", err)
	}
	if err := s.PutKey(ManagedKey{Alias: DecisionAlias, Wire: WireDecision,
		URL: "http://127.0.0.1:11434/v1", Models: []string{"tev1:latest"}, Tier: 1, Enabled: true}); err != nil {
		t.Fatalf("PutKey(decision): %v", err)
	}

	// The pool scans only ever stage the two generation wires: the scan
	// list and both staged-wire reads carry the pool key alone — no
	// acquisition ever hands the decision row to a round.
	keys, err := s.Keys()
	if err != nil || len(keys) != 1 || keys[0].Alias != "k-pool" {
		t.Errorf("Keys() = %v (%v), want only the pool key — the decision row is not a pool key", keys, err)
	}
	// The pool scans only ever stage the two generation wires: neither
	// staged-wire read hands the decision row to a round, and the
	// anthropic read carries the pool key alone.
	if wireKeys, err := s.KeysForWire(WireAnthropic); err != nil || len(wireKeys) != 1 || wireKeys[0].Alias != "k-pool" {
		t.Errorf("KeysForWire(anthropic) = %v (%v), want the pool key alone", wireKeys, err)
	}
	if wireKeys, err := s.KeysForWire(WireOpenAI); err != nil || len(wireKeys) != 0 {
		t.Errorf("KeysForWire(openai) = %v (%v), want none", wireKeys, err)
	}
}
