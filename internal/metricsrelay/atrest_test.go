package metricsrelay

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
)

// rawColumn reads one column straight out of the sqlite file over its own
// connection — the at-rest bytes the store's unseal never touches.
func rawColumn(t *testing.T, path, query string, args ...any) string {
	t.Helper()
	db, err := sql.Open("sqlite", StoreDSN(path))
	if err != nil {
		t.Fatalf("open the raw sqlite view: %v", err)
	}
	defer db.Close()
	var got string
	if err := db.QueryRow(query, args...).Scan(&got); err != nil {
		t.Fatalf("raw query %q: %v", query, err)
	}
	return got
}

// TestSeatEmptySecretStoresEmpty pins the empty-secret carve-out: an open
// seat's secret column stays the empty string — no marker, because a
// marker around "" would imply a secret existed.
func TestSeatEmptySecretStoresEmpty(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	s := openStoreAt(t, path, 0)
	if err := s.PutSeat(Seat{Name: "s-open", Secret: "", BoundAlias: "k-any", Priority: 1, Enabled: true}); err != nil {
		t.Fatalf("PutSeat: %v", err)
	}
	if got := rawColumn(t, path, `SELECT secret FROM seats WHERE name = ?`, "s-open"); got != "" {
		t.Errorf("the open seat's secret column at rest = %q, want the empty string (no marker)", got)
	}
}

// TestManagedKeySealsUnderPasswordSeatPlaintext pins the new at-rest split:
// a managed key written under a password rests as enc1: ciphertext while a
// seat's secret stays plaintext, and both read back as plaintext through an
// unlocked boot.
func TestManagedKeySealsUnderPasswordSeatPlaintext(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	s := openStoreAt(t, path, 0)
	mustPutKey(t, s, poolKey("k-atrest", WireOpenAI, "http://127.0.0.1:9001"))
	if err := s.Close(); err != nil {
		t.Fatalf("close the seeding boot: %v", err)
	}
	s2, err := OpenStore(path, 0, "op-seal-passphrase")
	if err != nil {
		t.Fatalf("OpenStore under the password: %v", err)
	}
	defer s2.Close()
	if s2.Locked() {
		t.Fatal("a passworded boot came up locked")
	}
	fresh := poolKey("k-fresh", WireOpenAI, "http://127.0.0.1:9001")
	fresh.Key = "sk-fresh-sealed-material"
	mustPutKey(t, s2, fresh)
	if err := s2.PutSeat(Seat{Name: "s-fresh", Secret: "seat-fresh-plaintext", BoundAlias: "k-fresh", Priority: 1, Enabled: true}); err != nil {
		t.Fatalf("PutSeat: %v", err)
	}
	got := rawColumn(t, path, `SELECT key FROM managed_keys WHERE alias = ?`, "k-fresh")
	if !strings.HasPrefix(got, encPrefix) {
		t.Errorf("a key written under a password rests as %q, want enc1: ciphertext", got)
	}
	if strings.Contains(got, "sk-fresh-sealed-material") {
		t.Error("a key written under a password rests verbatim")
	}
	if got := rawColumn(t, path, `SELECT secret FROM seats WHERE name = ?`, "s-fresh"); got != "seat-fresh-plaintext" {
		t.Errorf("a seat's secret rests as %q, want plaintext", got)
	}
	if got, found, err := s2.Key("k-fresh"); err != nil || !found || got.Key != "sk-fresh-sealed-material" {
		t.Errorf("Key = (%+v, %v, %v), want the sealed key decrypted", got, found, err)
	}
	if st, found, err := s2.Seat("s-fresh"); err != nil || !found || st.Secret != "seat-fresh-plaintext" {
		t.Errorf("Seat = (%+v, %v, %v), want the plaintext seat", st, found, err)
	}
}

// TestManagedKeyPlaintextWithoutPassword pins the plaintext boot: without a
// sealed row (and no boot password) a managed key rests as plaintext, the
// pre-dash-key behavior.
func TestManagedKeyPlaintextWithoutPassword(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	s := openStoreAt(t, path, 0)
	k := poolKey("k-plain", WireOpenAI, "http://127.0.0.1:9001")
	k.Key = "sk-plain-material"
	mustPutKey(t, s, k)
	if err := s.Close(); err != nil {
		t.Fatalf("close the seeding boot: %v", err)
	}
	if got := rawColumn(t, path, `SELECT key FROM managed_keys WHERE alias = ?`, "k-plain"); strings.HasPrefix(got, encPrefix) {
		t.Errorf("an unpassworded key rests as %q, want plaintext", got)
	}
}
