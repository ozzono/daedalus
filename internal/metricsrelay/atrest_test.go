package metricsrelay

import (
	"crypto/rand"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The credential-at-rest pins (atrest.go): the master keyfile's lifecycle
// beside the db, the credential columns resting as ciphertext, the legacy
// plaintext passthrough, and the lost/wrong keyfile failures — read
// straight off the sqlite file where the store's own decode paths cannot
// flatter the answer.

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

// rawFileBytes returns the database file's bytes plus its WAL sidecar's —
// every place sqlite may be parking the row right now.
func rawFileBytes(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if wal, err := os.ReadFile(path + "-wal"); err == nil {
		data = append(data, wal...)
	}
	return data
}

// randBytes fills n bytes from crypto/rand — the stand-in keyfile content.
func randBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

// TestOpenStoreBootstrapsMasterKeyfile pins the keyfile's lifecycle: the
// first open creates <db>.masterkey (32 random bytes, operator-only), and
// the next boot reuses that key file byte for byte — a regenerated key
// would orphan every ciphertext already stored.
func TestOpenStoreBootstrapsMasterKeyfile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	s := openStoreAt(t, path, 0)

	kf := path + masterKeySuffix
	fi, err := os.Stat(kf)
	if err != nil {
		t.Fatalf("the master keyfile beside the db: %v", err)
	}
	if fi.Size() != masterKeyLen {
		t.Errorf("keyfile size = %d, want %d (one AES-256 key)", fi.Size(), masterKeyLen)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Errorf("keyfile mode = %v, want operator-only 0600", fi.Mode().Perm())
	}
	first, err := os.ReadFile(kf)
	if err != nil {
		t.Fatalf("read the keyfile: %v", err)
	}
	s.Close()

	s2 := openStoreAt(t, path, 0)
	defer s2.Close()
	second, err := os.ReadFile(kf)
	if err != nil {
		t.Fatalf("read the keyfile after the reopen: %v", err)
	}
	if string(first) != string(second) {
		t.Error("the second boot regenerated the master keyfile — every stored ciphertext would orphan")
	}
}

// TestCredentialColumnsRestAsCiphertext pins the at-rest shape: after a
// PutKey and a PutSeat the key and secret columns hold "enc1:"-prefixed
// ciphertext — the plaintexts appear in neither the columns nor the raw
// database bytes — while the store's reads hand the plaintexts back.
func TestCredentialColumnsRestAsCiphertext(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	s := openStoreAt(t, path, 0)

	keyMaterial := "sk-live-secret-the-round-must-not-store-verbatim"
	alias := "k-atrest"
	k := poolKey(alias, WireOpenAI, "http://127.0.0.1:9001")
	k.Key = keyMaterial
	mustPutKey(t, s, k)

	seatBearer := "seat-bearer-secret-never-plaintext-on-disk"
	if err := s.PutSeat(Seat{Name: "s-atrest", Secret: seatBearer, BoundAlias: alias, Priority: 1, Enabled: true}); err != nil {
		t.Fatalf("PutSeat: %v", err)
	}

	storedKey := rawColumn(t, path, `SELECT key FROM managed_keys WHERE alias = ?`, alias)
	if !strings.HasPrefix(storedKey, encPrefix) {
		t.Errorf("managed_keys.key at rest = %q, want an %q ciphertext", storedKey, encPrefix)
	}
	if strings.Contains(storedKey, keyMaterial) {
		t.Error("managed_keys.key at rest carries the plaintext")
	}
	storedSecret := rawColumn(t, path, `SELECT secret FROM seats WHERE name = ?`, "s-atrest")
	if !strings.HasPrefix(storedSecret, encPrefix) {
		t.Errorf("seats.secret at rest = %q, want an %q ciphertext", storedSecret, encPrefix)
	}
	if strings.Contains(storedSecret, seatBearer) {
		t.Error("seats.secret at rest carries the plaintext")
	}
	if blob := rawFileBytes(t, path); strings.Contains(string(blob), keyMaterial) || strings.Contains(string(blob), seatBearer) {
		t.Error("a plaintext credential is readable in the raw database bytes")
	}

	got, found, err := s.Key(alias)
	if err != nil || !found {
		t.Fatalf("Key(%s) = (%v, %v, err %v), want the sealed key back", alias, got, found, err)
	}
	if got.Key != keyMaterial {
		t.Errorf("Key(%s).Key = %q, want the plaintext through the unseal", alias, got.Key)
	}
	st, found, err := s.Seat("s-atrest")
	if err != nil || !found {
		t.Fatalf("Seat(s-atrest) = (%v, %v, err %v), want the seat back", st, found, err)
	}
	if st.Secret != seatBearer {
		t.Errorf("Seat(s-atrest).Secret = %q, want the plaintext through the unseal", st.Secret)
	}
}

// TestCredentialsRoundTripThroughReopen pins the durability face of the
// at-rest pair: credentials sealed under one boot's keyfile read back as
// plaintext through a fresh OpenStore on the next boot — the daemon
// restart path, the round-trip the persistence exists for — and the raw
// file still carries no plaintext after it.
func TestCredentialsRoundTripThroughReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	s := openStoreAt(t, path, 0)

	keyMaterial := "sk-live-cross-boot-roundtrip-key-material"
	seatBearer := "seat-bearer-cross-boot-roundtrip-secret"
	alias := "k-reopen"
	k := poolKey(alias, WireOpenAI, "http://127.0.0.1:9001")
	k.Key = keyMaterial
	mustPutKey(t, s, k)
	if err := s.PutSeat(Seat{Name: "s-reopen", Secret: seatBearer, BoundAlias: alias, Priority: 2, Enabled: true}); err != nil {
		t.Fatalf("PutSeat: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close boot one: %v", err)
	}

	s2 := openStoreAt(t, path, 0) // a fresh OpenStore over the persisted keyfile
	defer s2.Close()

	got, found, err := s2.Key(alias)
	if err != nil || !found {
		t.Fatalf("Key(%s) on the second boot = (%v, %v, %v), want the row back", alias, got, found, err)
	}
	if got.Key != keyMaterial {
		t.Errorf("Key(%s).Key on the second boot = %q, want the plaintext decrypted under the persisted keyfile", alias, got.Key)
	}
	st, found, err := s2.Seat("s-reopen")
	if err != nil || !found {
		t.Fatalf("Seat(s-reopen) on the second boot = (%v, %v, %v), want the seat back", st, found, err)
	}
	if st.Secret != seatBearer {
		t.Errorf("Seat(s-reopen).Secret on the second boot = %q, want the plaintext decrypted under the persisted keyfile", st.Secret)
	}
	if blob := rawFileBytes(t, path); strings.Contains(string(blob), keyMaterial) || strings.Contains(string(blob), seatBearer) {
		t.Error("a plaintext credential is readable in the raw database bytes after the reopen")
	}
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

// TestLegacyPlaintextColumnPassthrough pins the pre-encryption rows'
// migration face: a column value without the enc1: prefix reads back
// as-is, and that row's next upsert re-seals it — the standing file keeps
// serving across the upgrade without a rewrite pass.
func TestLegacyPlaintextColumnPassthrough(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	s := openStoreAt(t, path, 0)

	alias := "k-legacy"
	mustPutKey(t, s, poolKey(alias, WireOpenAI, "http://127.0.0.1:9001"))
	legacy := "sk-plaintext-from-before-encryption-landed"
	db, err := sql.Open("sqlite", StoreDSN(path))
	if err != nil {
		t.Fatalf("open the raw sqlite view: %v", err)
	}
	if _, err := db.Exec(`UPDATE managed_keys SET key = ? WHERE alias = ?`, legacy, alias); err != nil {
		t.Fatalf("seed the legacy plaintext: %v", err)
	}
	db.Close()

	got, found, err := s.Key(alias)
	if err != nil || !found {
		t.Fatalf("Key(%s) = (%v, %v, err %v), want the legacy row through", alias, got, found, err)
	}
	if got.Key != legacy {
		t.Errorf("Key(%s).Key = %q, want the legacy plaintext passed through unmodified", alias, got.Key)
	}

	// The next upsert re-seals: the column lands prefixed again.
	mustPutKey(t, s, got)
	if stored := rawColumn(t, path, `SELECT key FROM managed_keys WHERE alias = ?`, alias); !strings.HasPrefix(stored, encPrefix) {
		t.Errorf("the re-upserted column = %q, want it re-sealed under %q", stored, encPrefix)
	}
}

// TestMasterKeyfileSwapAndLossFailReadsLoud pins the keyfile-boundary
// failures: a swapped keyfile (or a lost one, replaced by a fresh
// generation) leaves every stored credential unreadable — the read fails
// naming the keyfile rather than serving wrong or silently empty.
func TestMasterKeyfileSwapAndLossFailReadsLoud(t *testing.T) {
	t.Run("a swapped keyfile cannot decrypt", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		s := openStoreAt(t, path, 0)
		mustPutKey(t, s, poolKey("k-swapped", WireOpenAI, "http://127.0.0.1:9001"))
		s.Close()

		if err := os.WriteFile(path+masterKeySuffix, randBytes(t, masterKeyLen), 0o600); err != nil {
			t.Fatalf("swap the keyfile: %v", err)
		}
		s2 := openStoreAt(t, path, 0)
		defer s2.Close()
		_, _, err := s2.Key("k-swapped")
		if err == nil || !strings.Contains(err.Error(), "master keyfile") {
			t.Errorf("Key under a swapped keyfile = %v, want a failure naming the keyfile", err)
		}
	})

	t.Run("a lost keyfile regenerates but orphans the stored reads", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		s := openStoreAt(t, path, 0)
		mustPutKey(t, s, poolKey("k-lost", WireOpenAI, "http://127.0.0.1:9001"))
		s.Close()

		if err := os.Remove(path + masterKeySuffix); err != nil {
			t.Fatalf("lose the keyfile: %v", err)
		}
		s2 := openStoreAt(t, path, 0)
		defer s2.Close()
		if _, _, err := s2.Key("k-lost"); err == nil {
			t.Error("Key under a freshly generated keyfile = no error, want the orphaned-ciphertext failure")
		}
	})
}

// TestWrongSizedMasterKeyfileRefusedAtOpen pins the loud refusal on a
// truncated keyfile: the open fails naming the file and the size, and it
// never re-keys — a silent re-key would orphan every stored ciphertext
// while looking healthy.
func TestWrongSizedMasterKeyfileRefusedAtOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	kf := path + masterKeySuffix
	truncated := randBytes(t, 17)
	if err := os.WriteFile(kf, truncated, 0o600); err != nil {
		t.Fatalf("seed the truncated keyfile: %v", err)
	}

	if _, err := OpenStore(path, 0); err == nil {
		t.Fatal("OpenStore with a 17-byte keyfile = no error, want the loud refusal")
	} else {
		msg := err.Error()
		if !strings.Contains(msg, kf) {
			t.Errorf("OpenStore error %q does not name the keyfile %q", msg, kf)
		}
		if !strings.Contains(msg, "want 32") {
			t.Errorf("OpenStore error %q does not name the wanted size", msg)
		}
	}
	got, err := os.ReadFile(kf)
	if err != nil || string(got) != string(truncated) {
		t.Errorf("the refused keyfile changed on disk (%v, %d bytes), want it untouched — no silent re-key", err, len(got))
	}
}

// TestBootTightensALooseMasterKeyfile pins the permission pair: a keyfile
// some earlier tool wrote world-readable is tightened to operator-only on
// the next boot, alongside the db — the outer boundary re-enforced every
// open, not just at creation.
func TestBootTightensALooseMasterKeyfile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	kf := path + masterKeySuffix
	if err := os.WriteFile(kf, randBytes(t, masterKeyLen), 0o644); err != nil {
		t.Fatalf("seed a loose keyfile: %v", err)
	}

	s := openStoreAt(t, path, 0)
	defer s.Close()
	fi, err := os.Stat(kf)
	if err != nil {
		t.Fatalf("stat the keyfile: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Errorf("keyfile mode after the boot = %v, want 0600", fi.Mode().Perm())
	}
}
