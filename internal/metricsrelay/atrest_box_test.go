package metricsrelay

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// openRawDB opens one plain connection over the store file — the at-rest
// view the store's own decode paths never touch (atrest_test.go's shape).
func openRawDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", StoreDSN(path))
	if err != nil {
		t.Fatalf("open the raw sqlite view: %v", err)
	}
	return db
}

// seededBoxedStore opens an unciphered store, enrolls one key and one seat,
// and seals the box under password — the standing state every locked-face
// test starts from. The store is closed before it returns: the caller boots
// its own face over the files.
func seededBoxedStore(t *testing.T, path, password string) {
	t.Helper()
	s := openStoreAt(t, path, 0)
	k := poolKey("k-boxed", WireOpenAI, "http://127.0.0.1:9001")
	k.Key = "sk-boxed-key-material"
	mustPutKey(t, s, k)
	if err := s.PutSeat(Seat{Name: "s-boxed", Secret: "seat-boxed-secret", BoundAlias: "k-boxed", Priority: 1, Enabled: true}); err != nil {
		t.Fatalf("PutSeat: %v", err)
	}
	if err := s.SetPassword(password, false); err != nil {
		t.Fatalf("SetPassword: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close the seeding boot: %v", err)
	}
}

// TestSetPasswordSealsStoreMetaAndKeepsServing pins the set face: SetPassword
// writes the sealed row + verifier into store_meta inside metrics.db, no
// legacy sidecar is created, the sealed store_meta carries neither the
// password nor the key material verbatim, and the running store serves on,
// its live key unchanged by the seal.
func TestSetPasswordSealsStoreMetaAndKeepsServing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	s := openStoreAt(t, path, 0)
	sealed, err := Sealed(path)
	if err != nil {
		t.Fatalf("Sealed: %v", err)
	}
	if sealed || s.HasPassword() {
		t.Fatal("a fresh store reported sealed — the unciphered boot premise is broken")
	}
	k := poolKey("k-seal", WireOpenAI, "http://127.0.0.1:9001")
	k.Key = "sk-seal-key-material"
	mustPutKey(t, s, k)

	const password = "op-seal-passphrase"
	if err := s.SetPassword(password, false); err != nil {
		t.Fatalf("SetPassword: %v", err)
	}

	sealed, err = Sealed(path)
	if err != nil {
		t.Fatalf("Sealed: %v", err)
	}
	if !sealed || !s.HasPassword() {
		t.Error("no sealed row after SetPassword — the password never landed")
	}
	if s.Locked() {
		t.Error("the set face locked the running store — its live key must keep serving")
	}
	if got, found, err := s.Key("k-seal"); err != nil || !found || got.Key != k.Key {
		t.Errorf("Key after SetPassword = (%+v, %v, %v), want the enrolled key served by the unchanged live key", got, found, err)
	}
	for _, suf := range []string{legacyMasterSuffix, legacyBoxSuffix} {
		if _, err := os.Stat(path + suf); !os.IsNotExist(err) {
			t.Errorf("a legacy sidecar survived the seal (stat err %v) — no sidecar beside the db", err)
		}
	}
	if got := rawColumn(t, path, `SELECT value FROM store_meta WHERE key = 'verifier'`); strings.Contains(got, password) || strings.Contains(got, k.Key) {
		t.Error("the sealed store_meta carries the password or the key material verbatim")
	}
}

// TestPasswordBootFaces pins the boot matrix over a sealed store: the right
// password unlocks and the credentials read back across the restart; no
// password boots locked — every credential operation refused (the sealed
// rows and the legacy plaintext passthrough alike) until Unlock — and a
// wrong password fails the boot loud at the verifier.
func TestPasswordBootFaces(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	const password = "op-boot-passphrase"
	seededBoxedStore(t, path, password)

	t.Run("the right password unlocks and reads back", func(t *testing.T) {
		s, err := OpenStore(path, 0, password)
		if err != nil {
			t.Fatalf("OpenStore under the password: %v", err)
		}
		defer s.Close()
		if s.Locked() {
			t.Fatal("a correctly passworded boot came up locked")
		}
		got, found, err := s.Key("k-boxed")
		if err != nil || !found || got.Key != "sk-boxed-key-material" {
			t.Errorf("Key on the passworded boot = (%+v, %v, %v), want the sealed key decrypted", got, found, err)
		}
		st, found, err := s.Seat("s-boxed")
		if err != nil || !found || st.Secret != "seat-boxed-secret" {
			t.Errorf("Seat on the passworded boot = (%+v, %v, %v), want the sealed secret decrypted", st, found, err)
		}
	})

	t.Run("no password boots locked and refuses credentials", func(t *testing.T) {
		s, err := OpenStore(path, 0)
		if err != nil {
			t.Fatalf("OpenStore without a password: %v", err)
		}
		defer s.Close()
		if !s.Locked() {
			t.Fatal("a boxed boot without the password came up unlocked")
		}
		if _, _, err := s.Key("k-boxed"); !errors.Is(err, errLocked) {
			t.Errorf("Key under the locked boot = %v, want the locked refusal", err)
		}
		if err := s.PutKey(poolKey("k-new", WireOpenAI, "http://127.0.0.1:9002")); !errors.Is(err, errLocked) {
			t.Errorf("PutKey under the locked boot = %v, want the locked refusal", err)
		}
		// seats.secret is plaintext in the at-rest model and is served back
		// raw even while locked; only managed keys are refused.
		st, _, err := s.Seat("s-boxed")
		if err != nil || st.Secret != "seat-boxed-secret" {
			t.Errorf("Seat under the locked boot = (%+v, %v), want the plaintext seat served raw", st, err)
		}
		if err := s.Unlock("nope"); err == nil || !strings.Contains(err.Error(), "wrong password") {
			t.Errorf("Unlock(wrong) = %v, want the verifier's wrong-password refusal", err)
		}
		// Unlock is the way back in — until the daemon restarts, one entry
		// per boot.
		if err := s.Unlock(password); err != nil {
			t.Fatalf("Unlock: %v", err)
		}
		if s.Locked() {
			t.Error("the store stayed locked after a good Unlock")
		}
		if got, found, err := s.Key("k-boxed"); err != nil || !found || got.Key != "sk-boxed-key-material" {
			t.Errorf("Key after Unlock = (%+v, %v, %v), want the sealed key served again", got, found, err)
		}
	})

	t.Run("a wrong password fails the boot loud", func(t *testing.T) {
		if _, err := OpenStore(path, 0, "not-the-password"); err == nil {
			t.Fatal("OpenStore under a wrong password opened the store — the verifier never ran")
		} else if !strings.Contains(err.Error(), "wrong password") {
			t.Errorf("OpenStore under a wrong password = %v, want the verifier's refusal", err)
		}
	})

	t.Run("a locked boot refuses even the legacy plaintext passthrough", func(t *testing.T) {
		// A fresh seeded store: the outer path is already sealed by the
		// earlier subtests, and the seed must enroll over an unciphered
		// boot.
		legacyPath := filepath.Join(t.TempDir(), "metrics.db")
		seededBoxedStore(t, legacyPath, password)
		// Re-seed the row as pre-encryption plaintext, bypassing the
		// store's seal — the shape the passthrough served before this
		// change.
		db := openRawDB(t, legacyPath)
		if _, err := db.Exec(`UPDATE managed_keys SET key = 'sk-legacy-plaintext' WHERE alias = 'k-boxed'`); err != nil {
			t.Fatalf("seed the legacy plaintext: %v", err)
		}
		db.Close()

		s, err := OpenStore(legacyPath, 0)
		if err != nil {
			t.Fatalf("OpenStore without a password: %v", err)
		}
		defer s.Close()
		if _, _, err := s.Key("k-boxed"); !errors.Is(err, errLocked) {
			t.Errorf("Key(legacy plaintext row) under the locked boot = %v, want the locked refusal — a locked boot serves no credential material, passthrough included", err)
		}
	})
}

// TestFirstPasswordBootSealsAndVerifies pins the first-password face: a
// store with no sealed row boots plaintext until a password is given, at
// which point it seals (sealed row + verifier), keeps serving the enrolled
// key, and the verifier accepts the new password while refusing a wrong one.
func TestFirstPasswordBootSealsAndVerifies(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	s := openStoreAt(t, path, 0)
	mustPutKey(t, s, poolKey("k-legacy", WireOpenAI, "http://127.0.0.1:9001"))
	if err := s.Close(); err != nil {
		t.Fatalf("close the plaintext boot: %v", err)
	}

	s2, err := OpenStore(path, 0, "boot-passphrase")
	if err != nil {
		t.Fatalf("the first password boot: %v", err)
	}
	defer s2.Close()
	sealed, err := Sealed(path)
	if err != nil {
		t.Fatalf("Sealed: %v", err)
	}
	if !sealed {
		t.Error("the first password boot left no sealed row — the store never sealed")
	}
	for _, suf := range []string{legacyMasterSuffix, legacyBoxSuffix} {
		if _, err := os.Stat(path + suf); !os.IsNotExist(err) {
			t.Errorf("a legacy sidecar survived the first password boot (stat err %v)", err)
		}
	}
	got, found, err := s2.Key("k-legacy")
	if err != nil || !found || got.Key != "sk-pool-k-legacy" {
		t.Errorf("Key across the seal boot = (%+v, %v, %v), want the enrolled key served", got, found, err)
	}
	if err := VerifyPassword(path, "boot-passphrase"); err != nil {
		t.Errorf("VerifyPassword(right) = %v, want nil", err)
	}
	if err := VerifyPassword(path, "other-passphrase"); err == nil {
		t.Error("VerifyPassword(wrong) = nil, want the verifier's refusal")
	}
}

// TestBootPasswordSealsThenLocks pins the boot-time seal: OpenStore under a
// fresh password over a store with no sealed row seals on the spot, serves
// the enrolled key from the live face, and the next passwordless boot of
// the now-sealed store is the locked face. No legacy sidecar is created.
func TestBootPasswordSealsThenLocks(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	const password = "op-bootwrap-passphrase"
	s := openStoreAt(t, path, 0)
	k := poolKey("k-bootwrap", WireOpenAI, "http://127.0.0.1:9001")
	k.Key = "sk-bootwrap-key-material"
	mustPutKey(t, s, k)
	if err := s.Close(); err != nil {
		t.Fatalf("close the seeding boot: %v", err)
	}

	s2, err := OpenStore(path, 0, password)
	if err != nil {
		t.Fatalf("OpenStore under a fresh password: %v", err)
	}
	sealed, err := Sealed(path)
	if err != nil {
		t.Fatalf("Sealed: %v", err)
	}
	if !sealed || !s2.HasPassword() {
		t.Fatal("a passworded boot over a store with no sealed row sealed nothing")
	}
	if s2.Locked() {
		t.Error("the sealing boot came up locked — it must serve from the live key")
	}
	if got, found, err := s2.Key("k-bootwrap"); err != nil || !found || got.Key != "sk-bootwrap-key-material" {
		t.Errorf("Key after the boot-time seal = (%+v, %v, %v), want the enrolled key served", got, found, err)
	}
	if err := s2.Close(); err != nil {
		t.Fatalf("close the sealing boot: %v", err)
	}
	for _, suf := range []string{legacyMasterSuffix, legacyBoxSuffix} {
		if _, err := os.Stat(path + suf); !os.IsNotExist(err) {
			t.Errorf("a legacy sidecar survived the boot-time seal (stat err %v)", err)
		}
	}

	s3, err := OpenStore(path, 0)
	if err != nil {
		t.Fatalf("OpenStore without the password: %v", err)
	}
	defer s3.Close()
	if !s3.Locked() {
		t.Error("the sealed store's next passwordless boot is not the locked face")
	}
}

// TestSetPasswordAndUnlockRefusals pins the form-level guards: an empty
// password never seals a store, a sealed store takes no second password, a
// locked store has no key to wrap, and a store with no sealed row has
// nothing to unlock.
func TestSetPasswordAndUnlockRefusals(t *testing.T) {
	t.Run("a store with no sealed row has nothing to unlock", func(t *testing.T) {
		s := openTempStore(t, 0)
		if err := s.Unlock("any"); err == nil || !strings.Contains(err.Error(), "no password is set") {
			t.Errorf("Unlock on a store with no sealed row = %v, want the no-box refusal", err)
		}
	})

	t.Run("an empty password never seals a store", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		s := openStoreAt(t, path, 0)
		if err := s.SetPassword("", false); err == nil {
			t.Error("SetPassword(\"\") = nil, want the empty-password refusal")
		}
		sealed, _ := Sealed(path)
		if sealed {
			t.Error("an empty password sealed the store")
		}
	})

	t.Run("a sealed store takes no second password", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		const password = "op-first-passphrase"
		seededBoxedStore(t, path, password)
		s, err := OpenStore(path, 0, password)
		if err != nil {
			t.Fatalf("OpenStore under the password: %v", err)
		}
		defer s.Close()
		if err := s.SetPassword("op-second-passphrase", false); err == nil || !strings.Contains(err.Error(), "already set") {
			t.Errorf("SetPassword on a sealed store = %v, want the sealed-row refusal — there is no password change here", err)
		}
	})

	t.Run("a locked store has no key to wrap", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		seededBoxedStore(t, path, "op-locked-passphrase")
		s, err := OpenStore(path, 0)
		if err != nil {
			t.Fatalf("OpenStore without a password: %v", err)
		}
		defer s.Close()
		if err := s.SetPassword("op-locked-passphrase", false); !errors.Is(err, errLocked) {
			t.Errorf("SetPassword under the locked boot = %v, want the locked refusal", err)
		}
	})
}

// TestCipherToggleReSealsLegacyColumns pins the cipher toggle's pass: with
// the toggle on, every legacy plaintext managed key is sealed at once —
// seats are plaintext in the new model and are not re-sealed; without it,
// the legacy rows ride the passthrough as before.
func TestCipherToggleReSealsLegacyColumns(t *testing.T) {
	seed := func(t *testing.T, cipher bool) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "metrics.db")
		s := openStoreAt(t, path, 0)
		mustPutKey(t, s, poolKey("k-legacy", WireOpenAI, "http://127.0.0.1:9001"))
		if err := s.PutSeat(Seat{Name: "s-legacy", BoundAlias: "k-legacy", Priority: 1, Enabled: true}); err != nil {
			t.Fatalf("PutSeat: %v", err)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("close the seeding boot: %v", err)
		}
		db := openRawDB(t, path)
		if _, err := db.Exec(`UPDATE managed_keys SET key = 'sk-legacy-key-plaintext' WHERE alias = 'k-legacy'`); err != nil {
			t.Fatalf("seed the legacy key: %v", err)
		}
		if _, err := db.Exec(`UPDATE seats SET secret = 'seat-legacy-secret-plaintext' WHERE name = 's-legacy'`); err != nil {
			t.Fatalf("seed the legacy secret: %v", err)
		}
		db.Close()
		s2 := openStoreAt(t, path, 0)
		if err := s2.SetPassword("op-cipher-passphrase", cipher); err != nil {
			t.Fatalf("SetPassword: %v", err)
		}
		return path
	}

	t.Run("the toggle on seals the managed key at once", func(t *testing.T) {
		path := seed(t, true)
		if got := rawColumn(t, path, `SELECT key FROM managed_keys WHERE alias = 'k-legacy'`); !strings.HasPrefix(got, encPrefix) {
			t.Errorf("managed_keys.key at rest = %q, want it re-sealed on the toggle's pass", got)
		}
		if got := rawColumn(t, path, `SELECT secret FROM seats WHERE name = 's-legacy'`); got != "seat-legacy-secret-plaintext" {
			t.Errorf("seats.secret at rest = %q, want plaintext (seats are not sealed)", got)
		}
		s, err := OpenStore(path, 0, "op-cipher-passphrase")
		if err != nil {
			t.Fatalf("OpenStore under the password: %v", err)
		}
		defer s.Close()
		got, found, err := s.Key("k-legacy")
		if err != nil || !found || got.Key != "sk-legacy-key-plaintext" {
			t.Errorf("Key = (%+v, %v, %v), want the re-sealed key decrypted", got, found, err)
		}
	})

	t.Run("the toggle off leaves the legacy rows to the passthrough", func(t *testing.T) {
		path := seed(t, false)
		if got := rawColumn(t, path, `SELECT key FROM managed_keys WHERE alias = 'k-legacy'`); strings.HasPrefix(got, encPrefix) {
			t.Errorf("managed_keys.key at rest = %q, want the legacy plaintext untouched without the toggle", got)
		}
	})
}

// TestLegacySidecarRefusesBootNamingResetPw pins the legacy sidecar
// refusal: a pre-password .masterkey/.masterbox beside the db refuses the
// boot loud, naming `daedalus dash restart --reset-pw` as the remedy.
func TestLegacySidecarRefusesBootNamingResetPw(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	s := openStoreAt(t, path, 0)
	if err := s.Close(); err != nil {
		t.Fatalf("close the seeding boot: %v", err)
	}
	if err := os.WriteFile(path+legacyMasterSuffix, []byte("stale key material"), 0o600); err != nil {
		t.Fatalf("seed the legacy sidecar: %v", err)
	}
	_, err := OpenStore(path, 0)
	if err == nil {
		t.Fatal("OpenStore over a legacy sidecar opened the store — the refusal never ran")
	}
	if !strings.Contains(err.Error(), "--reset-pw") {
		t.Errorf("OpenStore over a legacy sidecar = %v, want the refusal naming --reset-pw", err)
	}
}
