package metricsrelay

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The master box's pins (atrest.go/store.go): the dash password's wrap of
// the master key, the three at-rest faces (unciphered / unlocked / locked),
// and the boundary failures — read straight off the files where the store's
// own answers cannot flatter the result.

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

// TestSetPasswordSealsTheBoxAndKeepsServing pins the set face: the box
// appears beside the db (operator-only), the raw keyfile retires, the
// password and the key material appear in neither the box nor any leftover
// file — and the running store serves on, its live key unchanged by the
// wrap.
func TestSetPasswordSealsTheBoxAndKeepsServing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	s := openStoreAt(t, path, 0)
	if HasBox(path) || s.HasPassword() {
		t.Fatal("a fresh store reported a box — the unciphered boot premise is broken")
	}
	k := poolKey("k-seal", WireOpenAI, "http://127.0.0.1:9001")
	k.Key = "sk-seal-key-material"
	mustPutKey(t, s, k)

	const password = "op-seal-passphrase"
	if err := s.SetPassword(password, false); err != nil {
		t.Fatalf("SetPassword: %v", err)
	}

	if !HasBox(path) || !s.HasPassword() {
		t.Error("no box beside the db after SetPassword — the password never landed")
	}
	if s.Locked() {
		t.Error("the set face locked the running store — its live key must keep serving")
	}
	if got, found, err := s.Key("k-seal"); err != nil || !found || got.Key != k.Key {
		t.Errorf("Key after SetPassword = (%+v, %v, %v), want the enrolled key served by the unchanged live key", got, found, err)
	}
	if _, err := os.Stat(path + masterKeySuffix); !os.IsNotExist(err) {
		t.Errorf("the raw keyfile survived the wrap (stat err %v) — the key would stay readable unwrapped on disk", err)
	}
	fi, err := os.Stat(path + masterBoxSuffix)
	if err != nil {
		t.Fatalf("stat the box: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Errorf("box mode = %v, want operator-only 0600", fi.Mode().Perm())
	}
	box, err := os.ReadFile(path + masterBoxSuffix)
	if err != nil {
		t.Fatalf("read the box: %v", err)
	}
	if strings.Contains(string(box), password) || strings.Contains(string(box), k.Key) {
		t.Error("the box file carries the password or the key material verbatim")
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
		if _, _, err := s.Seat("s-boxed"); !errors.Is(err, errLocked) {
			t.Errorf("Seat under the locked boot = %v, want the locked refusal", err)
		}
		if err := s.PutKey(poolKey("k-new", WireOpenAI, "http://127.0.0.1:9002")); !errors.Is(err, errLocked) {
			t.Errorf("PutKey under the locked boot = %v, want the locked refusal", err)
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
		// A fresh seeded store: the outer path is already boxed by the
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

// TestFirstPasswordBootWrapsALegacyStore pins the upgrade face: a standing
// raw-keyfile store booted under a password wraps its key into the box on
// the spot — the raw keyfile retires, the stored credentials survive, and
// the box's verifier probes the password without unwrapping.
func TestFirstPasswordBootWrapsALegacyStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	s := openStoreAt(t, path, 0)
	mustPutKey(t, s, poolKey("k-legacy", WireOpenAI, "http://127.0.0.1:9001"))
	if err := s.Close(); err != nil {
		t.Fatalf("close the legacy boot: %v", err)
	}

	s2, err := OpenStore(path, 0, "boot-passphrase")
	if err != nil {
		t.Fatalf("the first password boot: %v", err)
	}
	defer s2.Close()
	if !HasBox(path) {
		t.Error("the first password boot left no box beside the db")
	}
	if _, err := os.Stat(path + masterKeySuffix); !os.IsNotExist(err) {
		t.Errorf("the raw keyfile survived the first password boot (stat err %v)", err)
	}
	got, found, err := s2.Key("k-legacy")
	if err != nil || !found || got.Key != "sk-pool-k-legacy" {
		t.Errorf("Key across the wrap boot = (%+v, %v, %v), want the enrolled key served", got, found, err)
	}
	if err := VerifyPassword(path, "boot-passphrase"); err != nil {
		t.Errorf("VerifyPassword(right) = %v, want nil", err)
	}
	if err := VerifyPassword(path, "other-passphrase"); err == nil {
		t.Error("VerifyPassword(wrong) = nil, want the verifier's refusal")
	}
}

// TestBootPasswordWrapsALegacyStore pins the boot-time wrap: OpenStore
// under a password over a boxless (raw-keyfile) store seals the box on
// the spot — the keyfile retires, the enrolled credential survives the
// wrap, and the next passwordless boot of the now-boxed store is the
// locked face.
func TestBootPasswordWrapsALegacyStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	const password = "op-bootwrap-passphrase"
	s := openStoreAt(t, path, 0)
	k := poolKey("k-bootwrap", WireOpenAI, "http://127.0.0.1:9001")
	k.Key = "sk-bootwrap-key-material"
	mustPutKey(t, s, k)
	if err := s.Close(); err != nil {
		t.Fatalf("close the seeding boot: %v", err)
	}
	if _, err := os.Stat(path + masterKeySuffix); err != nil {
		t.Fatalf("stat the raw keyfile the seeding boot made: %v", err)
	}

	s2, err := OpenStore(path, 0, password)
	if err != nil {
		t.Fatalf("OpenStore under a fresh password: %v", err)
	}
	if !HasBox(path) || !s2.HasPassword() {
		t.Fatal("a passworded boot over a boxless store sealed no box")
	}
	if s2.Locked() {
		t.Error("the wrapping boot came up locked — it must serve from the live key")
	}
	if got, found, err := s2.Key("k-bootwrap"); err != nil || !found || got.Key != "sk-bootwrap-key-material" {
		t.Errorf("Key after the boot-time wrap = (%+v, %v, %v), want the enrolled key served", got, found, err)
	}
	if err := s2.Close(); err != nil {
		t.Fatalf("close the wrapping boot: %v", err)
	}
	if _, err := os.Stat(path + masterKeySuffix); !os.IsNotExist(err) {
		t.Errorf("the raw keyfile survived the boot-time wrap (stat err %v)", err)
	}

	s3, err := OpenStore(path, 0)
	if err != nil {
		t.Fatalf("OpenStore without the password: %v", err)
	}
	defer s3.Close()
	if !s3.Locked() {
		t.Error("the boxed store's next passwordless boot is not the locked face")
	}
}

// TestSetPasswordAndUnlockRefusals pins the form-level guards: an empty
// password never seals a box, a boxed store takes no second password, a
// locked store has no key to wrap, and a boxless store has nothing to
// unlock.
func TestSetPasswordAndUnlockRefusals(t *testing.T) {
	t.Run("a boxless store has nothing to unlock", func(t *testing.T) {
		s := openTempStore(t, 0)
		if err := s.Unlock("any"); err == nil || !strings.Contains(err.Error(), "no master box") {
			t.Errorf("Unlock on a boxless store = %v, want the no-box refusal", err)
		}
	})

	t.Run("an empty password never seals a box", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		s := openStoreAt(t, path, 0)
		if err := s.SetPassword("", false); err == nil {
			t.Error("SetPassword(\"\") = nil, want the empty-password refusal")
		}
		if HasBox(path) {
			t.Error("an empty password created a box")
		}
	})

	t.Run("a boxed store takes no second password", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "metrics.db")
		const password = "op-first-passphrase"
		seededBoxedStore(t, path, password)
		s, err := OpenStore(path, 0, password)
		if err != nil {
			t.Fatalf("OpenStore under the password: %v", err)
		}
		defer s.Close()
		if err := s.SetPassword("op-second-passphrase", false); err == nil || !strings.Contains(err.Error(), "already exists") {
			t.Errorf("SetPassword on a boxed store = %v, want the box-exists refusal — there is no password change here", err)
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
// the toggle on, every legacy plaintext credential column is sealed at once
// — the plaintext window closes at set time, not on each row's next
// upsert; without it, the legacy rows ride the passthrough as before.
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

	t.Run("the toggle on seals both columns at once", func(t *testing.T) {
		path := seed(t, true)
		if got := rawColumn(t, path, `SELECT key FROM managed_keys WHERE alias = 'k-legacy'`); !strings.HasPrefix(got, encPrefix) {
			t.Errorf("managed_keys.key at rest = %q, want it re-sealed on the toggle's pass", got)
		}
		if got := rawColumn(t, path, `SELECT secret FROM seats WHERE name = 's-legacy'`); !strings.HasPrefix(got, encPrefix) {
			t.Errorf("seats.secret at rest = %q, want it re-sealed on the toggle's pass", got)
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

// TestCorruptBoxFailsLoud pins the box parse's refusals: a truncated box
// and a box with a mangled magic each fail the passworded boot naming the
// corruption — neither can be told from a wrong password at unwrap time, so
// the shape check must come first.
func TestCorruptBoxFailsLoud(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	const password = "op-corrupt-passphrase"
	seededBoxedStore(t, path, password)
	good, err := os.ReadFile(path + masterBoxSuffix)
	if err != nil {
		t.Fatalf("read the good box: %v", err)
	}

	t.Run("a truncated box refuses the boot", func(t *testing.T) {
		if err := os.WriteFile(path+masterBoxSuffix, good[:len(good)-4], 0o600); err != nil {
			t.Fatalf("truncate the box: %v", err)
		}
		_, err := OpenStore(path, 0, password)
		if err == nil {
			t.Fatal("OpenStore over a truncated box opened the store")
		}
		if !strings.Contains(err.Error(), "truncated") {
			t.Errorf("OpenStore over a truncated box = %v, want the loud shape refusal", err)
		}
	})

	t.Run("a box with a foreign magic refuses the boot", func(t *testing.T) {
		mangled := append([]byte("not-the-magic"), good[len(boxMagic):]...)
		if err := os.WriteFile(path+masterBoxSuffix, mangled, 0o600); err != nil {
			t.Fatalf("mangle the box: %v", err)
		}
		_, err := OpenStore(path, 0, password)
		if err == nil {
			t.Fatal("OpenStore over a foreign-magic box opened the store")
		}
		if !strings.Contains(err.Error(), "magic") {
			t.Errorf("OpenStore over a foreign-magic box = %v, want the magic refusal", err)
		}
	})
}

// TestBootTightensALooseBox pins the box's half of the permission pair: a
// box some earlier tool wrote world-readable is tightened to operator-only
// on the next boot, alongside the db and the keyfile.
func TestBootTightensALooseBox(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.db")
	const password = "op-loose-passphrase"
	seededBoxedStore(t, path, password)
	if err := os.Chmod(path+masterBoxSuffix, 0o644); err != nil {
		t.Fatalf("loosen the box: %v", err)
	}

	s, err := OpenStore(path, 0, password)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer s.Close()
	fi, err := os.Stat(path + masterBoxSuffix)
	if err != nil {
		t.Fatalf("stat the box: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Errorf("box mode after the boot = %v, want 0600", fi.Mode().Perm())
	}
}
