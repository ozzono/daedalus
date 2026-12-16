// Credential-at-rest protection (KISS floor): the dash password is the
// cipher key — sha256(password) is the 32-byte AES-256-GCM key, no salt,
// no KDF stretch, no master key, no sidecar files. The sealed state ("a
// password is set") lives in a store_meta table inside the single
// metrics.db: 'sealed = 1' plus a verifier row sealing a fixed constant
// under the current key — the only wrong-password check. A store with no
// sealed row boots plaintext (credential columns read/written raw); one
// with a sealed row boots unlocked when a password is given at boot and
// locked (every credential operation refused) when none is. Losing the
// password loses the managed keys — recovery is re-entering them through
// the dashboard; there is no rotation machinery. `daedalus dash restart
// --reset-pw` replaces the password by wiping managed_keys and sealing
// fresh (seats and assignments survive whole); it also removes any legacy
// <db>.masterkey/<db>.masterbox sidecar — the old box format has no
// migration path other than the reset.
package metricsrelay

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strings"
)

// metaVerifierSecret is the fixed constant sealed under the current
// password as the store's wrong-password check — one row, no box, no file.
const metaVerifierSecret = "daedalus store verifier v1"

// store_meta rows carrying the whole at-rest state.
const (
	metaSealed    = "sealed"
	metaSealedVal = "1"
	metaVerifier  = "verifier"
)

// legacy sidecar suffixes beside the database — the old box format, refused
// loud at boot and removed by `daedalus dash restart --reset-pw`.
const (
	legacyMasterSuffix = ".masterkey"
	legacyBoxSuffix    = ".masterbox"
)

// encPrefix marks a column value as ciphertext. Standard base64 never emits
// ':', so the prefix is unambiguous on read. Only managed_keys.key is
// sealed; seats.secret is plaintext.
const encPrefix = "enc1:"

// errLocked is the locked boot's refusal: a sealed store booted without the
// password holds no AEAD, so every credential operation is refused until
// Unlock.
var errLocked = errors.New("the key store is locked (booted without the password) — restart the dash without --no-auth to enter it, or unlock it on the Keys screen; keys cannot be read or saved while locked")

// ErrWrongPassword is the verifier's wrong-password face — the only
// verifier-probe failure a retry at the prompt can fix.
var ErrWrongPassword = errors.New("metricsrelay: wrong password — the store verifier refused it")

// bootMode is the store's at-rest face, resolved at open and fixed for the
// daemon's life (one password entry per boot).
type bootMode int

const (
	// modePlaintext — no sealed row: credential columns read/written raw,
	// key-serving works, nothing hidden.
	modePlaintext bootMode = iota
	// modeUnlocked — sealed row opened under the boot password: AEAD live,
	// seal/unseal and key-serving work normally.
	modeUnlocked
	// modeLocked — sealed row, no password given: every credential
	// operation refuses until Unlock.
	modeLocked
)

// cipherKey turns an arbitrary password string into the 32-byte AES-256
// key: the one stdlib call of the at-rest floor. No salt, no stretch.
func cipherKey(password string) (key [32]byte) {
	return sha256.Sum256([]byte(password))
}

// newAEAD builds the one AES-256-GCM instance from a 32-byte key.
func newAEAD(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("metricsrelay: cipher key: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("metricsrelay: cipher key gcm: %w", err)
	}
	return aead, nil
}

// Sealed reports whether the store at dbPath carries a sealed row — a
// password is set. Read-only: opens the db and reads store_meta. A store
// not yet initialized (no store_meta table) reports not sealed.
func Sealed(dbPath string) (bool, error) {
	db, err := sql.Open("sqlite", StoreDSN(dbPath))
	if err != nil {
		return false, err
	}
	defer db.Close()
	var v string
	err = db.QueryRow(`SELECT value FROM store_meta WHERE key = ?`, metaSealed).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		if strings.Contains(err.Error(), "no such table") {
			return false, nil
		}
		return false, err
	}
	return v == metaSealedVal, nil
}

// sealVerifier seals the fixed verifier constant under the key and returns
// base64(nonce || GCM ciphertext).
func sealVerifier(key [32]byte) (string, error) {
	aead, err := newAEAD(key[:])
	if err != nil {
		return "", err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", fmt.Errorf("metricsrelay: verifier nonce: %w", err)
	}
	return base64.StdEncoding.EncodeToString(aead.Seal(nonce, nonce, []byte(metaVerifierSecret), nil)), nil
}

// openVerifier opens the stored verifier under the key — ErrWrongPassword
// on a mismatch, a fatal error on a corrupt or missing row.
func openVerifier(value string, key [32]byte) error {
	raw, err := base64.StdEncoding.DecodeString(value)
	if err != nil {
		return fmt.Errorf("metricsrelay: verifier row: %w — corrupt store meta; restore it or run `daedalus dash restart --reset-pw`", err)
	}
	aead, err := newAEAD(key[:])
	if err != nil {
		return err
	}
	ns := aead.NonceSize()
	if len(raw) < ns+aead.Overhead() {
		return fmt.Errorf("metricsrelay: verifier row: %d bytes, want at least %d — corrupt store meta", len(raw), ns+aead.Overhead())
	}
	if _, err := aead.Open(nil, raw[:ns], raw[ns:], nil); err != nil {
		return ErrWrongPassword
	}
	return nil
}

// writeMetaRows upserts the sealed flag and the verifier row under the
// password's key in one transaction — the whole at-rest state.
func writeMetaRows(db *sql.DB, password string, key [32]byte) error {
	verifier, err := sealVerifier(key)
	if err != nil {
		return err
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	upsert := `INSERT INTO store_meta (key, value) VALUES (?, ?)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value`
	if _, err := tx.Exec(upsert, metaSealed, metaSealedVal); err != nil {
		return err
	}
	if _, err := tx.Exec(upsert, metaVerifier, verifier); err != nil {
		return err
	}
	return tx.Commit()
}

// isSealed reads the sealed flag through an open connection.
func isSealed(db *sql.DB) (bool, error) {
	var v string
	err := db.QueryRow(`SELECT value FROM store_meta WHERE key = ?`, metaSealed).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return v == metaSealedVal, nil
}

// verifyPassword opens the verifier row through an open connection under
// the password — ErrWrongPassword on a mismatch.
func verifyPassword(db *sql.DB, password string) error {
	var value string
	err := db.QueryRow(`SELECT value FROM store_meta WHERE key = ?`, metaVerifier).Scan(&value)
	if err != nil {
		return fmt.Errorf("metricsrelay: read store verifier: %w", err)
	}
	return openVerifier(value, cipherKey(password))
}

// VerifyPassword probes the store at dbPath's verifier with a password —
// the CLI prompt's pre-boot check and the UI unlock face. ErrWrongPassword
// on a wrong password (retry at the prompt); anything else is fatal.
func VerifyPassword(dbPath, password string) error {
	db, err := sql.Open("sqlite", StoreDSN(dbPath))
	if err != nil {
		return err
	}
	defer db.Close()
	return verifyPassword(db, password)
}

// ResetPassword replaces the dash password: wipes managed_keys (seats and
// key_assignments survive whole), writes fresh sealed + verifier rows
// under newPw, and removes any legacy .masterkey/.masterbox sidecars.
// Creates the db on a fresh host.
func ResetPassword(dbPath, newPw string) error {
	if newPw == "" {
		return fmt.Errorf("metricsrelay: an empty password never seals the store — enter one")
	}
	db, err := sql.Open("sqlite", StoreDSN(dbPath))
	if err != nil {
		return fmt.Errorf("metricsrelay: open ledger sqlite: %w", err)
	}
	defer db.Close()
	if _, err := db.Exec(relaySchema); err != nil {
		return fmt.Errorf("metricsrelay: init ledger schema: %w", err)
	}
	for _, suf := range []string{legacyMasterSuffix, legacyBoxSuffix} {
		if err := os.Remove(dbPath + suf); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("metricsrelay: remove legacy sidecar %s: %w", dbPath+suf, err)
		}
	}
	if _, err := db.Exec(`DELETE FROM managed_keys`); err != nil {
		return fmt.Errorf("metricsrelay: wipe managed keys: %w", err)
	}
	key := cipherKey(newPw)
	if err := writeMetaRows(db, newPw, key); err != nil {
		return fmt.Errorf("metricsrelay: seal store: %w", err)
	}
	return nil
}

// bootMaster resolves the boot face for the store at dbPath: legacy
// sidecars refuse loud; a sealed store unlocks under the boot password
// (locked when none is given, wrong password fails loud); a store with no
// sealed row boots plaintext, or seals for the first time when a password
// is given (the fresh-host and first-set face).
func bootMaster(db *sql.DB, dbPath, password string) (aead cipher.AEAD, mode bootMode, err error) {
	for _, suf := range []string{legacyMasterSuffix, legacyBoxSuffix} {
		if _, err := os.Stat(dbPath + suf); err == nil {
			return nil, modePlaintext, fmt.Errorf("metricsrelay: legacy at-rest sidecar %s beside the db — the store predates the password-direct model and has no migration path; run `daedalus dash restart --reset-pw` to migrate (it wipes stored keys and seals fresh)", dbPath+suf)
		}
	}
	sealed, err := isSealed(db)
	if err != nil {
		return nil, modePlaintext, err
	}
	if !sealed {
		if password == "" {
			return nil, modePlaintext, nil
		}
		key := cipherKey(password)
		aead, err = newAEAD(key[:])
		if err != nil {
			return nil, modePlaintext, err
		}
		if err := writeMetaRows(db, password, key); err != nil {
			return nil, modePlaintext, err
		}
		return aead, modeUnlocked, nil
	}
	if password == "" {
		return nil, modeLocked, nil
	}
	if err := verifyPassword(db, password); err != nil {
		return nil, modePlaintext, err
	}
	key := cipherKey(password)
	aead, err = newAEAD(key[:])
	if err != nil {
		return nil, modePlaintext, err
	}
	return aead, modeUnlocked, nil
}

// seal encrypts one credential for its column: "enc1:" +
// base64(random-nonce || ciphertext). Plaintext mode passes the value
// through untouched; locked mode refuses. Empty stays empty.
func (s *Store) seal(plain string) (string, error) {
	if plain == "" {
		return "", nil
	}
	s.mu.RLock()
	mode := s.mode
	aead := s.aead
	s.mu.RUnlock()
	switch mode {
	case modePlaintext:
		return plain, nil
	case modeLocked:
		return "", fmt.Errorf("metricsrelay: seal refused: %w", errLocked)
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", fmt.Errorf("metricsrelay: seal nonce: %w", err)
	}
	return encPrefix + base64.StdEncoding.EncodeToString(aead.Seal(nonce, nonce, []byte(plain), nil)), nil
}

// unseal decrypts one column value. Plaintext mode passes non-prefixed
// values through and refuses enc1: rows (stale ciphertext the password
// never sealed); locked mode refuses outright; unlocked mode decrypts
// prefixed values and passes legacy plaintext through.
func (s *Store) unseal(v string) (string, error) {
	s.mu.RLock()
	mode := s.mode
	aead := s.aead
	s.mu.RUnlock()
	switch mode {
	case modePlaintext:
		if strings.HasPrefix(v, encPrefix) {
			return "", fmt.Errorf("metricsrelay: unseal: ciphertext in a plaintext store — a stale row the password never sealed; re-enter the secret")
		}
		return v, nil
	case modeLocked:
		return "", fmt.Errorf("metricsrelay: unseal refused: %w", errLocked)
	}
	if !strings.HasPrefix(v, encPrefix) {
		return v, nil
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(v, encPrefix))
	if err != nil {
		return "", fmt.Errorf("metricsrelay: unseal: %w", err)
	}
	ns := aead.NonceSize()
	if len(raw) < ns+aead.Overhead() {
		return "", fmt.Errorf("metricsrelay: unseal: value too short for nonce+ciphertext")
	}
	plain, err := aead.Open(nil, raw[:ns], raw[ns:], nil)
	if err != nil {
		return "", fmt.Errorf("metricsrelay: unseal: %w (the cipher key changed or was lost? re-enter the secrets)", err)
	}
	return string(plain), nil
}
