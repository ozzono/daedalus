// Credential-at-rest protection (Q1-A/Q2-A, dash-key supersession): the
// managed_keys.key and seats.secret columns are AES-256-GCM ciphertext
// under a master key kept OUT of the database — 32 crypto/rand bytes. The
// master key's own at-rest face is the dash key (password): it is stored
// wrapped in a <db>.masterbox under a PBKDF2-SHA256 key derived from the
// password (600k iterations, 16-byte salt, 32-byte output — stdlib
// crypto/pbkdf2 before any dependency), with a verifier blob proving the
// password without unwrapping the master key. This supersedes the Q1-B
// ruling ("a per-boot passphrase buys nothing") — maintainer's call on the
// dash-key task: the password also gates the Keys screen and is required
// for workers to spend keys, so the passphrase now buys a gate plus a
// wrapped key at rest. Legacy stores keep the raw <db>.masterkey file
// (0600, bootstrapped on first open) until a password lands; the first
// password boot or password-set wraps the raw file into the box and
// removes it once the box verifies. An empty password never creates a
// box: a boxless store boots unciphered (the pre-password behavior), a
// boxed store booted without the password boots locked — no AEAD, every
// seal/unseal and key-serving refused until it is unlocked.
// The threat model: whoever holds the db file alone reads only noise; with
// a password set, the db plus the box still read as noise without it.
// Key material exists as plaintext only in process memory. Losing the box
// (and the password with it) loses the ciphertexts — the recovery path is
// re-entering the keys through the dashboard (no rotation machinery: no
// foreseen user, Q4-A).
package metricsrelay

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strings"
)

// masterKeySuffix names the legacy raw master keyfile beside the database
// (<db>.masterkey): one secret per db, same operator-only directory. It is
// the pre-password store face; a password boot wraps it into the box and
// removes it.
const masterKeySuffix = ".masterkey"

// masterBoxSuffix names the password-wrapped master keyfile (<db>.masterbox):
// the at-rest face a password is set for. Presence decides the boot mode.
const masterBoxSuffix = ".masterbox"

// masterKeyLen is the AES-256 key size; the keyfile is exactly this.
const masterKeyLen = 32

// The box's crypto parameters: the KDF ladder's decided rung (stdlib
// crypto/pbkdf2, SHA-256, 600k iterations) and the salt/wrap sizes. The
// magic pins the format so a future revision can refuse an old box loud.
const (
	boxMagic          = "daedalus-masterbox1"
	boxSaltLen        = 16
	boxKDFIterations  = 600_000
	boxWrapNonceLen   = 12
	boxVerifierSecret = "daedalus masterbox verifier v1"
)

// encPrefix marks a column value as ciphertext. The columns also carry
// legacy plaintext (rows written before encryption landed): standard
// base64 never emits ':', so the prefix is unambiguous on read.
const encPrefix = "enc1:"

// errLocked is the locked boot's refusal: the box exists but no password
// was given, so the master key is wrapped away and every credential
// operation is refused until the store is unlocked.
var errLocked = errors.New("the key store is locked (booted without the password) — restart the dash without --no-auth to enter it, or unlock it on the Keys screen; keys cannot be read or saved while locked")

// ErrWrongPassword is the box verifier's wrong-password face — the only
// box-probe failure a retry at the prompt can fix. Every other box error
// (a missing, truncated, or foreign box) is fatal: the verifier alone
// distinguishes a wrong password from a box that cannot be opened at all.
var ErrWrongPassword = errors.New("metricsrelay: wrong password — the master box verifier refused it")

// writeExcl creates path 0600 and writes b, refusing to overwrite.
func writeExcl(path string, b []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// newAEAD builds the one AES-256-GCM instance from a 32-byte key.
func newAEAD(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("metricsrelay: master key: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("metricsrelay: master key gcm: %w", err)
	}
	return aead, nil
}

// bootstrapRawKey resolves the legacy raw master keyfile beside the
// database. First open creates the file (32 fresh random bytes, 0600);
// later boots read it back. A wrong-sized file is refused loud, never
// re-keyed — a silent re-key would orphan every stored ciphertext.
func bootstrapRawKey(kf string) ([]byte, error) {
	key, err := os.ReadFile(kf)
	if errors.Is(err, os.ErrNotExist) {
		key = make([]byte, masterKeyLen)
		if _, err := rand.Read(key); err != nil {
			return nil, fmt.Errorf("metricsrelay: generate master key: %w", err)
		}
		// Exclusive create, then re-read on loss: two boots racing the
		// same fresh db must not clobber the winner's keyfile — that
		// would orphan every ciphertext the loser's store writes after.
		err = writeExcl(kf, key)
		if errors.Is(err, os.ErrExist) {
			key, err = os.ReadFile(kf)
		}
		if err != nil {
			return nil, fmt.Errorf("metricsrelay: master keyfile %s: %w", kf, err)
		}
	} else if err != nil {
		return nil, fmt.Errorf("metricsrelay: read master keyfile %s: %w", kf, err)
	}
	if len(key) != masterKeyLen {
		return nil, fmt.Errorf("metricsrelay: master keyfile %s: %d bytes, want %d — a truncated or hand-edited keyfile cannot decrypt the stored secrets; restore it or delete it and re-enter the keys", kf, len(key), masterKeyLen)
	}
	return key, nil
}

// boxPath names the master box beside the database.
func boxPath(dbPath string) string { return dbPath + masterBoxSuffix }

// HasBox reports whether the store at dbPath carries a password-wrapped
// master box — the CLI prompt's boot-matrix read (boxed stores prompt to
// unlock; boxless ones may boot unciphered on a blank answer).
func HasBox(dbPath string) bool {
	_, err := os.Stat(boxPath(dbPath))
	return err == nil
}

// boxLayout is a parsed master box. The file is fixed-shape:
// magic || salt(16) || verifier(12+ct) || wrap-nonce(12) || wrapped(48),
// where ct = len(boxVerifierSecret)+16 and the wrapped master key seals
// to 32+16 under GCM.
type boxLayout struct {
	salt      []byte
	verifier  []byte // nonce || GCM ct of boxVerifierSecret
	wrapNonce []byte
	wrapped   []byte // nonce-stripped GCM ct of the master key
}

// parseBox slices a box file into its fixed-shape fields, refusing
// anything that does not add up loud — a truncated or hand-edited box
// cannot be told from a wrong password at unwrap time.
func parseBox(raw []byte) (*boxLayout, error) {
	if !strings.HasPrefix(string(raw), boxMagic) {
		return nil, fmt.Errorf("metricsrelay: master box: bad magic — not a %s file", boxMagic)
	}
	b := raw[len(boxMagic):]
	verCT := len(boxVerifierSecret) + 16
	need := boxSaltLen + boxWrapNonceLen + verCT + boxWrapNonceLen + masterKeyLen + 16
	if len(b) != need {
		return nil, fmt.Errorf("metricsrelay: master box: %d bytes after the magic, want %d — the box is truncated or hand-edited; restore it or delete it and re-enter the keys", len(b), need)
	}
	return &boxLayout{
		salt:      b[:boxSaltLen],
		verifier:  b[boxSaltLen : boxSaltLen+boxWrapNonceLen+verCT],
		wrapNonce: b[boxSaltLen+boxWrapNonceLen+verCT : boxSaltLen+boxWrapNonceLen+verCT+boxWrapNonceLen],
		wrapped:   b[boxSaltLen+boxWrapNonceLen+verCT+boxWrapNonceLen:],
	}, nil
}

// boxWrapKey derives the box's wrap key from the password and salt — the
// decided KDF rung: stdlib crypto/pbkdf2, SHA-256, 600k iterations,
// 32-byte output.
func boxWrapKey(password string, salt []byte) ([]byte, error) {
	k, err := pbkdf2.Key(sha256.New, password, salt, boxKDFIterations, masterKeyLen)
	if err != nil {
		return nil, fmt.Errorf("metricsrelay: kdf: %w", err)
	}
	return k, nil
}

// openBoxAEAD derives the wrap key and parses the box in one step — the
// shared front door of the verifier probe and the full unwrap.
func openBoxAEAD(dbPath, password string) (cipher.AEAD, *boxLayout, error) {
	raw, err := os.ReadFile(boxPath(dbPath))
	if err != nil {
		return nil, nil, fmt.Errorf("metricsrelay: read master box %s: %w", boxPath(dbPath), err)
	}
	box, err := parseBox(raw)
	if err != nil {
		return nil, nil, err
	}
	aead, err := boxAEAD(password, box.salt)
	if err != nil {
		return nil, nil, err
	}
	return aead, box, nil
}

// boxAEAD builds the wrap AEAD for a box's derived key.
func boxAEAD(password string, salt []byte) (cipher.AEAD, error) {
	k, err := boxWrapKey(password, salt)
	if err != nil {
		return nil, err
	}
	return newAEAD(k)
}

// openBox unwraps the master key from the box under password: the
// verifier opens first (proving the password without touching the master
// key), then the wrap opens. A verifier failure is the wrong-password
// face — one clear error, no lockout counter (local tool posture).
func openBox(dbPath, password string) ([]byte, error) {
	aead, box, err := openBoxAEAD(dbPath, password)
	if err != nil {
		return nil, err
	}
	if _, err := aead.Open(nil, box.verifier[:boxWrapNonceLen], box.verifier[boxWrapNonceLen:], nil); err != nil {
		return nil, ErrWrongPassword
	}
	key, err := aead.Open(nil, box.wrapNonce, box.wrapped, nil)
	if err != nil {
		return nil, fmt.Errorf("metricsrelay: master box unwrap failed: %w (a corrupt box cannot be opened; restore it or delete it and re-enter the keys)", err)
	}
	if len(key) != masterKeyLen {
		return nil, fmt.Errorf("metricsrelay: master box unwrap: %d bytes, want %d", len(key), masterKeyLen)
	}
	return key, nil
}

// VerifyPassword probes a box with a password through its verifier alone —
// the CLI prompt's pre-boot check, so a wrong password retries at the
// prompt instead of dying inside the daemon's log.
func VerifyPassword(dbPath, password string) error {
	aead, box, err := openBoxAEAD(dbPath, password)
	if err != nil {
		return err
	}
	if _, err := aead.Open(nil, box.verifier[:boxWrapNonceLen], box.verifier[boxWrapNonceLen:], nil); err != nil {
		return ErrWrongPassword
	}
	return nil
}

// buildBox wraps masterKey under password into the box beside the db: a
// fresh salt per box, the verifier sealing the fixed constant, the wrap
// sealing the master key. The box is verified by opening it back before
// the legacy raw keyfile (when one stands) is removed — the box proves it
// holds the password's key before the only other copy of the master key
// leaves the disk.
func buildBox(dbPath, password string, masterKey []byte) error {
	salt := make([]byte, boxSaltLen)
	if _, err := rand.Read(salt); err != nil {
		return fmt.Errorf("metricsrelay: box salt: %w", err)
	}
	aead, err := boxAEAD(password, salt)
	if err != nil {
		return err
	}
	raw := make([]byte, 0, len(boxMagic)+boxSaltLen+boxWrapNonceLen+len(boxVerifierSecret)+16+boxWrapNonceLen+masterKeyLen+16)
	raw = append(raw, boxMagic...)
	raw = append(raw, salt...)
	vn := make([]byte, boxWrapNonceLen)
	if _, err := rand.Read(vn); err != nil {
		return fmt.Errorf("metricsrelay: box verifier nonce: %w", err)
	}
	// Seal appends ciphertext only — each nonce is stored ahead of its
	// blob, the layout parseBox slices back apart.
	raw = append(raw, vn...)
	raw = aead.Seal(raw, vn, []byte(boxVerifierSecret), nil)
	wn := make([]byte, boxWrapNonceLen)
	if _, err := rand.Read(wn); err != nil {
		return fmt.Errorf("metricsrelay: box wrap nonce: %w", err)
	}
	raw = append(raw, wn...)
	raw = aead.Seal(raw, wn, masterKey, nil)

	bp := boxPath(dbPath)
	// Exclusive create: a second password-set racing the first must not
	// clobber the winner's box (its raw keyfile is already gone).
	if err := writeExcl(bp, raw); err != nil {
		if errors.Is(err, os.ErrExist) {
			return fmt.Errorf("metricsrelay: master box %s already exists — a password is already set", bp)
		}
		return fmt.Errorf("metricsrelay: write master box %s: %w", bp, err)
	}
	// Verify before the raw keyfile goes: open the just-written box back
	// and check the unwrap against the key it was built from. The KDF
	// cost is paid once per password-set; the guarantee is that the box
	// on disk opens to the master key the running store still holds.
	got, err := openBox(dbPath, password)
	if err != nil {
		os.Remove(bp)
		return fmt.Errorf("metricsrelay: verify master box %s: %w", bp, err)
	}
	if string(got) != string(masterKey) {
		os.Remove(bp)
		return fmt.Errorf("metricsrelay: verify master box %s: unwrapped key mismatch", bp)
	}
	if err := os.Remove(dbPath + masterKeySuffix); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("metricsrelay: remove legacy master keyfile %s: %w (the box is set and verified — remove the raw keyfile by hand)", dbPath+masterKeySuffix, err)
	}
	return nil
}

// bootMaster resolves the boot face for the store at dbPath and returns
// the AEAD with the live master key: boxed stores unlock under the
// password (locked when none is given), boxless ones bootstrap the legacy
// raw keyfile — and a non-empty password wraps that key into a box on the
// spot (the first password boot of a legacy store). A nil AEAD with no
// error is the locked face; the caller wires a store that refuses every
// credential operation.
func bootMaster(dbPath, password string) (cipher.AEAD, []byte, error) {
	if HasBox(dbPath) {
		if password == "" {
			return nil, nil, nil
		}
		key, err := openBox(dbPath, password)
		if err != nil {
			return nil, nil, err
		}
		aead, err := newAEAD(key)
		if err != nil {
			return nil, nil, err
		}
		return aead, key, nil
	}
	key, err := bootstrapRawKey(dbPath + masterKeySuffix)
	if err != nil {
		return nil, nil, err
	}
	if password != "" {
		if err := buildBox(dbPath, password, key); err != nil {
			return nil, nil, err
		}
	}
	aead, err := newAEAD(key)
	if err != nil {
		return nil, nil, err
	}
	return aead, key, nil
}

// seal encrypts one credential for its column: "enc1:" +
// base64(random-nonce || ciphertext). Empty stays empty — an open seat
// stores no secret, and a marker around "" would imply one existed.
// Locked stores refuse: there is no AEAD to seal under.
func (s *Store) seal(plain string) (string, error) {
	if plain == "" {
		return "", nil
	}
	aead, _, ok := s.atRest()
	if !ok {
		return "", fmt.Errorf("metricsrelay: seal refused: %w", errLocked)
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", fmt.Errorf("metricsrelay: seal nonce: %w", err)
	}
	return encPrefix + base64.StdEncoding.EncodeToString(aead.Seal(nonce, nonce, []byte(plain), nil)), nil
}

// unseal decrypts one column value. A value without the enc1: prefix is
// legacy plaintext (pre-encryption rows): passed through as-is and
// re-encrypted on that row's next upsert. Locked stores refuse the read
// outright — the passthrough included: a locked boot serves no credential
// material, not even the pre-encryption rows.
func (s *Store) unseal(v string) (string, error) {
	aead, _, ok := s.atRest()
	if !ok {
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
		return "", fmt.Errorf("metricsrelay: unseal: %w (master keyfile changed or lost? restore it or re-enter the secrets)", err)
	}
	return string(plain), nil
}
