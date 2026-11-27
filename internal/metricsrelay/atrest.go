// Credential-at-rest protection (Q1-A/Q2-A): managed_keys.key and
// seats.secret are AES-256-GCM ciphertext under a master key kept OUT of
// the database — 32 crypto/rand bytes in a 0600 file beside it,
// bootstrapped on first open and chmodded operator-only on every boot.
// Ruling on the task brief's Q1-B passphrase stamp: superseded — the
// db-file-alone threat model and the no-secret round-trip test pins are
// met only by the persisted keyfile; a per-boot passphrase buys nothing
// (the brief's own recommendation line agreed).
// The threat model: whoever holds the db file alone reads only noise;
// key material exists as plaintext only in process memory. Losing the
// master keyfile loses the ciphertexts with it — the recovery path is
// re-entering the keys through the dashboard (no rotation machinery: no
// foreseen user, Q4-A).
package metricsrelay

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strings"
)

// masterKeySuffix names the master keyfile beside the database file
// (<db>.masterkey): one secret per db, same operator-only directory.
const masterKeySuffix = ".masterkey"

// masterKeyLen is the AES-256 key size; the keyfile is exactly this.
const masterKeyLen = 32

// encPrefix marks a column value as ciphertext. The columns also carry
// legacy plaintext (rows written before encryption landed): standard
// base64 never emits ':', so the prefix is unambiguous on read.
const encPrefix = "enc1:"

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

// loadMasterAEAD bootstraps the master keyfile beside the database and
// wires it into the one AES-256-GCM instance the store seals and unseals
// with. First open creates the file (32 fresh random bytes, 0600); later
// boots read it back. A wrong-sized file is refused loud, never re-keyed
// — a silent re-key would orphan every stored ciphertext.
func loadMasterAEAD(dbPath string) (cipher.AEAD, error) {
	kf := dbPath + masterKeySuffix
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

// seal encrypts one credential for its column: "enc1:" +
// base64(random-nonce || ciphertext). Empty stays empty — an open seat
// stores no secret, and a marker around "" would imply one existed.
func (s *Store) seal(plain string) (string, error) {
	if plain == "" {
		return "", nil
	}
	nonce := make([]byte, s.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", fmt.Errorf("metricsrelay: seal nonce: %w", err)
	}
	return encPrefix + base64.StdEncoding.EncodeToString(s.aead.Seal(nonce, nonce, []byte(plain), nil)), nil
}

// unseal decrypts one column value. A value without the enc1: prefix is
// legacy plaintext (pre-encryption rows): passed through as-is and
// re-encrypted on that row's next upsert.
func (s *Store) unseal(v string) (string, error) {
	if !strings.HasPrefix(v, encPrefix) {
		return v, nil
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(v, encPrefix))
	if err != nil {
		return "", fmt.Errorf("metricsrelay: unseal: %w", err)
	}
	ns := s.aead.NonceSize()
	if len(raw) < ns+s.aead.Overhead() {
		return "", fmt.Errorf("metricsrelay: unseal: value too short for nonce+ciphertext")
	}
	plain, err := s.aead.Open(nil, raw[:ns], raw[ns:], nil)
	if err != nil {
		return "", fmt.Errorf("metricsrelay: unseal: %w (master keyfile changed or lost? restore it or re-enter the secrets)", err)
	}
	return string(plain), nil
}
