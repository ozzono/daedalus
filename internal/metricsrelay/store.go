// The ledger's sqlite representation: the relay_entries table in the
// shared metrics database — the ring's replacement (Q7, shared-metrics-db
// design). One row per recorded provider request, the json-tagged Entry
// fields as columns, At indexed for the age prune and the ascending
// walks. The golens-metrics embed opens its own connections to the same
// file (its tables are black-box); this package owns only its namespaced
// tables and touches nothing else in the database. The managed key pool's
// persistent state lives beside the ledger in the same file — managed_keys
// (the enrolled keys, dry state included), key_assignments (the pool
// workers' locality hints), and seats (the static seat bindings) — config
// state the age pruner never sweeps, unlike the ledger rows it exists to
// bound.
package metricsrelay

import (
	"crypto/cipher"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	// The pure-Go sqlite driver the golens-metrics embed already requires —
	// no new dependency, one driver serving both owners' connections.
	_ "modernc.org/sqlite"
)

// relaySchema is this package's namespaced slice of the shared database:
// the ledger's relay_entries and the per-round capture's relay_captures
// (one row per keyed round, the capture's last-write-wins as a primary
// key). Costs stay out of the rows: CostUSD is the reserved zero it has
// always been (the package comment) — the column only keeps a row's
// round-trip faithful to its Entry.
const relaySchema = `
CREATE TABLE IF NOT EXISTS relay_entries (
    at INTEGER NOT NULL,
    worker TEXT NOT NULL,
    queue TEXT NOT NULL,
    alias TEXT NOT NULL,
    wire TEXT NOT NULL,
    task TEXT NOT NULL,
    role TEXT NOT NULL,
    round TEXT NOT NULL,
    model TEXT NOT NULL,
    input_tokens INTEGER NOT NULL,
    output_tokens INTEGER NOT NULL,
    cache_read_tokens INTEGER NOT NULL,
    cache_write_tokens INTEGER NOT NULL,
    cost_usd REAL NOT NULL,
    duration_ms INTEGER NOT NULL,
    status INTEGER NOT NULL,
    source TEXT NOT NULL,
    -- consumer_type postdates the table; DEFAULT '' keeps this face
    -- fresh-loadable while migrate's ALTER below covers standing files.
    consumer_type TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_relay_entries_at ON relay_entries(at);
CREATE INDEX IF NOT EXISTS idx_relay_entries_worker ON relay_entries(worker, at);
CREATE TABLE IF NOT EXISTS relay_captures (
    task TEXT NOT NULL,
    role TEXT NOT NULL,
    round TEXT NOT NULL,
    run TEXT NOT NULL,
    at INTEGER NOT NULL,
    prompt TEXT NOT NULL,
    response TEXT NOT NULL,
    PRIMARY KEY (task, role, round, run)
);
CREATE INDEX IF NOT EXISTS idx_relay_captures_at ON relay_captures(at);
CREATE TABLE IF NOT EXISTS managed_keys (
    alias TEXT PRIMARY KEY,
    wire TEXT NOT NULL,
    url TEXT NOT NULL,
    key TEXT NOT NULL,
    models TEXT NOT NULL,
    tier INTEGER NOT NULL,
    max_workers INTEGER NOT NULL,
    max_runs INTEGER NOT NULL,
    enabled INTEGER NOT NULL,
    dry_until INTEGER NOT NULL,
    dry_kind TEXT NOT NULL,
    dry_since INTEGER NOT NULL,
    last_used INTEGER NOT NULL,
    expires_at INTEGER,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    quota_format TEXT,
    subscription INTEGER NOT NULL DEFAULT 0,
    quota_window TEXT,
    -- The window anchor (p6): the declared window's refill boundary,
    -- server-local — HH:MM for 5h/24h, day@HH:MM for weekly; NULL = none.
    quota_window_anchor TEXT,
    -- The second window (Q2): weekly/monthly beside a 5h primary, its
    -- anchor under the same day-required/time-optional rules; NULL = none.
    quota_window_2 TEXT,
    quota_window_anchor_2 TEXT,
    -- The quota-state triple postdates the table; the DEFAULT keeps this
    -- face fresh-loadable while migrate's ALTERs below cover standing
    -- files (-1 reads as the triple's "unknown" percentage).
    quota_window_type TEXT,
    quota_used_percentage REAL NOT NULL DEFAULT -1,
    quota_reset_timestamp INTEGER
);
CREATE INDEX IF NOT EXISTS idx_managed_keys_wire ON managed_keys(wire);
CREATE TABLE IF NOT EXISTS key_assignments (
    worker TEXT NOT NULL,
    wire TEXT NOT NULL,
    -- The class dimension: 'dev' or 'reviewer' — the relay reads the
    -- hint under the round's mapped class, so hints exist per class.
    class TEXT NOT NULL,
    alias TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (worker, wire, class)
);
CREATE INDEX IF NOT EXISTS idx_key_assignments_alias ON key_assignments(alias);
CREATE TABLE IF NOT EXISTS seats (
    name TEXT PRIMARY KEY,
    secret TEXT NOT NULL,
    bound_alias TEXT NOT NULL,
    priority INTEGER NOT NULL,
    enabled INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
-- The at-rest floor: 'sealed = 1' records that a dash password is set and
-- 'verifier' holds base64(nonce || GCM ct of a fixed constant) sealed under
-- sha256(password) — the whole at-rest state, no sidecar files.
CREATE TABLE IF NOT EXISTS store_meta (
    key TEXT PRIMARY KEY,
    value TEXT
);
`

// relayCols is the SELECT/INSERT column list, in scan and bind order.
const relayCols = `at, worker, queue, alias, wire, task, role, round, model,
	input_tokens, output_tokens, cache_read_tokens, cache_write_tokens,
	cost_usd, duration_ms, status, source, consumer_type`

// StoreDSN appends the connection pragmas the shared file needs: WAL so
// the co-owners' readers never block on the ledger's writes, and a busy
// timeout so a colliding writer waits out the other's commit instead of
// failing. journal_mode persists in the file — every connection to it
// operates WAL. Every writer on the file takes its connection through
// this, the module's storage one included: it splices Storage.Path raw
// into sql.Open, sqlite's default busy timeout is zero, and a flush that
// collides with a ledger insert would otherwise fail immediately and
// drop that roll-up window for good. The one exception is
// DashboardConfigDB, which keeps a plain path — the module appends its
// own pragma suffix there, and a pre-DSN'd string would corrupt it.
func StoreDSN(path string) string {
	return path + "?_pragma=busy_timeout%3d5000&_pragma=journal_mode%3dWAL"
}

// Store is the sqlite-backed ledger. Safe for concurrent use; the daemon
// process is its only writer and reader. Its at-rest face has three modes
// resolved at open (atrest.go): plaintext — no sealed row, credential
// columns read/written raw; unlocked — a sealed store opened under the boot
// (or UI) password, AEAD live; locked — a sealed store booted without the
// password: no AEAD, every credential operation refused until Unlock.
type Store struct {
	db *sql.DB
	// mu guards the at-rest pair below: Unlock and SetPassword swap them
	// from the UI's goroutine while the relay's seal and unseal read them.
	mu sync.RWMutex
	// aead seals the managed_keys.key column under sha256(password) — nil
	// on plaintext and locked boots (atrest.go).
	aead cipher.AEAD
	// mode is the boot-resolved at-rest face: plaintext, unlocked, locked.
	mode bootMode
	// dbPath locates the database (no sidecar files anymore).
	dbPath string
	// maxAge bounds a row's life; 0 (or less) keeps everything forever.
	maxAge time.Duration
	// lastPrune holds the hour bucket of the last prune pass, so Append
	// runs the DELETE at most once per hour however many requests land.
	lastPrune atomic.Int64
}

// atRest snapshots the sealing pair under the lock; ok is false unless the
// store booted unlocked (AEAD live — seal/unseal and key-serving allowed).
func (s *Store) atRest() (aead cipher.AEAD, ok bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.mode != modeUnlocked || s.aead == nil {
		return nil, false
	}
	return s.aead, true
}

// Locked reports the locked boot face: a sealed store booted without the
// password — no AEAD, every credential operation refuses until Unlock. A
// plaintext boot (no sealed row) is not locked: it serves credentials raw.
func (s *Store) Locked() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.mode == modeLocked
}

// HasPassword reports whether a sealed row — a set dash password — exists
// in the db: the Keys screen's set-password affordance shows exactly when
// this is false.
func (s *Store) HasPassword() bool {
	sealed, err := Sealed(s.dbPath)
	if err != nil {
		return false
	}
	return sealed
}

// Unlock unwraps the store's verifier under password in a locked boot — the
// Keys screen's unlock face. One clear error on a wrong password (the
// verifier refuses it; no lockout counter — local tool posture); the store
// serves credentials again from the next call on, until the daemon
// restarts (one password entry per boot, the decided unlock lifetime).
func (s *Store) Unlock(password string) error {
	switch s.mode {
	case modePlaintext:
		return fmt.Errorf("metricsrelay: no password is set — the store is unciphered")
	case modeUnlocked:
		return fmt.Errorf("metricsrelay: the store is already unlocked")
	}
	if err := VerifyPassword(s.dbPath, password); err != nil {
		return err
	}
	key := cipherKey(password)
	aead, err := newAEAD(key[:])
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.aead = aead
	s.mode = modeUnlocked
	s.mu.Unlock()
	return nil
}

// SetPassword seals the store under a fresh password — the Keys screen's
// set face on a plaintext store. The store must not be locked (no AEAD to
// derive from — unlock first), must not already be sealed (no password
// change here: `daedalus dash restart --reset-pw` replaces it), and the
// password must be non-empty. cipherExisting is the Keys screen's cipher
// toggle: legacy plaintext managed keys are re-sealed on the same pass.
func (s *Store) SetPassword(password string, cipherExisting bool) error {
	if s.mode == modeLocked {
		return fmt.Errorf("metricsrelay: %w", errLocked)
	}
	if password == "" {
		return fmt.Errorf("metricsrelay: an empty password never seals the store — enter one")
	}
	sealed, err := Sealed(s.dbPath)
	if err != nil {
		return err
	}
	if sealed {
		return fmt.Errorf("metricsrelay: a password is already set — no password change here; use `daedalus dash restart --reset-pw` to replace it")
	}
	key := cipherKey(password)
	aead, err := newAEAD(key[:])
	if err != nil {
		return err
	}
	if err := writeMetaRows(s.db, password, key); err != nil {
		return err
	}
	s.mu.Lock()
	s.aead = aead
	s.mode = modeUnlocked
	s.mu.Unlock()
	if cipherExisting {
		return s.reSealLegacy()
	}
	return nil
}

// reSealLegacy re-seals every legacy plaintext managed key under the live
// AEAD — the cipher toggle's pass when a password is added (seats are
// plaintext in the new model and are not re-sealed).
func (s *Store) reSealLegacy() error {
	rows, err := s.db.Query(`SELECT alias, key FROM managed_keys`)
	if err != nil {
		return err
	}
	defer rows.Close()
	var pairs [][2]string
	for rows.Next() {
		var alias, val string
		if err := rows.Scan(&alias, &val); err != nil {
			return err
		}
		if val == "" || strings.HasPrefix(val, encPrefix) {
			continue
		}
		pairs = append(pairs, [2]string{alias, val})
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows.Close()
	for _, p := range pairs {
		sealed, err := s.seal(p[1])
		if err != nil {
			return err
		}
		if _, err := s.db.Exec(`UPDATE managed_keys SET key = ? WHERE alias = ?`, sealed, p[0]); err != nil {
			return err
		}
	}
	return nil
}

// OpenStore opens the shared database at path, ensures the schema, and
// runs the first age prune. The caller owns the path (MkdirAll'd) and
// closes the store with the daemon. The managed pool's keys rest
// AES-256-GCM encrypted in this file under sha256(dash password); seat
// secrets are plaintext (atrest.go) — the db alone reads as noise once
// sealed. The optional password is the boot face: given, a sealed store
// unlocks (a wrong password fails the boot loud) and a store with no sealed
// row seals for the first time under it; absent, a store with no sealed row
// boots plaintext as before while a sealed one boots locked — no AEAD, every
// credential operation refused until Unlock (the Keys screen's unlock
// face). File permission stays the outer boundary: the db and its WAL
// sidecars are tightened to operator-only on every boot (best-effort: a
// filesystem that refuses the chmod still serves, the posture is the
// operator's to enforce).
func OpenStore(path string, maxAge time.Duration, password ...string) (*Store, error) {
	pw := ""
	if len(password) > 0 {
		pw = password[0]
	}
	db, err := sql.Open("sqlite", StoreDSN(path))
	if err != nil {
		return nil, fmt.Errorf("metricsrelay: open ledger sqlite: %w", err)
	}
	if _, err := db.Exec(relaySchema); err != nil {
		db.Close()
		return nil, fmt.Errorf("metricsrelay: init ledger schema: %w", err)
	}
	aead, mode, err := bootMaster(db, path, pw)
	if err != nil {
		db.Close()
		return nil, err
	}
	s := &Store{db: db, maxAge: maxAge, aead: aead, mode: mode, dbPath: path}
	if err := s.migrate(); err != nil {
		db.Close()
		return nil, fmt.Errorf("metricsrelay: migrate ledger schema: %w", err)
	}
	if err := chmodOperatorOnly(path); err != nil {
		log.Printf("metricsrelay: %v", err)
	}
	if maxAge > 0 {
		now := time.Now()
		s.prune(now)
		s.lastPrune.Store(now.Unix() / int64(time.Hour/time.Second))
	}
	return s, nil
}

// chmodOperatorOnly tightens the database file and its WAL sidecars to
// operator-only — the at-rest boundary: the ciphertext file must be
// operator-only since its sidecars (the master key/box) no longer exist.
func chmodOperatorOnly(path string) error {
	for _, f := range []string{path, path + "-wal", path + "-shm"} {
		if err := os.Chmod(f, 0o600); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("chmod %s operator-only: %w", f, err)
		}
	}
	return nil
}

// migrate brings a database created before a schema addition up to date —
// CREATE TABLE IF NOT EXISTS cannot add a column to a table it finds
// standing, and sqlite's only additive path is ALTER TABLE. Runs after the
// schema script on every open; idempotent by inspection.
func (s *Store) migrate() error {
	rows, err := s.db.Query(`PRAGMA table_info(relay_entries)`)
	if err != nil {
		return err
	}
	hasConsumer := false
	for rows.Next() {
		var (
			cid         int
			name, ctype string
			notnull, pk int
			dflt        any
		)
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			rows.Close()
			return err
		}
		if name == "consumer_type" {
			hasConsumer = true
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	if !hasConsumer {
		if _, err := s.db.Exec(`ALTER TABLE relay_entries ADD COLUMN consumer_type TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
	}
	rows, err = s.db.Query(`PRAGMA table_info(relay_captures)`)
	if err != nil {
		return err
	}
	hasRun := false
	for rows.Next() {
		var (
			cid         int
			name, ctype string
			notnull, pk int
			dflt        any
		)
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			rows.Close()
			return err
		}
		if name == "run" {
			hasRun = true
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	// The run column postdates the table: the capture key gained the
	// Temporal run id so concurrent executions of one workflow stop
	// overwriting each other's captures. A bare ADD COLUMN cannot serve
	// here — the primary key itself changed to (task, role, round, run),
	// and sqlite has no ALTER for a key. putCapture's upsert targets the
	// four-column key, a constraint a standing table does not carry, so
	// the standing table is rebuilt: rows copied across (run '' — the
	// pre-run rows were one per keyed round), old table dropped. The
	// relay_captures_at index dies with the dropped table and is remade.
	if !hasRun {
		// One transaction: a crash mid-rebuild must roll back to the
		// intact legacy table so the next open re-runs the migration —
		// committed piecemeal, the dropped legacy table would strand its
		// rows in the orphaned relay_captures_run forever.
		tx, err := s.db.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if _, err := tx.Exec(`
			DROP TABLE IF EXISTS relay_captures_run;
			CREATE TABLE relay_captures_run (
				task TEXT NOT NULL,
				role TEXT NOT NULL,
				round TEXT NOT NULL,
				run TEXT NOT NULL,
				at INTEGER NOT NULL,
				prompt TEXT NOT NULL,
				response TEXT NOT NULL,
				PRIMARY KEY (task, role, round, run)
			);
			INSERT INTO relay_captures_run (task, role, round, run, at, prompt, response)
				SELECT task, role, round, '', at, prompt, response FROM relay_captures;
			DROP TABLE relay_captures;
			ALTER TABLE relay_captures_run RENAME TO relay_captures;
		`); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		if _, err := s.db.Exec(`CREATE INDEX IF NOT EXISTS idx_relay_captures_at ON relay_captures(at)`); err != nil {
			return err
		}
	}
	rows, err = s.db.Query(`PRAGMA table_info(managed_keys)`)
	if err != nil {
		return err
	}
	var hasQwt, hasQup, hasQrt, hasQf, hasSub, hasQw, hasQwa, hasQw2, hasQwa2 bool
	for rows.Next() {
		var (
			cid         int
			name, ctype string
			notnull, pk int
			dflt        any
		)
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			rows.Close()
			return err
		}
		switch name {
		case "quota_window_type":
			hasQwt = true
		case "quota_used_percentage":
			hasQup = true
		case "quota_reset_timestamp":
			hasQrt = true
		case "quota_format":
			hasQf = true
		case "subscription":
			hasSub = true
		case "quota_window":
			hasQw = true
		case "quota_window_anchor":
			hasQwa = true
		case "quota_window_2":
			hasQw2 = true
		case "quota_window_anchor_2":
			hasQwa2 = true
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	// The declarations below postdate the table — the quota triple, the
	// quota entry surface (format/subscription/window), and the window
	// anchor. CREATE TABLE IF NOT EXISTS cannot add them to a standing
	// table, so each gets a guarded ALTER; every read and upsert selects
	// the full column list and fails loud on a database migrate missed.
	if !hasQwt {
		if _, err := s.db.Exec(`ALTER TABLE managed_keys ADD COLUMN quota_window_type TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
	}
	if !hasQup {
		if _, err := s.db.Exec(`ALTER TABLE managed_keys ADD COLUMN quota_used_percentage REAL NOT NULL DEFAULT -1`); err != nil {
			return err
		}
	}
	if !hasQrt {
		if _, err := s.db.Exec(`ALTER TABLE managed_keys ADD COLUMN quota_reset_timestamp INTEGER`); err != nil {
			return err
		}
	}
	if !hasQf {
		if _, err := s.db.Exec(`ALTER TABLE managed_keys ADD COLUMN quota_format TEXT`); err != nil {
			return err
		}
	}
	if !hasSub {
		if _, err := s.db.Exec(`ALTER TABLE managed_keys ADD COLUMN subscription INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
	}
	if !hasQw {
		if _, err := s.db.Exec(`ALTER TABLE managed_keys ADD COLUMN quota_window TEXT`); err != nil {
			return err
		}
	}
	if !hasQwa {
		if _, err := s.db.Exec(`ALTER TABLE managed_keys ADD COLUMN quota_window_anchor TEXT`); err != nil {
			return err
		}
	}
	if !hasQw2 {
		if _, err := s.db.Exec(`ALTER TABLE managed_keys ADD COLUMN quota_window_2 TEXT`); err != nil {
			return err
		}
	}
	if !hasQwa2 {
		if _, err := s.db.Exec(`ALTER TABLE managed_keys ADD COLUMN quota_window_anchor_2 TEXT`); err != nil {
			return err
		}
	}
	rows, err = s.db.Query(`PRAGMA table_info(managed_keys)`)
	if err != nil {
		return err
	}
	var hasRoleClass bool
	for rows.Next() {
		var (
			cid         int
			name, ctype string
			notnull, pk int
			dflt        any
		)
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			rows.Close()
			return err
		}
		if name == "role_class" {
			hasRoleClass = true
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	if !hasRoleClass {
		if _, err := s.db.Exec(`ALTER TABLE managed_keys ADD COLUMN role_class TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
	}
	rows, err = s.db.Query(`PRAGMA table_info(seats)`)
	if err != nil {
		return err
	}
	hasRoleClass = false
	for rows.Next() {
		var (
			cid         int
			name, ctype string
			notnull, pk int
			dflt        any
		)
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			rows.Close()
			return err
		}
		if name == "role_class" {
			hasRoleClass = true
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	if !hasRoleClass {
		if _, err := s.db.Exec(`ALTER TABLE seats ADD COLUMN role_class TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
	}
	rows, err = s.db.Query(`PRAGMA table_info(key_assignments)`)
	if err != nil {
		return err
	}
	hasClass := false
	for rows.Next() {
		var (
			cid         int
			name, ctype string
			notnull, pk int
			dflt        any
		)
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			rows.Close()
			return err
		}
		if name == "class" {
			hasClass = true
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	// The class dimension postdates the table: the hint key gained the
	// class so dev and reviewer rounds each read their own locality hint
	// (the assignment store key on (worker, wire, class)). A bare ADD
	// COLUMN cannot serve here — the primary key itself changed, and
	// sqlite has no ALTER for a key — so the standing table rebuilds, the
	// relay_captures run migration's shape: rows copied across under the
	// dev class they were (the legacy loop placed dev-work hints only),
	// old table dropped. The alias index dies with the dropped table and
	// is remade.
	if !hasClass {
		// One transaction: a crash mid-rebuild must roll back to the
		// intact legacy table so the next open re-runs the migration.
		tx, err := s.db.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if _, err := tx.Exec(`
			DROP TABLE IF EXISTS key_assignments_class;
			CREATE TABLE key_assignments_class (
				worker TEXT NOT NULL,
				wire TEXT NOT NULL,
				class TEXT NOT NULL,
				alias TEXT NOT NULL,
				updated_at INTEGER NOT NULL,
				PRIMARY KEY (worker, wire, class)
			);
			INSERT INTO key_assignments_class (worker, wire, class, alias, updated_at)
				SELECT worker, wire, 'dev', alias, updated_at FROM key_assignments;
			DROP TABLE key_assignments;
			ALTER TABLE key_assignments_class RENAME TO key_assignments;
		`); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		if _, err := s.db.Exec(`CREATE INDEX IF NOT EXISTS idx_key_assignments_alias ON key_assignments(alias)`); err != nil {
			return err
		}
	}
	return nil
}

// Close releases the database connection.
func (s *Store) Close() error { return s.db.Close() }

// Append inserts one entry. A single INSERT is its own transaction — the
// sqlite analogue of the ring's append. Failures are logged, never fatal:
// the ledger is observability and must not red the request it records
// (the task log's best-effort posture). The hourly prune rides along.
func (s *Store) Append(e Entry) {
	_, err := s.db.Exec(`INSERT INTO relay_entries (`+relayCols+`) VALUES
		(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		e.At.UnixNano(), e.Worker, e.Queue, e.Alias, e.Wire, e.Task, e.Role,
		e.Round, e.Model, e.InputTokens, e.OutputTokens, e.CacheReadTokens,
		e.CacheWriteTokens, e.CostUSD, e.DurationMS, e.Status, e.Source,
		e.ConsumerType)
	if err != nil {
		log.Printf("metricsrelay: ledger insert: %v", err)
	}
	s.maybePrune(time.Now())
}

// maybePrune runs the age prune at most once per hour of appends: the
// boot pass (OpenStore) plus one DELETE an hour is ample for a 45-day
// horizon, and the DELETE is the one statement that rewrites the table.
func (s *Store) maybePrune(now time.Time) {
	if s.maxAge <= 0 {
		return
	}
	bucket := now.Unix() / int64(time.Hour/time.Second)
	if s.lastPrune.Swap(bucket) == bucket {
		return
	}
	s.prune(now)
}

func (s *Store) prune(now time.Time) {
	// The age prune sweeps exactly the two observation tables — the
	// ledger rows and the captures whose life the retention horizon
	// bounds. The pool's tables (managed_keys, key_assignments, seats)
	// are configuration, not observation: they are never swept, however
	// long they sit idle (D18).
	cutoff := now.Add(-s.maxAge).UnixNano()
	if _, err := s.db.Exec(`DELETE FROM relay_entries WHERE at < ?`, cutoff); err != nil {
		log.Printf("metricsrelay: ledger prune: %v", err)
	}
	if _, err := s.db.Exec(`DELETE FROM relay_captures WHERE at < ?`, cutoff); err != nil {
		log.Printf("metricsrelay: capture prune: %v", err)
	}
}

// putCapture writes one round's capture through to the relay_captures
// table — the upsert is the capture's last-write-wins, one row per keyed
// round plus run (the Temporal run id keeps concurrent executions of one
// workflow on distinct rows). Same best-effort posture as Append: a
// failed write is logged, never fatal (the capture is observability).
func (s *Store) putCapture(task, role, round, run string, cr CapturedRound) {
	_, err := s.db.Exec(`INSERT INTO relay_captures (task, role, round, run, at, prompt, response)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(task, role, round, run) DO UPDATE SET
			at = excluded.at, prompt = excluded.prompt, response = excluded.response`,
		task, role, round, run, cr.At.UnixNano(), cr.Prompt, cr.Response)
	if err != nil {
		log.Printf("metricsrelay: capture insert: %v", err)
	}
}

// getCapture reads one keyed round's row back. found is false only when
// the table holds none (never captured or pruned); a failed read comes
// back as err with found false, so a caller can tell an empty table from
// one it could not see — Put's empty-response guard must not fire blind
// on the latter. The error is logged at the source, once for both faces.
// At carries no zone of its own in sqlite — time.Unix reconstitutes local
// time, as the entries' scan does.
func (s *Store) getCapture(task, role, round, run string) (cr CapturedRound, found bool, err error) {
	var at int64
	err = s.db.QueryRow(`SELECT at, prompt, response FROM relay_captures
		WHERE task = ? AND role = ? AND round = ? AND run = ?`,
		task, role, round, run).Scan(&at, &cr.Prompt, &cr.Response)
	if errors.Is(err, sql.ErrNoRows) {
		return CapturedRound{}, false, nil
	}
	if err != nil {
		log.Printf("metricsrelay: capture read: %v", err)
		return CapturedRound{}, false, err
	}
	cr.At = time.Unix(0, at)
	return cr, true, nil
}

// Len reports the ledger's row count. A failed count reads as zero and is
// logged — same best-effort posture as Append.
func (s *Store) Len() int {
	var n int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM relay_entries`).Scan(&n); err != nil {
		log.Printf("metricsrelay: ledger count: %v", err)
		return 0
	}
	return n
}

// Ascending returns every entry, oldest first — the folds' full-window
// read (the ascending walk the dashboard's bookkeeping depends on).
func (s *Store) Ascending() []Entry {
	rows, err := s.db.Query(`SELECT ` + relayCols + ` FROM relay_entries ORDER BY at ASC`)
	if err != nil {
		log.Printf("metricsrelay: ledger read: %v", err)
		return nil
	}
	defer rows.Close()
	var out []Entry
	for rows.Next() {
		e, err := scanEntry(rows)
		if err != nil {
			log.Printf("metricsrelay: ledger scan: %v", err)
			return nil
		}
		out = append(out, e)
	}
	// The iteration's own error surfaces only here — without the check a
	// mid-walk disconnect reads as a complete table and silently truncates
	// the folds' window.
	if err := rows.Err(); err != nil {
		log.Printf("metricsrelay: ledger read: %v", err)
		return nil
	}
	return out
}

// Query returns the newest entries first, one page's worth: page counts
// from 1, pageSize bounds it (below 1 means the 50 default — the
// request-side page cap lives at the Ledger, the interface every external
// request routes through), worker filters to one worker's entries when
// non-empty. total is the
// filtered count across all pages; a page past the last one — an
// overflowed page number included, whose offset would leave int's range
// in the multiply below — is empty.
func (s *Store) Query(worker string, page, pageSize int) (entries []Entry, total, size int) {
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = 50
	}
	size = pageSize
	where := ` WHERE (? = '' OR worker = ?)`
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM relay_entries`+where, worker, worker).Scan(&total); err != nil {
		log.Printf("metricsrelay: ledger count: %v", err)
		return nil, 0, size
	}
	// int64 arithmetic: total + pageSize - 1 would wrap for a page_size
	// near MaxInt, serving an empty page for an in-range one.
	if last := (int64(total) + int64(pageSize) - 1) / int64(pageSize); int64(page) > last {
		return nil, total, size
	}
	rows, err := s.db.Query(`SELECT `+relayCols+` FROM relay_entries`+where+
		` ORDER BY at DESC LIMIT ? OFFSET ?`,
		worker, worker, pageSize, (page-1)*pageSize)
	if err != nil {
		log.Printf("metricsrelay: ledger read: %v", err)
		return nil, total, size
	}
	defer rows.Close()
	for rows.Next() {
		e, err := scanEntry(rows)
		if err != nil {
			log.Printf("metricsrelay: ledger scan: %v", err)
			return nil, total, size
		}
		entries = append(entries, e)
	}
	if err := rows.Err(); err != nil {
		log.Printf("metricsrelay: ledger read: %v", err)
		return nil, total, size
	}
	return entries, total, size
}

// scanEntry reads one row. At carries no zone of its own in sqlite —
// time.Unix reconstitutes local time, and every consumer orders or
// formats rather than comparing zones.
func scanEntry(rows *sql.Rows) (Entry, error) {
	var e Entry
	var at int64
	if err := rows.Scan(&at, &e.Worker, &e.Queue, &e.Alias, &e.Wire, &e.Task,
		&e.Role, &e.Round, &e.Model, &e.InputTokens, &e.OutputTokens,
		&e.CacheReadTokens, &e.CacheWriteTokens, &e.CostUSD, &e.DurationMS,
		&e.Status, &e.Source, &e.ConsumerType); err != nil {
		return Entry{}, err
	}
	e.At = time.Unix(0, at)
	return e, nil
}

// TierConcurrencyDefaults is the per-tier concurrency the pool derives
// when an entry carries no explicit override (D12): a tier-1 key takes 4,
// tier-2 takes 2, tier-3 takes 1 — of workers placed on it (max workers)
// and of requests it serves at once (max runs). The map lives here, in the
// package that owns the pool machinery — never in config: the tiers are
// the pool's vocabulary, not an operator knob.
var TierConcurrencyDefaults = map[int]int{1: 4, 2: 2, 3: 1}

// throttleHoldWait bounds how long a request holds at a key that is at its
// concurrency cap before redirecting elsewhere (D13 review stamp): a full
// key is load, not death — the wait gives same-key cache warmth a chance,
// the bound keeps a saturated pool from stacking waits.
const throttleHoldWait = 10 * time.Second

// EffectiveMaxWorkers resolves an entry's worker cap: the explicit
// max_workers override, else the tier default. Out-of-range tiers (only
// possible from a store written outside PutKey's validation) read as the
// most conservative tier.
func EffectiveMaxWorkers(k ManagedKey) int {
	if k.MaxWorkers > 0 {
		return k.MaxWorkers
	}
	return tierConcurrencyDefault(k.Tier)
}

// EffectiveMaxRuns resolves an entry's per-key in-flight cap: the explicit
// max_runs override, else the tier default (D12). This is the bound the
// relay's throttle gate enforces; max_workers is the placement budget the
// orchestration loop spends.
func EffectiveMaxRuns(k ManagedKey) int {
	if k.MaxRuns > 0 {
		return k.MaxRuns
	}
	return tierConcurrencyDefault(k.Tier)
}

func tierConcurrencyDefault(tier int) int {
	if d, ok := TierConcurrencyDefaults[tier]; ok {
		return d
	}
	return TierConcurrencyDefaults[3]
}

// ManagedKey is one enrolled pool key: the credential the relay serves
// managed wires from, its routing metadata, its concurrency caps, and its
// live dry state. Keys rest AES-256-GCM ciphertext in the database file
// (Q1-A/Q2-A) under the master keyfile beside it — the db alone reads as
// noise. Models is the list the entry
// serves (empty serves everything); MaxWorkers/MaxRuns are 0 = tier
// default (D12); ExpiresAt is the D23 nullable expiry — nil never expires,
// past means dry-permanent at every eligibility check with revival only by
// edit. DryKind/DryUntil/DrySince carry the D19 taxonomy state: kind ""
// is a live entry, DryPermanent never auto-revives.
// Quota state (UQ7, UQ9): optional declared format, subscription flag,
// and declared window that overrides the default 5h/7d boundaries.
type ManagedKey struct {
	Alias        string
	Wire         string
	RoleClass    string // "" (dev) or "reviewer"; the decision wire refuses "reviewer"
	URL          string
	Key          string
	Models       []string
	Tier         int
	MaxWorkers   int // 0 = tier default
	MaxRuns      int // 0 = tier default
	Enabled      bool
	DryUntil     time.Time
	DryKind      string
	DrySince     time.Time
	LastUsed     time.Time
	ExpiresAt    *time.Time
	CreatedAt    time.Time
	UpdatedAt    time.Time
	QuotaFormat  string // nullable; "" = off, plan-quota / openrouter-key / claude / openai = declared provider (D1)
	Subscription bool   // derived state: true iff QuotaFormat is set; the column stays for read/migration compat
	QuotaWindow  string // nullable: not set / 5h / weekly / monthly / 24h
	// QuotaWindowAnchor is the declared window's refill-boundary anchor
	// (p6, Q1/Q2): "" = none; HH:MM for the 5h/24h shapes, day@HH:MM for
	// weekly, day-of-month@HH:MM for monthly — entered and interpreted
	// in server-local time, the time slot optional (a save persists the
	// omitted time as the 12:00 server-local default, Q1). The engine
	// derives the next refill boundary from it as the default: a
	// provider-stated reset rules the recheck instead whenever one is
	// stated (D2).
	QuotaWindowAnchor string
	// QuotaWindow2 is the optional second window (Q2): weekly/monthly
	// beside a 5h primary — a second refill boundary a dried key stands
	// down past (declaredWindowMark) and, alone, the 5h entry's rotation
	// score (keyWindowRemaining). "" = none.
	QuotaWindow2 string
	// QuotaWindowAnchor2 is the second window's anchor, the same rules
	// as QuotaWindowAnchor: the weekly weekday / monthly day-of-month
	// required, the HH:MM optional (12:00 server-local when omitted).
	QuotaWindowAnchor2 string
	// Quota-state triple (UQ7/UQ9): computed by checks and header
	// observation, persisted alongside dry state for keys-screen display.
	// All fields are nullable — absent fields never guessed.
	QuotaWindowType     string    // "" = unlimited / no declared window; inferred kind defaults
	QuotaUsedPercentage float64   // 0–100, -1 when unknown
	QuotaResetTimestamp time.Time // zero when absent; refreshes only when dry event had none
}

// Expired reports whether the entry's D23 expiry has passed — an expired
// entry is ineligible everywhere and never probed; it returns to the pool
// only when the operator moves the date to the future or clears it.
func (k ManagedKey) Expired(now time.Time) bool {
	return k.ExpiresAt != nil && now.After(*k.ExpiresAt)
}

// ServesModel reports whether the entry may carry a request for model:
// an empty models list serves everything.
func (k ManagedKey) ServesModel(model string) bool {
	if model == "" || len(k.Models) == 0 {
		return true
	}
	for _, m := range k.Models {
		if m == model {
			return true
		}
	}
	return false
}

const managedKeyCols = `alias, wire, role_class, url, key, models, tier, max_workers,
	max_runs, enabled, dry_until, dry_kind, dry_since, last_used, expires_at,
	created_at, updated_at, quota_format, subscription, quota_window,
	quota_window_anchor, quota_window_type, quota_used_percentage, quota_reset_timestamp,
	quota_window_2, quota_window_anchor_2`

// NormalizeEntryURL stores what the operator pasted as the base the
// composition dials (BP-D): one trailing "/" stripped, then — the smart
// trim — the wire's generation endpoint suffix trimmed once when the path
// ends in it, so a verbatim docs paste (…/v4/chat/completions on the
// openai wire, …/v1/messages on the anthropic) stores as its provider
// base. The suffix set is exactly those two generation tails — never
// /models or /responses (the relay serves the two generation wires; the
// models listing is dialed by daedalus, never pasted), and never the
// version slot itself: trimming only the endpoint suffix leaves any /v1
// riding the entry's path alone.
func NormalizeEntryURL(wire, raw string) string {
	out := strings.TrimSuffix(raw, "/")
	if wire == WireDecision {
		// The decision entry's url is the /v1 base verbatim — no
		// generation tail exists to trim (the repair call appends
		// /systemone, never a chat or messages path).
		return out
	}
	suffix := "/messages"
	if wire == WireOpenAI {
		suffix = "/chat/completions"
	}
	return strings.TrimSuffix(out, suffix)
}

// PutKey upserts one entry by alias. CreatedAt survives an update (the
// alias's enrollment age); everything else takes the stored struct's
// values, dry state included — a caller that means to keep the dry state
// reads the row first and writes it back. Validation lives here, the one
// write path every caller (handler, test, future tooling) routes through.
// The subscription flag is derived state (D1): true iff a quota provider
// is declared — no row can carry the two out of step.
func (s *Store) PutKey(k ManagedKey) error {
	if k.Alias == "" || strings.ContainsAny(k.Alias, "/\x00") {
		return fmt.Errorf("managed key alias must be non-empty with no '/' (got %q)", k.Alias)
	}
	k.Subscription = k.QuotaFormat != ""
	if k.Wire != WireAnthropic && k.Wire != WireOpenAI && k.Wire != WireDecision {
		return fmt.Errorf("managed key %q: unknown wire %q", k.Alias, k.Wire)
	}
	// The decision pair is the Decision API entry's alone (D12): the
	// decision wire stores only under the reserved alias — a wire
	// decision row under any other alias is reachable by no surface —
	// and the reserved alias never takes a pool wire: a fresh pool
	// create under it refuses (no collision risk), a pool body over a
	// stored decision row refuses (it may not clobber the decision row
	// behind its section's back), and a legacy pool row that borrowed
	// the alias keeps its pool edits.
	if k.Wire == WireDecision && k.Alias != DecisionAlias {
		return fmt.Errorf("managed key %q: the decision wire is the Decision API entry's — it stores only under the alias %q", k.Alias, DecisionAlias)
	}
	if k.Alias == DecisionAlias && k.Wire != WireDecision {
		var wire string
		err := s.db.QueryRow(`SELECT wire FROM managed_keys WHERE alias = ?`, DecisionAlias).Scan(&wire)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			return fmt.Errorf("managed key %q: the alias is the Decision API entry's reserved alias — pool keys may not take it", DecisionAlias)
		case err != nil:
			return fmt.Errorf("metricsrelay: managed key %q: read: %w", DecisionAlias, err)
		case wire == WireDecision:
			return fmt.Errorf("managed key %q: the alias is the Decision API entry's (wire %q) — pool keys may not overwrite it", DecisionAlias, wire)
		}
	}
	switch k.RoleClass {
	case "", "dev", "reviewer":
	default:
		return fmt.Errorf("managed key %q: role_class %q is dev or reviewer — any other value is refused", k.Alias, k.RoleClass)
	}
	if k.Wire == WireDecision && k.RoleClass == "reviewer" {
		return fmt.Errorf("managed key %q: the decision wire is the Decision API entry's — it may not take the reviewer class", k.Alias)
	}
	// Entries are scheme://host[/base-path] (BP-A), stored normalized: a
	// pasted provider endpoint's tail (trailing slash, the wire's
	// generation path) is trimmed so verbatim docs pastes store as the
	// base entryForward, probeOnce, and the models listing compose on.
	k.URL = NormalizeEntryURL(k.Wire, k.URL)
	u, err := url.Parse(k.URL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return fmt.Errorf("managed key %q: url %q has no scheme/host", k.Alias, k.URL)
	}
	// A query or fragment is refused loud: the composition forwards the
	// staged remainder's own query alone, so one riding the entry would
	// sit on the url unused — the same silent-drop face the old bare-
	// origins rejection existed for, answered the same way.
	if u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("managed key %q: url %q carries a query or fragment — entries store scheme://host plus an optional base path", k.Alias, k.URL)
	}
	// The decision entry's key is optional (D10 — the repair layer's own
	// on-rule is url+model); every pool key carries material.
	if k.Key == "" && k.Wire != WireDecision {
		return fmt.Errorf("managed key %q: key material is required", k.Alias)
	}
	if k.Tier < 1 || k.Tier > 3 {
		return fmt.Errorf("managed key %q: tier %d out of range 1-3", k.Alias, k.Tier)
	}
	if k.MaxWorkers < 0 || k.MaxRuns < 0 {
		return fmt.Errorf("managed key %q: negative max_workers/max_runs", k.Alias)
	}
	// The window anchors (p6, Q1/Q3/Q4): beside a window kind the anchor
	// is required to parse and stores canonical — the omitted time
	// filled as 12:00 server-local, an anchor-less 5h/24h declaration
	// persisting the bare default. The same derivation the engine
	// schedules through is the validation, so a malformed anchor never
	// reaches a row.
	if k.QuotaWindow != "" {
		a, ok := normalizeQuotaAnchor(k.QuotaWindow, k.QuotaWindowAnchor)
		if !ok {
			return fmt.Errorf("managed key %q: quota_window_anchor %q does not fit quota_window %q — a weekday for weekly, a day-of-month for monthly, HH:MM for 5h/24h (the time optional, 12:00 server-local default)", k.Alias, k.QuotaWindowAnchor, k.QuotaWindow)
		}
		k.QuotaWindowAnchor = a
	} else if k.QuotaWindowAnchor != "" {
		return fmt.Errorf("managed key %q: quota_window_anchor %q needs a quota window (5h/24h/weekly/monthly)", k.Alias, k.QuotaWindowAnchor)
	}
	// The second window (Q2): weekly/monthly beside a 5h primary, its
	// anchor under the same rules — a malformed secondary anchor errors
	// loud exactly like the primary's.
	switch k.QuotaWindow2 {
	case "", "weekly", "monthly":
	default:
		return fmt.Errorf("managed key %q: quota_window_2 %q is weekly or monthly — empty for none", k.Alias, k.QuotaWindow2)
	}
	if k.QuotaWindowAnchor2 != "" {
		if k.QuotaWindow2 == "" {
			return fmt.Errorf("managed key %q: quota_window_anchor_2 %q needs a quota_window_2 (weekly/monthly)", k.Alias, k.QuotaWindowAnchor2)
		}
		a, ok := normalizeQuotaAnchor(k.QuotaWindow2, k.QuotaWindowAnchor2)
		if !ok {
			return fmt.Errorf("managed key %q: quota_window_anchor_2 %q does not fit quota_window_2 %q — a weekday for weekly, a day-of-month for monthly (the time optional, 12:00 server-local default)", k.Alias, k.QuotaWindowAnchor2, k.QuotaWindow2)
		}
		k.QuotaWindowAnchor2 = a
	}
	models, err := json.Marshal(k.Models)
	if err != nil { // unreachable: []string always marshals
		return err
	}
	now := time.Now()
	if k.UpdatedAt.IsZero() {
		k.UpdatedAt = now
	}
	if k.CreatedAt.IsZero() {
		k.CreatedAt = now
	}
	var exp any
	if k.ExpiresAt != nil {
		exp = k.ExpiresAt.UnixNano()
	}
	var reset any
	if !k.QuotaResetTimestamp.IsZero() {
		reset = k.QuotaResetTimestamp.UnixNano()
	}
	key, err := s.seal(k.Key)
	if err != nil {
		return fmt.Errorf("metricsrelay: managed key %q: %w", k.Alias, err)
	}
	_, err = s.db.Exec(`INSERT INTO managed_keys (`+managedKeyCols+`) VALUES
		(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(alias) DO UPDATE SET
			wire = excluded.wire, role_class = excluded.role_class, url = excluded.url, key = excluded.key,
			models = excluded.models, tier = excluded.tier,
			max_workers = excluded.max_workers, max_runs = excluded.max_runs,
			enabled = excluded.enabled, dry_until = excluded.dry_until,
			dry_kind = excluded.dry_kind, dry_since = excluded.dry_since,
			last_used = excluded.last_used, expires_at = excluded.expires_at,
			updated_at = excluded.updated_at,
			quota_format = excluded.quota_format,
			subscription = excluded.subscription,
			quota_window = excluded.quota_window,
			quota_window_anchor = excluded.quota_window_anchor,
			quota_window_type = excluded.quota_window_type,
			quota_used_percentage = excluded.quota_used_percentage,
			quota_reset_timestamp = excluded.quota_reset_timestamp,
			quota_window_2 = excluded.quota_window_2,
			quota_window_anchor_2 = excluded.quota_window_anchor_2`,
		k.Alias, k.Wire, k.RoleClass, k.URL, key, string(models), k.Tier,
		k.MaxWorkers, k.MaxRuns, boolInt(k.Enabled), unixNano(k.DryUntil),
		k.DryKind, unixNano(k.DrySince), unixNano(k.LastUsed), exp,
		k.CreatedAt.UnixNano(), k.UpdatedAt.UnixNano(),
		k.QuotaFormat, boolInt(k.Subscription), k.QuotaWindow,
		k.QuotaWindowAnchor,
		k.QuotaWindowType, k.QuotaUsedPercentage, reset,
		k.QuotaWindow2, k.QuotaWindowAnchor2)
	if err != nil {
		return fmt.Errorf("metricsrelay: managed key upsert %q: %w", k.Alias, err)
	}
	return nil
}

// Key reads one entry back; found is false when the alias is not enrolled.
func (s *Store) Key(alias string) (ManagedKey, bool, error) {
	rows, err := s.db.Query(`SELECT `+managedKeyCols+` FROM managed_keys WHERE alias = ?`, alias)
	if err != nil {
		return ManagedKey{}, false, fmt.Errorf("metricsrelay: managed key read %q: %w", alias, err)
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return ManagedKey{}, false, fmt.Errorf("metricsrelay: managed key read %q: %w", alias, err)
		}
		return ManagedKey{}, false, nil
	}
	k, err := s.scanManagedKey(rows)
	if err != nil {
		return ManagedKey{}, false, err
	}
	return k, true, nil
}

// Keys returns every enrolled entry, alias-ascending for stable ordering
// everywhere the pool scans. The Decision API entry (WireDecision, D5) is
// not a pool key — no round acquires it, no probe or quota pass scores it
// — so the scan never sees it; the dash's Decision API section and the
// worker boot read it through Key(DecisionAlias).
func (s *Store) Keys() ([]ManagedKey, error) {
	return s.queryKeys(`SELECT `+managedKeyCols+` FROM managed_keys WHERE wire <> ? ORDER BY alias ASC`, WireDecision)
}

// KeysForWire returns the entries enrolled on one wire, alias-ascending.
func (s *Store) KeysForWire(wire string) ([]ManagedKey, error) {
	return s.queryKeys(`SELECT `+managedKeyCols+` FROM managed_keys WHERE wire = ? ORDER BY alias ASC`, wire)
}

func (s *Store) queryKeys(q string, args ...any) ([]ManagedKey, error) {
	rows, err := s.db.Query(q, args...)
	if err != nil {
		return nil, fmt.Errorf("metricsrelay: managed keys read: %w", err)
	}
	defer rows.Close()
	var out []ManagedKey
	for rows.Next() {
		k, err := s.scanManagedKey(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("metricsrelay: managed keys read: %w", err)
	}
	return out, nil
}

func (s *Store) scanManagedKey(rows *sql.Rows) (ManagedKey, error) {
	var k ManagedKey
	var models string
	var enabled int
	var dryUntil, drySince, lastUsed, created, updated int64
	var exp sql.NullInt64
	var qf sql.NullString
	var sub int
	var qw sql.NullString
	var qwa sql.NullString
	var qwt sql.NullString
	var qup sql.NullFloat64
	var qrt sql.NullInt64
	var qw2 sql.NullString
	var qwa2 sql.NullString
	var roleClass string
	if err := rows.Scan(&k.Alias, &k.Wire, &roleClass, &k.URL, &k.Key, &models, &k.Tier,
		&k.MaxWorkers, &k.MaxRuns, &enabled, &dryUntil, &k.DryKind,
		&drySince, &lastUsed, &exp, &created, &updated, &qf, &sub, &qw,
		&qwa, &qwt, &qup, &qrt, &qw2, &qwa2); err != nil {
		return ManagedKey{}, fmt.Errorf("metricsrelay: managed key scan: %w", err)
	}
	k.RoleClass = roleClass
	_ = json.Unmarshal([]byte(models), &k.Models)
	k.Enabled = enabled != 0
	k.DryUntil = unixTime(dryUntil)
	k.DrySince = unixTime(drySince)
	k.LastUsed = unixTime(lastUsed)
	k.CreatedAt = time.Unix(0, created)
	k.UpdatedAt = time.Unix(0, updated)
	if exp.Valid {
		t := time.Unix(0, exp.Int64)
		k.ExpiresAt = &t
	}
	k.QuotaFormat = qf.String // empty string = off / nil = DB NULL
	k.Subscription = sub != 0
	k.QuotaWindow = qw.String        // empty / null = not set
	k.QuotaWindowAnchor = qwa.String // empty / null = no anchor declared
	k.QuotaWindow2 = qw2.String      // empty / null = no second window
	k.QuotaWindowAnchor2 = qwa2.String
	k.QuotaWindowType = qwt.String // empty / null = not set
	if qup.Valid {
		k.QuotaUsedPercentage = qup.Float64
	} else {
		k.QuotaUsedPercentage = -1
	}
	if qrt.Valid {
		k.QuotaResetTimestamp = time.Unix(0, qrt.Int64)
	} else {
		k.QuotaResetTimestamp = time.Time{}
	}
	key, err := s.unseal(k.Key)
	if err != nil {
		return ManagedKey{}, err
	}
	k.Key = key
	return k, nil
}

// DeleteKey removes an enrollment. The caller owns the consumed-key guard
// (assignments cascaded, seats named) — the store deletes the row and
// nothing else.
func (s *Store) DeleteKey(alias string) error {
	if _, err := s.db.Exec(`DELETE FROM managed_keys WHERE alias = ?`, alias); err != nil {
		return fmt.Errorf("metricsrelay: managed key delete %q: %w", alias, err)
	}
	return nil
}

// MarkKeyUsed stamps an entry's last-used time — the LRU dimension of the
// redirect order. Operational, not a config edit: updated_at moves only
// because the row moved.
func (s *Store) MarkKeyUsed(alias string, at time.Time) error {
	if _, err := s.db.Exec(`UPDATE managed_keys SET last_used = ?, updated_at = ? WHERE alias = ?`,
		at.UnixNano(), at.UnixNano(), alias); err != nil {
		return fmt.Errorf("metricsrelay: managed key mark-used %q: %w", alias, err)
	}
	return nil
}

// SetKeyDry writes an entry's dry state (D19): the classifier's kind and
// revival boundary. kind "" clears the state (the probe's re-admit and the
// operator's re-enable both land here via ClearKeyDry).
func (s *Store) SetKeyDry(alias, kind string, until, since time.Time) error {
	if _, err := s.db.Exec(`UPDATE managed_keys SET dry_kind = ?, dry_until = ?, dry_since = ?, updated_at = ? WHERE alias = ?`,
		kind, unixNano(until), unixNano(since), time.Now().UnixNano(), alias); err != nil {
		return fmt.Errorf("metricsrelay: managed key dry-mark %q: %w", alias, err)
	}
	return nil
}

// ClearKeyDry re-admits a dry entry (the probe-pass verdict or the
// operator's re-enable). Expiry is untouched — revival there is edit-only
// (D23).
func (s *Store) ClearKeyDry(alias string) error {
	return s.SetKeyDry(alias, "", time.Time{}, time.Time{})
}

// SetKeyEnabled flips only the enabled column — the billing-face disable
// (Q4) writes it beside the dry mark, a targeted update like SetKeyDry's:
// a whole-row write here could revert a concurrent quota-triple refresh
// or dry re-mark racing the same entry. The manual re-enable is the only
// path back (the dash's re-enable writes the whole row).
func (s *Store) SetKeyEnabled(alias string, enabled bool) error {
	if _, err := s.db.Exec(`UPDATE managed_keys SET enabled = ?, updated_at = ? WHERE alias = ?`,
		boolInt(enabled), time.Now().UnixNano(), alias); err != nil {
		return fmt.Errorf("metricsrelay: managed key enabled flip %q: %w", alias, err)
	}
	return nil
}

// SetKeyQuotaState updates only the quota-state triple columns — the
// header-observation write and PlanQuotaCheck's endpoint check land here.
// A targeted column update, never
// the whole row: an observation racing a dry mark must not revert either
// side. The reset timestamp is nullable — zero stores NULL, absent stays
// absent (the scan reads NULL back as the zero time).
func (s *Store) SetKeyQuotaState(alias, windowType string, usedPct float64, reset time.Time) error {
	var resetArg any
	if !reset.IsZero() {
		resetArg = reset.UnixNano()
	}
	if _, err := s.db.Exec(`UPDATE managed_keys SET quota_window_type = ?, quota_used_percentage = ?, quota_reset_timestamp = ?, updated_at = ? WHERE alias = ?`,
		windowType, usedPct, resetArg, time.Now().UnixNano(), alias); err != nil {
		return fmt.Errorf("metricsrelay: managed key quota state %q: %w", alias, err)
	}
	return nil
}

// KeyAssignment is one pool worker's locality hint for a wire and key
// class: the alias the orchestration loop last placed it on. Never a
// reservation — the relay's per-request selection treats it as preference
// only and never rewrites it (D13).
type KeyAssignment struct {
	Worker    string
	Wire      string
	Class     string
	Alias     string
	UpdatedAt time.Time
}

// SetAssignment upserts one worker's placement hint for a wire and class.
func (s *Store) SetAssignment(worker, wire, class, alias string) error {
	if worker == "" || alias == "" {
		return fmt.Errorf("assignment needs worker and alias (got %q, %q)", worker, alias)
	}
	switch class {
	case ClassDev, ClassReviewer:
	default:
		return fmt.Errorf("assignment %s: role_class %q is dev or reviewer — any other value is refused", worker, class)
	}
	_, err := s.db.Exec(`INSERT INTO key_assignments (worker, wire, class, alias, updated_at) VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(worker, wire, class) DO UPDATE SET alias = excluded.alias, updated_at = excluded.updated_at`,
		worker, wire, class, alias, time.Now().UnixNano())
	if err != nil {
		return fmt.Errorf("metricsrelay: assignment upsert %s/%s/%s: %w", worker, wire, class, err)
	}
	return nil
}

// Assignment reads one worker's placement hint for a wire and class;
// found is false when the worker has none.
func (s *Store) Assignment(worker, wire, class string) (string, bool, error) {
	var alias string
	var updated int64
	err := s.db.QueryRow(`SELECT alias, updated_at FROM key_assignments WHERE worker = ? AND wire = ? AND class = ?`,
		worker, wire, class).Scan(&alias, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("metricsrelay: assignment read %s/%s/%s: %w", worker, wire, class, err)
	}
	return alias, true, nil
}

// DeleteAssignment clears one hint (membership change).
func (s *Store) DeleteAssignment(worker, wire, class string) error {
	if _, err := s.db.Exec(`DELETE FROM key_assignments WHERE worker = ? AND wire = ? AND class = ?`, worker, wire, class); err != nil {
		return fmt.Errorf("metricsrelay: assignment delete %s/%s/%s: %w", worker, wire, class, err)
	}
	return nil
}

// DeleteAliasAssignments cascades a key deletion: every worker hint
// pointing at the alias goes with it.
func (s *Store) DeleteAliasAssignments(alias string) error {
	if _, err := s.db.Exec(`DELETE FROM key_assignments WHERE alias = ?`, alias); err != nil {
		return fmt.Errorf("metricsrelay: assignment cascade %q: %w", alias, err)
	}
	return nil
}

// Assignments returns every hint, worker-then-wire-then-class ascending.
func (s *Store) Assignments() ([]KeyAssignment, error) {
	rows, err := s.db.Query(`SELECT worker, wire, class, alias, updated_at FROM key_assignments ORDER BY worker ASC, wire ASC, class ASC`)
	if err != nil {
		return nil, fmt.Errorf("metricsrelay: assignments read: %w", err)
	}
	defer rows.Close()
	var out []KeyAssignment
	for rows.Next() {
		var a KeyAssignment
		var updated int64
		if err := rows.Scan(&a.Worker, &a.Wire, &a.Class, &a.Alias, &updated); err != nil {
			return nil, fmt.Errorf("metricsrelay: assignment scan: %w", err)
		}
		a.UpdatedAt = time.Unix(0, updated)
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("metricsrelay: assignments read: %w", err)
	}
	return out, nil
}

// Seat is one static consumer binding (D20): a named caller that rides the
// relay's per-request path on its one bound key. A seat shares nothing
// with the pool machinery — no assignment residency, no worker budget, no
// revival FIFO — its priority orders only the throttle-gate hold queue.
// Secret is the optional Bearer the seat endpoint demands (empty is open,
// loopback posture per D9).
type Seat struct {
	Name       string
	Secret     string
	BoundAlias string
	RoleClass  string // "" (dev) or "reviewer"; the seat resolves within its class
	Priority   int    // 1-3, the hold-queue order (default 1)
	Enabled    bool
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

const seatCols = `name, secret, bound_alias, role_class, priority, enabled, created_at, updated_at`

// PutSeat upserts one seat by name; CreatedAt survives an update. The seat
// secret is stored plaintext — seats are not encrypted in the at-rest
// model — and a seat may bind no key at all (empty BoundAlias).
func (s *Store) PutSeat(st Seat) error {
	if st.Name == "" || strings.ContainsAny(st.Name, "/\x00") {
		return fmt.Errorf("seat name must be non-empty with no '/' (got %q)", st.Name)
	}
	if st.Priority < 1 || st.Priority > 3 {
		return fmt.Errorf("seat %q: priority %d out of range 1-3", st.Name, st.Priority)
	}
	switch st.RoleClass {
	case "", "dev", "reviewer":
	default:
		return fmt.Errorf("seat %q: role_class %q is dev or reviewer — any other value is refused", st.Name, st.RoleClass)
	}
	// The binding rides the seat's class: a reviewer-class seat binds
	// reviewer entries, a dev-class seat dev ones (Q7=A). The one guard
	// every write path routes through — the dash and the REST upsert both
	// land here. A binding to an unknown alias stays the callers'
	// existence check (PutSeat never owned it); the class read skips it.
	if st.BoundAlias != "" {
		var keyClass string
		err := s.db.QueryRow(`SELECT role_class FROM managed_keys WHERE alias = ?`, st.BoundAlias).Scan(&keyClass)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			// existence is the callers' guard
		case err != nil:
			return fmt.Errorf("metricsrelay: seat %q: bound key read: %w", st.Name, err)
		case !classMatches(&ManagedKey{RoleClass: keyClass}, st.RoleClass):
			return fmt.Errorf("seat %q: a %s-class seat cannot bind %s-class key %q — bind within the seat's class",
				st.Name, classWord(st.RoleClass), classWord(keyClass), st.BoundAlias)
		}
	}
	now := time.Now()
	if st.UpdatedAt.IsZero() {
		st.UpdatedAt = now
	}
	if st.CreatedAt.IsZero() {
		st.CreatedAt = now
	}
	_, err := s.db.Exec(`INSERT INTO seats (`+seatCols+`) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(name) DO UPDATE SET
			secret = excluded.secret, bound_alias = excluded.bound_alias,
			role_class = excluded.role_class, priority = excluded.priority,
			enabled = excluded.enabled, updated_at = excluded.updated_at`,
		st.Name, st.Secret, st.BoundAlias, st.RoleClass, st.Priority, boolInt(st.Enabled),
		st.CreatedAt.UnixNano(), st.UpdatedAt.UnixNano())
	if err != nil {
		return fmt.Errorf("metricsrelay: seat upsert %q: %w", st.Name, err)
	}
	return nil
}

// Seat reads one seat back; found is false when the name is unknown.
func (s *Store) Seat(name string) (Seat, bool, error) {
	rows, err := s.db.Query(`SELECT `+seatCols+` FROM seats WHERE name = ?`, name)
	if err != nil {
		return Seat{}, false, fmt.Errorf("metricsrelay: seat read %q: %w", name, err)
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return Seat{}, false, fmt.Errorf("metricsrelay: seat read %q: %w", name, err)
		}
		return Seat{}, false, nil
	}
	st, err := s.scanSeat(rows)
	if err != nil {
		return Seat{}, false, err
	}
	return st, true, nil
}

// Seats returns every seat, name-ascending.
func (s *Store) Seats() ([]Seat, error) {
	rows, err := s.db.Query(`SELECT ` + seatCols + ` FROM seats ORDER BY name ASC`)
	if err != nil {
		return nil, fmt.Errorf("metricsrelay: seats read: %w", err)
	}
	defer rows.Close()
	var out []Seat
	for rows.Next() {
		st, err := s.scanSeat(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("metricsrelay: seats read: %w", err)
	}
	return out, nil
}

func (s *Store) scanSeat(rows *sql.Rows) (Seat, error) {
	var st Seat
	var enabled int
	var created, updated int64
	var roleClass string
	if err := rows.Scan(&st.Name, &st.Secret, &st.BoundAlias, &roleClass,
		&st.Priority, &enabled, &created, &updated); err != nil {
		return Seat{}, fmt.Errorf("metricsrelay: seat scan: %w", err)
	}
	st.RoleClass = roleClass
	// seats.secret is plaintext in the at-rest model — served back raw.
	st.Enabled = enabled != 0
	st.CreatedAt = time.Unix(0, created)
	st.UpdatedAt = time.Unix(0, updated)
	return st, nil
}

// DeleteSeat removes one seat binding.
func (s *Store) DeleteSeat(name string) error {
	if _, err := s.db.Exec(`DELETE FROM seats WHERE name = ?`, name); err != nil {
		return fmt.Errorf("metricsrelay: seat delete %q: %w", name, err)
	}
	return nil
}

// SeatsBoundTo names every seat bound to an alias — the consumed-key
// guard's seat half.
func (s *Store) SeatsBoundTo(alias string) ([]string, error) {
	rows, err := s.db.Query(`SELECT name FROM seats WHERE bound_alias = ? ORDER BY name ASC`, alias)
	if err != nil {
		return nil, fmt.Errorf("metricsrelay: seat binding read: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("metricsrelay: seat binding scan: %w", err)
		}
		out = append(out, name)
	}
	return out, rows.Err()
}

// unixNano serializes a mark time with 0 as the zero-time sentinel: the
// raw UnixNano of time.Time{} is platform-undefined (it wraps to a 1754
// wall clock on read), so zero round-trips as zero. unixTime restores it.
func unixNano(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}

func unixTime(n int64) time.Time {
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n)
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
