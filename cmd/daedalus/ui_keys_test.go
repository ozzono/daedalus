package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/metricsrelay"
)

// The Keys tab's pins (D21/D18/D20): the entry table's faces and their
// degradation, the add/edit form's write-only key and expiry semantics, the
// D18 controls (test probe, cascade delete, dry re-enable, the alias-
// collision warning, the replicate prefill), the seats section's form and
// re-bind block plus the seat's worker-config snippet, the stopped-FIFO
// strip, and the /metrics tab's managed fold with its parallel Seats
// section. The harness wires a real sqlite store, the pool over it,
// and a registry in-process — the daemon's own shape (metrics.go), minus
// the relay listener.

// keysHarness is one dashboard under test with the managed pool's faces
// wired: the sqlite store, the pool over it, and the workers' registry.
type keysHarness struct {
	srv   *httptest.Server
	s     *uiServer
	store *metricsrelay.Store
	pool  *metricsrelay.Pool
	reg   *metricsrelay.Registry
	led   *metricsrelay.Ledger
	// dbPath locates the harness store's file — set by the constructors
	// that open one (the raw at-rest reads in the auth tests use it).
	dbPath string
}

func newKeysHarness(t *testing.T) *keysHarness {
	t.Helper()
	dir := useDaemonDir(t)
	dbPath := filepath.Join(dir, "metrics.db")
	store, err := metricsrelay.OpenStore(dbPath, 0)
	if err != nil {
		t.Fatalf("open the harness store: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	h := &keysHarness{
		store:  store,
		pool:   metricsrelay.NewPool(store),
		reg:    metricsrelay.NewRegistry(time.Minute),
		led:    &metricsrelay.Ledger{},
		dbPath: dbPath,
	}
	h.s = newUIServer(config.Config{}, h.led, nil, nil)
	h.s.pool, h.s.registry, h.s.mstore = h.pool, h.reg, store
	h.srv = httptest.NewServer(h.s.routes())
	t.Cleanup(h.srv.Close)
	return h
}

// bareKeysHarness is the memory-mode dashboard: no store, no pool — the
// keys screen's not-wired face.
func bareKeysHarness(t *testing.T) *keysHarness {
	t.Helper()
	h := &keysHarness{s: newUIServer(config.Config{}, &metricsrelay.Ledger{}, nil, nil)}
	h.srv = httptest.NewServer(h.s.routes())
	t.Cleanup(h.srv.Close)
	return h
}

func (h *keysHarness) get(t *testing.T, path string) string {
	t.Helper()
	resp, err := http.Get(h.srv.URL + path)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s = %d", path, resp.StatusCode)
	}
	return h.readAll(t, resp)
}

// postForm answers one form post without following the redirect, so the
// save handlers' 303 contract is observable.
func (h *keysHarness) postForm(t *testing.T, path string, form url.Values) (int, http.Header, string) {
	t.Helper()
	return h.doPost(t, path, form, false)
}

// postHX answers one htmx form post (the HX-Request header set).
func (h *keysHarness) postHX(t *testing.T, path string, form url.Values) (int, http.Header, string) {
	t.Helper()
	return h.doPost(t, path, form, true)
}

func (h *keysHarness) doPost(t *testing.T, path string, form url.Values, hx bool) (int, http.Header, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, h.srv.URL+path, strings.NewReader(form.Encode()))
	if err != nil {
		t.Fatalf("build POST %s: %v", path, err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if hx {
		req.Header.Set("HX-Request", "true")
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse // the 303 is the response under test
	}}
	resp, err := client.Do(req)
	if err != nil && resp == nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	// ErrUseLastResponse makes the client hand back the 303 itself instead
	// of following it, with a nil error — the response is the one under test.
	defer resp.Body.Close()
	return resp.StatusCode, resp.Header, h.readAll(t, resp)
}

func (h *keysHarness) readAll(t *testing.T, resp *http.Response) string {
	t.Helper()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return string(b)
}

// enrollKey stores poolKey(alias) with the mutation applied — the shape
// every enrollment below starts from.
func enrollKey(t *testing.T, h *keysHarness, alias string, mutate func(*metricsrelay.ManagedKey)) metricsrelay.ManagedKey {
	t.Helper()
	k := metricsrelay.ManagedKey{
		Alias:   alias,
		Wire:    metricsrelay.WireAnthropic,
		URL:     "http://127.0.0.1:9101",
		Key:     "sk-" + alias + "-material",
		Tier:    2,
		Enabled: true,
	}
	if mutate != nil {
		mutate(&k)
	}
	if err := h.store.PutKey(k); err != nil {
		t.Fatalf("PutKey(%s): %v", alias, err)
	}
	return k
}

// keyUpsertForm is the entry form's field set — what a create and an edit
// post carry.
func keyUpsertForm(alias, wire, rawURL, key, models, tier, maxWorkers, maxRuns, expires string, enabled bool) url.Values {
	f := url.Values{
		"alias":       {alias},
		"wire":        {wire},
		"url":         {rawURL},
		"key":         {key},
		"models":      {models},
		"tier":        {tier},
		"max_workers": {maxWorkers},
		"max_runs":    {maxRuns},
		"expires":     {expires},
	}
	if enabled {
		f.Set("enabled", "on")
	}
	return f
}

func TestKeysViewFaces(t *testing.T) {
	t.Run("memory mode is the not-wired face", func(t *testing.T) {
		s := newUIServer(config.Config{}, nil, nil, nil)
		v := s.keysView()
		if !v.NotWired || v.Rows != nil || v.Seats != nil || v.Stops != nil || v.StoreErr != "" {
			t.Errorf("keysView(memory mode) = %+v, want the not-wired face alone", v)
		}
	})

	t.Run("a store failure degrades loudly", func(t *testing.T) {
		dir := useDaemonDir(t)
		store, err := metricsrelay.OpenStore(filepath.Join(dir, "metrics.db"), 0)
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		s := newUIServer(config.Config{}, nil, nil, nil)
		s.mstore = store
		if err := store.Close(); err != nil {
			t.Fatalf("close store: %v", err)
		}
		v := s.keysView()
		if v.StoreErr == "" || v.Rows != nil {
			t.Errorf("keysView(closed store) = %+v, want the error face and no invented rows", v)
		}
	})

	t.Run("the relay-down face renders the store alone", func(t *testing.T) {
		dir := useDaemonDir(t)
		store, err := metricsrelay.OpenStore(filepath.Join(dir, "metrics.db"), 0)
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		t.Cleanup(func() { store.Close() })
		if err := store.PutKey(metricsrelay.ManagedKey{Alias: "k-d", Wire: metricsrelay.WireAnthropic,
			URL: "http://u.example", Key: "sk-d-material", Tier: 3, Enabled: true}); err != nil {
			t.Fatalf("PutKey: %v", err)
		}
		s := newUIServer(config.Config{}, nil, nil, nil)
		s.mstore = store // no pool: the degraded wiring
		v := s.keysView()
		if !v.Degraded || len(v.Rows) != 1 {
			t.Fatalf("keysView(degraded) = %+v, want the degraded face over the store's row", v)
		}
		row := v.Rows[0]
		if row.Probe != "" || row.Holding != nil || row.HoldCount != 0 || row.Cost != "—" {
			t.Errorf("degraded row = %+v, want the runtime cells empty and the cost dash", row)
		}
	})

	t.Run("the class reads dev unless it is reviewer", func(t *testing.T) {
		dir := useDaemonDir(t)
		store, err := metricsrelay.OpenStore(filepath.Join(dir, "metrics.db"), 0)
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		t.Cleanup(func() { store.Close() })
		rev := metricsrelay.ManagedKey{Alias: "k-rev", Wire: metricsrelay.WireAnthropic,
			URL: "http://u.example", Key: "sk-rev-material", Tier: 2, Enabled: true,
			RoleClass: metricsrelay.ClassReviewer}
		if err := store.PutKey(rev); err != nil {
			t.Fatalf("PutKey(k-rev): %v", err)
		}
		if err := store.PutKey(metricsrelay.ManagedKey{Alias: "k-dev", Wire: metricsrelay.WireAnthropic,
			URL: "http://u.example", Key: "sk-dev-material", Tier: 2, Enabled: true}); err != nil {
			t.Fatalf("PutKey(k-dev): %v", err)
		}
		s := newUIServer(config.Config{}, nil, nil, nil)
		s.mstore = store
		v := s.keysView()
		if len(v.Rows) != 2 {
			t.Fatalf("keysView rows = %d, want the two enrolled", len(v.Rows))
		}
		for _, row := range v.Rows {
			want := metricsrelay.ClassDev
			if row.Alias == "k-rev" {
				want = metricsrelay.ClassReviewer
			}
			if row.Class != want {
				t.Errorf("row %s class = %q, want %q (the empty class reads dev everywhere)", row.Alias, row.Class, want)
			}
		}
	})

	t.Run("the status taxonomy reads expired first", func(t *testing.T) {
		now := time.Now()
		past := now.Add(-time.Hour)
		expired := &metricsrelay.ManagedKey{Alias: "k", Enabled: true, ExpiresAt: &past}
		if status, badge := keyStatusOf(expired, now); status != "expired" || badge != "b-fail" {
			t.Errorf("keyStatusOf(expired) = (%q, %q), want expired/b-fail", status, badge)
		}
		if note := keyStatusNote(expired, now); !strings.Contains(note, "set to the future or clear to revive") {
			t.Errorf("keyStatusNote(expired) = %q, want the revival remedy", note)
		}

		perm := &metricsrelay.ManagedKey{Alias: "k", Enabled: true, DryKind: metricsrelay.DryPermanent, DrySince: past}
		if status, badge := keyStatusOf(perm, now); status != "permanent-dry" || badge != "b-fail" {
			t.Errorf("keyStatusOf(permanent) = (%q, %q), want permanent-dry/b-fail", status, badge)
		}
		if note := keyStatusNote(perm, now); !strings.Contains(note, "manual re-enable only") {
			t.Errorf("keyStatusNote(permanent) = %q, want the no-auto-revival wording", note)
		}

		dry := &metricsrelay.ManagedKey{Alias: "k", Enabled: true,
			DryKind: metricsrelay.DryTransient, DrySince: past, DryUntil: now.Add(12 * time.Minute)}
		if status, badge := keyStatusOf(dry, now); status != "dry (dry-transient)" || badge != "b-wait" {
			t.Errorf("keyStatusOf(dry) = (%q, %q), want the kind named with the waiting badge", status, badge)
		}
		if note := keyStatusNote(dry, now); !strings.Contains(note, "refill in 12m") {
			t.Errorf("keyStatusNote(dry) = %q, want the humanized refill", note)
		}

		disabled := &metricsrelay.ManagedKey{Alias: "k", Enabled: false}
		if status, badge := keyStatusOf(disabled, now); status != "disabled" || badge != "b-idle" {
			t.Errorf("keyStatusOf(disabled) = (%q, %q), want disabled/b-idle", status, badge)
		}
		live := &metricsrelay.ManagedKey{Alias: "k", Enabled: true}
		if status, badge := keyStatusOf(live, now); status != "live" || badge != "b-run" {
			t.Errorf("keyStatusOf(live) = (%q, %q), want live/b-run", status, badge)
		}
		// An expired dry entry reads expired — never a dry face that would
		// offer a re-enable D23 makes inert.
		expiredDry := &metricsrelay.ManagedKey{Alias: "k", Enabled: true, DryKind: metricsrelay.DryTransient, ExpiresAt: &past}
		if status, _ := keyStatusOf(expiredDry, now); status != "expired" {
			t.Errorf("keyStatusOf(expired dry) = %q, want expired first", status)
		}
	})
}

// TestKeyDisplayHelpers pins the entry table's small formatters: the
// effective-cap cell's override/tier-default faces, the humanized wait, the
// endpoint host, the delete confirm's consumer naming, the seat re-bind
// error's status word, and the write paths' parsers.
func TestKeyDisplayHelpers(t *testing.T) {
	if got := capCell(3, 3); got != "3" {
		t.Errorf("capCell(override) = %q, want the plain figure", got)
	}
	if got := capCell(0, 4); got != "4 (tier default)" {
		t.Errorf("capCell(inherited) = %q, want the tier default noted", got)
	}

	if got := humanizeIn(30 * time.Second); got != "in 30s" {
		t.Errorf("humanizeIn(30s) = %q", got)
	}
	if got := humanizeIn(12 * time.Minute); got != "in 12m" {
		t.Errorf("humanizeIn(12m) = %q", got)
	}
	if got := humanizeIn(5 * time.Hour); got != "in 5h" {
		t.Errorf("humanizeIn(5h) = %q", got)
	}
	if got := humanizeIn(3 * 24 * time.Hour); got != "in 3d" {
		t.Errorf("humanizeIn(3d) = %q", got)
	}
	if got := humanizeIn(0); got != "now" {
		t.Errorf("humanizeIn(0) = %q, want the now face", got)
	}

	if got := urlHost("https://relay.example.net:8443"); got != "relay.example.net:8443" {
		t.Errorf("urlHost(origin) = %q", got)
	}
	// A base-path entry renders host plus path — two distinct base-path
	// entries never share an identity (BP-D).
	if got := urlHost("https://api.z.ai/api/paas/v4"); got != "api.z.ai/api/paas/v4" {
		t.Errorf("urlHost(base path) = %q, want host plus path", got)
	}
	if got := urlHost("https://relay.example/v1/"); got != "relay.example/v1" {
		t.Errorf("urlHost(trailing slash) = %q, want the slash-free face", got)
	}
	if got := urlHost("not a url"); got != "not a url" {
		t.Errorf("urlHost(garbage) = %q, want the raw string", got)
	}

	if got := keyDeleteConfirm("k1", nil, nil); !strings.Contains(got, "Delete key k1?") || !strings.Contains(got, "Nothing consumes it.") {
		t.Errorf("keyDeleteConfirm(unconsumed) = %q", got)
	}
	got := keyDeleteConfirm("k1", []string{"w-9", "w-3"}, []string{"ci"})
	for _, want := range []string{"Assigned workers: w-9, w-3.", "Bound seats: ci."} {
		if !strings.Contains(got, want) {
			t.Errorf("keyDeleteConfirm(consumed) = %q, want %q", got, want)
		}
	}

	if got := boundKeyStatusWord(&metricsrelay.ManagedKey{Enabled: false}, time.Now()); got != "disabled" {
		t.Errorf("boundKeyStatusWord(disabled) = %q", got)
	}
	past := time.Now().Add(-time.Hour)
	if got := boundKeyStatusWord(&metricsrelay.ManagedKey{Enabled: true, ExpiresAt: &past}, time.Now()); got != "expired" {
		t.Errorf("boundKeyStatusWord(expired) = %q, want expiry named over the enabled toggle", got)
	}

	if models := splitModels("m-a, m-b\n m-c ,,"); strings.Join(models, "|") != "m-a|m-b|m-c" {
		t.Errorf("splitModels = %v, want the comma and newline forms split", models)
	}
	if models := splitModels(""); models != nil {
		t.Errorf("splitModels(empty) = %v, want none", models)
	}

	if n, err := parseOptInt(""); n != 0 || err != nil {
		t.Errorf("parseOptInt(empty) = (%d, %v), want the tier default", n, err)
	}
	if n, err := parseOptInt("3"); n != 3 || err != nil {
		t.Errorf("parseOptInt(3) = (%d, %v)", n, err)
	}
	for _, bad := range []string{"-1", "abc"} {
		if _, err := parseOptInt(bad); err == nil {
			t.Errorf("parseOptInt(%q) parsed, want the refusal", bad)
		}
	}

	future, err := parseExpiry("2030-01-02T15:04")
	if err != nil || future == nil || future.Year() != 2030 || future.Month() != time.January || future.Day() != 2 || future.Hour() != 15 {
		t.Errorf("parseExpiry(datetime-local) = (%v, %v), want the minute form", future, err)
	}
	if secs, err := parseExpiry("2030-01-02T15:04:05"); err != nil || secs == nil || secs.Second() != 5 {
		t.Errorf("parseExpiry(seconds form) = (%v, %v)", secs, err)
	}
	if date, err := parseExpiry("2030-01-02"); err != nil || date == nil || date.Hour() != 0 {
		t.Errorf("parseExpiry(bare date) = (%v, %v), want midnight", date, err)
	}
	if garbage, err := parseExpiry("not a date"); err == nil || garbage != nil {
		t.Errorf("parseExpiry(garbage) = (%v, %v), want the refusal", garbage, err)
	}
}

// TestKeyFromForm pins the entry write's validation set and its edit
// semantics: the blank key keeps the stored material, the live dry state
// and the last-used stamp ride the stored row through the edit (the dry
// re-enable is the dry state's only writer), and the expiry field is the
// whole D23 revival.
func TestKeyFromForm(t *testing.T) {
	valid := uiKeyForm{Alias: "k", Wire: metricsrelay.WireAnthropic, URL: "http://u.example",
		Models: "m-a, m-b", Tier: 2, MaxWorkers: "3", Enabled: true, Errors: map[string]string{}}

	k, errs := keyFromForm(valid, "sk-material", "2", metricsrelay.ManagedKey{}, false)
	if len(errs) != 0 {
		t.Fatalf("keyFromForm(valid) errors = %v, want none", errs)
	}
	if k.Alias != "k" || k.Wire != metricsrelay.WireAnthropic || k.URL != "http://u.example" ||
		k.Tier != 2 || k.MaxWorkers != 3 || k.MaxRuns != 0 || k.Key != "sk-material" || !k.Enabled {
		t.Errorf("keyFromForm(valid) = %+v, want the submitted shape", k)
	}
	if !k.ServesModel("m-a") || k.ServesModel("m-c") {
		t.Errorf("models = %v, want the split list carried", k.Models)
	}
	if k.ExpiresAt != nil {
		t.Errorf("ExpiresAt = %v, want nil (empty is no expiration)", k.ExpiresAt)
	}

	// A base path composes now (BP-A): the form's url gate demands only a
	// scheme and a host — the store owns the query/fragment refusal.
	basePath := valid
	basePath.URL = "https://api.z.ai/api/paas/v4"
	basePath.Errors = map[string]string{}
	if _, errs := keyFromForm(basePath, "sk-material", "2", metricsrelay.ManagedKey{}, false); len(errs) != 0 {
		t.Errorf("keyFromForm(base-path url) errors = %v, want none", errs)
	}

	// The class select: blank rides dev (stored normalized, never ""),
	// reviewer rides reviewer, anything else is a loud field error, and
	// the reviewer class never lands on the decision wire.
	blank := valid
	blank.Errors = map[string]string{}
	if k, errs := keyFromForm(blank, "sk-material", "2", metricsrelay.ManagedKey{}, false); len(errs) != 0 || k.RoleClass != metricsrelay.ClassDev {
		t.Errorf("keyFromForm(blank class) = (%+v, %v), want the dev default stored", k.RoleClass, errs)
	}
	reviewer := valid
	reviewer.Class = metricsrelay.ClassReviewer
	reviewer.Errors = map[string]string{}
	if k, errs := keyFromForm(reviewer, "sk-material", "2", metricsrelay.ManagedKey{}, false); len(errs) != 0 || k.RoleClass != metricsrelay.ClassReviewer {
		t.Errorf("keyFromForm(class reviewer) = (%+v, %v), want the reviewer class stored", k.RoleClass, errs)
	}
	decision := reviewer
	decision.Wire = metricsrelay.WireDecision
	decision.Errors = map[string]string{}
	if _, errs := keyFromForm(decision, "", "2", metricsrelay.ManagedKey{}, false); !strings.Contains(errs["class"], "cannot take the reviewer class") {
		t.Errorf("keyFromForm(decision reviewer) errors = %v, want the decision wire refusing the class", errs)
	}

	t.Run("the inline error set", func(t *testing.T) {
		for _, c := range []struct {
			name        string
			keyMaterial string
			tier        string
			mut         func(*uiKeyForm)
			want        string
		}{
			{"alias required", "", "2", func(f *uiKeyForm) { f.Alias = "" }, "alias"},
			{"alias no slash", "", "2", func(f *uiKeyForm) { f.Alias = "a/b" }, "alias"},
			{"wire required", "", "2", func(f *uiKeyForm) { f.Wire = "http" }, "wire"},
			{"url needs scheme and host", "", "2", func(f *uiKeyForm) { f.URL = "u.example" }, "url"},
			{"a create needs key material", "", "2", func(f *uiKeyForm) {}, "key"},
			{"tier is 1-3", "", "4", func(f *uiKeyForm) {}, "tier"},
			{"tier is a number", "", "abc", func(f *uiKeyForm) {}, "tier"},
			{"negative cap", "", "2", func(f *uiKeyForm) { f.MaxWorkers = "-2" }, "max_workers"},
			{"garbage expiry", "", "2", func(f *uiKeyForm) { f.Expires = "soon" }, "expires"},
			{"class enum", "", "2", func(f *uiKeyForm) { f.Class = "sandbox" }, "class"},
		} {
			f := valid
			f.Errors = map[string]string{}
			c.mut(&f)
			_, errs := keyFromForm(f, c.keyMaterial, c.tier, metricsrelay.ManagedKey{}, false)
			if errs[c.want] == "" {
				t.Errorf("%s: errors = %v, want the %q field named", c.name, errs, c.want)
			}
		}
	})

	t.Run("an edit keeps the stored secret and the pool's own state", func(t *testing.T) {
		now := time.Now()
		stored := metricsrelay.ManagedKey{
			Alias: "k", Wire: metricsrelay.WireAnthropic, URL: "http://u.example", Key: "sk-stored",
			Tier: 2, DryKind: metricsrelay.DryTransient,
			DryUntil: now.Add(5 * time.Minute), DrySince: now.Add(-time.Hour), LastUsed: now.Add(-2 * time.Hour),
		}
		f := valid
		f.Errors = map[string]string{}
		k, errs := keyFromForm(f, "", "2", stored, true)
		if len(errs) != 0 {
			t.Fatalf("edit errors = %v, want none (a blank key keeps the stored material)", errs)
		}
		if k.Key != "sk-stored" {
			t.Errorf("edited key material = %q, want the stored one kept", k.Key)
		}
		if k.DryKind != stored.DryKind || !k.DryUntil.Equal(stored.DryUntil) || !k.DrySince.Equal(stored.DrySince) {
			t.Errorf("edited dry state = (%q, %v, %v), want the live state carried whole", k.DryKind, k.DryUntil, k.DrySince)
		}
		if !k.LastUsed.Equal(stored.LastUsed) {
			t.Errorf("edited LastUsed = %v, want the pool's LRU stamp carried", k.LastUsed)
		}
	})

	t.Run("the expiry edit is the revival", func(t *testing.T) {
		past := time.Now().Add(-time.Hour)
		stored := metricsrelay.ManagedKey{Alias: "k", Wire: metricsrelay.WireAnthropic, URL: "http://u.example",
			Key: "sk-stored", Tier: 2, Enabled: true, ExpiresAt: &past}
		f := valid
		f.Errors = map[string]string{}

		k, errs := keyFromForm(f, "", "2", stored, true)
		if len(errs) != 0 {
			t.Fatalf("clearing errors = %v, want none", errs)
		}
		if k.ExpiresAt != nil {
			t.Errorf("cleared expiry = %v, want nil — clearing is the whole revival", k.ExpiresAt)
		}

		f.Expires = "2030-01-02T15:04"
		k, errs = keyFromForm(f, "", "2", stored, true)
		if len(errs) != 0 {
			t.Fatalf("future-dating errors = %v, want none", errs)
		}
		if k.ExpiresAt == nil || k.Expired(time.Date(2029, 1, 1, 0, 0, 0, 0, time.Local)) {
			t.Errorf("future-dated expiry = %v, want the submitted date set", k.ExpiresAt)
		}
	})
}

func TestKeysTabRenders(t *testing.T) {
	t.Run("memory mode renders the not-wired face and refuses the writes", func(t *testing.T) {
		h := bareKeysHarness(t)
		page := h.get(t, "/keys")
		if !strings.Contains(page, "The managed key pool is not wired") {
			t.Errorf("the keys page lost its not-wired face:\n%s", page)
		}
		if strings.Contains(page, "No keys enrolled") {
			t.Error("the not-wired face must not read as an empty pool")
		}

		if code, _, body := h.postForm(t, "/keys", keyUpsertForm("k1", "anthropic", "http://u.example", "sk", "", "2", "", "", "", true)); code != http.StatusOK || !strings.Contains(body, "the managed pool is not wired") {
			t.Errorf("POST /keys in memory mode = (%d, %q), want the refusal", code, body)
		}
		if _, _, body := h.postForm(t, "/keys/ghost/delete", url.Values{}); !strings.Contains(body, "the managed pool is not wired") {
			t.Errorf("delete flash = %q, want the not-wired refusal", body)
		}
		if _, _, body := h.postForm(t, "/seats", url.Values{"name": {"ci"}}); !strings.Contains(body, "the seats section needs the sqlite metrics store") {
			t.Errorf("seat save = %q, want the not-wired refusal", body)
		}
	})

	t.Run("an empty pool renders its explicit empty states", func(t *testing.T) {
		h := newKeysHarness(t)
		page := h.get(t, "/keys")
		for _, want := range []string{
			"No keys enrolled — add the first one below.",
			"No seats — a seat is a named caller",
			`<form hx-post="/keys" hx-target="#key-form" hx-swap="outerHTML">`,
		} {
			if !strings.Contains(page, want) {
				t.Errorf("the empty keys page lacks %q:\n%s", want, page)
			}
		}
		if strings.Contains(page, "not wired") {
			t.Errorf("the wired empty pool rendered a not-wired face:\n%s", page)
		}
	})

	t.Run("an enrolled entry renders its D21 columns", func(t *testing.T) {
		h := newKeysHarness(t)
		enrollKey(t, h, "k1", func(k *metricsrelay.ManagedKey) {
			k.MaxWorkers = 3
			k.Models = []string{"m-a", "m-b"}
		})
		if err := h.store.SetAssignment("w-9", metricsrelay.WireAnthropic, metricsrelay.ClassDev, "k1"); err != nil {
			t.Fatalf("SetAssignment: %v", err)
		}
		if err := h.store.PutSeat(metricsrelay.Seat{Name: "ci", Secret: "s3cret", BoundAlias: "k1", Priority: 2, Enabled: true}); err != nil {
			t.Fatalf("PutSeat: %v", err)
		}

		page := h.get(t, "/keys")
		if !strings.Contains(page, `<a class="tab on" href="/keys">Keys</a>`) {
			t.Errorf("the keys page lost its nav tab:\n%s", page)
		}
		if !strings.Contains(page, `href="/keys?edit=k1">k1</a>`) {
			t.Errorf("the entry table lost the alias link:\n%s", page)
		}
		// The masked key only — the material never rides the page.
		if !strings.Contains(page, `title="masked — the key material is never rendered">`+metricsrelay.MaskKey("sk-k1-material")) {
			t.Errorf("the entry table lost the masked key cell:\n%s", page)
		}
		if strings.Contains(page, "sk-k1-material") {
			t.Errorf("the entry table rendered key material:\n%s", page)
		}
		if !strings.Contains(page, `<td class="mono text-xs pt-3">3</td>`) {
			t.Errorf("the max-workers cell lost its override face:\n%s", page)
		}
		if !strings.Contains(page, "2 (tier default)") {
			t.Errorf("the max-runs cell lost its tier-default face:\n%s", page)
		}
		if !strings.Contains(page, `<span class="mono">w-9</span>`) || !strings.Contains(page, "seats: <span class=\"mono\">ci</span>") {
			t.Errorf("the consumers cell lost its lists:\n%s", page)
		}
		if !strings.Contains(page, `<span class="text-slate-500">no holds</span>`) {
			t.Errorf("the queue cell lost its empty state:\n%s", page)
		}
		// The usage fold: nothing relayed yet, the explicit dash cost.
		if !strings.Contains(page, "0 calls · <span title=\"tokens in / out\">0/0</span> · —") {
			t.Errorf("the usage cell lost its empty fold:\n%s", page)
		}
		// The bound seat's state names its key's face.
		if !strings.Contains(page, `<span class="badge b-idle">live</span>`) {
			t.Errorf("the seat row lost its bound-key state:\n%s", page)
		}
		// The seat's secret is a "set" badge, never the material.
		if !strings.Contains(page, `title="a secret is saved — it is never rendered">set</span>`) {
			t.Errorf("the seat row lost its secret badge:\n%s", page)
		}
		if strings.Contains(page, "s3cret") {
			t.Errorf("the seat's secret rendered:\n%s", page)
		}
		// The delete confirm names the consumers it will cascade.
		if !strings.Contains(page, `hx-confirm="Delete key k1? Assigned workers: w-9. Bound seats: ci. The key_assignments cascade and in-flight rounds die loud pool-config at their next request."`) {
			t.Errorf("the delete button lost its confirm:\n%s", page)
		}
	})

	t.Run("the re-enable affordances follow the dry state", func(t *testing.T) {
		h := newKeysHarness(t)
		past := time.Now().Add(-time.Hour)
		enrollKey(t, h, "k-dry", func(k *metricsrelay.ManagedKey) {
			k.DryKind = metricsrelay.DryTransient
			k.DryUntil = time.Now().Add(5 * time.Minute)
			k.DrySince = past
		})
		enrollKey(t, h, "k-x", func(k *metricsrelay.ManagedKey) {
			k.DryKind = metricsrelay.DryTransient
			k.DryUntil = time.Now().Add(5 * time.Minute)
			k.DrySince = past
			k.ExpiresAt = &past
		})

		page := h.get(t, "/keys")
		if !strings.Contains(page, `hx-post="/keys/k-dry/reenable"`) {
			t.Errorf("the dry entry lost its re-enable control:\n%s", page)
		}
		if strings.Contains(page, `hx-post="/keys/k-x/reenable"`) {
			t.Errorf("the expired entry offered a re-enable — revival there is edit-only:\n%s", page)
		}

		edit := h.get(t, "/keys?edit=k-x")
		if !strings.Contains(edit, "Re-enable (inert — expired)") {
			t.Errorf("the expired entry's form lost its inert face:\n%s", edit)
		}
	})

	t.Run("the ledger fold fills the usage cells", func(t *testing.T) {
		h := newKeysHarness(t)
		enrollKey(t, h, "k1", nil)
		h.led.Append(metricsrelay.Entry{At: time.Now().Add(-time.Minute), Worker: "w", Wire: metricsrelay.WireAnthropic,
			Alias: "k1", Model: "m-a", InputTokens: 1_000_000, OutputTokens: 500_000, Status: 200})
		h.s.swapPrices(map[string]modelPrice{"m-a": {In: 3, Out: 2}})

		page := h.get(t, "/keys")
		// 1M in at $3 + 0.5M out at $2 = $4.
		if !strings.Contains(page, "1 calls · <span title=\"tokens in / out\">1.00M/500.0k</span> · $4.0000") {
			t.Errorf("the usage cell lost its ledger fold:\n%s", page)
		}
	})

	t.Run("the degraded wiring dashes the runtime cells", func(t *testing.T) {
		dir := useDaemonDir(t)
		store, err := metricsrelay.OpenStore(filepath.Join(dir, "metrics.db"), 0)
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		t.Cleanup(func() { store.Close() })
		if err := store.PutKey(metricsrelay.ManagedKey{Alias: "k-d", Wire: metricsrelay.WireAnthropic,
			URL: "http://u.example", Key: "sk-d-material", Tier: 2, Enabled: true}); err != nil {
			t.Fatalf("PutKey: %v", err)
		}
		s := newUIServer(config.Config{}, nil, nil, nil)
		s.mstore = store
		srv := httptest.NewServer(s.routes())
		t.Cleanup(srv.Close)
		h := &keysHarness{s: s, srv: srv, store: store}

		page := h.get(t, "/keys")
		if !strings.Contains(page, "Relay runtime state unavailable") {
			t.Errorf("the degraded page lost its note:\n%s", page)
		}
		if !strings.Contains(page, "probe: —") {
			t.Errorf("the degraded probe cell is not the dash:\n%s", page)
		}
		if strings.Contains(page, "Stopped FIFO") {
			t.Errorf("the degraded page rendered a runtime FIFO:\n%s", page)
		}
	})
}

func TestKeysSaveCreateAndEdit(t *testing.T) {
	t.Run("a create upserts and redirects", func(t *testing.T) {
		h := newKeysHarness(t)
		code, hdr, _ := h.postForm(t, "/keys", keyUpsertForm("k1", "anthropic", "http://u.example",
			"sk-k1-material", "m-a, m-b", "2", "3", "", "", true))
		if code != http.StatusSeeOther {
			t.Fatalf("create = %d, want the 303", code)
		}
		if loc := hdr.Get("Location"); loc != "/keys?saved=k1" {
			t.Errorf("Location = %q, want the saved flash's query", loc)
		}
		k, found, err := h.store.Key("k1")
		if err != nil || !found {
			t.Fatalf("read k1: found %v, err %v", found, err)
		}
		if k.Key != "sk-k1-material" || k.Tier != 2 || k.MaxWorkers != 3 || !k.Enabled || !k.ServesModel("m-b") {
			t.Errorf("stored = %+v, want the submitted shape", k)
		}

		page := h.get(t, "/keys?saved=k1")
		if !strings.Contains(page, "saved key k1.") {
			t.Errorf("the saved flash is missing:\n%s", page)
		}
	})

	t.Run("an htmx create answers its re-render on a field error", func(t *testing.T) {
		h := newKeysHarness(t)
		code, hdr, body := h.postHX(t, "/keys", keyUpsertForm("k1", "anthropic", "http://u.example",
			"", "", "2", "", "", "", true))
		if code != http.StatusOK || hdr.Get("HX-Redirect") != "" {
			t.Fatalf("failed htmx create = (%d, %v), want the fragment re-render", code, hdr)
		}
		if !strings.Contains(body, "paste the key material — it is stored once and never rendered back.") {
			t.Errorf("the re-render lost the inline error:\n%s", body)
		}
		if !strings.Contains(body, `value="k1"`) {
			t.Errorf("the re-render cleared the operator's alias:\n%s", body)
		}
		if _, found, _ := h.store.Key("k1"); found {
			t.Error("the failed create stored an entry")
		}
	})

	t.Run("an edit keeps the secret and the pool's own state", func(t *testing.T) {
		h := newKeysHarness(t)
		k := enrollKey(t, h, "k-e", nil)
		past := time.Now().Add(-time.Hour)
		until := time.Now().Add(5 * time.Minute)
		if err := h.store.SetKeyDry("k-e", metricsrelay.DryTransient, until, past); err != nil {
			t.Fatalf("SetKeyDry: %v", err)
		}
		if err := h.store.MarkKeyUsed("k-e", past); err != nil {
			t.Fatalf("MarkKeyUsed: %v", err)
		}

		// A blank key: the edit keeps the stored material and the live dry
		// state, and takes the form's caps.
		code, _, _ := h.postForm(t, "/keys", keyUpsertForm("k-e", metricsrelay.WireAnthropic, "http://u2.example",
			"", "", "1", "7", "", "", true))
		if code != http.StatusSeeOther {
			t.Fatalf("edit = %d, want the 303", code)
		}
		got, found, err := h.store.Key("k-e")
		if err != nil || !found {
			t.Fatalf("read k-e: found %v, err %v", found, err)
		}
		if got.Key != k.Key {
			t.Errorf("edited material = %q, want the stored key kept", got.Key)
		}
		if got.DryKind != metricsrelay.DryTransient || !got.DryUntil.Equal(until) {
			t.Errorf("edited dry state = (%q, %v), want the live state carried", got.DryKind, got.DryUntil)
		}
		if !got.LastUsed.Equal(past) {
			t.Errorf("edited LastUsed = %v, want the pool's stamp carried", got.LastUsed)
		}
		if got.Tier != 1 || got.MaxWorkers != 7 || got.URL != "http://u2.example" {
			t.Errorf("edited config = (tier %d, workers %d, url %q), want the form's values taken", got.Tier, got.MaxWorkers, got.URL)
		}
	})

	t.Run("a resubmitted key replaces the material", func(t *testing.T) {
		h := newKeysHarness(t)
		enrollKey(t, h, "k-r", nil)
		h.postForm(t, "/keys", keyUpsertForm("k-r", "anthropic", "http://u.example", "sk-new-material", "", "2", "", "", "", true))
		got, found, _ := h.store.Key("k-r")
		if !found || got.Key != "sk-new-material" {
			t.Errorf("material = %q, want the resubmitted key stored", got.Key)
		}
	})

	t.Run("the expiry edit revives an expired entry", func(t *testing.T) {
		h := newKeysHarness(t)
		past := time.Now().Add(-time.Hour)
		enrollKey(t, h, "k-x", func(k *metricsrelay.ManagedKey) { k.ExpiresAt = &past })
		if k, found, _ := h.store.Key("k-x"); !found || !k.Expired(time.Now()) {
			t.Fatal("seed: the entry is not expired")
		}

		h.postForm(t, "/keys", keyUpsertForm("k-x", "anthropic", "http://u.example", "", "", "2", "", "", "", true))
		got, found, _ := h.store.Key("k-x")
		if !found || got.Expired(time.Now()) || got.ExpiresAt != nil {
			t.Errorf("cleared entry = (expires %v), want the revival — no probe, no re-enable, the row fresh", got.ExpiresAt)
		}

		h.postForm(t, "/keys", keyUpsertForm("k-x", "anthropic", "http://u.example", "", "", "2", "", "", "2030-01-02T15:04", true))
		got, _, _ = h.store.Key("k-x")
		if got.Expired(time.Now()) || got.ExpiresAt == nil || got.ExpiresAt.Year() != 2030 {
			t.Errorf("future-dated entry = (expires %v), want the submitted expiry stored", got.ExpiresAt)
		}
	})

	t.Run("the edit form carries the confirm and never the secret", func(t *testing.T) {
		h := newKeysHarness(t)
		enrollKey(t, h, "k-f", nil)
		page := h.get(t, "/keys?edit=k-f")
		if !strings.Contains(page, `<input type="hidden" name="alias" value="k-f">`) {
			t.Errorf("the edit form lost its fixed alias:\n%s", page)
		}
		if !strings.Contains(page, `hx-target="#key-form" hx-swap="outerHTML" hx-confirm="`+keyEditConfirm+`"`) {
			t.Errorf("the edit form lost the D18 confirm:\n%s", page)
		}
		if !strings.Contains(page, `placeholder="saved (`+metricsrelay.MaskKey("sk-k-f-material")+`) — retype to change"`) {
			t.Errorf("the edit form lost the saved mask's placeholder:\n%s", page)
		}
		if strings.Contains(page, "sk-k-f-material") {
			t.Errorf("the edit form rendered key material:\n%s", page)
		}

		blank := h.get(t, "/keys")
		if !strings.Contains(blank, `<form hx-post="/keys" hx-target="#key-form" hx-swap="outerHTML">`) {
			t.Errorf("the create form grew an edit confirm:\n%s", blank)
		}
	})
}

func TestKeysDeleteReenableAndTest(t *testing.T) {
	t.Run("a delete cascades the assignments and names its consumers", func(t *testing.T) {
		h := newKeysHarness(t)
		enrollKey(t, h, "k1", nil)
		if err := h.store.SetAssignment("w-9", metricsrelay.WireAnthropic, metricsrelay.ClassDev, "k1"); err != nil {
			t.Fatalf("SetAssignment: %v", err)
		}
		if err := h.store.PutSeat(metricsrelay.Seat{Name: "ci", BoundAlias: "k1", Priority: 1, Enabled: true}); err != nil {
			t.Fatalf("PutSeat: %v", err)
		}

		_, _, body := h.postForm(t, "/keys/k1/delete", url.Values{})
		// The flash renders through html/template, so its apostrophes are
		// escaped — the wants name the escaped form the body actually carries.
		for _, want := range []string{
			"deleted k1 — key_assignments cascaded; in-flight rounds die loud pool-config at their next request.",
			"Formerly assigned: w-9.",
			"Seats ci ride the pool&#39;s redirect from their next request.",
		} {
			if !strings.Contains(body, want) {
				t.Errorf("the delete flash lacks %q: %s", want, body)
			}
		}
		if _, found, _ := h.store.Key("k1"); found {
			t.Error("the key survived its delete")
		}
		if asg, _ := h.store.Assignments(); len(asg) != 0 {
			t.Errorf("assignments = %v, want the cascade", asg)
		}
		// The seat survives the cascade — it rides the redirect, named above.
		if _, found, _ := h.store.Seat("ci"); !found {
			t.Error("the bound seat was deleted with the key — its confirm says redirect, not delete")
		}
	})

	t.Run("an unknown alias refuses", func(t *testing.T) {
		h := newKeysHarness(t)
		if _, _, body := h.postForm(t, "/keys/ghost/delete", url.Values{}); !strings.Contains(body, "no such key ghost") {
			t.Errorf("delete flash = %q", body)
		}
	})

	t.Run("a path-escaped alias deletes through its segment", func(t *testing.T) {
		h := newKeysHarness(t)
		enrollKey(t, h, "team a", nil)
		if code, _, _ := h.postForm(t, "/keys/team%20a/delete", url.Values{}); code != http.StatusOK {
			t.Fatalf("delete = %d", code)
		}
		if _, found, _ := h.store.Key("team a"); found {
			t.Error("the space-bearing alias survived its delete")
		}
	})

	t.Run("the dry re-enable clears the state", func(t *testing.T) {
		h := newKeysHarness(t)
		enrollKey(t, h, "k-dry", nil)
		if err := h.store.SetKeyDry("k-dry", metricsrelay.DryTransient, time.Now().Add(5*time.Minute), time.Now().Add(-time.Hour)); err != nil {
			t.Fatalf("SetKeyDry: %v", err)
		}
		_, _, body := h.postForm(t, "/keys/k-dry/reenable", url.Values{})
		if !strings.Contains(body, "re-enabled k-dry — the relay&#39;s reprobe and the orchestration loop take it from here") {
			t.Errorf("re-enable flash = %q", body)
		}
		got, found, _ := h.store.Key("k-dry")
		if !found || got.DryKind != "" || !got.DryUntil.IsZero() || !got.Enabled {
			t.Errorf("re-enabled = (dry %q, until %v, enabled %v), want the state cleared and the toggle on", got.DryKind, got.DryUntil, got.Enabled)
		}
	})

	t.Run("the re-enable is inert for an expired entry", func(t *testing.T) {
		h := newKeysHarness(t)
		past := time.Now().Add(-time.Hour)
		enrollKey(t, h, "k-x", func(k *metricsrelay.ManagedKey) {
			k.ExpiresAt = &past
			k.Enabled = false
		})
		if err := h.store.SetKeyDry("k-x", metricsrelay.DryTransient, time.Now().Add(5*time.Minute), past); err != nil {
			t.Fatalf("SetKeyDry: %v", err)
		}
		_, _, body := h.postForm(t, "/keys/k-x/reenable", url.Values{})
		if !strings.Contains(body, "re-enable is inert for k-x — the key is expired; set the expiry to the future or clear it to revive") {
			t.Errorf("inert flash = %q", body)
		}
		got, _, _ := h.store.Key("k-x")
		if got.DryKind != metricsrelay.DryTransient || got.Enabled {
			t.Errorf("the inert re-enable moved the row (dry %q, enabled %v)", got.DryKind, got.Enabled)
		}
	})

	t.Run("the test button answers the verdict fragment", func(t *testing.T) {
		// The stub answers the probe POST with status and the models GET
		// with a listing — the two origins the Test button dials.
		newStub := func(status int) string {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/models" {
					w.Header().Set("Content-Type", "application/json")
					w.Write([]byte(`{"data":[{"id":"m-a"},{"id":"m-b"}]}`))
					return
				}
				w.WriteHeader(status)
				w.Write([]byte(`{}`))
			}))
			t.Cleanup(up.Close)
			return up.URL
		}
		h := newKeysHarness(t)
		enrollKey(t, h, "k-live", func(k *metricsrelay.ManagedKey) { k.URL = newStub(http.StatusOK) })

		page := h.get(t, "/keys")
		for _, want := range []string{
			`hx-post="/keys/k-live/test"`,
			`hx-target="#key-test"`,
		} {
			if !strings.Contains(page, want) {
				t.Errorf("the Test button lost its wiring:\n%s", page)
			}
		}
		_, _, body := h.postForm(t, "/keys/k-live/test", url.Values{})
		if !strings.Contains(body, "key accepted — status <span class=\"mono\">200</span>") ||
			!strings.Contains(body, `models listing: <span class="mono">m-a, m-b</span>`) {
			t.Errorf("the test fragment lost its verdict: %s", body)
		}

		enrollKey(t, h, "k-refused", func(k *metricsrelay.ManagedKey) { k.URL = newStub(http.StatusTooManyRequests) })
		_, _, body = h.postForm(t, "/keys/k-refused/test", url.Values{})
		if !strings.Contains(body, "key refused — status <span class=\"mono\">429</span>") ||
			!strings.Contains(body, "the standing dry state is untouched") {
			t.Errorf("the refused fragment lost its diagnostic-only wording: %s", body)
		}
		// Diagnostic only: the manual 429 never stood the entry down.
		if got, _, _ := h.store.Key("k-refused"); got.DryKind != "" {
			t.Errorf("the manual test marked k-refused %q — the dry state is the reprobe loop's", got.DryKind)
		}
	})

	t.Run("the test button names its failures", func(t *testing.T) {
		h := newKeysHarness(t)
		if _, _, body := h.postForm(t, "/keys/ghost/test", url.Values{}); !strings.Contains(body, "probe of ghost failed") {
			t.Errorf("unknown-alias test = %q", body)
		}

		bare := bareKeysHarness(t)
		if _, _, body := bare.postForm(t, "/keys/k1/test", url.Values{}); !strings.Contains(body, "probe of k1 failed — the managed pool is not wired") {
			t.Errorf("pool-less test = %q", body)
		}
	})
}

func TestSeatsSaveAndDelete(t *testing.T) {
	t.Run("a create upserts and redirects", func(t *testing.T) {
		h := newKeysHarness(t)
		enrollKey(t, h, "k1", nil)
		form := url.Values{"name": {"ci"}, "secret": {"s3cret"}, "bound_alias": {"k1"}, "priority": {"2"}, "enabled": {"on"}}
		code, hdr, _ := h.postForm(t, "/seats", form)
		if code != http.StatusSeeOther || hdr.Get("Location") != "/keys?seatSaved=ci" {
			t.Fatalf("create = (%d, %q), want the seat-saved redirect", code, hdr.Get("Location"))
		}
		st, found, err := h.store.Seat("ci")
		if err != nil || !found {
			t.Fatalf("read ci: found %v, err %v", found, err)
		}
		if st.BoundAlias != "k1" || st.Priority != 2 || !st.Enabled || st.Secret != "s3cret" {
			t.Errorf("stored seat = %+v, want the submitted shape", st)
		}
		if !strings.Contains(h.get(t, "/keys?seatSaved=ci"), "saved seat ci.") {
			t.Error("the seat-saved flash is missing")
		}
	})

	t.Run("a blank secret keeps the stored one", func(t *testing.T) {
		h := newKeysHarness(t)
		enrollKey(t, h, "k1", nil)
		h.postForm(t, "/seats", url.Values{"name": {"ci"}, "secret": {"s3cret"}, "bound_alias": {"k1"}, "priority": {"1"}, "enabled": {"on"}})
		h.postForm(t, "/seats", url.Values{"name": {"ci"}, "secret": {""}, "bound_alias": {"k1"}, "priority": {"3"}, "enabled": {"on"}})
		st, _, _ := h.store.Seat("ci")
		if st.Secret != "s3cret" || st.Priority != 3 {
			t.Errorf("edited seat = (secret %q, priority %d), want the stored secret kept and the new priority", st.Secret, st.Priority)
		}
		h.postForm(t, "/seats", url.Values{"name": {"ci"}, "secret": {"new"}, "bound_alias": {"k1"}, "priority": {"1"}, "enabled": {"on"}})
		st, _, _ = h.store.Seat("ci")
		if st.Secret != "new" {
			t.Errorf("resubmitted secret = %q, want it replaced", st.Secret)
		}
	})

	t.Run("the inline error set", func(t *testing.T) {
		h := newKeysHarness(t)
		enrollKey(t, h, "k1", nil)
		enrollKey(t, h, "k-dis", func(k *metricsrelay.ManagedKey) { k.Enabled = false })
		past := time.Now().Add(-time.Hour)
		enrollKey(t, h, "k-exp", func(k *metricsrelay.ManagedKey) { k.ExpiresAt = &past })

		for _, c := range []struct {
			name string
			form url.Values
			want string
		}{
			{"name required", url.Values{"name": {""}, "bound_alias": {"k1"}, "priority": {"1"}}, "a seat name is required."},
			{"name no slash", url.Values{"name": {"a/b"}, "bound_alias": {"k1"}, "priority": {"1"}}, "the seat name may not contain &#39;/&#39;."},
			{"priority window", url.Values{"name": {"ci"}, "bound_alias": {"k1"}, "priority": {"4"}}, "the priority is 1, 2, or 3 — 1 is the default."},
			{"unknown key", url.Values{"name": {"ci"}, "bound_alias": {"ghost"}, "priority": {"1"}}, "seat ci cannot bind unknown key ghost."},
			{"disabled key blocked", url.Values{"name": {"ci"}, "bound_alias": {"k-dis"}, "priority": {"1"}}, "key k-dis is disabled — seats bind live keys only."},
			{"expired key blocked", url.Values{"name": {"ci"}, "bound_alias": {"k-exp"}, "priority": {"1"}}, "key k-exp is expired — seats bind live keys only."},
		} {
			_, _, body := h.postForm(t, "/seats", c.form)
			if !strings.Contains(body, c.want) {
				t.Errorf("%s: response lacks %q:\n%s", c.name, c.want, body)
			}
			if _, found, _ := h.store.Seat(c.form.Get("name")); found {
				t.Errorf("%s: the refused seat was stored", c.name)
			}
		}
	})

	t.Run("a seat binds any live key — its class is the bound key's", func(t *testing.T) {
		h := newKeysHarness(t)
		enrollKey(t, h, "k1", nil)
		enrollKey(t, h, "k-rev", func(k *metricsrelay.ManagedKey) { k.RoleClass = metricsrelay.ClassReviewer })

		// A reviewer-class key binds from the plain form: the seat has no
		// class of its own, so the save runs no class check — the bound
		// key's class is the seat's resolution class at request time.
		code, hdr, _ := h.postForm(t, "/seats", url.Values{"name": {"ci"}, "bound_alias": {"k-rev"}, "priority": {"1"}, "enabled": {"on"}})
		if code != http.StatusSeeOther || hdr.Get("Location") != "/keys?seatSaved=ci" {
			t.Fatalf("reviewer-key binding = (%d, %q), want the seat-saved redirect", code, hdr.Get("Location"))
		}
		if st, found, _ := h.store.Seat("ci"); !found || st.BoundAlias != "k-rev" {
			t.Errorf("stored seat = (%+v, found %v), want the binding stored", st, found)
		}

		// A stale class field in the submit (an old client's payload) is
		// ignored — no validation, no stored class: the form has no such
		// field and the legacy column never shapes serving.
		code, _, _ = h.postForm(t, "/seats", url.Values{"name": {"ci2"}, "class": {"reviewer"}, "bound_alias": {"k1"}, "priority": {"1"}, "enabled": {"on"}})
		if code != http.StatusSeeOther {
			t.Fatalf("class-carrying submit = %d, want the save taken — the form dropped the field", code)
		}
		if st, found, _ := h.store.Seat("ci2"); !found || st.RoleClass != "" {
			t.Errorf("stored seat = (%+v, found %v), want the legacy class column left empty", st, found)
		}
	})

	t.Run("a standing binding to a disqualified key stays saveable", func(t *testing.T) {
		h := newKeysHarness(t)
		enrollKey(t, h, "k1", nil)
		h.postForm(t, "/seats", url.Values{"name": {"ci"}, "bound_alias": {"k1"}, "priority": {"1"}, "enabled": {"on"}})
		k, _, _ := h.store.Key("k1")
		k.Enabled = false
		if err := h.store.PutKey(k); err != nil {
			t.Fatalf("disable k1: %v", err)
		}

		// The same binding resubmitted: the seat's own standing binding is
		// the exception — it stays saveable until the operator moves it.
		code, _, body := h.postForm(t, "/seats", url.Values{"name": {"ci"}, "bound_alias": {"k1"}, "priority": {"1"}, "enabled": {"on"}})
		if code != http.StatusSeeOther || strings.Contains(body, "seats bind live keys only") {
			t.Errorf("standing binding = (%d, %s), want the save taken", code, body)
		}
		// A different seat may not take the disabled key.
		_, _, body = h.postForm(t, "/seats", url.Values{"name": {"ci2"}, "bound_alias": {"k1"}, "priority": {"1"}, "enabled": {"on"}})
		if !strings.Contains(body, "key k1 is disabled — seats bind live keys only.") {
			t.Errorf("new binding = %s, want the re-bind block", body)
		}
	})

	t.Run("the bound-key selector keeps the current binding visible", func(t *testing.T) {
		h := newKeysHarness(t)
		enrollKey(t, h, "k1", nil)
		enrollKey(t, h, "k-dis", nil)
		// The seat binds while its key is live; the key is disabled after,
		// which is what makes the standing binding one the selector keeps
		// visible with its why (the re-bind block alone would refuse it).
		h.postForm(t, "/seats", url.Values{"name": {"ci"}, "bound_alias": {"k-dis"}, "priority": {"1"}, "enabled": {"on"}})
		k, _, _ := h.store.Key("k-dis")
		k.Enabled = false
		if err := h.store.PutKey(k); err != nil {
			t.Fatalf("disable k-dis: %v", err)
		}

		page := h.get(t, "/keys?seat=ci")
		if !strings.Contains(page, `<option value="k-dis" selected>k-dis · anthropic · disabled — current binding</option>`) {
			t.Errorf("the selector lost the current binding's why:\n%s", page)
		}
		if !strings.Contains(page, `<option value="k1">k1 · anthropic</option>`) {
			t.Errorf("the selector lost the eligible key:\n%s", page)
		}
		if !strings.Contains(page, `<option value="1" selected>1 (default)</option>`) {
			t.Errorf("the priority field lost its selection:\n%s", page)
		}

		// A key whose class moved after the binding reads like any live
		// key: the seat has no class to mismatch, so the binding renders
		// plain — and the reviewer key stays offered for a new binding.
		enrollKey(t, h, "k-rev", nil)
		if err := h.store.PutSeat(metricsrelay.Seat{Name: "ci2", BoundAlias: "k-rev", Priority: 1, Enabled: true}); err != nil {
			t.Fatalf("bind ci2: %v", err)
		}
		stored, _, _ := h.store.Key("k-rev")
		stored.RoleClass = metricsrelay.ClassReviewer
		if err := h.store.PutKey(stored); err != nil {
			t.Fatalf("move k-rev's class: %v", err)
		}
		page = h.get(t, "/keys?seat=ci2")
		if !strings.Contains(page, `<option value="k-rev" selected>k-rev · anthropic</option>`) {
			t.Errorf("the selector lost the class-moved binding's plain row:\n%s", page)
		}
		create := h.get(t, "/keys")
		if !strings.Contains(create, `<option value="k-rev">k-rev · anthropic</option>`) {
			t.Errorf("the create form's selector lost the reviewer key:\n%s", create)
		}

		// A binding naming a deleted key reads as a ghost to move off.
		if err := h.store.DeleteKey("k-dis"); err != nil {
			t.Fatalf("DeleteKey: %v", err)
		}
		page = h.get(t, "/keys?seat=ci")
		if !strings.Contains(page, `<option value="k-dis" selected>k-dis · deleted — pick another key</option>`) {
			t.Errorf("the selector lost the ghost binding's why:\n%s", page)
		}
	})

	t.Run("a delete removes the binding", func(t *testing.T) {
		h := newKeysHarness(t)
		enrollKey(t, h, "k1", nil)
		h.postForm(t, "/seats", url.Values{"name": {"ci"}, "bound_alias": {"k1"}, "priority": {"1"}, "enabled": {"on"}})
		_, _, body := h.postForm(t, "/seats/ci/delete", url.Values{})
		if !strings.Contains(body, "deleted seat ci — its endpoint answers not-found from the next request") {
			t.Errorf("delete flash = %q", body)
		}
		if _, found, _ := h.store.Seat("ci"); found {
			t.Error("the seat survived its delete")
		}
		if _, _, body := h.postForm(t, "/seats/ghost/delete", url.Values{}); !strings.Contains(body, "no such seat ghost") {
			t.Errorf("unknown seat flash = %q", body)
		}
	})
}

// TestSeatSnippetFaces pins the seat's worker-config snippet: it rides
// both faces that name a seat (the just-saved flash render and the ?seat=
// detail view), the bound key's wire picks the provider type and the
// endpoint shape (openai's base ends in /v1 — the agent appends
// /chat/completions; anthropic's ends at the wire segment — the agent
// appends /v1/messages), the key line renders only for a secreted seat,
// and a seat that cannot serve (unknown name, no binding, a deleted
// bound key) renders nothing.
func TestSeatSnippetFaces(t *testing.T) {
	const relayPort = 7778

	t.Run("an openai binding ends its base in /v1", func(t *testing.T) {
		h := newKeysHarness(t)
		h.s.cfg.Metrics.RelayPort = relayPort
		enrollKey(t, h, "k-oai", func(k *metricsrelay.ManagedKey) { k.Wire = metricsrelay.WireOpenAI })
		h.postForm(t, "/seats", url.Values{"name": {"ci"}, "secret": {"s3cret"}, "bound_alias": {"k-oai"}, "priority": {"1"}, "enabled": {"on"}})

		for _, face := range []string{"/keys?seatSaved=ci", "/keys?seat=ci"} {
			page := h.get(t, face)
			if !strings.Contains(page, "Worker config for seat <span class=\"mono\">ci</span>") {
				t.Errorf("%s: the snippet card is missing:\n%s", face, page)
			}
			if !strings.Contains(page, "provider:\n  type: openai\n  url: http://127.0.0.1:7778/seat/ci/openai/v1\n  key: &lt;the seat's secret&gt;") {
				t.Errorf("%s: the openai block lost its shape (type, /v1 base, key line):\n%s", face, page)
			}
		}
	})

	t.Run("an anthropic binding ends at the wire segment", func(t *testing.T) {
		h := newKeysHarness(t)
		h.s.cfg.Metrics.RelayPort = relayPort
		enrollKey(t, h, "k-cla", nil) // the harness key's wire is anthropic
		h.postForm(t, "/seats", url.Values{"name": {"ci"}, "bound_alias": {"k-cla"}, "priority": {"1"}, "enabled": {"on"}})

		page := h.get(t, "/keys?seat=ci")
		if !strings.Contains(page, "provider:\n  type: anthropic\n  url: http://127.0.0.1:7778/seat/ci/anthropic</pre>") {
			t.Errorf("the anthropic block lost its shape (no /v1 suffix, no key line):\n%s", page)
		}
	})

	t.Run("a seat that cannot serve shows nothing", func(t *testing.T) {
		h := newKeysHarness(t)
		enrollKey(t, h, "k1", nil)
		h.postForm(t, "/seats", url.Values{"name": {"ci"}, "bound_alias": {"k1"}, "priority": {"1"}, "enabled": {"on"}})
		if err := h.store.PutSeat(metricsrelay.Seat{Name: "s-free", BoundAlias: "", Priority: 1, Enabled: true}); err != nil {
			t.Fatalf("PutSeat(unbound): %v", err)
		}
		if err := h.store.PutSeat(metricsrelay.Seat{Name: "s-ghost", BoundAlias: "k-deleted", Priority: 1, Enabled: true}); err != nil {
			t.Fatalf("PutSeat(ghost): %v", err)
		}

		// No seat named in the query: no card, even with seats enrolled.
		if page := h.get(t, "/keys"); strings.Contains(page, "Worker config for seat") {
			t.Errorf("the plain page grew a snippet card:\n%s", page)
		}
		// The unbound seat cannot shape an endpoint: nothing to show.
		if page := h.get(t, "/keys?seat=s-free"); strings.Contains(page, "Worker config for seat") {
			t.Errorf("the unbound seat grew a snippet card:\n%s", page)
		}
		// A binding naming a deleted key cannot serve either.
		if err := h.store.DeleteKey("k1"); err != nil {
			t.Fatalf("DeleteKey: %v", err)
		}
		if page := h.get(t, "/keys?seat=ci"); strings.Contains(page, "Worker config for seat") {
			t.Errorf("the ghost-bound seat grew a snippet card:\n%s", page)
		}
		// An unknown seat name reads empty too.
		if page := h.get(t, "/keys?seat=ghost"); strings.Contains(page, "Worker config for seat") {
			t.Errorf("the unknown seat grew a snippet card:\n%s", page)
		}
	})
}

// TestKeysReplicateForm pins the replicate prefill: ?replicate=<alias>
// shapes the add-key form from the stored entry — the wire, url, models,
// and caps carried, the alias and key material (and the edit-only faces:
// the confirm, the dry state, the collision banner) stripped, so the
// submit stays the plain create path. An unknown alias yields the blank
// create form.
func TestKeysReplicateForm(t *testing.T) {
	t.Run("the entry's shape carries, its identity strips", func(t *testing.T) {
		h := newKeysHarness(t)
		enrollKey(t, h, "k1", func(k *metricsrelay.ManagedKey) {
			k.Wire = metricsrelay.WireOpenAI
			k.URL = "https://api.example.net/v4"
			k.Models = []string{"m-a", "m-b"}
			k.Tier = 3
			k.MaxWorkers = 5
			k.MaxRuns = 7
		})
		if err := h.store.SetKeyDry("k1", metricsrelay.DryTransient, time.Now().Add(time.Hour), time.Now()); err != nil {
			t.Fatalf("SetKeyDry: %v", err)
		}

		page := h.get(t, "/keys?replicate=k1")
		if !strings.Contains(page, "Add a pool key") || strings.Contains(page, "Edit key") {
			t.Errorf("the replicated form kept the edit header:\n%s", page)
		}
		if !strings.Contains(page, `placeholder="https://relay.example.net" value="https://api.example.net/v4"`) {
			t.Errorf("the replicated form lost the stored url:\n%s", page)
		}
		if !strings.Contains(page, `placeholder="model-a, model-b" value="m-a, m-b"`) {
			t.Errorf("the replicated form lost the stored models:\n%s", page)
		}
		if !strings.Contains(page, `<option value="3" selected>3</option>`) {
			t.Errorf("the replicated form lost the stored tier:\n%s", page)
		}
		if !strings.Contains(page, `name="max_workers" class="inp mono" inputmode="numeric" value="5"`) {
			t.Errorf("the replicated form lost the stored worker cap:\n%s", page)
		}
		// The identity is gone: an editable empty alias, the create-mode
		// key placeholder, no edit confirm on the submit.
		if !strings.Contains(page, `<input id="kf-alias" name="alias" class="inp mono" value="">`) {
			t.Errorf("the replicated form kept the alias:\n%s", page)
		}
		if !strings.Contains(page, `placeholder="paste the key"`) || strings.Contains(page, "saved (") {
			t.Errorf("the replicated form kept the saved key's mask:\n%s", page)
		}
		if !strings.Contains(page, `<form hx-post="/keys" hx-target="#key-form" hx-swap="outerHTML">`) {
			t.Errorf("the replicated form grew an edit confirm:\n%s", page)
		}
		// The edit-only state strips: the dry badge never renders and the
		// form state carries neither the dry kind nor the edit confirm.
		if strings.Contains(page, "Dry state:") {
			t.Errorf("the replicated form kept the dry badge:\n%s", page)
		}
		form := h.s.replicateForm("k1")
		if form.Editing || form.Alias != "" || form.KeyMasked != "" || form.DryKind != "" ||
			form.Expired || form.SubmitConfirm != "" || form.Collision != nil {
			t.Errorf("replicateForm(k1) = %+v, want the identity and edit-only faces stripped", form)
		}
		if form.Wire != metricsrelay.WireOpenAI || form.URL != "https://api.example.net/v4" ||
			form.Models != "m-a, m-b" || form.Tier != 3 || form.MaxWorkers != "5" || form.MaxRuns != "7" {
			t.Errorf("replicateForm(k1) = %+v, want the entry's shape carried", form)
		}
	})

	t.Run("an unknown alias replicates nothing", func(t *testing.T) {
		h := newKeysHarness(t)
		page := h.get(t, "/keys?replicate=ghost")
		if !strings.Contains(page, "Add a pool key") {
			t.Errorf("the unknown-alias replicate lost the create header:\n%s", page)
		}
		if !strings.Contains(page, `placeholder="https://relay.example.net" value=""`) {
			t.Errorf("the unknown-alias replicate is not the blank form:\n%s", page)
		}
	})
}

func TestKeysStopFIFO(t *testing.T) {
	h := newKeysHarness(t)
	now := time.Now()
	h.pool.PushStop(metricsrelay.PoolStop{Wire: "openai", Worker: "w-1", Reason: "all-dry", Priority: 2, At: now})
	h.pool.PushStop(metricsrelay.PoolStop{Wire: "anthropic", Worker: "w-2", Reason: "wedge", Priority: 1, At: now.Add(time.Second)})

	page := h.get(t, "/keys/body")
	if !strings.Contains(page, "Stopped FIFO — unserved, stop order") {
		t.Fatalf("the FIFO strip is missing:\n%s", page)
	}
	first, second := strings.Index(page, "w-1"), strings.Index(page, "w-2")
	if first < 0 || second < 0 || first > second {
		t.Errorf("the strip is not in stop order (w-1@%d w-2@%d):\n%s", first, second, page)
	}
	for _, want := range []string{
		`<span class="text-slate-500">openai</span> · w-1 · priority 2 · <span class="text-amber-700 dark:text-amber-400">all-dry</span>`,
		`<span class="text-slate-500">anthropic</span> · w-2 · priority 1 · <span class="text-amber-700 dark:text-amber-400">wedge</span>`,
	} {
		if !strings.Contains(page, want) {
			t.Errorf("the strip lost %q:\n%s", want, page)
		}
	}
}

func TestKeysAliasCollisionWarning(t *testing.T) {
	h := newKeysHarness(t)
	enrollKey(t, h, "k1", nil)
	up := map[string]*url.URL{"anthropic": {Scheme: "https", Host: "a.example"}}
	if err := h.reg.Register("w-1", "q7", up, map[string]string{"anthropic": "sk"}, map[string]string{"anthropic": "k1"}, "tok"); err != nil {
		t.Fatalf("register w-1: %v", err)
	}

	page := h.get(t, "/keys?saved=k1")
	if !strings.Contains(page, `Alias collision: worker <span class="mono">w-1</span> registers this alias as its key_alias`) {
		t.Errorf("the collision banner is missing:\n%s", page)
	}
	if strings.Contains(page, "their key_alias") {
		t.Errorf("a single worker read as plural:\n%s", page)
	}

	if err := h.reg.Register("w-2", "q7", up, map[string]string{"anthropic": "sk"}, map[string]string{"anthropic": "k1"}, "tok"); err != nil {
		t.Fatalf("register w-2: %v", err)
	}
	page = h.get(t, "/keys?saved=k1")
	if !strings.Contains(page, `Alias collision: workers <span class="mono">w-1</span>, <span class="mono">w-2</span> register this alias as their key_alias`) {
		t.Errorf("the two-worker banner is missing:\n%s", page)
	}

	if clean := h.get(t, "/keys"); strings.Contains(clean, "Alias collision") {
		t.Errorf("the banner rendered without the saved query:\n%s", clean)
	}
	if clean := h.get(t, "/keys?saved=k2"); strings.Contains(clean, "Alias collision") {
		t.Errorf("the banner rendered for an uncollided alias:\n%s", clean)
	}

	// The edit form carries the same warning (the operator hears it before
	// another save folds more rows onto the name).
	page = h.get(t, "/keys?edit=k1")
	if !strings.Contains(page, `Alias collision: workers <span class="mono">w-1</span>, <span class="mono">w-2</span>`) {
		t.Errorf("the edit form lost its collision banner:\n%s", page)
	}

	// No registry wired (the degraded dash), no warning — never a panic.
	s := newUIServer(config.Config{}, nil, nil, nil)
	if got := s.aliasCollision("k1", "anthropic"); got != nil {
		t.Errorf("aliasCollision without a registry = %v, want none", got)
	}
}

func TestManagedFold(t *testing.T) {
	t.Run("memory mode folds nothing", func(t *testing.T) {
		s := newUIServer(config.Config{}, nil, nil, nil)
		if f := s.managedFold(); f != nil {
			t.Errorf("managedFold(memory mode) = %+v, want nil", f)
		}
	})

	t.Run("an empty pool folds nothing", func(t *testing.T) {
		h := newKeysHarness(t)
		if f := h.s.managedFold(); f != nil {
			t.Errorf("managedFold(empty pool) = %+v, want nil — the fold is purely additive", f)
		}
	})

	t.Run("the folds read the ledger and the store together", func(t *testing.T) {
		h := newKeysHarness(t)
		enrollKey(t, h, "k-a", nil)
		if err := h.store.SetAssignment("w-9", metricsrelay.WireAnthropic, metricsrelay.ClassDev, "k-a"); err != nil {
			t.Fatalf("SetAssignment: %v", err)
		}
		if err := h.store.PutSeat(metricsrelay.Seat{Name: "ci", BoundAlias: "k-a", Priority: 1, Enabled: true}); err != nil {
			t.Fatalf("PutSeat: %v", err)
		}
		base := time.Now().Add(-time.Minute)
		h.led.Append(metricsrelay.Entry{At: base, Worker: "w-1", ConsumerType: metricsrelay.ConsumerWorker,
			Alias: "k-a", Model: "m-a", InputTokens: 1_000_000, OutputTokens: 500_000, Status: 200})
		h.led.Append(metricsrelay.Entry{At: base.Add(time.Second), Worker: "seat:ci", ConsumerType: metricsrelay.ConsumerSeat,
			Alias: "k-a", Model: "m-a", InputTokens: 500_000, OutputTokens: 250_000, Status: 200})
		// The model-less seat call (the failure): the seat fold moves, the
		// model breakdown names the unknown bucket.
		h.led.Append(metricsrelay.Entry{At: base.Add(2 * time.Second), Worker: "seat:ci", ConsumerType: metricsrelay.ConsumerSeat,
			Alias: "k-a", Status: 401})
		h.s.swapPrices(map[string]modelPrice{"m-a": {In: 3, Out: 2}})

		f := h.s.managedFold()
		if f == nil || len(f.Keys) != 1 {
			t.Fatalf("managedFold = %+v, want the one enrolled entry's row", f)
		}
		key := f.Keys[0]
		// Every call the entry served, the seats' included; 1.5M in at $3
		// and 750k out at $2 price the fold at $6.
		if key.Alias != "k-a" || key.Status != "live" || key.Calls != 3 || key.In != 1_500_000 || key.Out != 750_000 || key.Cost != "$6.0000" {
			t.Errorf("key row = %+v, want the entry's whole fold priced at $6.0000", key)
		}
		if strings.Join(key.Workers, ",") != "w-9" {
			t.Errorf("assigned workers = %v, want the store's hint", key.Workers)
		}

		if len(f.Seats) != 1 {
			t.Fatalf("seat rows = %+v, want the one seat", f.Seats)
		}
		seat := f.Seats[0]
		if seat.Seat != "ci" || seat.Calls != 2 || seat.In != 500_000 || seat.Out != 250_000 || seat.Cost != "$2.0000" {
			t.Errorf("seat row = %+v, want the seat's own fold", seat)
		}

		if len(f.SeatKeys) != 1 || f.SeatKeys[0] != (uiSeatKeyRow{Seat: "ci", Alias: "k-a", Calls: 2}) {
			t.Errorf("by-bound-key = %+v, want ci's two calls on k-a", f.SeatKeys)
		}
		if len(f.SeatModels) != 2 {
			t.Fatalf("by-model = %+v, want the named model and the unknown bucket", f.SeatModels)
		}
		if f.SeatModels[0] != (uiSeatModelRow{Seat: "ci", Model: "", Calls: 1}) {
			t.Errorf("the failure bucket = %+v, want the model-less calls' own row", f.SeatModels[0])
		}
		if f.SeatModels[1] != (uiSeatModelRow{Seat: "ci", Model: "m-a", Calls: 1, In: 500_000, Out: 250_000}) {
			t.Errorf("the model row = %+v", f.SeatModels[1])
		}

		// The parallel-surface face: the /metrics page renders the managed
		// cards with the unknown bucket named, never merged into the worker
		// bands.
		page := h.get(t, "/metrics")
		for _, want := range []string{"Managed keys", "Assigned workers", "By bound key", "By model", ">unknown<"} {
			if !strings.Contains(page, want) {
				t.Errorf("the metrics page lost %q:\n%s", want, page)
			}
		}
	})

	t.Run("the metrics page skips the cards without a pool", func(t *testing.T) {
		s := newUIServer(config.Config{}, &metricsrelay.Ledger{}, nil, nil)
		srv := httptest.NewServer(s.routes())
		t.Cleanup(srv.Close)
		resp, err := http.Get(srv.URL + "/metrics")
		if err != nil {
			t.Fatalf("GET /metrics: %v", err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read /metrics: %v", err)
		}
		if strings.Contains(string(b), "Managed keys") || strings.Contains(string(b), "By bound key") {
			t.Errorf("the pool-less metrics page grew managed cards:\n%s", b)
		}
	})
}

// TestKeysDecisionAPIRow pins the keys screen's Decision API row (the
// serving config's verdict_repair section): the endpoint the review
// activity's marker-less verdict repair dials, exported at worker boot
// under the env names the row itself lists — the row displays the exact
// values config.AgentEnv exports, the key masked through the pool's one
// mask rule, never the material. An unset section (and a key-only one:
// url and model are the repair layer's own on-rule) renders the
// not-configured face, and a partial export names only what a boot
// actually exports.
func TestKeysDecisionAPIRow(t *testing.T) {
	decisionHarness := func(t *testing.T, vr config.VerdictRepairConfig) *keysHarness {
		t.Helper()
		h := &keysHarness{s: newUIServer(config.Config{VerdictRepair: vr}, &metricsrelay.Ledger{}, nil, nil)}
		h.srv = httptest.NewServer(h.s.routes())
		t.Cleanup(h.srv.Close)
		return h
	}

	t.Run("the configured row renders the endpoint, the masked key, and the boot export", func(t *testing.T) {
		vr := config.VerdictRepairConfig{URL: "http://127.0.0.1:11434/v1", Model: "tev1:latest", Key: "sk-decision-material"}
		page := decisionHarness(t, vr).get(t, "/keys")
		if !strings.Contains(page, "Decision API") {
			t.Fatalf("the keys page carries no Decision API section:\n%s", page)
		}
		for _, want := range []string{
			vr.URL,
			vr.Model,
			// The masked key, under the same mask rule the entry table uses.
			metricsrelay.MaskKey(vr.Key),
			// The export list rides the config's own env-name constants —
			// the names a worker boot actually exports — never literals.
			config.VerdictRepairURLEnv + " · " + config.VerdictRepairModelEnv + " · " + config.VerdictRepairKeyEnv,
		} {
			if !strings.Contains(page, want) {
				t.Errorf("the Decision API row lost %q:\n%s", want, page)
			}
		}
		if strings.Contains(page, vr.Key) {
			t.Errorf("the Decision API row rendered key material:\n%s", page)
		}
		if strings.Contains(page, "Not configured") {
			t.Errorf("the fully-set section rendered the not-configured face:\n%s", page)
		}
		// The row's whole claim is "the values a worker boot exports": the
		// same section must carry exactly those names with the row's own
		// values through config.AgentEnv.
		env := strings.Join(config.Config{VerdictRepair: vr}.AgentEnv(), "\n")
		for _, kv := range []string{
			config.VerdictRepairURLEnv + "=" + vr.URL,
			config.VerdictRepairModelEnv + "=" + vr.Model,
			config.VerdictRepairKeyEnv + "=" + vr.Key,
		} {
			if !strings.Contains(env, kv) {
				t.Errorf("AgentEnv = %q, want the row's exported %q", env, kv)
			}
		}
	})

	t.Run("an unset section renders the not-configured face", func(t *testing.T) {
		page := decisionHarness(t, config.VerdictRepairConfig{}).get(t, "/keys")
		if !strings.Contains(page, "Decision API") {
			t.Fatalf("the keys page carries no Decision API section:\n%s", page)
		}
		if !strings.Contains(page, "Not configured") {
			t.Errorf("the unset section lost its not-configured face:\n%s", page)
		}
		// Every cell is the explicit dash — including the export list: no
		// env name may render for a section nothing exports.
		for _, env := range []string{config.VerdictRepairURLEnv, config.VerdictRepairModelEnv, config.VerdictRepairKeyEnv} {
			if strings.Contains(page, env) {
				t.Errorf("the unset section rendered the export name %q:\n%s", env, page)
			}
		}
		if got := strings.Count(page, "<td class=\"p-3 mono text-xs\">—</td>"); got != 1 {
			t.Errorf("url dash cells = %d, want 1:\n%s", got, page)
		}
	})

	t.Run("a key-only section exports only the key name", func(t *testing.T) {
		vr := config.VerdictRepairConfig{Key: "sk-decision-only-key"}
		page := decisionHarness(t, vr).get(t, "/keys")
		if !strings.Contains(page, "Decision API") {
			t.Fatalf("the keys page carries no Decision API section:\n%s", page)
		}
		// The key alone does not arm the repair layer: url and model are
		// the on-rule, so the not-configured face stays.
		if !strings.Contains(page, "Not configured") {
			t.Errorf("the key-only section lost its not-configured face:\n%s", page)
		}
		if !strings.Contains(page, metricsrelay.MaskKey(vr.Key)) {
			t.Errorf("the key-only section lost its masked key cell:\n%s", page)
		}
		if strings.Contains(page, vr.Key) {
			t.Errorf("the Decision API row rendered key material:\n%s", page)
		}
		if !strings.Contains(page, config.VerdictRepairKeyEnv) {
			t.Errorf("the key-only section lost its export name %q:\n%s", config.VerdictRepairKeyEnv, page)
		}
		for _, env := range []string{config.VerdictRepairURLEnv, config.VerdictRepairModelEnv} {
			if strings.Contains(page, env) {
				t.Errorf("the key-only section claimed an export the boot skips (%q):\n%s", env, page)
			}
		}
	})
}
