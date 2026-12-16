package main

import (
	"database/sql"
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

// The Keys tab's password face (the dash key): the locked boot's unlock
// screen, the unciphered boot's set-password form with the cipher-legacy
// toggle, the POST /keys/unlock submit on both faces, and the managed
// surfaces' refusal to fold a locked store.

// authPassphrase is the box password every auth harness seals with.
const authPassphrase = "op-auth-passphrase"

// newAuthKeysHarness is a keys harness over a boxed store: the store seeds
// one enrolled key and one seat over an unciphered boot, seals the box, and
// reopens under bootPassword — empty boots the locked face, non-empty the
// unlocked one.
func newAuthKeysHarness(t *testing.T, bootPassword string) *keysHarness {
	t.Helper()
	dir := useDaemonDir(t)
	path := filepath.Join(dir, "metrics.db")
	seed, err := metricsrelay.OpenStore(path, 0)
	if err != nil {
		t.Fatalf("open the seeding store: %v", err)
	}
	k := metricsrelay.ManagedKey{Alias: "k-auth", Wire: metricsrelay.WireAnthropic,
		URL: "http://127.0.0.1:9101", Key: "sk-auth-material", Tier: 2, Enabled: true}
	if err := seed.PutKey(k); err != nil {
		t.Fatalf("PutKey: %v", err)
	}
	if err := seed.PutSeat(metricsrelay.Seat{Name: "s-auth", BoundAlias: "k-auth", Priority: 1, Enabled: true}); err != nil {
		t.Fatalf("PutSeat: %v", err)
	}
	if err := seed.SetPassword(authPassphrase, false); err != nil {
		t.Fatalf("SetPassword: %v", err)
	}
	if err := seed.Close(); err != nil {
		t.Fatalf("close the seeding store: %v", err)
	}
	store, err := metricsrelay.OpenStore(path, 0, bootPassword)
	if err != nil {
		t.Fatalf("open the harness store (boot password %q): %v", bootPassword, err)
	}
	t.Cleanup(func() { store.Close() })
	h := &keysHarness{
		store:  store,
		pool:   metricsrelay.NewPool(store),
		reg:    metricsrelay.NewRegistry(time.Minute),
		led:    &metricsrelay.Ledger{},
		dbPath: path,
	}
	h.s = newUIServer(config.Config{}, h.led, nil, nil)
	h.s.pool, h.s.registry, h.s.mstore = h.pool, h.reg, store
	h.srv = httptest.NewServer(h.s.routes())
	t.Cleanup(h.srv.Close)
	return h
}

// seedLegacyPlaintextRow rewrites the enrolled key's column as pre-encryption
// plaintext over its own connection — the shape the cipher toggle closes.
func seedLegacyPlaintextRow(t *testing.T, h *keysHarness, alias, plaintext string) {
	t.Helper()
	db, err := sql.Open("sqlite", metricsrelay.StoreDSN(h.dbPath))
	if err != nil {
		t.Fatalf("open the raw sqlite view: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`UPDATE managed_keys SET key = ? WHERE alias = ?`, plaintext, alias); err != nil {
		t.Fatalf("seed the legacy plaintext: %v", err)
	}
}

func TestKeysAuthFacesRender(t *testing.T) {
	t.Run("the locked boot is the unlock face and hides the rows", func(t *testing.T) {
		h := newAuthKeysHarness(t, "")
		v := h.s.keysView()
		if !v.Locked || v.NoPassword || v.Rows != nil || v.NotWired {
			t.Fatalf("keysView(locked) = %+v, want the locked face alone", v)
		}
		a := h.s.keyAuthState()
		if !a.Locked || a.NoPassword || a.Err != "" {
			t.Errorf("keyAuthState(locked) = %+v, want Locked alone", a)
		}
		page := h.get(t, "/keys")
		for _, want := range []string{"Key store locked", "Unlock the key store", `hx-post="/keys/unlock"`, `type="password"`} {
			if !strings.Contains(page, want) {
				t.Errorf("the locked Keys screen lost %q", want)
			}
		}
		if strings.Contains(page, "k-auth") || strings.Contains(page, "Set a dash password") {
			t.Errorf("the locked Keys screen leaked key data or the wrong form:\n%s", page)
		}
	})

	t.Run("an unciphered store is the set-password face", func(t *testing.T) {
		h := newKeysHarness(t)
		a := h.s.keyAuthState()
		if a.Locked || !a.NoPassword {
			t.Fatalf("keyAuthState(boxless) = %+v, want NoPassword alone", a)
		}
		page := h.get(t, "/keys")
		for _, want := range []string{"No dash password is set", "Set a dash password", "Also cipher pre-existing plaintext keys", `name="cipher"`} {
			if !strings.Contains(page, want) {
				t.Errorf("the unciphered Keys screen lost %q", want)
			}
		}
	})

	t.Run("an unlocked boxed store renders no password form", func(t *testing.T) {
		h := newAuthKeysHarness(t, authPassphrase)
		a := h.s.keyAuthState()
		if a.Locked || a.NoPassword {
			t.Fatalf("keyAuthState(unlocked, boxed) = %+v, want neither face", a)
		}
		page := h.get(t, "/keys")
		if strings.Contains(page, "Unlock the key store") || strings.Contains(page, "Set a dash password") {
			t.Errorf("the unlocked boxed Keys screen grew a password form:\n%s", page)
		}
		if !strings.Contains(page, "k-auth") {
			t.Error("the unlocked boxed Keys screen did not serve the enrolled key's row")
		}
	})

	t.Run("memory mode renders no password face", func(t *testing.T) {
		h := bareKeysHarness(t)
		a := h.s.keyAuthState()
		if a.Locked || a.NoPassword {
			t.Fatalf("keyAuthState(memory mode) = %+v, want the zero face", a)
		}
		page := h.get(t, "/keys")
		if strings.Contains(page, "Unlock the key store") || strings.Contains(page, "Set a dash password") {
			t.Errorf("the not-wired Keys screen grew a password form:\n%s", page)
		}
	})
}

func TestUnlockKeysSubmit(t *testing.T) {
	t.Run("a wrong password re-renders with the error", func(t *testing.T) {
		h := newAuthKeysHarness(t, "")
		code, _, body := h.postForm(t, "/keys/unlock", url.Values{"password": {"not-it"}})
		if code != http.StatusOK {
			t.Fatalf("POST /keys/unlock(wrong) = %d, want a 200 re-render", code)
		}
		if !strings.Contains(body, "wrong password") {
			t.Errorf("the re-render lost the error:\n%s", body)
		}
		if !h.store.Locked() {
			t.Error("a refused unlock left the store serving")
		}
		// The htmx face: the fragment swap with the input kept.
		code, _, frag := h.postHX(t, "/keys/unlock", url.Values{"password": {"not-it"}})
		if code != http.StatusOK {
			t.Fatalf("the HX submit = %d, want a 200 fragment", code)
		}
		if !strings.Contains(frag, `name="password"`) || !strings.Contains(frag, "wrong password") {
			t.Errorf("the HX fragment lost the field or the error:\n%s", frag)
		}
	})

	t.Run("a blank password never unlocks", func(t *testing.T) {
		h := newAuthKeysHarness(t, "")
		code, _, body := h.postForm(t, "/keys/unlock", url.Values{"password": {""}})
		if code != http.StatusOK {
			t.Fatalf("POST /keys/unlock(blank) = %d, want a 200 re-render", code)
		}
		if !strings.Contains(body, "enter the password") {
			t.Errorf("the re-render lost the blank refusal:\n%s", body)
		}
		if !h.store.Locked() {
			t.Error("a blank unlock left the store serving")
		}
	})

	t.Run("the right password unlocks and redirects", func(t *testing.T) {
		h := newAuthKeysHarness(t, "")
		code, header, _ := h.postForm(t, "/keys/unlock", url.Values{"password": {authPassphrase}})
		if code != http.StatusSeeOther {
			t.Fatalf("POST /keys/unlock(right) = %d, want the 303 redirect", code)
		}
		if loc := header.Get("Location"); loc != "/keys?auth=unlocked" {
			t.Errorf("Location = %q, want /keys?auth=unlocked", loc)
		}
		if h.store.Locked() {
			t.Fatal("the store stayed locked after the right password")
		}
		page := h.get(t, "/keys?auth=unlocked")
		if !strings.Contains(page, "store unlocked — keys are readable and serve again until the daemon restarts") {
			t.Errorf("the unlocked screen lost its flash:\n%s", page)
		}
		if !strings.Contains(page, "k-auth") {
			t.Error("the unlocked screen did not serve the enrolled key's row")
		}
		if strings.Contains(page, "Unlock the key store") {
			t.Errorf("the unlocked screen kept the unlock form:\n%s", page)
		}
	})

	t.Run("the set face seals the box and flashes", func(t *testing.T) {
		h := newKeysHarness(t)
		code, header, _ := h.postForm(t, "/keys/unlock", url.Values{"password": {"op-new-passphrase"}})
		if code != http.StatusSeeOther {
			t.Fatalf("POST /keys/unlock(set) = %d, want the 303 redirect", code)
		}
		if loc := header.Get("Location"); loc != "/keys?auth=set" {
			t.Errorf("Location = %q, want /keys?auth=set", loc)
		}
		if !h.store.HasPassword() {
			t.Error("no box after the set submit")
		}
		flash := h.get(t, "/keys?auth=set")
		if !strings.Contains(flash, "password set — the master key is sealed under it; dash starts now prompt for it.") {
			t.Errorf("the set flash is missing:\n%s", flash)
		}
		if strings.Contains(flash, "re-sealed") {
			t.Errorf("the plain set flash claimed a re-seal:\n%s", flash)
		}
	})

	t.Run("the cipher toggle re-seals legacy plaintext at once", func(t *testing.T) {
		h := newKeysHarness(t)
		enrollKey(t, h, "k1", nil)
		seedLegacyPlaintextRow(t, h, "k1", "sk-legacy-on-screen")
		code, header, _ := h.postForm(t, "/keys/unlock", url.Values{
			"password": {"op-cipher-passphrase"},
			"cipher":   {"1"},
		})
		if code != http.StatusSeeOther {
			t.Fatalf("POST /keys/unlock(set+cipher) = %d, want the 303 redirect", code)
		}
		if loc := header.Get("Location"); loc != "/keys?auth=set&cipher=1" {
			t.Errorf("Location = %q, want /keys?auth=set&cipher=1", loc)
		}
		flash := h.get(t, "/keys?auth=set&cipher=1")
		if !strings.Contains(flash, "Legacy plaintext key and seat values were re-sealed.") {
			t.Errorf("the cipher flash is missing:\n%s", flash)
		}
		got, found, err := h.store.Key("k1")
		if err != nil || !found || got.Key != "sk-legacy-on-screen" {
			t.Fatalf("Key after the cipher pass = (%+v, %v, %v), want the legacy plaintext served", got, found, err)
		}
	})

	t.Run("a blank set never seals", func(t *testing.T) {
		h := newKeysHarness(t)
		code, _, body := h.postForm(t, "/keys/unlock", url.Values{"password": {""}})
		if code != http.StatusOK {
			t.Fatalf("POST /keys/unlock(blank set) = %d, want a 200 re-render", code)
		}
		if !strings.Contains(body, "enter a password") {
			t.Errorf("the re-render lost the blank refusal:\n%s", body)
		}
		if h.store.HasPassword() {
			t.Error("a blank set sealed a box")
		}
	})

	t.Run("an unlocked boxed store takes no submit", func(t *testing.T) {
		h := newAuthKeysHarness(t, authPassphrase)
		code, header, _ := h.postForm(t, "/keys/unlock", url.Values{"password": {"whatever"}})
		if code != http.StatusSeeOther {
			t.Fatalf("POST /keys/unlock(no face) = %d, want the plain 303", code)
		}
		if loc := header.Get("Location"); loc != "/keys" {
			t.Errorf("Location = %q, want the plain /keys", loc)
		}
	})

	t.Run("an unwired dashboard refuses with the reason", func(t *testing.T) {
		h := bareKeysHarness(t)
		code, _, body := h.postForm(t, "/keys/unlock", url.Values{"password": {"x"}})
		if code != http.StatusOK {
			t.Fatalf("POST /keys/unlock(memory mode) = %d, want a 200 re-render", code)
		}
		// The not-wired reason is the keys page's own card (the password
		// form's Err face renders only on the locked/set faces).
		if !strings.Contains(body, "The managed key pool is not wired") {
			t.Errorf("the re-render lost the not-wired reason:\n%s", body)
		}
	})
}

func TestManagedSurfacesRefuseALockedStore(t *testing.T) {
	h := newAuthKeysHarness(t, "")
	if f := h.s.managedFold(); f != nil {
		t.Errorf("managedFold(locked) = %+v, want nil — a locked store folds nothing", f)
	}
	page := h.get(t, "/metrics")
	if strings.Contains(page, "Managed keys") || strings.Contains(page, "By bound key") {
		t.Errorf("the locked /metrics page grew managed cards:\n%s", page)
	}
}
