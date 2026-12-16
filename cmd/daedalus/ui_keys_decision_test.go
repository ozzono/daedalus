package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/metricsrelay"
)

// The Decision API section's dash faces (D5-D12): the entry form's create
// and edit faces with the write-only key, the save through POST /keys on
// the kind field, the D7 precedence (managed entry over the config's
// verdict_repair section), the D9 lock gating, the D12 pool-operability
// refusals, and the D10 Probe button's route.

// decisionForm is the Decision API form's field set — what a create and an
// edit post carry; the kind field routes it to the decision save (D11).
func decisionForm(rawURL, model, key string) url.Values {
	return url.Values{"kind": {"decision"}, "url": {rawURL}, "model": {model}, "key": {key}}
}

// putDecision stores the Decision API entry directly — the seed every
// edit/precedence face starts from.
func putDecision(t *testing.T, store *metricsrelay.Store, rawURL, model, key string) {
	t.Helper()
	k := metricsrelay.ManagedKey{
		Alias: metricsrelay.DecisionAlias, Wire: metricsrelay.WireDecision,
		URL: rawURL, Models: []string{model}, Key: key, Tier: 1, Enabled: true,
	}
	if err := store.PutKey(k); err != nil {
		t.Fatalf("PutKey(decision): %v", err)
	}
}

// newDecisionAuthHarness is the auth harness seeding the Decision API entry
// before the seal: both boot faces hold a stored row — empty boots locked
// (the read-only face), authPassphrase boots unlocked.
func newDecisionAuthHarness(t *testing.T, bootPassword string) *keysHarness {
	t.Helper()
	dir := useDaemonDir(t)
	path := filepath.Join(dir, "metrics.db")
	seed, err := metricsrelay.OpenStore(path, 0)
	if err != nil {
		t.Fatalf("open the seeding store: %v", err)
	}
	putDecision(t, seed, "http://127.0.0.1:11434/v1", "tev1:latest", "sk-decision-material")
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

func TestKeysDecisionFormFaces(t *testing.T) {
	t.Run("an unlocked wired store renders the create form", func(t *testing.T) {
		h := newKeysHarness(t)
		page := h.get(t, "/keys")
		if !strings.Contains(page, "Decision API") {
			t.Fatalf("the keys page carries no Decision API section:\n%s", page)
		}
		for _, want := range []string{
			"Configure the Decision API",
			`hx-post="/keys"`,
			`name="kind" value="decision"`,
			`id="df-url"`,
			`id="df-model"`,
			`id="df-key"`,
			// The probe button (D10) rides the dedicated probe route.
			`hx-post="/keys/decision/probe"`,
		} {
			if !strings.Contains(page, want) {
				t.Errorf("the create form lost %q:\n%s", want, page)
			}
		}
		if strings.Contains(page, "Edit the Decision API entry") {
			t.Errorf("the entry-less store rendered the edit face:\n%s", page)
		}
		// The not-configured face names the form, not the config, when the
		// store is editable.
		if !strings.Contains(page, "Save the entry below") {
			t.Errorf("the not-configured face lost its editable remedy:\n%s", page)
		}
	})

	t.Run("an entry renders the edit form with the key masked", func(t *testing.T) {
		h := newKeysHarness(t)
		putDecision(t, h.store, "http://127.0.0.1:11434/v1", "tev1:latest", "sk-decision-material")
		page := h.get(t, "/keys")
		for _, want := range []string{
			"Edit the Decision API entry",
			`value="http://127.0.0.1:11434/v1"`,
			`value="tev1:latest"`,
			// The key surfaces as the masked placeholder only — write-only.
			"saved (" + metricsrelay.MaskKey("sk-decision-material") + ") — retype to change",
		} {
			if !strings.Contains(page, want) {
				t.Errorf("the edit form lost %q:\n%s", want, page)
			}
		}
		if strings.Contains(page, "sk-decision-material") {
			t.Errorf("the edit form rendered key material:\n%s", page)
		}
	})

	t.Run("a locked store renders the read-only face alone", func(t *testing.T) {
		h := newDecisionAuthHarness(t, "")
		page := h.get(t, "/keys")
		if strings.Contains(page, "Configure the Decision API") || strings.Contains(page, `id="df-url"`) {
			t.Errorf("the locked keys screen rendered the Decision API form:\n%s", page)
		}
		// The not-configured face (the locked store folds the config alone)
		// names the unlock remedy.
		if !strings.Contains(page, "unlock the store above to edit the entry here") {
			t.Errorf("the locked not-configured face lost its unlock remedy:\n%s", page)
		}
	})

	t.Run("an unlocked store serves the entry again", func(t *testing.T) {
		h := newDecisionAuthHarness(t, authPassphrase)
		page := h.get(t, "/keys")
		if !strings.Contains(page, "Edit the Decision API entry") {
			t.Errorf("the unlocked keys screen lost the edit face:\n%s", page)
		}
	})

	t.Run("memory mode renders no form", func(t *testing.T) {
		h := bareKeysHarness(t)
		page := h.get(t, "/keys")
		if strings.Contains(page, "Configure the Decision API") || strings.Contains(page, `id="df-url"`) {
			t.Errorf("the not-wired keys screen rendered the Decision API form:\n%s", page)
		}
	})
}

func TestKeysDecisionSave(t *testing.T) {
	t.Run("a create persists the entry and flashes", func(t *testing.T) {
		h := newKeysHarness(t)
		code, hdr, _ := h.postForm(t, "/keys", decisionForm("http://127.0.0.1:11434/v1/", "tev1:latest", "sk-decision-material"))
		if code != http.StatusSeeOther {
			t.Fatalf("save = %d, want the 303", code)
		}
		if loc := hdr.Get("Location"); loc != "/keys?decisionSaved=1" {
			t.Errorf("Location = %q, want /keys?decisionSaved=1", loc)
		}
		stored, found, err := h.store.Key(metricsrelay.DecisionAlias)
		if err != nil || !found {
			t.Fatalf("Key(verdict_repair) = (%+v, %v, %v), want the saved entry", stored, found, err)
		}
		if stored.Wire != metricsrelay.WireDecision || stored.URL != "http://127.0.0.1:11434/v1" ||
			stored.Key != "sk-decision-material" || len(stored.Models) != 1 || stored.Models[0] != "tev1:latest" {
			t.Errorf("stored entry = %+v, want the verdict_repair row (wire decision) carrying url/model/key", stored)
		}
		page := h.get(t, hdr.Get("Location"))
		if !strings.Contains(page, "saved the Decision API entry") {
			t.Errorf("the keys page lost the decision flash:\n%s", page)
		}
		if !strings.Contains(page, metricsrelay.MaskKey("sk-decision-material")) || strings.Contains(page, "sk-decision-material") {
			t.Errorf("the saved row leaked or lost its masked key:\n%s", page)
		}
	})

	t.Run("an edit keeps the stored key when blank", func(t *testing.T) {
		h := newKeysHarness(t)
		putDecision(t, h.store, "http://127.0.0.1:11434/v1", "tev1:latest", "sk-kept-material")
		code, _, _ := h.postForm(t, "/keys", decisionForm("http://127.0.0.1:9200/v1", "qwen3-decision", ""))
		if code != http.StatusSeeOther {
			t.Fatalf("save = %d, want the 303", code)
		}
		stored, found, err := h.store.Key(metricsrelay.DecisionAlias)
		if err != nil || !found {
			t.Fatalf("Key(verdict_repair) = (%+v, %v, %v), want the edited entry", stored, found, err)
		}
		if stored.URL != "http://127.0.0.1:9200/v1" || stored.Models[0] != "qwen3-decision" {
			t.Errorf("edited entry = %+v, want url/model updated", stored)
		}
		if stored.Key != "sk-kept-material" {
			t.Errorf("edited key = %q, want the blank re-submit keeping the stored material (write-only key)", stored.Key)
		}
	})

	t.Run("an edit replaces the key when retyped", func(t *testing.T) {
		h := newKeysHarness(t)
		putDecision(t, h.store, "http://127.0.0.1:11434/v1", "tev1:latest", "sk-old-material")
		if code, _, _ := h.postForm(t, "/keys", decisionForm("http://127.0.0.1:11434/v1", "tev1:latest", "sk-new-material")); code != http.StatusSeeOther {
			t.Fatalf("save = %d, want the 303", code)
		}
		if stored, found, _ := h.store.Key(metricsrelay.DecisionAlias); !found || stored.Key != "sk-new-material" {
			t.Errorf("stored key = %q (found %v), want the retyped material", stored.Key, found)
		}
	})

	t.Run("a missing url or model re-renders with the field errors", func(t *testing.T) {
		h := newKeysHarness(t)
		for _, tc := range []struct {
			label string
			form  url.Values
			want  string
		}{
			{"no url", decisionForm("", "m", ""), "a url is required"},
			{"no model", decisionForm("http://127.0.0.1:11434/v1", "", ""), "a model is required"},
			{"a url without scheme/host", decisionForm("127.0.0.1:11434/v1", "m", ""), "the url needs a scheme and a host"},
		} {
			t.Run(tc.label, func(t *testing.T) {
				code, _, body := h.postForm(t, "/keys", tc.form)
				if code != http.StatusOK {
					t.Fatalf("save = %d, want the re-render", code)
				}
				if !strings.Contains(body, tc.want) {
					t.Errorf("the re-render lost %q:\n%s", tc.want, body)
				}
				if _, found, _ := h.store.Key(metricsrelay.DecisionAlias); found {
					t.Errorf("the refused %s stored anyway", tc.label)
				}
			})
		}
	})

	t.Run("the HX submit swaps the form fragment", func(t *testing.T) {
		h := newKeysHarness(t)
		code, _, frag := h.postHX(t, "/keys", decisionForm("", "", ""))
		if code != http.StatusOK {
			t.Fatalf("HX submit = %d, want the 200 fragment", code)
		}
		if !strings.Contains(frag, `id="decision-form"`) || !strings.Contains(frag, "a url is required") {
			t.Errorf("the HX fragment lost the form or the error:\n%s", frag)
		}
	})

	t.Run("a locked store refuses the save", func(t *testing.T) {
		h := newDecisionAuthHarness(t, "")
		code, _, frag := h.postHX(t, "/keys", decisionForm("http://127.0.0.1:11434/v1", "m", ""))
		if code != http.StatusOK {
			t.Fatalf("save(locked) = %d, want the 200 refusal", code)
		}
		if !strings.Contains(frag, "the key store is locked") {
			t.Errorf("the refusal lost its reason:\n%s", frag)
		}
	})

	t.Run("an unwired store refuses the save", func(t *testing.T) {
		h := bareKeysHarness(t)
		code, _, frag := h.postHX(t, "/keys", decisionForm("http://127.0.0.1:11434/v1", "m", ""))
		if code != http.StatusOK {
			t.Fatalf("save(unwired) = %d, want the 200 refusal", code)
		}
		if !strings.Contains(frag, "the managed pool is not wired") {
			t.Errorf("the refusal lost its reason:\n%s", frag)
		}
	})
}

// TestKeysDecisionPrecedence pins D7's dash face: the row folds the
// managed entry when present (naming it the source), the config's
// verdict_repair section otherwise — the same values the worker boot
// exports.
func TestKeysDecisionPrecedence(t *testing.T) {
	vr := config.VerdictRepairConfig{URL: "http://config.example/v1", Model: "config-model", Key: "CONFIGKEY123456"}

	t.Run("without an entry the config section is the row", func(t *testing.T) {
		h := newKeysHarness(t)
		h.s.cfg.VerdictRepair = vr
		page := h.get(t, "/keys")
		if !strings.Contains(page, `the config's <span class="mono">verdict_repair</span> section's values`) {
			t.Errorf("the config-sourced row lost its source note:\n%s", page)
		}
		if strings.Contains(page, "dash-managed entry's values") {
			t.Errorf("the entry-less row claimed the managed source:\n%s", page)
		}
		for _, want := range []string{vr.URL, vr.Model, metricsrelay.MaskKey(vr.Key)} {
			if !strings.Contains(page, want) {
				t.Errorf("the config row lost %q:\n%s", want, page)
			}
		}
	})

	t.Run("a saved entry overrides the config section", func(t *testing.T) {
		h := newKeysHarness(t)
		h.s.cfg.VerdictRepair = vr
		putDecision(t, h.store, "http://managed.example/v1", "managed-model", "MANAGEDKEY789")
		page := h.get(t, "/keys")
		if !strings.Contains(page, "dash-managed entry's values") || !strings.Contains(page, "overrides the config's") {
			t.Errorf("the managed row lost its source note:\n%s", page)
		}
		for _, want := range []string{"http://managed.example/v1", "managed-model", metricsrelay.MaskKey("MANAGEDKEY789")} {
			if !strings.Contains(page, want) {
				t.Errorf("the managed row lost %q:\n%s", want, page)
			}
		}
		for _, gone := range []string{vr.URL, vr.Model, metricsrelay.MaskKey(vr.Key)} {
			if strings.Contains(page, gone) {
				t.Errorf("the managed row leaked the config value %q:\n%s", gone, page)
			}
		}
	})

	t.Run("the entry's export list mirrors its own fields", func(t *testing.T) {
		h := newKeysHarness(t)
		// No key: the row names only the url and model exports — the boot's
		// only-explicitly-set rule against the entry's values.
		putDecision(t, h.store, "http://managed.example/v1", "managed-model", "")
		page := h.get(t, "/keys")
		for _, want := range []string{config.VerdictRepairURLEnv, config.VerdictRepairModelEnv} {
			if !strings.Contains(page, want) {
				t.Errorf("the keyless entry's row lost the export name %q:\n%s", want, page)
			}
		}
		if strings.Contains(page, config.VerdictRepairKeyEnv) {
			t.Errorf("the keyless entry's row claimed the key export:\n%s", page)
		}
	})
}

// TestKeysDecisionRowNotPoolOperable pins D12's refusals: the verdict_repair
// row is the Decision API section's alone — the pool's controls (delete,
// probe, re-enable, quota check, and a pool save on the reserved alias)
// refuse it.
func TestKeysDecisionRowNotPoolOperable(t *testing.T) {
	t.Run("the pool save refuses the reserved alias", func(t *testing.T) {
		h := newKeysHarness(t)
		form := keyUpsertForm(metricsrelay.DecisionAlias, "anthropic", "http://127.0.0.1:9101", "sk-alias-material", "", "2", "", "", "", true)
		code, _, body := h.postForm(t, "/keys", form)
		if code != http.StatusOK {
			t.Fatalf("pool save(verdict_repair) = %d, want the 200 re-render", code)
		}
		if !strings.Contains(body, "reserved alias") {
			t.Errorf("the re-render lost the reservation refusal:\n%s", body)
		}
		if k, found, _ := h.store.Key(metricsrelay.DecisionAlias); found && k.Wire != metricsrelay.WireDecision {
			t.Errorf("the refused pool save stored a %q row", k.Wire)
		}
	})

	h := newKeysHarness(t)
	putDecision(t, h.store, "http://127.0.0.1:11434/v1", "tev1:latest", "sk-decision-material")

	t.Run("delete refuses", func(t *testing.T) {
		_, _, body := h.postForm(t, "/keys/"+metricsrelay.DecisionAlias+"/delete", url.Values{})
		if !strings.Contains(body, "not a pool key") {
			t.Errorf("delete flash = %q, want the D12 refusal", body)
		}
		if _, found, _ := h.store.Key(metricsrelay.DecisionAlias); !found {
			t.Error("the refused delete removed the entry")
		}
	})

	t.Run("probe refuses", func(t *testing.T) {
		_, _, body := h.postForm(t, "/keys/"+metricsrelay.DecisionAlias+"/test", url.Values{})
		if !strings.Contains(body, "not a pool key") || !strings.Contains(body, "Probe button") {
			t.Errorf("test fragment = %q, want the D12 refusal naming the section's Probe", body)
		}
	})

	t.Run("re-enable refuses", func(t *testing.T) {
		_, _, body := h.postForm(t, "/keys/"+metricsrelay.DecisionAlias+"/reenable", url.Values{})
		if !strings.Contains(body, "not a pool key") {
			t.Errorf("reenable flash = %q, want the D12 refusal", body)
		}
	})

	t.Run("quota check refuses", func(t *testing.T) {
		_, _, body := h.postForm(t, "/keys/"+metricsrelay.DecisionAlias+"/check", url.Values{})
		if !strings.Contains(body, "not a pool key") {
			t.Errorf("check flash = %q, want the D12 refusal", body)
		}
	})
}

// TestKeysDecisionProbe pins the probe route (POST /keys/decision/probe,
// D10): one live classify call against the entered values, the verdict
// fragment beside the save button, nothing persisted. The request/response
// contract itself is pinned in internal/activities (TestProbeDecisionEndpoint);
// these faces are the route's own.
func TestKeysDecisionProbe(t *testing.T) {
	// decisionProbeStub harnesses the dash beside a stub systemone endpoint
	// (returned as the url the probe form posts), counting every hit.
	decisionProbeStub := func(t *testing.T, hits *atomic.Int32, status int, body string) (*keysHarness, string) {
		t.Helper()
		h := newKeysHarness(t)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			if r.URL.Path != "/systemone" {
				t.Errorf("probe path = %q, want /systemone", r.URL.Path)
			}
			if status != http.StatusOK {
				http.Error(w, "boom", status)
				return
			}
			w.Write([]byte(body))
		}))
		t.Cleanup(srv.Close)
		return h, srv.URL
	}
	probePost := func(t *testing.T, h *keysHarness, stubURL string) string {
		t.Helper()
		_, _, body := h.postForm(t, "/keys/decision/probe",
			url.Values{"url": {stubURL}, "model": {"m"}, "key": {"sk-probe-material"}})
		return body
	}

	t.Run("a live endpoint renders the live face", func(t *testing.T) {
		var hits atomic.Int32
		h, stubURL := decisionProbeStub(t, &hits, http.StatusOK,
			`{"answers": {"verdict": {"type": "choice", "choice": "APPROVED", "confidence": 1}}}`)
		body := probePost(t, h, stubURL)
		if !strings.Contains(body, "endpoint live") {
			t.Errorf("the verdict fragment lost the live face:\n%s", body)
		}
		if got := hits.Load(); got != 1 {
			t.Errorf("the stub saw %d requests, want exactly one probe call", got)
		}
	})

	t.Run("a refusal renders the failed face with the status", func(t *testing.T) {
		var hits atomic.Int32
		h, stubURL := decisionProbeStub(t, &hits, http.StatusInternalServerError, "")
		if body := probePost(t, h, stubURL); !strings.Contains(body, "probe failed") || !strings.Contains(body, "500") {
			t.Errorf("the verdict fragment lost the refusal face:\n%s", body)
		}
	})

	t.Run("a non-verdict answer is not decision-capable", func(t *testing.T) {
		var hits atomic.Int32
		h, stubURL := decisionProbeStub(t, &hits, http.StatusOK,
			`{"answers": {"verdict": {"type": "choice", "choice": "MAYBE", "confidence": 1}}}`)
		if body := probePost(t, h, stubURL); !strings.Contains(body, "probe failed") || !strings.Contains(body, "not a decision-capable") {
			t.Errorf("the verdict fragment lost the malformed-answer face:\n%s", body)
		}
	})

	t.Run("the on-rule refusal renders without a dial", func(t *testing.T) {
		var hits atomic.Int32
		h, _ := decisionProbeStub(t, &hits, http.StatusOK, "{}")
		_, _, body := h.postForm(t, "/keys/decision/probe", url.Values{"url": {""}, "model": {"m"}})
		if !strings.Contains(body, "probe failed") || !strings.Contains(body, "url and model are required") {
			t.Errorf("the verdict fragment lost the on-rule face:\n%s", body)
		}
		if got := hits.Load(); got != 0 {
			t.Errorf("the stub saw %d requests, want the on-rule refusal to dial nothing", got)
		}
	})

	t.Run("a probe persists nothing", func(t *testing.T) {
		var hits atomic.Int32
		h, stubURL := decisionProbeStub(t, &hits, http.StatusOK,
			`{"answers": {"verdict": {"type": "choice", "choice": "APPROVED", "confidence": 1}}}`)
		probePost(t, h, stubURL)
		if _, found, _ := h.store.Key(metricsrelay.DecisionAlias); found {
			t.Error("the probe stored a decision entry")
		}
	})
}
