package metricsrelay

import (
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

// The manual key test's pins (the keys screen's Test button, D18): the
// verdict faces, the journal write, the diagnostic-only posture (a manual
// 429 never stands an entry down), the expired edit-only rule, and the
// optional models listing with its own failure face. The stub answers the
// probe POST and the models GET independently — ProbeKey dials both.

// probeStub records every request and answers the probe POST and the
// models GET from the given status/body pair — the one stub every
// ProbeKey test starts from.
func probeStub(t *testing.T, probeStatus int, probeBody []byte, modelsStatus int, modelsBody []byte) (*recorder, *httptest.Server) {
	t.Helper()
	rec := &recorder{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		rec.add(r, b)
		status, body := probeStatus, probeBody
		if r.Method == http.MethodGet && r.URL.Path == "/v1/models" {
			status, body = modelsStatus, modelsBody
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return rec, srv
}

// enrolledKey enrolls poolKey(alias, wire, origin) and fails the test on a
// validation refusal.
func enrolledKey(t *testing.T, s *Store, alias, wire, origin string) ManagedKey {
	t.Helper()
	k := poolKey(alias, wire, origin)
	mustPutKey(t, s, k)
	return k
}

func TestProbeKeyFaces(t *testing.T) {
	t.Run("a pool without a store refuses loud", func(t *testing.T) {
		p := NewPool(nil)
		if _, err := p.ProbeKey("k"); err == nil || !strings.Contains(err.Error(), "no store wired") {
			t.Errorf("ProbeKey without a store = %v, want the no-store refusal", err)
		}
	})

	t.Run("an unknown alias refuses loud", func(t *testing.T) {
		p := NewPool(openTempStore(t, 0))
		if _, err := p.ProbeKey("ghost"); err == nil || !strings.Contains(err.Error(), `no such key "ghost"`) {
			t.Errorf("ProbeKey(ghost) = %v, want the unknown-alias refusal", err)
		}
	})

	t.Run("an expired entry answers the edit-only rule", func(t *testing.T) {
		rec, up := probeStub(t, http.StatusOK, []byte(`{}`), http.StatusOK, []byte(`{"data":[]}`))
		s := openTempStore(t, 0)
		k := enrolledKey(t, s, "k-exp", WireAnthropic, up.URL)
		exp := testBase.Add(-time.Hour)
		k.ExpiresAt = &exp
		mustPutKey(t, s, k)

		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		rep, err := p.ProbeKey("k-exp")
		if err == nil || !strings.Contains(err.Error(), "expired") {
			t.Errorf("ProbeKey(expired) = (%+v, %v), want the expiry edit-only refusal", rep, err)
		}
		if rep.At != testBase {
			t.Errorf("the refused report stamps At %v, want the probe clock", rep.At)
		}
		// No probe ran and nothing was journaled: the refusal predates both.
		if got := rec.all(); len(got) != 0 {
			t.Errorf("the expired entry's probe dialed %v, want no request", got)
		}
		if snap := p.Snapshot(); len(snap) != 1 || snap[0].LastProbe != nil {
			t.Errorf("Snapshot = %+v, want the expired entry with no journaled probe", snap)
		}
	})

	t.Run("a live key reads live, journaled, and listed", func(t *testing.T) {
		rec, up := probeStub(t, http.StatusOK, []byte(`{"ok":true}`),
			http.StatusOK, []byte(`{"data":[{"id":"m-a"},{"id":""},{"id":"m-b"}]}`))
		s := openTempStore(t, 0)
		k := enrolledKey(t, s, "k-live", WireAnthropic, up.URL)

		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		rep, err := p.ProbeKey("k-live")
		if err != nil {
			t.Fatalf("ProbeKey: %v", err)
		}
		if !rep.Live || rep.Status != http.StatusOK || rep.Err != "" {
			t.Errorf("report = (live %v, status %d, err %q), want the accepted verdict", rep.Live, rep.Status, rep.Err)
		}
		if rep.At != testBase {
			t.Errorf("report At = %v, want the probe clock", rep.At)
		}
		if want := []string{"m-a", "m-b"}; !slices.Equal(rep.Models, want) {
			t.Errorf("models = %v, want the listing's named ids only %v", rep.Models, want)
		}
		if rep.ModelsErr != "" {
			t.Errorf("models err = %q, want none", rep.ModelsErr)
		}

		// Journaled through the same setProbe the reprobe loop writes: the
		// dash's LastProbe face updates without the reprobe loop running.
		snap := p.Snapshot()
		if len(snap) != 1 || snap[0].LastProbe == nil {
			t.Fatalf("Snapshot = %+v, want the journaled probe", snap)
		}
		j := *snap[0].LastProbe
		if j.At != testBase || j.Status != http.StatusOK || !j.Live {
			t.Errorf("journaled probe = %+v, want the verdict stamped at the probe clock", j)
		}

		// The wire's own provider path, the credential header, and the
		// version header — the wire-match face the Test button reports.
		got := rec.all()
		if len(got) != 2 {
			t.Fatalf("the stub saw %d requests, want the probe then the models listing", len(got))
		}
		if got[0].Path != "/v1/messages" || got[1].Path != "/v1/models" {
			t.Errorf("requests = %q then %q, want the anthropic probe path then the models listing", got[0].Path, got[1].Path)
		}
		for i, rr := range got {
			if h := rr.Header.Get("X-Api-Key"); h != k.Key {
				t.Errorf("request %d credential = %q, want the entry's key material", i, h)
			}
		}
		if v := got[0].Header.Get("anthropic-version"); v != "2023-06-01" {
			t.Errorf("probe anthropic-version = %q, want the version the Messages API demands", v)
		}
	})

	t.Run("the openai wire dials its own path and bearer credential", func(t *testing.T) {
		rec, up := probeStub(t, http.StatusOK, []byte(`{}`), http.StatusOK, []byte(`{"data":[{"id":"m-o"}]}`))
		s := openTempStore(t, 0)
		enrolledKey(t, s, "k-o", WireOpenAI, up.URL)

		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		if _, err := p.ProbeKey("k-o"); err != nil {
			t.Fatalf("ProbeKey: %v", err)
		}
		got := rec.all()
		if len(got) != 2 || got[0].Path != "/v1/chat/completions" || got[1].Path != "/v1/models" {
			t.Fatalf("requests = %v, want the openai probe path then the models listing", got)
		}
		for i, rr := range got {
			if h := rr.Header.Get("Authorization"); h != "Bearer sk-pool-k-o" {
				t.Errorf("request %d credential = %q, want the entry's bearer", i, h)
			}
			if h := rr.Header.Get("anthropic-version"); h != "" {
				t.Errorf("request %d carried anthropic-version %q on the openai wire", i, h)
			}
		}
	})

	t.Run("a 429 is information, never a stand-down", func(t *testing.T) {
		_, up := probeStub(t, http.StatusTooManyRequests, []byte(`{"error":{"type":"rate_limit"}}`),
			http.StatusInternalServerError, nil)
		s := openTempStore(t, 0)
		enrolledKey(t, s, "k-dry", WireAnthropic, up.URL)

		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		rep, err := p.ProbeKey("k-dry")
		if err != nil {
			t.Fatalf("ProbeKey: %v", err)
		}
		if rep.Live || rep.Status != http.StatusTooManyRequests || rep.Err != "" {
			t.Errorf("report = (live %v, status %d, err %q), want the refused verdict", rep.Live, rep.Status, rep.Err)
		}
		// Diagnostic only: the standing dry state is the reprobe loop's and
		// the tee's to write — a manual test writes none.
		k, found, err := s.Key("k-dry")
		if err != nil || !found {
			t.Fatalf("read k-dry back: found %v, err %v", found, err)
		}
		if k.DryKind != "" || !k.Enabled {
			t.Errorf("k-dry = (dry %q, enabled %v), want the manual probe to have classified nothing", k.DryKind, k.Enabled)
		}
		if snap := p.Snapshot(); len(snap) != 1 || snap[0].LastProbe == nil || snap[0].LastProbe.Live {
			t.Errorf("Snapshot = %+v, want the refused verdict journaled", snap)
		}
		if rep.ModelsErr != "status 500" {
			t.Errorf("models err = %q, want the listing's own status face", rep.ModelsErr)
		}
	})

	t.Run("an unreachable url is an answer about the url", func(t *testing.T) {
		s := openTempStore(t, 0)
		enrolledKey(t, s, "k-dead", WireAnthropic, "http://127.0.0.1:1")

		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		rep, err := p.ProbeKey("k-dead")
		if err != nil {
			t.Fatalf("ProbeKey: %v — an unreachable url is a report face, not a call failure", err)
		}
		if rep.Err == "" || rep.Status != 0 || rep.Live {
			t.Errorf("report = (err %q, status %d, live %v), want the dial failure carried with status 0", rep.Err, rep.Status, rep.Live)
		}
		if rep.ModelsErr == "" {
			t.Errorf("models err empty — the listing dials the same dead origin")
		}
		if snap := p.Snapshot(); len(snap) != 1 || snap[0].LastProbe == nil || snap[0].LastProbe.Status != 0 {
			t.Errorf("Snapshot = %+v, want the status-0 verdict journaled", snap)
		}
	})

	t.Run("the models listing's failure is its own face", func(t *testing.T) {
		_, up := probeStub(t, http.StatusOK, []byte(`{}`), http.StatusOK, []byte(`not a listing`))
		s := openTempStore(t, 0)
		enrolledKey(t, s, "k-list", WireAnthropic, up.URL)

		p := NewPool(s)
		p.now = func() time.Time { return testBase }
		rep, err := p.ProbeKey("k-list")
		if err != nil {
			t.Fatalf("ProbeKey: %v", err)
		}
		if !rep.Live || rep.Status != http.StatusOK {
			t.Errorf("report = (live %v, status %d), want the verdict untouched by the listing's failure", rep.Live, rep.Status)
		}
		if rep.ModelsErr == "" || rep.Models != nil {
			t.Errorf("models = (%v, %q), want the parse failure carried and no listing", rep.Models, rep.ModelsErr)
		}
	})
}

// TestParseModelsList pins the models listing's one shape: {"data":[{"id":…},
// …]} — ids carried, the idless entries skipped, an unshapeable body
// refused loud, a listing without its data key reading as the empty list.
func TestParseModelsList(t *testing.T) {
	models, err := parseModelsList([]byte(`{"data":[{"id":"m-a"},{"id":""},{"id":"m-b"}]}`))
	if err != nil {
		t.Fatalf("parseModelsList: %v", err)
	}
	if want := []string{"m-a", "m-b"}; !slices.Equal(models, want) {
		t.Errorf("models = %v, want the named ids %v", models, want)
	}

	if models, err = parseModelsList([]byte(`{"data":[]}`)); err != nil || len(models) != 0 {
		t.Errorf("parseModelsList(empty data) = (%v, %v), want the empty list", models, err)
	}
	if models, err = parseModelsList([]byte(`{}`)); err != nil || len(models) != 0 {
		t.Errorf("parseModelsList(no data key) = (%v, %v), want the empty list", models, err)
	}
	if _, err = parseModelsList([]byte(`not json`)); err == nil {
		t.Error("parseModelsList(not json) parsed, want the body refused")
	}
	if _, err = parseModelsList([]byte(`{"data":[{"id":42}]}`)); err == nil {
		t.Error("parseModelsList(numeric id) parsed, want the shape refused")
	}
}

// TestMaskKeyExportedFace pins the dash's mask rule being the pool's own:
// the exported face and the pool's internal one agree, a long key shows its
// head and tail only, and a short key shows nothing but the ellipsis.
func TestMaskKeyExportedFace(t *testing.T) {
	for _, key := range []string{"sk-live-abc123456789", "tiny", ""} {
		if MaskKey(key) != maskKey(key) {
			t.Errorf("MaskKey(%q) disagrees with the pool's own rule", key)
		}
	}
	if got := MaskKey("sk-live-abc123456789"); got != "sk-…6789" {
		t.Errorf("MaskKey = %q, want head and tail only", got)
	}
	if got := MaskKey("tiny"); got != "…" {
		t.Errorf("MaskKey(short) = %q, want the ellipsis alone", got)
	}
}
