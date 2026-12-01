package activities

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestProbeDecisionEndpoint pins the dash Decision API form's Probe
// button's one call (D10): the smallest classify request on the same
// systemone contract the repair call rides — POST <url>/systemone, the
// entered model, the fixed probe state (never review content), the named
// verdict question — answered live exactly when a decision-capable
// classification comes back. Nothing persists and no environment is read;
// the entered endpoint triple is the whole probe.
func TestProbeDecisionEndpoint(t *testing.T) {
	t.Run("a decision-capable answer is live", func(t *testing.T) {
		cs := newClassifyServer(t, "APPROVED", 0.9)
		p := ProbeDecisionEndpoint(context.Background(), cs.srv.URL, "tev1:latest", "sk-probe")
		if !p.Live || p.Status != http.StatusOK || p.Err != "" {
			t.Fatalf("probe = %+v, want live at 200 with no error", p)
		}
		if cs.count() != 1 {
			t.Fatalf("probe dialed %d times, want exactly one classify call", cs.count())
		}
		req := cs.last()
		if req.path != "/systemone" {
			t.Errorf("probe path = %q, want /systemone (the entered url is the /v1 base)", req.path)
		}
		if req.model != "tev1:latest" {
			t.Errorf("probe model = %q, want the entered model", req.model)
		}
		if req.auth != "Bearer sk-probe" {
			t.Errorf("probe Authorization = %q, want the entered key as Bearer material", req.auth)
		}
		// The state is the fixed probe string — the probe certifies the
		// endpoint's contract, never any review content.
		if req.state != decisionProbeState {
			t.Errorf("probe state = %q, want the fixed probe string", req.state)
		}
		assertVerdictQuestion(t, req)
	})

	t.Run("no key sends no Authorization header", func(t *testing.T) {
		cs := newClassifyServer(t, "APPROVED", 0.9)
		p := ProbeDecisionEndpoint(context.Background(), cs.srv.URL, "tev1:latest", "")
		if !p.Live {
			t.Fatalf("probe = %+v, want the keyless endpoint live (the key is optional)", p)
		}
		if req := cs.last(); req.auth != "" {
			t.Errorf("probe Authorization = %q, want none without a key", req.auth)
		}
	})

	t.Run("a refusal names the status", func(t *testing.T) {
		cs := newClassifyServer(t, "APPROVED", 0.9)
		cs.status = http.StatusInternalServerError
		p := ProbeDecisionEndpoint(context.Background(), cs.srv.URL, "tev1:latest", "")
		if p.Live || p.Status != http.StatusInternalServerError || p.Err == "" {
			t.Errorf("probe = %+v, want the refusal named with its status", p)
		}
	})

	t.Run("a non-verdict answer is not decision-capable", func(t *testing.T) {
		cs := newClassifyServer(t, "MAYBE", 0.99)
		p := ProbeDecisionEndpoint(context.Background(), cs.srv.URL, "tev1:latest", "")
		if p.Live || p.Err == "" {
			t.Errorf("probe = %+v, want the unknown choice refused", p)
		}
	})

	t.Run("a missing url or model never dials", func(t *testing.T) {
		cs := newClassifyServer(t, "APPROVED", 0.9)
		for _, triple := range [][2]string{{"", "m"}, {"http://127.0.0.1:1/v1", ""}} {
			p := ProbeDecisionEndpoint(context.Background(), triple[0], triple[1], "")
			if p.Live || p.Status != 0 || p.Err == "" {
				t.Errorf("probe(%q, %q) = %+v, want the on-rule refusal with no dial", triple[0], triple[1], p)
			}
		}
		if cs.count() != 0 {
			t.Errorf("the stub saw %d requests, want the on-rule refusal to dial nothing", cs.count())
		}
	})

	t.Run("an unreachable endpoint reports the transport failure", func(t *testing.T) {
		dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		dead.Close()
		p := ProbeDecisionEndpoint(context.Background(), dead.URL, "m", "")
		if p.Live || p.Status != 0 || p.Err == "" {
			t.Errorf("probe = %+v, want the transport failure named", p)
		}
	})
}
