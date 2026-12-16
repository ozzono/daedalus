package activities

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"testing"

	"github.com/ozzono/daedalus/internal/config"
)

// clampServer is a model-list endpoint in the OpenAI wire's shape: it
// serves the given entries at {base}/models and counts its requests, so a
// test can pin the probe's caching and its Authorization header.
type clampServer struct {
	srv    *httptest.Server
	probes int
	// auth carries the Authorization header the last probe arrived with.
	auth string
}

func newClampServer(t *testing.T, entries string) *clampServer {
	t.Helper()
	s := &clampServer{}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.probes++
		s.auth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, entries)
	}))
	t.Cleanup(s.srv.Close)
	return s
}

func listing(models map[string]int) string {
	type entry struct {
		ID          string `json:"id"`
		MaxModelLen int    `json:"max_model_len"`
	}
	data := []entry{}
	for id, maxLen := range models {
		data = append(data, entry{ID: id, MaxModelLen: maxLen})
	}
	// json.Marshal sorts map keys, so the listing is deterministic.
	b, _ := json.Marshal(struct {
		Data []entry `json:"data"`
	}{data})
	return string(b)
}

// clampRoundEnv is the round env a clamp test starts from: the openai
// family pointed at the test server's model plus a staged context window
// no real model would accept.
func clampRoundEnv(base, model string, window int) []string {
	env := []string{
		"OPENAI_BASE_URL=" + base,
		"OPENAI_MODEL=" + model,
	}
	if window > 0 {
		env = append(env, config.ContextTokensEnv+"="+strconv.Itoa(window))
	}
	return env
}

// TestClampWindowToServedModel pins the served-window clamp: the round
// env's staged context window resolves against the serving model's
// advertised max_model_len — a staged-too-big window clamps to the
// advertisement, an at-or-under window stands, a missing window stages the
// advertisement, and anything the endpoint does not advertise (unreachable,
// non-200, wrong shape, model absent, a zero length) fails open with the
// env untouched. The endpoint and model read off the round env itself, so
// a dark openai channel falls to the anthropic channel's endpoint, and a
// round with neither channel's endpoint is not probed at all.
func TestClampWindowToServedModel(t *testing.T) {
	t.Run("a staged window over the advertised ceiling clamps", func(t *testing.T) {
		s := newClampServer(t, listing(map[string]int{"qwen3": 8192}))
		env := append(clampRoundEnv(s.srv.URL, "qwen3", 200000), "OPENAI_API_KEY=sk-probe")
		got := clampWindowToServedModel(context.Background(), env)
		if v := envValue(got, config.ContextTokensEnv); v != "8192" {
			t.Errorf("staged window = %q, want the advertised 8192", v)
		}
		if s.auth != "Bearer sk-probe" {
			t.Errorf("probe Authorization = %q, want the round env's key as a bearer token", s.auth)
		}
	})

	t.Run("a window at the ceiling stands", func(t *testing.T) {
		s := newClampServer(t, listing(map[string]int{"qwen3": 8192}))
		env := clampRoundEnv(s.srv.URL, "qwen3", 8192)
		got := clampWindowToServedModel(context.Background(), env)
		if !slices.Equal(got, env) {
			t.Errorf("clamp rewrote an at-ceiling window: %v", got)
		}
	})

	t.Run("a window under the ceiling stands", func(t *testing.T) {
		s := newClampServer(t, listing(map[string]int{"qwen3": 131072}))
		env := clampRoundEnv(s.srv.URL, "qwen3", 100000)
		got := clampWindowToServedModel(context.Background(), env)
		if !slices.Equal(got, env) {
			t.Errorf("clamp rewrote an under-ceiling window: %v", got)
		}
	})

	t.Run("no staged window stages the advertisement", func(t *testing.T) {
		s := newClampServer(t, listing(map[string]int{"qwen3": 40960}))
		env := clampRoundEnv(s.srv.URL, "qwen3", 0)
		got := clampWindowToServedModel(context.Background(), env)
		if v := envValue(got, config.ContextTokensEnv); v != "40960" {
			t.Errorf("staged window = %q, want the advertised 40960 (a per-CLI default bigger than the model must not ride)", v)
		}
	})

	t.Run("a garbage staged window is replaced by the advertisement", func(t *testing.T) {
		s := newClampServer(t, listing(map[string]int{"qwen3": 8192}))
		env := append(clampRoundEnv(s.srv.URL, "qwen3", 0), config.ContextTokensEnv+"=big")
		got := clampWindowToServedModel(context.Background(), env)
		if v := envValue(got, config.ContextTokensEnv); v != "8192" {
			t.Errorf("staged window = %q, want the advertisement (an unparseable window is no operator word)", v)
		}
	})

	t.Run("a dark openai channel falls to the anthropic channel", func(t *testing.T) {
		s := newClampServer(t, listing(map[string]int{"glm-air": 32768}))
		env := []string{
			"ANTHROPIC_BASE_URL=" + s.srv.URL,
			"ANTHROPIC_MODEL=glm-air",
			config.ContextTokensEnv + "=200000",
		}
		got := clampWindowToServedModel(context.Background(), env)
		if v := envValue(got, config.ContextTokensEnv); v != "32768" {
			t.Errorf("staged window = %q, want the anthropic endpoint's advertisement 32768", v)
		}
	})

	t.Run("no endpoint on the round env is not probed", func(t *testing.T) {
		s := newClampServer(t, listing(map[string]int{"qwen3": 8192}))
		env := []string{
			"ANTHROPIC_MODEL=qwen3", // a model without an endpoint: nothing to dial
			config.ContextTokensEnv + "=200000",
		}
		got := clampWindowToServedModel(context.Background(), env)
		if !slices.Equal(got, env) {
			t.Errorf("clamp rewrote an endpoint-less env: %v", got)
		}
		if s.probes != 0 {
			t.Errorf("the probe fired %d times without an endpoint, want 0", s.probes)
		}
	})

	t.Run("an unreachable endpoint fails open", func(t *testing.T) {
		s := newClampServer(t, listing(map[string]int{"qwen3": 8192}))
		url := s.srv.URL
		s.srv.Close() // the port is dead now; nothing answers the probe
		env := clampRoundEnv(url, "qwen3", 200000)
		got := clampWindowToServedModel(context.Background(), env)
		if v := envValue(got, config.ContextTokensEnv); v != "200000" {
			t.Errorf("staged window = %q, want the staged value standing (fail-open: no advertisement, no clamp)", v)
		}
	})

	t.Run("a non-200 model list is a definitive miss", func(t *testing.T) {
		s := newClampServer(t, listing(map[string]int{"qwen3": 8192}))
		s.srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.probes++
			http.Error(w, "nope", http.StatusNotFound)
		})
		env := clampRoundEnv(s.srv.URL, "qwen3", 200000)
		got := clampWindowToServedModel(context.Background(), env)
		if v := envValue(got, config.ContextTokensEnv); v != "200000" {
			t.Errorf("staged window = %q, want the staged value standing", v)
		}
		if got := clampWindowToServedModel(context.Background(), env); !slices.Equal(got, env) {
			t.Errorf("second clamp rewrote the env after a definitive miss: %v", got)
		}
		if s.probes != 1 {
			t.Errorf("the probe fired %d times, want 1 (the miss caches for the pair)", s.probes)
		}
	})

	t.Run("a model absent from the list is a definitive miss", func(t *testing.T) {
		s := newClampServer(t, listing(map[string]int{"other": 8192}))
		env := clampRoundEnv(s.srv.URL, "qwen3", 200000)
		got := clampWindowToServedModel(context.Background(), env)
		if v := envValue(got, config.ContextTokensEnv); v != "200000" {
			t.Errorf("staged window = %q, want the staged value standing", v)
		}
		if s.probes != 1 {
			t.Errorf("the probe fired %d times on one clamp, want 1", s.probes)
		}
	})

	t.Run("a zero advertised length is not an advertisement", func(t *testing.T) {
		s := newClampServer(t, listing(map[string]int{"qwen3": 0}))
		env := clampRoundEnv(s.srv.URL, "qwen3", 200000)
		got := clampWindowToServedModel(context.Background(), env)
		if v := envValue(got, config.ContextTokensEnv); v != "200000" {
			t.Errorf("staged window = %q, want the staged value standing (max_model_len 0 advertises nothing)", v)
		}
	})

	t.Run("a non-JSON body is a definitive miss", func(t *testing.T) {
		s := newClampServer(t, "<html>not a model list</html>")
		env := clampRoundEnv(s.srv.URL, "qwen3", 200000)
		got := clampWindowToServedModel(context.Background(), env)
		if v := envValue(got, config.ContextTokensEnv); v != "200000" {
			t.Errorf("staged window = %q, want the staged value standing", v)
		}
		if got := clampWindowToServedModel(context.Background(), env); !slices.Equal(got, env) {
			t.Errorf("second clamp rewrote the env after a definitive miss: %v", got)
		}
		if s.probes != 1 {
			t.Errorf("the probe fired %d times, want 1 (the miss caches for the pair)", s.probes)
		}
	})
}

// TestServedWindowCache pins the probe memo's two edges: a definitive
// answer (the advertisement) serves every later round for the pair from
// the cache — one probe, however many rounds — while a transport error is
// never cached, so the next round re-probes instead of inheriting a
// transient outage as a permanent "not advertised".
func TestServedWindowCache(t *testing.T) {
	t.Run("the advertisement caches for the pair", func(t *testing.T) {
		s := newClampServer(t, listing(map[string]int{"qwen3": 8192}))
		env := clampRoundEnv(s.srv.URL, "qwen3", 200000)
		for i := 0; i < 3; i++ {
			got := clampWindowToServedModel(context.Background(), env)
			if v := envValue(got, config.ContextTokensEnv); v != "8192" {
				t.Fatalf("round %d staged window = %q, want the cached advertisement", i+1, v)
			}
		}
		if s.probes != 1 {
			t.Errorf("the probe fired %d times across 3 rounds, want 1", s.probes)
		}
	})

	t.Run("a transport error does not cache", func(t *testing.T) {
		s := newClampServer(t, listing(map[string]int{"qwen3": 8192}))
		s.srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.probes++
			if s.probes == 1 {
				// Abort the first request at the transport layer: the
				// endpoint was down, not definitively silent.
				panic(http.ErrAbortHandler)
			}
			fmt.Fprint(w, listing(map[string]int{"qwen3": 8192}))
		})
		env := clampRoundEnv(s.srv.URL, "qwen3", 200000)
		if got := clampWindowToServedModel(context.Background(), env); !slices.Equal(got, env) {
			t.Errorf("the down-endpoint round clamped: %v, want the env standing", got)
		}
		got := clampWindowToServedModel(context.Background(), env)
		if v := envValue(got, config.ContextTokensEnv); v != "8192" {
			t.Errorf("the recovered round staged window = %q, want the advertisement (the error must not cache)", v)
		}
		if s.probes != 2 {
			t.Errorf("the probe fired %d times, want 2 (the second round re-probed)", s.probes)
		}
	})
}
