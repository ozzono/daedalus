// Served-window clamp: the round env's staged context window, resolved
// against the serving model's own advertised ceiling (max_model_len) so a
// round never stages a window the assigned model will reject.
package activities

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ozzono/daedalus/internal/config"
)

// windowClampTimeout bounds the served-model probe (one HTTP GET per
// uncached endpoint+model pair): a serving stack that answers slowly must
// not stretch the round's launch path by more than this.
const windowClampTimeout = 5 * time.Second

// servedWindowCache memoizes one probe result per endpoint+model pair for
// the worker process's life: a definitive answer (the endpoint answered,
// whatever it said) is final — the pair's max_model_len does not move
// mid-process for the self-hosted stacks this targets. Only definitive
// answers cache; a transport error (endpoint down, context canceled) is
// not cached, so the next round re-probes instead of inheriting a
// transient outage as a permanent "not advertised".
var servedWindowCache sync.Map

// clampWindowToServedModel clamps the round env's staged context window
// (config.ContextTokensEnv) to the serving model's advertised
// max_model_len, and stages the advertised window when nothing is staged
// — the per-CLI defaults (hands's 200000 among them) are exactly the
// staged-too-big shape that gets a small self-hosted model to reject
// every request (or, on clamping stacks, silently truncate). The served
// endpoint and model are the round env's own — read after the role
// overrides, so a planner round clamps against the slim.planner model's
// stack and a coder round against the coding model's. The probe dials
// {base}/models in the OpenAI wire's shape (the self-hosted serving class
// — vLLM and friends — advertises max_model_len per model entry there);
// the public clouds either route the path to nothing (anthropic's base
// carries no /v1) or list models without a window field, so they
// answer "not advertised" and the env stands untouched. Fail-open by
// contract: no advertisement, no clamp — the staged window is then the
// operator's word, and the serving stack's own rejection (if any)
// surfaces at request time.
// ponytail: an anthropic-style base that mounts the OpenAI-shaped list at
// /v1/models (a proxy fronting both wires) is not probed — the base would
// need a second candidate path; add it only when such a deployment
// appears.
func clampWindowToServedModel(ctx context.Context, env []string) []string {
	base := envLookup(env, "OPENAI_BASE_URL")
	if base == "" {
		base = envLookup(env, "OPENAI_API_BASE")
	}
	model := envLookup(env, "OPENAI_MODEL")
	if base == "" {
		// The openai channel is dark: fall to the anthropic channel's
		// endpoint, still probing the OpenAI-shaped list (the wire-agnostic
		// self-hosted proxies serve it regardless of which family's env var
		// the operator filled).
		base = envLookup(env, "ANTHROPIC_BASE_URL")
		model = envLookup(env, "ANTHROPIC_MODEL")
	}
	if base == "" || model == "" {
		return env
	}
	maxLen, advertised := servedMaxModelLen(ctx, base, envLookup(env, "OPENAI_API_KEY"), model)
	if !advertised {
		return env
	}
	if w, err := strconv.Atoi(strings.TrimSpace(envLookup(env, config.ContextTokensEnv))); err == nil && w > 0 && w <= maxLen {
		return env
	}
	return setEnvVar(env, config.ContextTokensEnv, strconv.Itoa(maxLen))
}

// servedMaxModelLen probes {base}/models for model's advertised
// max_model_len: (value, true) when the endpoint answered with one,
// (0, false) otherwise. Definitive answers — advertised or definitively
// not — cache for the process; transport errors do not.
func servedMaxModelLen(ctx context.Context, base, key, model string) (int, bool) {
	cacheKey := base + "\x00" + model
	if v, ok := servedWindowCache.Load(cacheKey); ok {
		maxLen := v.(int)
		return maxLen, maxLen > 0
	}
	callCtx, cancel := context.WithTimeout(ctx, windowClampTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(callCtx, http.MethodGet,
		strings.TrimSuffix(base, "/")+"/models", nil)
	if err != nil { // unreachable: a parsed base URL builds a request
		return 0, false
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		activityLogger(ctx).Warn("Served-window clamp: the model endpoint's model list is unreachable; the staged context window stands", "Error", err)
		return 0, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		// Definitive: this endpoint does not serve a model list we can
		// read — cache the miss so later rounds skip the probe.
		servedWindowCache.Store(cacheKey, 0)
		return 0, false
	}
	var listing struct {
		Data []struct {
			ID          string `json:"id"`
			MaxModelLen int    `json:"max_model_len"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&listing); err != nil {
		activityLogger(ctx).Warn("Served-window clamp: the model list is not the OpenAI wire's shape; the staged context window stands", "Error", err)
		servedWindowCache.Store(cacheKey, 0)
		return 0, false
	}
	for _, m := range listing.Data {
		if m.ID == model {
			servedWindowCache.Store(cacheKey, m.MaxModelLen)
			return m.MaxModelLen, m.MaxModelLen > 0
		}
	}
	servedWindowCache.Store(cacheKey, 0)
	return 0, false
}
