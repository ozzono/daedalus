package activities

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.temporal.io/sdk/temporal"

	"github.com/ozzono/daedalus/internal/config"
	"gopkg.in/yaml.v3"
)

// handsEnv builds a round env slice from K=V pairs, the shape
// stageHandsProvider reads (the round's explicit env, not the
// process's).
func handsEnv(kv ...string) []string {
	return kv
}

// stagedHandsConfigPath returns the round-scoped config path a stage
// writes into a worktree.
func stagedHandsConfigPath(wt string) string {
	return filepath.Join(wt, handsScratchDir, ".config", "hands", "config.yaml")
}

// stagedHandsFile mirrors the staged config's schema — the strict one
// hands loads (unknown fields are load errors), so every assertion
// decodes only fields the stager may write.
type stagedHandsFile struct {
	Provider struct {
		Type            string `yaml:"type"`
		URL             string `yaml:"url"`
		Key             string `yaml:"key"`
		Model           string `yaml:"model"`
		TimeoutMS       int    `yaml:"timeout_ms"`
		ContextTokens   int    `yaml:"context_tokens"`
		MaxOutputTokens int    `yaml:"max_output_tokens"`
	} `yaml:"provider"`
	Context struct {
		Import []string `yaml:"import"`
	} `yaml:"context"`
	Run struct {
		WarnFrac float64 `yaml:"warn_frac"`
	} `yaml:"run"`
}

// readStagedHandsConfig parses the round-scoped config a stage wrote,
// failing the test when the file is missing or unparseable, and returns
// the raw bytes alongside — the thinking knob and a url's absence are
// pinned on the bytes, where an omitted key and an empty one are still
// distinct.
func readStagedHandsConfig(t *testing.T, wt string) (stagedHandsFile, string) {
	t.Helper()
	data, err := os.ReadFile(stagedHandsConfigPath(wt))
	if err != nil {
		t.Fatalf("read staged hands config: %v", err)
	}
	var f stagedHandsFile
	if err := yaml.Unmarshal(data, &f); err != nil {
		t.Fatalf("parse staged hands config: %v", err)
	}
	return f, string(data)
}

// assertHandsScratchExcluded pins the git invisibility contract: the
// staged config and the hands context dir are ignored via info/exclude
// exactly once per dir, git agrees, and the tree stays clean — a staged
// key or a hands session store can never reach a review diff or a
// preserved branch (the opencode scratch invariant, one dir richer).
func assertHandsScratchExcluded(t *testing.T, wt string) {
	t.Helper()
	excl := gitInfoExclude(t, wt)
	exData, err := os.ReadFile(excl)
	if err != nil {
		t.Fatalf("read exclude: %v", err)
	}
	for _, dir := range []string{handsScratchDir, ".hands"} {
		if got := strings.Count(string(exData), dir+"/\n"); got != 1 {
			t.Errorf("exclude file carries %s %d times, want exactly once: %q", dir, got, exData)
		}
	}
	for _, p := range []string{
		filepath.Join(handsScratchDir, ".config", "hands", "config.yaml"),
		filepath.Join(".hands", "context.md"),
	} {
		if out, err := exec.Command("git", "-C", wt, "check-ignore", "-q", p).CombinedOutput(); err != nil {
			t.Errorf("git check-ignore %s failed: %v: %s", p, err, out)
		}
	}
	if out, err := exec.Command("git", "-C", wt, "status", "--porcelain").CombinedOutput(); err != nil || strings.TrimSpace(string(out)) != "" {
		t.Errorf("git status after the stage = %q (%v), want a clean tree", out, err)
	}
}

// TestStageHandsProviderUnstageableShapes pins the fail-before-launch
// guards: with no provider section exported at all, or an anthropic
// section carrying no model, there is nothing hands could dial — the
// round must fail here, not launch into hands's own public default. An
// openai section missing either the url or the model is the same posture
// (a half-specified section must not let the round dial a cloud default),
// and every failure shape stages nothing.
func TestStageHandsProviderUnstageableShapes(t *testing.T) {
	for _, c := range []struct {
		name    string
		env     []string
		wantErr string
	}{
		{"no exports at all", nil, "no provider section exported"},
		{"anthropic url and key without a model", handsEnv(
			"ANTHROPIC_BASE_URL=https://relay.example",
			"ANTHROPIC_API_KEY=sk-a",
		), "no provider section exported"},
		{"url without a model", handsEnv("OPENAI_BASE_URL=https://llm.example/v1"), "half-specified"},
		{"model without a url", handsEnv("OPENAI_MODEL=glm"), "half-specified"},
		{"key without url or model", handsEnv("OPENAI_API_KEY=sk-ambient"), "half-specified"},
	} {
		t.Run(c.name, func(t *testing.T) {
			wt := gitRepo(t)
			err := stageHandsProvider(c.env, wt)
			if err == nil {
				t.Fatalf("stageHandsProvider(%v) = nil error, want the %q guard", c.env, c.wantErr)
			}
			if !strings.Contains(err.Error(), c.wantErr) {
				t.Errorf("error = %q, want the %q guard message", err, c.wantErr)
			}
			if _, statErr := os.Stat(stagedHandsConfigPath(wt)); !os.IsNotExist(statErr) {
				t.Errorf("staged config stat err = %v, want nothing staged", statErr)
			}
		})
	}
}

// TestStageHandsProviderStagesOpenaiConfig pins the openai-wire bridge:
// any openai export selects the openai wire and stages a provider-only
// config into the worktree scratch — with the url staged verbatim (hands
// dials <base>/chat/completions on a version-rooted base, so the shared
// openai.url needs no surgery: stripping the /v1 tail would strand a
// /v1-tailed provider with a bare base), the key landing literally (hands
// shows no env-template expansion — the exposure is the 0600 git-excluded
// scratch file, never a review diff), and hands's own `config init`
// defaults for the numeric knobs.
func TestStageHandsProviderStagesOpenaiConfig(t *testing.T) {
	t.Run("keyed backend stages the literal key and hands's own defaults", func(t *testing.T) {
		wt := gitRepo(t)
		if err := stageHandsProvider(handsEnv(
			"OPENAI_BASE_URL=https://llm.example/v1",
			"OPENAI_API_KEY=sk-secret-do-not-stage",
			"OPENAI_MODEL=glm",
		), wt); err != nil {
			t.Fatalf("stageHandsProvider: %v", err)
		}
		f, raw := readStagedHandsConfig(t, wt)
		if f.Provider.Type != "openai" {
			t.Errorf("provider.type = %q, want openai", f.Provider.Type)
		}
		if f.Provider.URL != "https://llm.example/v1" {
			t.Errorf("provider.url = %q, want it staged verbatim — the version-rooted base hands appends /chat/completions to", f.Provider.URL)
		}
		if f.Provider.Key != "sk-secret-do-not-stage" {
			t.Errorf("provider.key = %q, want the literal value — hands has no env-template expansion", f.Provider.Key)
		}
		if strings.Contains(raw, "${OPENAI_API_KEY}") {
			t.Errorf("staged config carries the pi-style env template hands cannot expand: %s", raw)
		}
		if f.Provider.Model != "glm" {
			t.Errorf("provider.model = %q, want the round's model", f.Provider.Model)
		}
		if f.Provider.TimeoutMS != handsDefaultTimeoutMS {
			t.Errorf("timeout_ms = %d, want hands's own default %d", f.Provider.TimeoutMS, handsDefaultTimeoutMS)
		}
		if f.Provider.ContextTokens != handsDefaultContextTokens {
			t.Errorf("context_tokens = %d, want hands's own default %d", f.Provider.ContextTokens, handsDefaultContextTokens)
		}
		if f.Provider.MaxOutputTokens != handsDefaultMaxOutTokens {
			t.Errorf("max_output_tokens = %d, want hands's own default %d", f.Provider.MaxOutputTokens, handsDefaultMaxOutTokens)
		}
		if len(f.Context.Import) != 0 {
			t.Errorf("context.import = %v, want the empty list hands's schema expects", f.Context.Import)
		}
		// The run section stages only keys the hands schema still carries:
		// its loader decodes strictly, so a since-deleted key —
		// budget_usd_cents — is a load error failing every round before
		// its first token. Absence on the bytes is the contract; a decoded
		// zero cannot distinguish a dropped key from a staged one.
		if strings.Contains(raw, "budget_usd_cents") {
			t.Errorf("staged config carries budget_usd_cents — hands's strict loader rejects the key and the round fails at load: %s", raw)
		}
		if f.Run.WarnFrac != 0.70 {
			t.Errorf("warn_frac = %v, want hands's own default 0.70", f.Run.WarnFrac)
		}
		if strings.Contains(raw, "thinking") {
			t.Errorf("staged config carries a thinking line without the knob exported: %s", raw)
		}
		// The top-level shape is exactly the three blocks hands's strict
		// schema knows — one unknown key is a load error, so the key set
		// itself is the contract.
		var top map[string]any
		if err := yaml.Unmarshal([]byte(raw), &top); err != nil {
			t.Fatalf("reparse staged config: %v", err)
		}
		if keys := keysOf(top); !slices.Equal(slices.Sorted(slices.Values(keys)), []string{"context", "provider", "run"}) {
			t.Errorf("staged top-level keys = %v, want exactly [context provider run]", keys)
		}
		// The same strictness at depth: run carries exactly the one key
		// the schema still has.
		run, ok := top["run"].(map[string]any)
		if !ok {
			t.Fatalf("staged run section = %v, want a mapping", top["run"])
		}
		if keys := keysOf(run); !slices.Equal(slices.Sorted(slices.Values(keys)), []string{"warn_frac"}) {
			t.Errorf("staged run keys = %v, want exactly [warn_frac]", keys)
		}
		assertHandsScratchExcluded(t, wt)
	})

	// OPENAI_API_BASE rides the same value as OPENAI_BASE_URL for the
	// other agents' bridges; the hands stage honors it as the fallback so
	// a failover or ambient environment exporting only the older name
	// still bridges.
	t.Run("OPENAI_API_BASE fallback", func(t *testing.T) {
		wt := gitRepo(t)
		if err := stageHandsProvider(handsEnv(
			"OPENAI_API_BASE=http://localhost:4000/v1",
			"OPENAI_MODEL=glm",
		), wt); err != nil {
			t.Fatalf("stageHandsProvider: %v", err)
		}
		f, _ := readStagedHandsConfig(t, wt)
		if f.Provider.URL != "http://localhost:4000/v1" {
			t.Errorf("provider.url = %q, want OPENAI_API_BASE's value staged verbatim", f.Provider.URL)
		}
	})

	t.Run("OPENAI_BASE_URL wins over OPENAI_API_BASE", func(t *testing.T) {
		wt := gitRepo(t)
		if err := stageHandsProvider(handsEnv(
			"OPENAI_BASE_URL=https://primary.example/v1",
			"OPENAI_API_BASE=https://stale.example/v1",
			"OPENAI_MODEL=glm",
		), wt); err != nil {
			t.Fatalf("stageHandsProvider: %v", err)
		}
		f, _ := readStagedHandsConfig(t, wt)
		if f.Provider.URL != "https://primary.example/v1" {
			t.Errorf("provider.url = %q, want OPENAI_BASE_URL's value", f.Provider.URL)
		}
	})

	t.Run("a /v1-less url stages verbatim", func(t *testing.T) {
		wt := gitRepo(t)
		if err := stageHandsProvider(handsEnv(
			"OPENAI_BASE_URL=http://localhost:11434",
			"OPENAI_MODEL=qwen2.5-coder:3b",
		), wt); err != nil {
			t.Fatalf("stageHandsProvider: %v", err)
		}
		f, _ := readStagedHandsConfig(t, wt)
		if f.Provider.URL != "http://localhost:11434" {
			t.Errorf("provider.url = %q, want it staged verbatim", f.Provider.URL)
		}
	})

	t.Run("a trailing slash stages verbatim too", func(t *testing.T) {
		wt := gitRepo(t)
		if err := stageHandsProvider(handsEnv(
			"OPENAI_BASE_URL=https://llm.example/v1/",
			"OPENAI_MODEL=glm",
		), wt); err != nil {
			t.Fatalf("stageHandsProvider: %v", err)
		}
		f, _ := readStagedHandsConfig(t, wt)
		if f.Provider.URL != "https://llm.example/v1/" {
			t.Errorf("provider.url = %q, want it staged verbatim — no trimming of any kind", f.Provider.URL)
		}
	})

	// The named provider shapes of the verbatim contract — a version root
	// sitting mid-path, a compatibility endpoint, an export already
	// carrying the method path, and a multi-segment relay path: hands
	// appends /chat/completions to whatever base the env supplies, so
	// none of these may be trimmed, rewritten, or re-rooted.
	t.Run("named provider shapes stage verbatim", func(t *testing.T) {
		for _, url := range []string{
			"https://api.z.ai/api/coding/paas/v4",
			"https://api.cohere.com/compatibility/v1",
			"https://relay.example/v1/chat/completions",
			"http://127.0.0.1:9000/relay/worker/openai/api/coding/paas/v4",
		} {
			t.Run(url, func(t *testing.T) {
				wt := gitRepo(t)
				if err := stageHandsProvider(handsEnv(
					"OPENAI_BASE_URL="+url,
					"OPENAI_MODEL=glm",
				), wt); err != nil {
					t.Fatalf("stageHandsProvider: %v", err)
				}
				f, _ := readStagedHandsConfig(t, wt)
				if f.Provider.URL != url {
					t.Errorf("provider.url = %q, want %q staged verbatim", f.Provider.URL, url)
				}
			})
		}
	})

	// The url lands quoted like its sibling fields, staging the
	// env-supplied value as a literal YAML scalar: the truncation hazard
	// is the whitespace-preceded '#' (binary-probed 2026-10-25 —
	// https://llm.example/v1 #frag loads as https://llm.example/v1) and
	// other structure-significant characters, while a bare mid-word '#'
	// does not truncate. The staged value carries the tail and the
	// fragment verbatim.
	t.Run("a fragment-bearing url stages quoted", func(t *testing.T) {
		wt := gitRepo(t)
		if err := stageHandsProvider(handsEnv(
			"OPENAI_BASE_URL=https://llm.example/v1#frag",
			"OPENAI_MODEL=glm",
		), wt); err != nil {
			t.Fatalf("stageHandsProvider: %v", err)
		}
		f, raw := readStagedHandsConfig(t, wt)
		if f.Provider.URL != "https://llm.example/v1#frag" {
			t.Errorf("provider.url = %q, want the fragment kept verbatim", f.Provider.URL)
		}
		if !strings.Contains(raw, `url: "https://llm.example/v1#frag"`) {
			t.Errorf("staged config = %q, want the url value quoted — the literal-scalar contract, same as the sibling key and model fields", raw)
		}
	})

	// The decode-discriminating shape: a whitespace-preceded '#'. An
	// unquoted writer emits a plain scalar whose ' #' starts a comment —
	// hands's loader loads it as https://llm.example/v1, fragment gone
	// (binary-probed 2026-10-25) — so the decoded assertion alone fails
	// on a revert, while the quoted writer passes both halves.
	t.Run("a whitespace-preceded fragment stages quoted and decodes whole", func(t *testing.T) {
		wt := gitRepo(t)
		if err := stageHandsProvider(handsEnv(
			"OPENAI_BASE_URL=https://llm.example/v1 #frag",
			"OPENAI_MODEL=glm",
		), wt); err != nil {
			t.Fatalf("stageHandsProvider: %v", err)
		}
		f, raw := readStagedHandsConfig(t, wt)
		if f.Provider.URL != "https://llm.example/v1 #frag" {
			t.Errorf("provider.url = %q, want the fragment kept whole through the quoted scalar", f.Provider.URL)
		}
		if !strings.Contains(raw, `url: "https://llm.example/v1 #frag"`) {
			t.Errorf("staged config = %q, want the url value quoted", raw)
		}
	})

	// A slashed model id must stage verbatim or hands would select a
	// model that does not exist.
	t.Run("slashed model id survives", func(t *testing.T) {
		wt := gitRepo(t)
		if err := stageHandsProvider(handsEnv(
			"OPENAI_BASE_URL=https://llm.example/v1",
			"OPENAI_MODEL=hf/org/Qwen3-4B",
		), wt); err != nil {
			t.Fatalf("stageHandsProvider: %v", err)
		}
		f, _ := readStagedHandsConfig(t, wt)
		if f.Provider.Model != "hf/org/Qwen3-4B" {
			t.Errorf("provider.model = %q, want the full slashed model id", f.Provider.Model)
		}
	})

	// The staged-config-agent convention: an openai export wins over an
	// exported anthropic section — the anthropic values must not leak
	// into the staged file.
	t.Run("the openai section wins over an exported anthropic one", func(t *testing.T) {
		wt := gitRepo(t)
		if err := stageHandsProvider(handsEnv(
			"OPENAI_BASE_URL=https://open.example/v1",
			"OPENAI_MODEL=glm",
			"ANTHROPIC_BASE_URL=https://anth.example",
			"ANTHROPIC_API_KEY=sk-a",
			"ANTHROPIC_MODEL=claude-sonnet",
		), wt); err != nil {
			t.Fatalf("stageHandsProvider: %v", err)
		}
		f, _ := readStagedHandsConfig(t, wt)
		if f.Provider.Type != "openai" || f.Provider.URL != "https://open.example/v1" || f.Provider.Model != "glm" {
			t.Errorf("staged provider = %+v, want the openai family's values", f.Provider)
		}
		if f.Provider.Key == "sk-a" {
			t.Errorf("provider.key = %q, want the openai section's key (or none), never the anthropic one", f.Provider.Key)
		}
	})
}

// TestStageHandsProviderStagesAnthropicConfig pins the anthropic-wire
// fallback: with no openai export, an ANTHROPIC_MODEL serves — hands
// speaks the anthropic wire itself, so the url stages verbatim (no /v1
// strip) and is optional (its absence means hands's own public default,
// the claude key-alone posture).
func TestStageHandsProviderStagesAnthropicConfig(t *testing.T) {
	t.Run("model and key with a url", func(t *testing.T) {
		wt := gitRepo(t)
		if err := stageHandsProvider(handsEnv(
			"ANTHROPIC_BASE_URL=https://relay.example/v1",
			"ANTHROPIC_API_KEY=sk-a",
			"ANTHROPIC_MODEL=claude-sonnet",
		), wt); err != nil {
			t.Fatalf("stageHandsProvider: %v", err)
		}
		f, _ := readStagedHandsConfig(t, wt)
		if f.Provider.Type != "anthropic" {
			t.Errorf("provider.type = %q, want anthropic", f.Provider.Type)
		}
		if f.Provider.URL != "https://relay.example/v1" {
			t.Errorf("provider.url = %q, want the anthropic url staged verbatim — no /v1 strip on this wire", f.Provider.URL)
		}
		if f.Provider.Key != "sk-a" {
			t.Errorf("provider.key = %q, want the literal value", f.Provider.Key)
		}
		if f.Provider.Model != "claude-sonnet" {
			t.Errorf("provider.model = %q, want the round's model", f.Provider.Model)
		}
	})

	t.Run("model alone stages no url", func(t *testing.T) {
		wt := gitRepo(t)
		if err := stageHandsProvider(handsEnv(
			"ANTHROPIC_API_KEY=sk-a",
			"ANTHROPIC_MODEL=claude-sonnet",
		), wt); err != nil {
			t.Fatalf("stageHandsProvider: %v", err)
		}
		f, raw := readStagedHandsConfig(t, wt)
		if f.Provider.Type != "anthropic" || f.Provider.Key != "sk-a" || f.Provider.Model != "claude-sonnet" {
			t.Errorf("staged provider = %+v, want the anthropic family's values", f.Provider)
		}
		if strings.Contains(raw, "url:") {
			t.Errorf("staged config carries a url without an export: %s", raw)
		}
	})
}

// TestStageHandsProviderStagesKnobs pins the numeric and thinking
// channels: the timeout/window/cap exports land on the staged config's
// own fields, an unusable export (zero, negative, garbage) stages
// hands's written default instead — zero and unset are indistinguishable
// to a yaml decode and a literal zero would be an instant timeout, a
// zero window, an always-warning threshold — and only the exact "off"
// thinking value stages a thinking line.
func TestStageHandsProviderStagesKnobs(t *testing.T) {
	base := handsEnv("OPENAI_BASE_URL=https://llm.example/v1", "OPENAI_MODEL=glm")

	t.Run("explicit exports stage", func(t *testing.T) {
		wt := gitRepo(t)
		if err := stageHandsProvider(append(slices.Clone(base),
			"API_TIMEOUT_MS=60000",
			config.ContextTokensEnv+"=131072",
			config.MaxOutputTokensEnv+"=8192",
			config.WireThinkingEnv+"=off",
		), wt); err != nil {
			t.Fatalf("stageHandsProvider: %v", err)
		}
		f, raw := readStagedHandsConfig(t, wt)
		if f.Provider.TimeoutMS != 60000 {
			t.Errorf("timeout_ms = %d, want the API_TIMEOUT_MS export", f.Provider.TimeoutMS)
		}
		if f.Provider.ContextTokens != 131072 {
			t.Errorf("context_tokens = %d, want the window export", f.Provider.ContextTokens)
		}
		if f.Provider.MaxOutputTokens != 8192 {
			t.Errorf("max_output_tokens = %d, want the cap export", f.Provider.MaxOutputTokens)
		}
		if !strings.Contains(raw, "thinking: off\n") {
			t.Errorf("staged config = %q, want the thinking: off line", raw)
		}
	})

	// Zero is the config's documented unset default and a garbage value
	// is an ambient accident; neither is a budget.
	for _, c := range []struct{ name, timeout, window, cap string }{
		{"zero exports", "0", "0", "0"},
		{"negative exports", "-1", "-1", "-1"},
		{"garbage exports", "not-a-number", "", "junk"},
	} {
		t.Run(c.name, func(t *testing.T) {
			wt := gitRepo(t)
			env := append(slices.Clone(base),
				"API_TIMEOUT_MS="+c.timeout,
				config.ContextTokensEnv+"="+c.window,
				config.MaxOutputTokensEnv+"="+c.cap,
			)
			if err := stageHandsProvider(env, wt); err != nil {
				t.Fatalf("stageHandsProvider: %v", err)
			}
			f, raw := readStagedHandsConfig(t, wt)
			if f.Provider.TimeoutMS != handsDefaultTimeoutMS || f.Provider.ContextTokens != handsDefaultContextTokens || f.Provider.MaxOutputTokens != handsDefaultMaxOutTokens {
				t.Errorf("staged knobs = %d/%d/%d, want hands's defaults %d/%d/%d",
					f.Provider.TimeoutMS, f.Provider.ContextTokens, f.Provider.MaxOutputTokens,
					handsDefaultTimeoutMS, handsDefaultContextTokens, handsDefaultMaxOutTokens)
			}
			if strings.Contains(raw, "thinking") {
				t.Errorf("staged config carries a thinking line without an off export: %s", raw)
			}
		})
	}

	t.Run("a thinking value other than off stages no line", func(t *testing.T) {
		wt := gitRepo(t)
		if err := stageHandsProvider(append(slices.Clone(base), config.WireThinkingEnv+"=on"), wt); err != nil {
			t.Fatalf("stageHandsProvider: %v", err)
		}
		_, raw := readStagedHandsConfig(t, wt)
		if strings.Contains(raw, "thinking") {
			t.Errorf("staged config carries a thinking line for a non-off export: %s", raw)
		}
	})
}

// installSlimSampler installs a resolved slim sampler set as the worker's
// package-global state and restores the previous value at cleanup: the
// state is worker-global (the SetCotProgressClient shape — one startup
// installer, no per-round channel), so a leaked install would stage
// sampler flags into every later argv pin in this package.
func installSlimSampler(t *testing.T, s config.SlimConfig) {
	t.Helper()
	prev := slimSampler
	t.Cleanup(func() { SetSlimSampler(prev) })
	SetSlimSampler(s)
}

// TestSlimSamplerFlags pins the fresh hands round's sampler flag rendering
// (slimSamplerFlags): the worker's installed slim sampler state — the
// resolved set (config slim.ResolvedSampler) SetSlimSampler installs at
// startup — renders as repeatable `--sampler <token>` flags, one per
// SamplerArgs token, verbatim and in that order. The zero value — a
// non-slim worker, nothing installed — stages nil, so the requests keep
// the serving stack's own defaults. There is no stage-time validation:
// the set is typed config state and config's strict slim unmarshal
// rejects an unknown knob at load (ruling D2's rejection lives there, not
// at staging), so a flag hands would refuse cannot arise here.
func TestSlimSamplerFlags(t *testing.T) {
	t.Run("no installed state stages nothing", func(t *testing.T) {
		installSlimSampler(t, config.SlimConfig{})
		if flags := slimSamplerFlags(); flags != nil {
			t.Errorf("slimSamplerFlags() = %v, want nil without installed state", flags)
		}
	})

	t.Run("the resolved slim defaults render the four prevention flags", func(t *testing.T) {
		installSlimSampler(t, config.SlimConfig{Enabled: true}.ResolvedSampler())
		want := []string{
			"--sampler", "temperature=0.7",
			"--sampler", "min_p=0.05",
			"--sampler", "repetition_penalty=1.1",
			"--sampler", "no_repeat_ngram_size=20",
		}
		if got := slimSamplerFlags(); !slices.Equal(got, want) {
			t.Errorf("slimSamplerFlags() = %v, want the slim-default prevention set %v", got, want)
		}
	})

	t.Run("every knob renders one flag pair, verbatim and in order", func(t *testing.T) {
		one, oneInt := 1.0, 1
		installSlimSampler(t, config.SlimConfig{
			Enabled:               true,
			Temperature:           &one,
			TopP:                  &one,
			TopK:                  &oneInt,
			MinP:                  &one,
			Seed:                  &oneInt,
			FrequencyPenalty:      &one,
			PresencePenalty:       &one,
			RepetitionPenalty:     &one,
			RepetitionContextSize: &oneInt,
			NoRepeatNgramSize:     &oneInt,
			NgramWindow:           &oneInt,
			XTCProbability:        &one,
			XTCThreshold:          &one,
		})
		flags := slimSamplerFlags()
		if len(flags) != 2*len(config.SlimSamplerNames()) {
			t.Fatalf("slimSamplerFlags staged %d args, want one --sampler pair per knob name (%d)", len(flags), 2*len(config.SlimSamplerNames()))
		}
		for i, name := range config.SlimSamplerNames() {
			if flags[2*i] != "--sampler" || flags[2*i+1] != name+"=1" {
				t.Errorf("flag pair %d = [%s %s], want [--sampler %s=1]", i, flags[2*i], flags[2*i+1], name)
			}
		}
	})
}

// TestHandsJailMounts pins the state-dir resolution behind the hands jail
// mount: the worktree scratch's .config/hands maps read-write onto the
// real ~/.config/hands (so the child reads the staged provider and its
// session store lands back in the scratch), both sides are created before
// spawn, a colon in either path is rejected before it can split the
// --rw-map spec, and an unresolvable home fails the round here.
func TestHandsJailMounts(t *testing.T) {
	t.Run("scratch config dir mounted onto the home path", func(t *testing.T) {
		home := fakeHome(t)
		wt := t.TempDir()
		args, err := handsJailMounts(wt)
		if err != nil {
			t.Fatalf("handsJailMounts: %v", err)
		}
		src := filepath.Join(wt, handsScratchDir, ".config", "hands")
		dst := filepath.Join(home, ".config", "hands")
		want := []string{"--rw-map", src + ":" + dst}
		if !slices.Equal(args, want) {
			t.Errorf("handsJailMounts() = %v, want %v", args, want)
		}
		for _, dir := range []string{src, dst} {
			if info, err := os.Stat(dir); err != nil || !info.IsDir() {
				t.Errorf("mount dir %s stat err = %v, want it created before spawn", dir, err)
			}
		}
	})

	t.Run("colon in a path rejected", func(t *testing.T) {
		fakeHome(t)
		wt := filepath.Join(t.TempDir(), "weird:wt")
		if _, err := handsJailMounts(wt); err == nil || !strings.Contains(err.Error(), "must not contain") {
			t.Errorf("handsJailMounts() err = %v, want the colon-guard rejection", err)
		}
	})

	t.Run("unresolvable home fails", func(t *testing.T) {
		t.Setenv("HOME", "")
		if _, err := handsJailMounts(t.TempDir()); err == nil || !strings.Contains(err.Error(), "resolve home directory") {
			t.Errorf("handsJailMounts() err = %v, want a resolution failure", err)
		}
	})
}

// TestHandsTranscriptExists pins the staleness check: it shells out to
// `hands export <id>` with HOME pointed at the worktree scratch (the
// mounted store's host path), reads only the exit code, and any shape
// that cannot confirm the session — a missing binary, a nonzero exit —
// reports stale, because the resume would fail the same way.
func TestHandsTranscriptExists(t *testing.T) {
	wt := t.TempDir()
	scratch := handsStateHome(wt)

	t.Run("missing hands binary reports stale", func(t *testing.T) {
		t.Setenv("PATH", t.TempDir())
		if handsTranscriptExists(wt, "sess-1") {
			t.Error("handsTranscriptExists without a hands binary = true, want false (stale)")
		}
	})

	t.Run("exit 0 is live and reads through the scratch home", func(t *testing.T) {
		log := newStubLog(t)
		stubBin(t, "hands", "echo \"ENV:HOME=$HOME\" >> \"$STUB_LOG\"\nexit 0")
		if !handsTranscriptExists(wt, "sess-9") {
			t.Error("handsTranscriptExists with a healthy export = false, want true (live)")
		}
		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("hands called %d times, want 1", len(calls))
		}
		if want := []string{"export", "sess-9"}; !slices.Equal(calls[0].Args, want) {
			t.Errorf("hands args = %v, want %v", calls[0].Args, want)
		}
		if got := calls[0].Env["HOME"]; got != scratch {
			t.Errorf("export HOME = %q, want the worktree scratch %q — the store the jail mounts", got, scratch)
		}
	})

	t.Run("nonzero exit reports stale", func(t *testing.T) {
		newStubLog(t)
		stubBin(t, "hands", "exit 1")
		if handsTranscriptExists(wt, "sess-1") {
			t.Error("handsTranscriptExists with a failing export = true, want false (stale)")
		}
	})
}

// TestHandsSessionID pins the session-id extraction from a round's
// captured stdout: the last started event's payload.session wins (one
// round mints exactly one), and a stream with no parsable started event —
// garbage lines, a round killed before hands wrote anything — reports
// nothing to record.
func TestHandsSessionID(t *testing.T) {
	started := func(id string) string {
		return `{"round_id":"r","seq":0,"kind":"started","payload":{"session":"` + id + `"}}`
	}
	for _, c := range []struct {
		name   string
		stdout string
		want   string
		ok     bool
	}{
		{"the started event's session", started("s-1"), "s-1", true},
		{"the last started event wins", started("s-1") + "\n" + started("s-2"), "s-2", true},
		{"garbage lines are skipped", "hands: launching round\n" + started("s-3"), "s-3", true},
		{"blank lines are skipped", "\n" + started("s-4") + "\n\n", "s-4", true},
		{"a started event without a session is ignored", `{"kind":"started","payload":{}}`, "", false},
		{"other kinds never decide", `{"kind":"usage","payload":{"session":"forged"}}`, "", false},
		{"no started event", `{"kind":"usage","payload":{}}`, "", false},
		{"an empty stream", "", "", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, ok := handsSessionID(c.stdout)
			if got != c.want || ok != c.ok {
				t.Errorf("handsSessionID = %q, %v; want %q, %v", got, ok, c.want, c.ok)
			}
		})
	}
}

// TestParseHandsStream pins the stream parser: the started event carries
// the conversation session, the terminal delivered/partial event's
// delivery is the round's visible text (the forced deliverable, not the
// narration before it) — the deliverable content when the payload carries
// it, the delivery summary as the fallback — and thinking stays empty:
// hands emits no thinking events.
func TestParseHandsStream(t *testing.T) {
	t.Run("a delivered round", func(t *testing.T) {
		out := `{"round_id":"r","seq":0,"kind":"started","payload":{"session":"s-1"}}` + "\n" +
			`{"round_id":"r","seq":1,"kind":"tool_call","payload":{}}` + "\n" +
			`{"round_id":"r","seq":2,"kind":"delivered","payload":{"payload":{"summary":"the deliverable","files_changed":["a.go"]}}}`
		thinking, text, session := parseHandsStream(out)
		if thinking != "" || text != "the deliverable" || session != "s-1" {
			t.Errorf("parseHandsStream = %q, %q, %q; want empty thinking, the delivery summary, and the session", thinking, text, session)
		}
	})

	t.Run("a partial delivery is text too", func(t *testing.T) {
		out := `{"kind":"started","payload":{"session":"s-2"}}` + "\n" +
			`{"kind":"partial","payload":{"payload":{"summary":"a partial answer"}}}`
		_, text, session := parseHandsStream(out)
		if text != "a partial answer" || session != "s-2" {
			t.Errorf("parseHandsStream = %q, %q; want the partial summary and the session", text, session)
		}
	})

	t.Run("a later delivery wins over an earlier one", func(t *testing.T) {
		out := `{"kind":"partial","payload":{"payload":{"summary":"first"}}}` + "\n" +
			`{"kind":"delivered","payload":{"payload":{"summary":"second"}}}`
		if _, text, _ := parseHandsStream(out); text != "second" {
			t.Errorf("parseHandsStream text = %q, want the terminal delivery", text)
		}
	})

	t.Run("the content passthrough wins over the summary", func(t *testing.T) {
		// A summary-only payload is unsatisfiable for a transcription
		// consumer: the summary narrates ABOUT the deliverable, the
		// content IS it — so a payload carrying both must surface the
		// content, never the narration.
		out := `{"kind":"delivered","payload":{"payload":{"summary":"delivered the plan","content":"Sub-task 1 (implement): add the adder."}}}`
		if _, text, _ := parseHandsStream(out); text != "Sub-task 1 (implement): add the adder." {
			t.Errorf("parseHandsStream text = %q, want the deliverable content, not the narration summary", text)
		}
	})

	t.Run("a content-only delivery is the text", func(t *testing.T) {
		out := `{"kind":"delivered","payload":{"payload":{"content":"the whole deliverable"}}}`
		if _, text, _ := parseHandsStream(out); text != "the whole deliverable" {
			t.Errorf("parseHandsStream text = %q, want the content field", text)
		}
	})

	t.Run("an empty content falls back to the summary", func(t *testing.T) {
		// The summary-only shape every live hands build shipped before the
		// content field existed: the fallback is the old behavior.
		out := `{"kind":"delivered","payload":{"payload":{"summary":"the fallback","content":""}}}`
		if _, text, _ := parseHandsStream(out); text != "the fallback" {
			t.Errorf("parseHandsStream text = %q, want the summary fallback", text)
		}
	})

	t.Run("an empty delivery summary keeps the earlier text", func(t *testing.T) {
		out := `{"kind":"partial","payload":{"payload":{"summary":"kept"}}}` + "\n" +
			`{"kind":"delivered","payload":{"payload":{"summary":""}}}`
		if _, text, _ := parseHandsStream(out); text != "kept" {
			t.Errorf("parseHandsStream text = %q, want the earlier non-empty summary", text)
		}
	})

	t.Run("no delivery is empty text", func(t *testing.T) {
		out := `{"kind":"started","payload":{"session":"s-3"}}` + "\n" +
			`{"kind":"failed","payload":{"class":"retriable","reason":"boom"}}`
		thinking, text, session := parseHandsStream(out)
		if thinking != "" || text != "" || session != "s-3" {
			t.Errorf("parseHandsStream = %q, %q, %q; want only the session", thinking, text, session)
		}
	})

	t.Run("garbage lines are skipped", func(t *testing.T) {
		out := "hands round r-1\n" +
			`{"kind":"delivered","payload":{"payload":{"summary":"done"}}}` + "\n" +
			"{truncated"
		if _, text, _ := parseHandsStream(out); text != "done" {
			t.Errorf("parseHandsStream text = %q, want the delivered summary", text)
		}
	})
}

// TestParseHandsUsage pins the usage parser: usage rides one event per
// provider request, so the round's raw figure is the sum across them —
// the same total claude's single result event carries — and every other
// kind (whose payload carries no usage keys) and every unparsable line
// contributes nothing.
func TestParseHandsUsage(t *testing.T) {
	out := `{"kind":"started","payload":{"session":"s"}}` + "\n" +
		`{"kind":"usage","payload":{"input_tokens":10,"output_tokens":2,"cache_read_tokens":1,"cache_write_tokens":0,"cost_dollars":0.01}}` + "\n" +
		`{"kind":"usage","payload":{"input_tokens":5,"output_tokens":3,"cache_read_tokens":0,"cache_write_tokens":4,"cost_dollars":0.02}}`
	usage := parseHandsUsage(out)
	if usage.InputTokens != 15 || usage.OutputTokens != 5 || usage.CacheReadTokens != 1 || usage.CacheWriteTokens != 4 || usage.CostUSD != 0.03 {
		t.Errorf("parseHandsUsage = %+v, want the sum across both usage events", usage)
	}

	if got := parseHandsUsage(`{"kind":"delivered","payload":{"payload":{"summary":"done"}}}`); got != (Usage{}) {
		t.Errorf("parseHandsUsage without usage events = %+v, want the zero Usage", got)
	}
	if got := parseHandsUsage("hands round r-1"); got != (Usage{}) {
		t.Errorf("parseHandsUsage of plain text = %+v, want the zero Usage", got)
	}
}

// TestHandsRoundStagesProvider pins the runJailedRound wiring end to end:
// a hands round launches ai-jail with the scratch-to-home rw-map and the
// typed headless set (`round --format json`), staged from the round env
// before launch; a resumed round's precomposed argv replaces the round
// subcommand with resume and still stages; and both unbridgeable
// provider shapes fail the round before ai-jail is ever invoked.
func TestHandsRoundStagesProvider(t *testing.T) {
	// The round no longer launches as its own jailed process: hands rides
	// the per-worktree serve daemon. The jail argv is the daemon's (one
	// spawn per worktree, the grants frozen at spawn), and the round's own
	// command line travels in the socket's start frame — the pinned
	// transport the tests read back through the daemon's log.
	t.Run("the daemon jail carries the worktree mount and the serve face", func(t *testing.T) {
		scrubBugFilingEnv(t)
		home := fakeHome(t)
		t.Setenv("DAEDALUS_AGENT", "hands")
		t.Setenv("OPENAI_BASE_URL", "https://selfhost.example/v1")
		t.Setenv("OPENAI_API_KEY", "sk-local")
		t.Setenv("OPENAI_MODEL", "glm-selfhost")
		t.Setenv("OPENAI_API_BASE", "https://selfhost.example/v1")
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })
		log := newStubLog(t)
		transport := stubHandsServeDaemon(t, handsServeScriptOf(round(
			serveStarted(0, "sess-stage-1").step(),
			serveDelivered(1, "staged and delivered").step(),
		)))

		res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "fix the bug",
		})
		if err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1 — one daemon spawn, the ride itself launches nothing", len(calls))
		}
		src := filepath.Join(wt, handsScratchDir, ".config", "hands")
		dst := filepath.Join(home, ".config", "hands")
		assertArgs(t, calls[0].Args, slices.Concat(
			[]string{
				"--worktree",
				"--no-save-config",
				"--allow-host",
				"selfhost.example",
				"--rw-map",
				src + ":" + dst,
				"--mask",
				".claude/settings.json",
				"--mask",
				".claude/settings.local.json",
				"--mask",
				homeClaudeMask(t),
				"--",
				"hands",
				"serve",
			},
		), "daemon jail argv")

		// The round rides the socket: the start frame carries the typed
		// headless set, the prompt rides stdin, the round id is the
		// synthetic process-stable one (no activity context in the tests),
		// and the attach pins its replay cursor at the first event.
		frames := readServeTransport(t, transport)
		if len(frames) != 2 {
			t.Fatalf("transport holds %d frames, want the one start/attach handshake", len(frames))
		}
		start := frames[0]
		if start.V != 1 || start.Op != "start" || start.Request == nil {
			t.Fatalf("first frame = %+v, want a v1 start frame with a request", start)
		}
		if want := fmt.Sprintf("hands-%d", os.Getpid()); start.Request.RoundID != want {
			t.Errorf("start round id = %q, want the synthetic %q", start.Request.RoundID, want)
		}
		if !slices.Equal(start.Request.Args, []string{"round", "--format", "json"}) {
			t.Errorf("start args = %v, want the typed headless set", start.Request.Args)
		}
		if start.Request.Stdin != "fix the bug" {
			t.Errorf("start stdin = %q, want the prompt (the one-shot jail's stdin transport)", start.Request.Stdin)
		}
		attach := frames[1]
		if attach.Op != "attach" || attach.RoundID != start.Request.RoundID || attach.AfterSeq == nil || *attach.AfterSeq != -1 {
			t.Errorf("second frame = %+v, want an attach of the same round replaying from seq -1", attach)
		}
		// The bytes the jailed hands reads carry the bridge, the url
		// verbatim (the version-rooted base hands appends /chat/completions
		// to) — staged before the spawn so the daemon's child rounds read
		// it through the rw mount at their own launch.
		f, _ := readStagedHandsConfig(t, wt)
		if f.Provider.Type != "openai" || f.Provider.URL != "https://selfhost.example/v1" || f.Provider.Key != "sk-local" || f.Provider.Model != "glm-selfhost" {
			t.Errorf("staged provider = %+v, want the round's openai wiring", f.Provider)
		}
		assertHandsScratchExcluded(t, wt)
		if res.Text != "staged and delivered" {
			t.Errorf("res.Text = %q, want the delivery summary the ride folded", res.Text)
		}
	})

	// A resumed round keeps the daemon it already rides: the precomposed
	// `hands resume` argv is the start frame's args now — the jail argv
	// never changes per round — and the provider staging runs on this path
	// too, so a failover restage reaches a long-lived daemon.
	t.Run("a resumed round rides the precomposed argv and still stages", func(t *testing.T) {
		scrubBugFilingEnv(t)
		home := fakeHome(t)
		t.Setenv("OPENAI_BASE_URL", "https://selfhost.example/v1")
		t.Setenv("OPENAI_MODEL", "glm-selfhost")
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })
		log := newStubLog(t)
		transport := stubHandsServeDaemon(t, handsServeScriptOf(round(
			serveStarted(0, "sess-stage-2").step(),
			serveDelivered(1, "resumed delivery").step(),
		)))

		if _, err := runJailedRound(context.Background(), os.Environ(), "", "hands", wt, "fix the bug",
			agentResumeArgs("hands", "sess-hands-1", nil)...); err != nil {
			t.Fatalf("runJailedRound: %v", err)
		}

		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1 — the resume rides the daemon, no per-round spawn", len(calls))
		}
		frames := readServeTransport(t, transport)
		if len(frames) != 2 || frames[0].Request == nil {
			t.Fatalf("transport = %+v, want the one start/attach handshake", frames)
		}
		if !slices.Equal(frames[0].Request.Args, []string{"resume", "sess-hands-1", "--format", "json"}) {
			t.Errorf("start args = %v, want the whole post-`hands` argv precomposed", frames[0].Request.Args)
		}
		if frames[0].Request.Stdin != "fix the bug" {
			t.Errorf("start stdin = %q, want the prompt", frames[0].Request.Stdin)
		}
		src := filepath.Join(wt, handsScratchDir, ".config", "hands")
		dst := filepath.Join(home, ".config", "hands")
		assertArgs(t, calls[0].Args[len(calls[0].Args)-11:], []string{
			"--rw-map", src + ":" + dst,
			"--mask", ".claude/settings.json",
			"--mask", ".claude/settings.local.json",
			"--mask", homeClaudeMask(t),
			"--", "hands", "serve",
		}, "daemon jail argv tail")
		f, _ := readStagedHandsConfig(t, wt)
		if f.Provider.Type != "openai" || f.Provider.URL != "https://selfhost.example/v1" {
			t.Errorf("staged provider = %+v, want the resumed round staged too", f.Provider)
		}
	})

	t.Run("ambient key without url or model fails before launch", func(t *testing.T) {
		scrubBugFilingEnv(t)
		fakeHome(t)
		t.Setenv("DAEDALUS_AGENT", "hands")
		t.Setenv("OPENAI_API_KEY", "sk-ambient")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		})
		if err == nil {
			t.Fatal("RunJailedAgentActivity = nil error, want the half-specified failure")
		}
		if !strings.Contains(err.Error(), "half-specified") {
			t.Errorf("error = %q, want the hands half-specified guard message", err)
		}
		if _, statErr := os.Stat(log); !os.IsNotExist(statErr) {
			calls := readCalls(t, log)
			t.Errorf("ai-jail called %d times, want the round failed before launch (%v)", len(calls), calls)
		}
	})

	t.Run("no provider exports fail before launch", func(t *testing.T) {
		scrubBugFilingEnv(t)
		fakeHome(t)
		t.Setenv("DAEDALUS_AGENT", "hands")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		})
		if err == nil {
			t.Fatal("RunJailedAgentActivity = nil error, want the no-provider failure")
		}
		if !strings.Contains(err.Error(), "no provider section exported") {
			t.Errorf("error = %q, want the hands no-provider guard message", err)
		}
		if _, statErr := os.Stat(log); !os.IsNotExist(statErr) {
			calls := readCalls(t, log)
			t.Errorf("ai-jail called %d times, want the round failed before launch (%v)", len(calls), calls)
		}
	})
}

// TestHandsRoundStagesSamplerFlags pins the slim sampler knobs' transport
// seam on the jailed hands round: the worker's installed slim sampler
// state — the resolved set (config slim.ResolvedSampler) SetSlimSampler
// installs at startup — rides the fresh round's start frame as repeatable
// `--sampler k=v` flags appended after the fixed headless set (ruling
// D1's transport: the knobs travel as argv, never an env the harness
// reads). Nothing installed — a non-slim worker — stages no flag, so the
// requests keep the serving stack's own defaults and the argv stays
// byte-identical. There is no corrupt-payload path to pin: the state is
// typed config state and config's strict slim unmarshal rejects an
// unknown knob at load, so staging cannot render a flag hands would
// refuse. A resumed round — the precomposed `hands resume` argv, whose
// flag surface the staging contract was not verified against — skips the
// flags even with the full set installed.
func TestHandsRoundStagesSamplerFlags(t *testing.T) {
	// The knobs ride the round's start frame (ruling D1's transport: the
	// knobs travel as argv, never an env the harness reads) — the daemon
	// jail's own argv is per-worktree state and never carries them.
	t.Run("fresh round stages the resolved defaults after the headless set", func(t *testing.T) {
		handsServeRoundEnv(t)
		installSlimSampler(t, config.SlimConfig{Enabled: true}.ResolvedSampler())
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })
		transport := stubHandsServeDaemon(t, handsServeScriptOf(round(
			serveStarted(0, "sess-sampler-1").step(),
			serveDelivered(1, "delivered").step(),
		)))

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		frames := readServeTransport(t, transport)
		if len(frames) != 2 || frames[0].Request == nil {
			t.Fatalf("transport = %+v, want the one start/attach handshake", frames)
		}
		assertArgs(t, frames[0].Request.Args, []string{
			"round",
			"--format",
			"json",
			"--sampler",
			"temperature=0.7",
			"--sampler",
			"min_p=0.05",
			"--sampler",
			"repetition_penalty=1.1",
			"--sampler",
			"no_repeat_ngram_size=20",
		}, "fresh round start args")
	})

	t.Run("nothing installed stages no flag", func(t *testing.T) {
		handsServeRoundEnv(t)
		installSlimSampler(t, config.SlimConfig{})
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })
		transport := stubHandsServeDaemon(t, handsServeScriptOf(round(
			serveStarted(0, "sess-sampler-2").step(),
			serveDelivered(1, "delivered").step(),
		)))

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		frames := readServeTransport(t, transport)
		if len(frames) != 2 || frames[0].Request == nil {
			t.Fatalf("transport = %+v, want the one start/attach handshake", frames)
		}
		if slices.Contains(frames[0].Request.Args, "--sampler") {
			t.Errorf("fresh round staged a --sampler flag without an installed set: %v", frames[0].Request.Args)
		}
	})

	t.Run("resumed round skips the flags", func(t *testing.T) {
		handsServeRoundEnv(t)
		installSlimSampler(t, config.SlimConfig{Enabled: true}.ResolvedSampler())
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })
		transport := stubHandsServeDaemon(t, handsServeScriptOf(round(
			serveStarted(0, "sess-sampler-3").step(),
			serveDelivered(1, "delivered").step(),
		)))

		if _, err := runJailedRound(context.Background(), os.Environ(), "", "hands", wt, "fix the bug",
			agentResumeArgs("hands", "sess-hands-1", nil)...); err != nil {
			t.Fatalf("runJailedRound: %v", err)
		}

		frames := readServeTransport(t, transport)
		if len(frames) != 2 || frames[0].Request == nil {
			t.Fatalf("transport = %+v, want the one start/attach handshake", frames)
		}
		if slices.Contains(frames[0].Request.Args, "--sampler") {
			t.Errorf("resumed round staged a --sampler flag — the precomposed argv is not the verified receiver: %v", frames[0].Request.Args)
		}
		assertArgs(t, frames[0].Request.Args, []string{
			"resume", "sess-hands-1", "--format", "json",
		}, "resumed start args")
	})
}

// handsServeRoundEnv is handsNoDeliveryRoundEnv plus the OPENAI_API_BASE
// alias the argv-pinning tests staged explicitly.
func handsServeRoundEnv(t *testing.T) {
	t.Helper()
	handsNoDeliveryRoundEnv(t)
	t.Setenv("OPENAI_API_BASE", "https://selfhost.example/v1")
}

// TestHandsRoundRecordsKilledSessionAndResumes pins the hands tracking
// loop end to end: a ride whose daemon connection dies mid-round (the
// serve face of a killed round — a deliberate stop's group kill, a crash)
// still leaves its started frame behind, the id is recorded from the
// frames the ride folded before the death (no transcript face exists for
// the watchers), the cot watcher riding the ride mirrors the last prose
// into the hands sessions dir for the freshness faces, the staleness
// check shells `hands export` with HOME pointed at the scratch store, and
// the retry resumes that conversation — on the same daemon, the
// precomposed `resume <id>` argv in the retry's start frame.
func TestHandsRoundRecordsKilledSessionAndResumes(t *testing.T) {
	scrubBugFilingEnv(t)
	fakeHome(t)
	t.Setenv("DAEDALUS_AGENT", "hands")
	t.Setenv("OPENAI_BASE_URL", "https://selfhost.example/v1")
	t.Setenv("OPENAI_API_KEY", "sk-local")
	t.Setenv("OPENAI_MODEL", "glm-selfhost")
	t.Setenv("OPENAI_API_BASE", "https://selfhost.example/v1")
	wt := shortGitRepo(t)
	t.Cleanup(func() { StopHandsServeDaemon(wt) })
	scratch := filepath.Join(wt, handsScratchDir)

	// The staleness stub writes its own log: a separate STUB_LOG from the
	// ai-jail one, so the export calls read apart from the jail calls.
	handsLog := newStubLog(t)
	stubBin(t, "hands", "echo \"ENV:HOME=$HOME\" >> \"$STUB_LOG\"\nexit 0")
	log := newStubLog(t)
	// Round one: hands mints its session before any model turn, then the
	// daemon's connection dies mid-round — the ride folds what landed and
	// reports the death.
	transport := stubHandsServeDaemon(t, handsServeScriptOf(
		round(
			serveStarted(0, "sess-hands-1").step(),
			serveUsage(1).step(),
			handsServeStep{Close: true},
		),
		round(
			serveStarted(0, "sess-hands-2").step(),
			serveUsageFigures(1, 100, 20, 0.42).step(),
			serveDelivered(2, "resumed and delivered").step(),
		),
	))

	if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "implement",
		Role:         RoleDev,
	}); !errors.Is(err, ErrAgentKilled) {
		t.Fatalf("first round error = %v, want ErrAgentKilled — the daemon died mid-round, and the round died with it", err)
	}
	id, stale := recordedAgentSession(context.Background(), "hands", wt, RoleDev)
	if id != "sess-hands-1" || stale {
		t.Fatalf("recorded session = %q (stale=%v), want sess-hands-1 live — the killed round's conversation must be resumable", id, stale)
	}
	for _, call := range readCalls(t, handsLog) {
		if slices.Equal(call.Args, []string{"export", "sess-hands-1"}) {
			if got := call.Env["HOME"]; got != scratch {
				t.Errorf("export HOME = %q, want the worktree scratch %q", got, scratch)
			}
			break
		}
	}

	// Round two: the retry, with no workflow-provided id and the retry
	// license set — the workflow latches it once the killed attempt
	// actually launched. It rides the same daemon: one spawn total.
	res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "continue the work",
		Role:         RoleDev,
		RetryAttempt: true,
	})
	if err != nil {
		t.Fatalf("retry round: %v", err)
	}
	if res.SessionID != "sess-hands-2" {
		t.Errorf("res.SessionID = %q, want sess-hands-2", res.SessionID)
	}
	if res.Text != "resumed and delivered" {
		t.Errorf("res.Text = %q, want the delivery summary", res.Text)
	}
	if res.Usage.CostUSD != 0.42 || res.Usage.InputTokens != 100 {
		t.Errorf("res.Usage = %+v, want the summed usage figures", res.Usage)
	}
	// The cot watcher rode the frames: the delivered summary is mirrored
	// into the hands sessions dir — the file the freshness faces serve
	// hands mid-round, no relay — and the prose-less killed round left no
	// mirror of its own. The literal path: the mirror lives in the scratch
	// store, where the staged config's git exclusion and the worktree's
	// wipe cover it.
	mirror, mirrorErr := os.ReadFile(filepath.Join(wt, handsScratchDir, "sessions", "sess-hands-2.txt"))
	if mirrorErr != nil {
		t.Fatalf("read the hands mirror: %v", mirrorErr)
	}
	if got := string(mirror); got != "resumed and delivered" {
		t.Errorf("hands mirror = %q, want the delivery summary last-wins", got)
	}
	if _, err := os.Stat(filepath.Join(wt, handsScratchDir, "sessions", "sess-hands-1.txt")); !os.IsNotExist(err) {
		t.Errorf("the prose-less killed round left a mirror behind: %v", err)
	}

	// One daemon spawn carried both rides; the retry's start frame is the
	// precomposed resume of the recorded conversation.
	calls := readCalls(t, log)
	if len(calls) != 1 {
		t.Fatalf("ai-jail called %d times, want 1 (one daemon for the killed round and the retry)", len(calls))
	}
	frames := readServeTransport(t, transport)
	if len(frames) != 4 {
		t.Fatalf("transport holds %d frames, want two start/attach handshakes", len(frames))
	}
	if frames[0].Request == nil || !slices.Equal(frames[0].Request.Args, []string{"round", "--format", "json"}) {
		t.Errorf("killed round start args = %v, want the fresh typed headless set", frames[0].Request)
	}
	if frames[2].Request == nil || !slices.Equal(frames[2].Request.Args, []string{"resume", "sess-hands-1", "--format", "json"}) {
		t.Errorf("retry start args = %v, want the precomposed resume of sess-hands-1", frames[2].Request)
	}
	if frames[2].Request != nil && frames[2].Request.Stdin != "continue the work" {
		t.Errorf("retry stdin = %q, want the retry's own prompt", frames[2].Request.Stdin)
	}
}

// handsNoDeliveryRoundEnv stages the serving provider env a jailed hands
// round launches under, scrubbed of the ambient bug-filing mirror and HOME.
func handsNoDeliveryRoundEnv(t *testing.T) {
	t.Helper()
	scrubBugFilingEnv(t)
	fakeHome(t)
	t.Setenv("DAEDALUS_AGENT", "hands")
	t.Setenv("OPENAI_BASE_URL", "https://selfhost.example/v1")
	t.Setenv("OPENAI_API_KEY", "sk-local")
	t.Setenv("OPENAI_MODEL", "glm-selfhost")
}

// TestHandsRoundNoDeliveryKillClassifies pins the deliver-contract kill's
// classification at the round boundary: a hands ride whose frames carry
// its prose turns as text events and die on a terminal failed event of
// class "no-delivery" wraps ErrAgentNoDelivery — never ErrAPIExhausted,
// though its session id embeds "402" (the live misclassification the
// all-digit boundary rule exists for) — and carries the stranded prose as
// the salvage envelope NoDeliveryCapturedText extracts. The text events
// use the probe-settled live shape — the prose flat on the payload, the
// level failed carries class and reason at — the shape whose mis-decode
// degraded the salvage to a park. The wrap degrades to unsalvageable,
// never a mis-sliced plan: a capture already carrying an envelope marker
// ships bare. A daemon connection dying mid-round outranks any partial
// stream exactly as the signal death once outranked the stream report —
// the death is the classification input, the prose is not — and the event
// shape is deaf on a non-hands agent — only hands's typed stream can mint
// the face.
func TestHandsRoundNoDeliveryKillClassifies(t *testing.T) {
	t.Run("kill classifies with the salvage envelope", func(t *testing.T) {
		handsNoDeliveryRoundEnv(t)
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })
		stubHandsServeDaemon(t, handsServeScriptOf(round(
			serveStarted(0, "conv-2a8464029e36").step(),
			serveText(1, "Sub-task 1 (implement, adder.go): add the adder.").step(),
			serveFailed(2, "no-delivery", "2 turns with no delivery tool call").step(),
		)))

		_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "plan the work",
		})
		if !errors.Is(err, ErrAgentNoDelivery) {
			t.Fatalf("error = %v, want ErrAgentNoDelivery", err)
		}
		if errors.Is(err, ErrAPIExhausted) {
			t.Errorf("error %v rides the exhaustion family, want the no-delivery face — the provider was healthy (every turn completed); the uuid's embedded 402 must not misclassify the round", err)
		}
		for _, want := range []string{
			"hands round died on a no-delivery kill",
			"class no-delivery: 2 turns with no delivery tool call",
			noDeliveryCaptureBegin,
			noDeliveryCaptureEnd,
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q should contain %q", err, want)
			}
		}
		if got := NoDeliveryCapturedText(err); got != "Sub-task 1 (implement, adder.go): add the adder." {
			t.Errorf("NoDeliveryCapturedText = %q, want the stranded plan prose", got)
		}
	})

	t.Run("marker-colliding capture ships bare", func(t *testing.T) {
		handsNoDeliveryRoundEnv(t)
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })
		stubHandsServeDaemon(t, handsServeScriptOf(round(
			serveText(0, "planning... "+noDeliveryCaptureBegin).step(),
			serveFailed(1, "no-delivery", "2 turns with no delivery tool call").step(),
		)))

		_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "plan the work",
		})
		if !errors.Is(err, ErrAgentNoDelivery) {
			t.Fatalf("error = %v, want ErrAgentNoDelivery", err)
		}
		if got := NoDeliveryCapturedText(err); got != "" {
			t.Errorf("NoDeliveryCapturedText = %q, want empty — a capture that could collide with the envelope degrades to unsalvageable, never a mis-sliced plan", got)
		}
	})

	t.Run("empty capture ships bare", func(t *testing.T) {
		handsNoDeliveryRoundEnv(t)
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })
		stubHandsServeDaemon(t, handsServeScriptOf(round(
			serveStarted(0, "conv-1").step(),
			serveFailed(1, "no-delivery", "killed before any turn").step(),
		)))

		_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "plan the work",
		})
		if !errors.Is(err, ErrAgentNoDelivery) {
			t.Fatalf("error = %v, want ErrAgentNoDelivery", err)
		}
		if got := NoDeliveryCapturedText(err); got != "" {
			t.Errorf("NoDeliveryCapturedText = %q, want empty (no text events to salvage)", got)
		}
	})

	t.Run("a mid-round connection death outranks the stream report", func(t *testing.T) {
		handsNoDeliveryRoundEnv(t)
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })
		stubHandsServeDaemon(t, handsServeScriptOf(round(
			serveStarted(0, "conv-2a8464029e36").step(),
			serveText(1, "Sub-task 1 (implement, adder.go): add the adder.").step(),
			handsServeStep{Close: true},
		)))

		_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "plan the work",
		})
		if !errors.Is(err, ErrAgentKilled) {
			t.Fatalf("error = %v, want ErrAgentKilled — the daemon's death is the classification input, not the partial stream", err)
		}
		if errors.Is(err, ErrAgentNoDelivery) {
			t.Errorf("error %v also carries the no-delivery face, want the kill alone", err)
		}
	})

	t.Run("the event shape is deaf on a non-hands agent", func(t *testing.T) {
		newStubLog(t)
		stubBin(t, "ai-jail", `printf '%s\n' \
  '{"round_id":"r-1","seq":0,"kind":"text","payload":{"text":"planning... something"}}' \
  '{"round_id":"r-1","seq":1,"kind":"failed","payload":{"class":"no-delivery","reason":"2 turns with no delivery tool call"}}'
exit 1`)

		_, err := runJailedRound(context.Background(), jailedPiRoundEnv(), "", "claude", gitRepo(t), "plan the work")
		if err == nil || errors.Is(err, ErrAgentNoDelivery) || errors.Is(err, ErrAPIExhausted) {
			t.Fatalf("error = %v, want the generic failure — the class field is hands's alone, and the uuid's embedded 402 is not an exhaustion marker", err)
		}
	})
}

// TestHandsRoundDeliveryInvalidKillClassifies pins the deliver contract's
// schema-refusal face at the round boundary: a hands ride whose refused
// deliver tool call carries the authoritative deliverable in
// payload.call.args.content, whose last text event is bare whitespace (the
// live 2026-11-30 kill shape — a complete review ending in a bare
// CHANGES_REQUESTED marker, files_changed a string where the schema wants
// an array, the field that triggered the class), and whose terminal failed
// event declares class "delivery-invalid" wraps
// ErrAgentNoDelivery — the same sentinel the no-delivery face mints, so
// every existing consumer (reviewer salvage, per-seat routing) fires
// unchanged — with the matched class named verbatim in the wrap and the
// refused content riding as the salvage envelope, the blank text event
// never blanking the capture. handsStuck stays deaf to the class, and a
// stuck-class stream still routes the stuck face (one class per terminal
// event, the faces mutually exclusive).
func TestHandsRoundDeliveryInvalidKillClassifies(t *testing.T) {
	t.Run("kill classifies with the salvage envelope from the refused deliver", func(t *testing.T) {
		handsNoDeliveryRoundEnv(t)
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })
		stubHandsServeDaemon(t, handsServeScriptOf(round(
			serveStarted(0, "conv-2a8464029e36").step(),
			serveEvent(`{"round_id":"r-1","seq":1,"kind":"tool_call","payload":{"call":{"id":"call_04012700","name":"deliver","args":{"summary":"Plan review complete","files_changed":"","content":"# Plan Review — Bootstrap Terminal Dino (Phase 1)\n\nthe adder overflows on large inputs\n\nCHANGES_REQUESTED"}}}}`).step(),
			serveText(2, "\n\n").step(),
			serveFailed(3, "delivery-invalid", "the delivery violates the schema again: payload.files_changed is not a array").step(),
		)))

		_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "review the plan",
		})
		if !errors.Is(err, ErrAgentNoDelivery) {
			t.Fatalf("error = %v, want ErrAgentNoDelivery — the schema-refusal face mints the same sentinel", err)
		}
		if errors.Is(err, ErrAPIExhausted) {
			t.Errorf("error %v rides the exhaustion family, want the no-delivery face — the provider was healthy throughout (only the delivery contract refused)", err)
		}
		for _, want := range []string{
			"hands round died on a no-delivery kill",
			"class delivery-invalid: the delivery violates the schema again: payload.files_changed is not a array",
			noDeliveryCaptureBegin,
			noDeliveryCaptureEnd,
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q should contain %q", err, want)
			}
		}
		wantCapture := "# Plan Review — Bootstrap Terminal Dino (Phase 1)\n\nthe adder overflows on large inputs\n\nCHANGES_REQUESTED"
		if got := NoDeliveryCapturedText(err); got != wantCapture {
			t.Errorf("NoDeliveryCapturedText = %q, want the refused deliver content (the blank text event never wins)", got)
		}
	})

	t.Run("a stuck-class stream still routes the stuck face", func(t *testing.T) {
		handsNoDeliveryRoundEnv(t)
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })
		stubHandsServeDaemon(t, handsServeScriptOf(round(
			serveStarted(0, "conv-stuck").step(),
			serveFailed(1, "stuck", "no wire events for 14m0s").step(),
		)))

		_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "plan the work",
		})
		if !errors.Is(err, ErrAgentStuck) {
			t.Fatalf("error = %v, want ErrAgentStuck — the stuck routing must not regress", err)
		}
		if errors.Is(err, ErrAgentNoDelivery) {
			t.Errorf("error %v also carries the no-delivery face, want the stuck face alone", err)
		}
		if !strings.Contains(err.Error(), "class stuck: no wire events for 14m0s") {
			t.Errorf("error %q should contain the stuck composite", err)
		}
	})
}

// TestHandsRoundTransient409ReclassifiesToRescue pins the serving-stack
// wedge at the round boundary: a hands round the harness declared terminal
// — a 409 "busy; unload is pending" serving state, observed live to clear
// minutes later — reclassifies retryable at this boundary and routes into
// ErrAPIExhausted (the failover-and-heartbeat rescue), not the generic
// failure path and not the no-delivery face.
func TestHandsRoundTransient409ReclassifiesToRescue(t *testing.T) {
	resetProviderState(t)
	handsNoDeliveryRoundEnv(t)
	wt := shortGitRepo(t)
	t.Cleanup(func() { StopHandsServeDaemon(wt) })
	stubHandsServeDaemon(t, handsServeScriptOf(round(
		serveStarted(0, "conv-unload").step(),
		serveFailed(1, "terminal", "409 Model glm-selfhost is busy; cannot start work while unload is pending (try again shortly)").step(),
	)))

	_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "do things",
	})
	// The transient serving state must reach the rescue, not park as a
	// genuine failure: the exhaustion wrap rides the typed kind across the
	// boundary.
	typedKindRide(t, err, APIExhausted)
	if errors.Is(err, ErrAgentNoDelivery) || errors.Is(err, ErrAgentStuck) {
		t.Errorf("error %v rides a round-level face, want the exhaustion route alone", err)
	}
	if !strings.Contains(err.Error(), "unload is pending") {
		t.Errorf("error %q must keep the serving stack's reason for the heartbeat's diagnostics", err)
	}
}

// TestHandsRoundGenerationArtifactRidesTypedKind pins the artifact face at
// the round boundary: a hands round whose terminal failed event declares
// class "retriable" with a model-output artifact reason (the
// incomplete_tool_call family) routes into the artifact face — its own
// label, never the exhaustion wording the workflow-side text match would
// mis-claim — and the activity boundary re-renders it as the typed
// application error whose detail data carries the taxonomy kind the
// workflow's backoff dispatches on (the failover-and-dry-hold machinery
// already ran above this return, reading the family sentinel the artifact
// face keeps on its chain).
func TestHandsRoundGenerationArtifactRidesTypedKind(t *testing.T) {
	resetProviderState(t)
	handsNoDeliveryRoundEnv(t)
	wt := shortGitRepo(t)
	t.Cleanup(func() { StopHandsServeDaemon(wt) })
	stubHandsServeDaemon(t, handsServeScriptOf(round(
		serveStarted(0, "conv-artifact").step(),
		serveFailed(1, "retriable", "incomplete_tool_call: the tool call arrived truncated").step(),
	)))

	_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "do things",
	})
	if err == nil {
		t.Fatal("want error when the round dies on a generation artifact")
	}
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) {
		t.Fatalf("error = %v, want the typed application-error ride across the activity boundary", err)
	}
	var kind APIErrorKind
	if !appErr.HasDetails() {
		t.Fatalf("application error %q carries no detail data; the kind is the one typed field that crosses the boundary", appErr.Error())
	}
	if derr := appErr.Details(&kind); derr != nil {
		t.Fatalf("Details: %v", derr)
	}
	if kind != APIGenerationArtifact {
		t.Errorf("detail kind = %d, want APIGenerationArtifact", kind)
	}
	for _, want := range []string{
		"agent api generation artifact (retriable)",
		"hands round died on an api error",
		"incomplete_tool_call",
	} {
		if !strings.Contains(appErr.Error(), want) {
			t.Errorf("error %q should contain %q", appErr.Error(), want)
		}
	}
	if strings.Contains(appErr.Error(), "api exhausted") {
		t.Errorf("artifact label %q must never say \"api exhausted\"", appErr.Error())
	}
}

// TestHandsRoundCarriesPerRoundExtraArgs pins the per-round extras'
// transport (AgentRunInput.ExtraArgs — the slim planner's pinned
// `--skip-tool-check` contract): a fresh hands round's start frame
// appends them behind the headless set and ahead of the sampler flags,
// every other CLI drops them (an unknown flag would fail the round at
// launch), and a resumed hands round keeps its precomposed `hands resume`
// argv — the activity clears the extras whenever the round resumes a
// recorded session.
func TestHandsRoundCarriesPerRoundExtraArgs(t *testing.T) {
	t.Run("a fresh hands round appends the extras after the headless set", func(t *testing.T) {
		handsServeRoundEnv(t)
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })
		transport := stubHandsServeDaemon(t, handsServeScriptOf(round(
			serveStarted(0, "sess-xa-fresh").step(),
			serveDelivered(1, "delivered").step(),
		)))

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "plan the work",
			ExtraArgs:    []string{"--skip-tool-check"},
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		frames := readServeTransport(t, transport)
		if len(frames) != 2 || frames[0].Request == nil {
			t.Fatalf("transport = %+v, want the one start/attach handshake", frames)
		}
		assertArgs(t, frames[0].Request.Args, []string{
			"round", "--format", "json", "--skip-tool-check",
		}, "fresh hands start args")
	})

	t.Run("the extras land ahead of the sampler flags", func(t *testing.T) {
		handsServeRoundEnv(t)
		installSlimSampler(t, config.SlimConfig{Enabled: true}.ResolvedSampler())
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })
		transport := stubHandsServeDaemon(t, handsServeScriptOf(round(
			serveStarted(0, "sess-xa-sampler").step(),
			serveDelivered(1, "delivered").step(),
		)))

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "plan the work",
			ExtraArgs:    []string{"--skip-tool-check"},
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		frames := readServeTransport(t, transport)
		if len(frames) != 2 || frames[0].Request == nil {
			t.Fatalf("transport = %+v, want the one start/attach handshake", frames)
		}
		assertArgs(t, frames[0].Request.Args, []string{
			"round", "--format", "json",
			"--skip-tool-check",
			"--sampler", "temperature=0.7",
			"--sampler", "min_p=0.05",
			"--sampler", "repetition_penalty=1.1",
			"--sampler", "no_repeat_ngram_size=20",
		}, "fresh hands start args")
	})

	t.Run("a non-hands CLI drops the extras", func(t *testing.T) {
		scrubBugFilingEnv(t)
		t.Setenv("DAEDALUS_AGENT", "claude")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
			ExtraArgs:    []string{"--skip-tool-check"},
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		if contains(calls[0].Args, "--skip-tool-check") {
			t.Errorf("claude argv %v carries the hands-only extras — an unknown flag would fail the round at launch", calls[0].Args)
		}
	})

	t.Run("a resumed hands round keeps its start args clean", func(t *testing.T) {
		handsServeRoundEnv(t)
		wt := shortGitRepo(t)
		t.Cleanup(func() { StopHandsServeDaemon(wt) })
		// The staleness face shells `hands export` for the recorded
		// session; a stub keeps it green and off the real store.
		newStubLog(t)
		stubBin(t, "hands", "exit 0")
		// Round one mints its session, then the daemon connection dies —
		// the recorded session the retry resumes. One daemon carries both
		// rides.
		transport := stubHandsServeDaemon(t, handsServeScriptOf(
			round(
				serveStarted(0, "sess-xa-1").step(),
				serveUsage(1).step(),
				handsServeStep{Close: true},
			),
			round(
				serveStarted(0, "sess-xa-2").step(),
				serveDelivered(1, "resumed").step(),
			),
		))

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "plan the work",
			Role:         RoleDev,
			ExtraArgs:    []string{"--skip-tool-check"},
		}); !errors.Is(err, ErrAgentKilled) {
			t.Fatalf("first round error = %v, want ErrAgentKilled", err)
		}
		if id, stale := recordedAgentSession(context.Background(), "hands", wt, RoleDev); id != "sess-xa-1" || stale {
			t.Fatalf("recorded session = %q (stale=%v), want sess-xa-1 live", id, stale)
		}

		// Round two: the retry resumes the recorded session — the extras
		// must not ride the precomposed resume argv.
		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "plan the work",
			Role:         RoleDev,
			RetryAttempt: true,
			ExtraArgs:    []string{"--skip-tool-check"},
		}); err != nil {
			t.Fatalf("retry round: %v", err)
		}

		frames := readServeTransport(t, transport)
		if len(frames) != 4 {
			t.Fatalf("transport holds %d frames, want two start/attach handshakes", len(frames))
		}
		if frames[0].Request == nil || !slices.Equal(frames[0].Request.Args, []string{"round", "--format", "json", "--skip-tool-check"}) {
			t.Errorf("killed fresh round start args = %v, want the extras behind the headless set", frames[0].Request)
		}
		if frames[2].Request == nil || !slices.Equal(frames[2].Request.Args, []string{"resume", "sess-xa-1", "--format", "json"}) {
			t.Errorf("resumed round start args = %v, want the precomposed resume argv alone (no extras)", frames[2].Request)
		}
	})
}
