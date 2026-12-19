package activities

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.temporal.io/sdk/temporal"

	"github.com/ozzono/daedalus/internal/config"
	"gopkg.in/yaml.v3"
)

// fakeAiderInstall lays out a uv-tools-shaped aider install under a fresh
// temp dir and prepends the launcher's bin dir to PATH, the way LookPath
// finds the real install on a host: <binDir>/aider (symlink) ->
// <venv>/bin/aider, whose #! line names an interpreter per layout — "tree"
// puts it in the shared uv python tree next to tools/ (this host's
// layout), "venv" copies it into the venv itself, "env" writes an
// env-style #!. It returns the bin dir LookPath hits, the tool venv root,
// and the uv python tree root.
func fakeAiderInstall(t *testing.T, layout string) (binDir, venv, pyTree string) {
	t.Helper()
	root := t.TempDir()
	binDir = filepath.Join(root, "local", "bin")
	venv = filepath.Join(root, "uv", "tools", "aider-chat")
	pyTree = filepath.Join(root, "uv", "python", "cpython-3.12.7")
	for _, dir := range []string{binDir, filepath.Join(venv, "bin"), filepath.Join(pyTree, "bin")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("fake aider install: %v", err)
		}
	}
	var shebang string
	switch layout {
	case "tree":
		shebang = "#!" + filepath.Join(pyTree, "bin", "python3")
		if err := os.WriteFile(filepath.Join(pyTree, "bin", "python3"), []byte("fake\n"), 0o755); err != nil {
			t.Fatalf("fake aider install: %v", err)
		}
	case "venv":
		shebang = "#!" + filepath.Join(venv, "bin", "python3")
		if err := os.WriteFile(filepath.Join(venv, "bin", "python3"), []byte("fake\n"), 0o755); err != nil {
			t.Fatalf("fake aider install: %v", err)
		}
	case "env":
		shebang = "#!/usr/bin/env aider"
	default:
		t.Fatalf("fake aider install: unknown layout %q", layout)
	}
	launcher := filepath.Join(venv, "bin", "aider")
	if err := os.WriteFile(launcher, []byte(shebang+"\n"), 0o755); err != nil {
		t.Fatalf("fake aider install: %v", err)
	}
	if err := os.Symlink(launcher, filepath.Join(binDir, "aider")); err != nil {
		t.Fatalf("fake aider install: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return binDir, venv, pyTree
}

// TestAiderJailMounts pins the install resolution behind the jail mounts:
// a uv-tools install yields one identical-src:dst --map pair per path the
// launcher chain touches — the bin dir carrying the symlink, the tool
// venv, and (only when the shebang's interpreter really resolves under
// it) the shared uv python tree — and every unusable layout fails with the
// offending shape named rather than launch a round whose interpreter the
// jail would be missing.
func TestAiderJailMounts(t *testing.T) {
	t.Run("uv tools tree layout", func(t *testing.T) {
		binDir, venv, pyTree := fakeAiderInstall(t, "tree")
		args, err := aiderJailMounts()
		if err != nil {
			t.Fatalf("aiderJailMounts: %v", err)
		}
		// The whole uv python tree is mounted (root/uv/python), not just
		// the versioned subtree the interpreter resolves under.
		pyRoot := filepath.Dir(pyTree)
		want := []string{
			"--map", binDir + ":" + binDir,
			"--map", venv + ":" + venv,
			"--map", pyRoot + ":" + pyRoot,
		}
		if !slices.Equal(args, want) {
			t.Errorf("aiderJailMounts() = %v, want %v", args, want)
		}
	})

	t.Run("interpreter inside the venv needs no python tree", func(t *testing.T) {
		binDir, venv, _ := fakeAiderInstall(t, "venv")
		args, err := aiderJailMounts()
		if err != nil {
			t.Fatalf("aiderJailMounts: %v", err)
		}
		want := []string{"--map", binDir + ":" + binDir, "--map", venv + ":" + venv}
		if !slices.Equal(args, want) {
			t.Errorf("aiderJailMounts() = %v, want %v", args, want)
		}
	})

	t.Run("env-style shebang rejected", func(t *testing.T) {
		fakeAiderInstall(t, "env")
		if _, err := aiderJailMounts(); err == nil || !strings.Contains(err.Error(), "env-style") {
			t.Errorf("aiderJailMounts() err = %v, want an env-style rejection", err)
		}
	})

	t.Run("non-venv launcher layout rejected", func(t *testing.T) {
		root := t.TempDir()
		binDir := filepath.Join(root, "bin")
		real := filepath.Join(root, "opt", "aider")
		for _, dir := range []string{binDir, filepath.Join(root, "opt")} {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatalf("mkdir: %v", err)
			}
		}
		if err := os.WriteFile(real, []byte("#!/usr/bin/python3\n"), 0o755); err != nil {
			t.Fatalf("write launcher: %v", err)
		}
		if err := os.Symlink(real, filepath.Join(binDir, "aider")); err != nil {
			t.Fatalf("symlink launcher: %v", err)
		}
		t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
		if _, err := aiderJailMounts(); err == nil || !strings.Contains(err.Error(), "does not match") {
			t.Errorf("aiderJailMounts() err = %v, want a layout rejection", err)
		}
	})

	t.Run("no aider on PATH", func(t *testing.T) {
		t.Setenv("PATH", t.TempDir())
		if _, err := aiderJailMounts(); err == nil || !strings.Contains(err.Error(), "resolve aider on PATH") {
			t.Errorf("aiderJailMounts() err = %v, want a PATH resolution failure", err)
		}
	})
}

// stageAiderOpenAIRound is the fixture truth shared by
// TestRunJailedAgentActivityAiderOpenAIModel and the hermeticity
// probe: the aider openai wiring round — stubs, agent/model/endpoint
// env, worktree, run — returning the recorded ai-jail call and the
// worktree for the deeper assertions.
func stageAiderOpenAIRound(t *testing.T) ([]stubCall, string) {
	t.Helper()
	fakeAiderInstall(t, "tree")
	log := newStubLog(t)
	stubBin(t, "ai-jail", "exit 0")
	t.Setenv("DAEDALUS_AGENT", "aider")
	t.Setenv("OPENAI_MODEL", "glm-selfhost")
	t.Setenv("OPENAI_BASE_URL", "https://selfhost.example/v1")
	wt := gitRepo(t)

	if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "fix the bug",
	}); err != nil {
		t.Fatalf("RunJailedAgentActivity: %v", err)
	}

	calls := readCalls(t, log)
	if len(calls) != 1 {
		t.Fatalf("ai-jail called %d times, want 1", len(calls))
	}
	return calls, wt
}

// assertAiderOpenAIEndpoint pins the endpoint wiring both tests assert:
// the round's OPENAI_BASE_URL and the OPENAI_API_BASE bridge beside it
// carry the staged endpoint value, never a rewritten one.
func assertAiderOpenAIEndpoint(t *testing.T, calls []stubCall) {
	t.Helper()
	for _, key := range []string{"OPENAI_BASE_URL", "OPENAI_API_BASE"} {
		if got := calls[0].Env[key]; got != "https://selfhost.example/v1" {
			t.Errorf("round env %s = %q, want OPENAI_BASE_URL's value", key, got)
		}
	}
}

// TestRunJailedAgentActivityAiderOpenAIModel pins the model wiring an
// openai-configured round gets on top of the base aider argv: the argv
// flags select the prefixed model and point at the staged metadata and
// settings files (the prefix is what routes aider's litellm layer to the
// custom endpoint, so neither half is redundant), the metadata file is a
// JSON object keyed by that prefixed model name (aider parses it with
// json5.loads — a YAML shape would silently fall back to litellm's tiny
// default budget), the settings file caps the wire request's max_tokens,
// and OPENAI_API_BASE rides the round env next to OPENAI_BASE_URL — the
// failover bridge for environments that never went through AgentEnv.
func TestRunJailedAgentActivityAiderOpenAIModel(t *testing.T) {
	calls, wt := stageAiderOpenAIRound(t)
	args := calls[0].Args
	mi := slices.Index(args, "--message-file")
	if mi < 0 {
		t.Fatalf("aider args %v carry no --message-file", args)
	}
	// The wiring rides directly after the staged prompt file, before the
	// fixed flag set and headless flags.
	assertArgs(t, args[mi:mi+8], []string{
		"--message-file", args[mi+1],
		"--model", "openai/glm-selfhost",
		"--model-metadata-file", ".daedalus-aider/model.metadata.json",
		"--model-settings-file", ".daedalus-aider/model.settings.yml",
	}, "aider model wiring")

	assertAiderOpenAIEndpoint(t, calls)

	metadata, err := os.ReadFile(filepath.Join(wt, ".daedalus-aider", "model.metadata.json"))
	if err != nil {
		t.Fatalf("read staged metadata: %v", err)
	}
	var parsed map[string]struct {
		MaxInputTokens  int `json:"max_input_tokens"`
		MaxOutputTokens int `json:"max_output_tokens"`
	}
	if err := json.Unmarshal(metadata, &parsed); err != nil {
		t.Fatalf("staged metadata is not a JSON object keyed by model name: %v\n%s", err, metadata)
	}
	entry, ok := parsed["openai/glm-selfhost"]
	if !ok {
		t.Fatalf("staged metadata keys = %v, want an entry for openai/glm-selfhost", keysOf(parsed))
	}
	if entry.MaxInputTokens != 65536 || entry.MaxOutputTokens != 8192 {
		t.Errorf("staged metadata budget = %d/%d, want 65536/8192", entry.MaxInputTokens, entry.MaxOutputTokens)
	}

	settings, err := os.ReadFile(filepath.Join(wt, ".daedalus-aider", "model.settings.yml"))
	if err != nil {
		t.Fatalf("read staged settings: %v", err)
	}
	if want := "- name: openai/glm-selfhost\n  extra_params:\n    max_tokens: 8192\n"; string(settings) != want {
		t.Errorf("staged settings =\n%s\nwant\n%s", settings, want)
	}
}

// TestRunJailedAgentActivityAiderContextTokensOverride pins the
// context-window channel for aider rounds: a config.ContextTokensEnv
// export (anthropic.context_tokens) replaces the staged metadata's input
// side per round, while the completion cap stays at the constant — the
// window says nothing about output size. A non-positive value is not a
// window and falls back to the constant. The fallback values with the env
// unset are pinned by TestRunJailedAgentActivityAiderOpenAIModel;
// TestMain scrubs the ambient var so both pins are host-independent.
func TestRunJailedAgentActivityAiderContextTokensOverride(t *testing.T) {
	for _, c := range []struct {
		name     string
		envValue string
		wantIn   int
	}{
		{"positive value replaces the input side", "131072", 131072},
		{"non-positive value falls back", "0", aiderMaxInputTokens},
	} {
		t.Run(c.name, func(t *testing.T) {
			fakeAiderInstall(t, "tree")
			newStubLog(t)
			stubBin(t, "ai-jail", "exit 0")
			t.Setenv("DAEDALUS_AGENT", "aider")
			t.Setenv("OPENAI_MODEL", "glm-selfhost")
			t.Setenv("OPENAI_BASE_URL", "https://selfhost.example/v1")
			t.Setenv(config.ContextTokensEnv, c.envValue)
			wt := gitRepo(t)

			if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
				WorktreePath: wt,
				Prompt:       "fix the bug",
			}); err != nil {
				t.Fatalf("RunJailedAgentActivity: %v", err)
			}

			metadata, err := os.ReadFile(filepath.Join(wt, ".daedalus-aider", "model.metadata.json"))
			if err != nil {
				t.Fatalf("read staged metadata: %v", err)
			}
			var parsed map[string]struct {
				MaxInputTokens  int `json:"max_input_tokens"`
				MaxOutputTokens int `json:"max_output_tokens"`
			}
			if err := json.Unmarshal(metadata, &parsed); err != nil {
				t.Fatalf("staged metadata is not a JSON object keyed by model name: %v\n%s", err, metadata)
			}
			entry, ok := parsed["openai/glm-selfhost"]
			if !ok {
				t.Fatalf("staged metadata keys = %v, want an entry for openai/glm-selfhost", keysOf(parsed))
			}
			if entry.MaxInputTokens != c.wantIn || entry.MaxOutputTokens != aiderMaxOutputTokens {
				t.Errorf("staged metadata budget = %d/%d, want %d/%d",
					entry.MaxInputTokens, entry.MaxOutputTokens, c.wantIn, aiderMaxOutputTokens)
			}
		})
	}
}

// artifactReport is the structured api-error report a hands round's
// retriable generation artifact carries — agentAPIError's composite, which
// apiReportError receives verbatim from runJailedRoundFolders.
const artifactReport = "class retriable: incomplete_tool_call: the tool call arrived truncated"

// TestAPIReportErrorFaces pins apiReportError's four faces plus the
// integration wrapper beside them. The artifact face is its own label —
// truthful about what killed the round, "generation artifact", never the
// exhaustion wording isAPIExhaustion's workflow-side match would claim —
// while the chain still carries the family sentinel, because the
// in-activity provider failover and the session-resume exclusion read
// ErrAPIExhausted membership: the same conversation handed to the other
// provider may not produce the artifact. The exhausted face is the
// historical wrap byte-identical, and it carries no typed face of its own
// — the family's remediation answers apiErrorKind exhausted without one.
// The pool-config face is the typed wrapper that joins no family — no
// ErrAPIExhausted membership, hence no failover and no dry-hold; the kind
// rides the typed face alone for the workflow's fast park. The unknown-kind
// face is the refusal: no membership, no typed face, the kind named — a
// kind this helper predates degrades to an ordinary bounded round failure
// instead of silently stamping the hourly face. The integration face
// (apiIntegrationError, minted by the classification sites rather than
// apiReportError) is the pool-config pattern taken further: its own
// sentinel on the chain, the captured output verbatim, never the
// exhaustion text.
func TestAPIReportErrorFaces(t *testing.T) {
	artifact := apiReportError(APIGenerationArtifact, "hands", artifactReport)
	want := "agent api generation artifact (retriable): hands round died on an api error: " + artifactReport
	if artifact.Error() != want {
		t.Errorf("artifact face = %q, want %q", artifact.Error(), want)
	}
	if strings.Contains(artifact.Error(), "api exhausted") {
		t.Errorf("artifact label %q must never say \"api exhausted\" — the exhaustion wording would hand the round to the hourly crawl", artifact.Error())
	}
	if !strings.Contains(artifact.Error(), "generation artifact") {
		t.Errorf("artifact label %q must name the artifact", artifact.Error())
	}
	if !errors.Is(artifact, ErrAPIExhausted) {
		t.Errorf("artifact face %v must carry ErrAPIExhausted — the in-activity failover and the session-resume exclusion read family membership", artifact)
	}
	var ae *APIError
	if !errors.As(artifact, &ae) || ae.Kind != APIGenerationArtifact {
		t.Errorf("artifact face %v must carry its kind (APIGenerationArtifact) on the typed face", artifact)
	}

	exhausted := apiReportError(APIExhausted, "hands", "429 usage limit reached")
	wantExhausted := ErrAPIExhausted.Error() + ": hands round died on an api error: 429 usage limit reached"
	if exhausted.Error() != wantExhausted {
		t.Errorf("exhausted face = %q, want the historical wrap %q byte-identical", exhausted.Error(), wantExhausted)
	}
	if !errors.Is(exhausted, ErrAPIExhausted) {
		t.Errorf("exhausted face %v must wrap ErrAPIExhausted", exhausted)
	}
	var typed *APIError
	if errors.As(exhausted, &typed) {
		t.Errorf("exhausted face %v carries a typed face; the family's remediation answers apiErrorKind exhausted without one", exhausted)
	}

	pool := apiReportError(APIPoolConfig, "hands", "no pool entry serves the requested model")
	if errors.Is(pool, ErrAPIExhausted) {
		t.Errorf("pool-config face %v must wrap nothing — a config error joins no family, so no failover and no dry-hold", pool)
	}
	var poolTyped *APIError
	if !errors.As(pool, &poolTyped) || poolTyped.Kind != APIPoolConfig {
		t.Errorf("pool-config face %v must carry its kind (APIPoolConfig) on the typed face — the workflow parks on it", pool)
	}
	if !strings.Contains(pool.Error(), "pool config") {
		t.Errorf("pool-config label %q must name the pool config", pool.Error())
	}

	unknown := apiReportError(APIErrorKind(99), "hands", "an unclassified api failure")
	if errors.Is(unknown, ErrAPIExhausted) {
		t.Errorf("unknown-kind face %v must carry no ErrAPIExhausted membership — a kind this helper predates degrades to an ordinary bounded round failure", unknown)
	}
	var unknownTyped *APIError
	if errors.As(unknown, &unknownTyped) {
		t.Errorf("unknown-kind face %v carries a typed face; the helper refuses kinds it has no truthful face for", unknown)
	}
	if !strings.Contains(unknown.Error(), "unknown kind 99") {
		t.Errorf("unknown-kind label %q must name the kind", unknown.Error())
	}

	// The integration face is the pool-config pattern: a typed wrapper
	// whose chain carries its own sentinel and nothing else — no
	// ErrAPIExhausted membership, hence no failover, no dry-hold, no
	// heartbeat — with the captured output carried verbatim as the
	// diagnostic, and a label that never speaks the exhaustion wording the
	// workflow's text match would act on.
	integration := apiIntegrationError("codex", "rmcp: http request failed\nTransport channel closed")
	if !errors.Is(integration, ErrAgentIntegration) {
		t.Errorf("integration face %v must carry ErrAgentIntegration on its chain", integration)
	}
	if errors.Is(integration, ErrAPIExhausted) {
		t.Errorf("integration face %v must wrap nothing else — an MCP/hook/ai-memory death joins no provider family", integration)
	}
	var integTyped *APIError
	if !errors.As(integration, &integTyped) || integTyped.Kind != APIIntegrationSetup {
		t.Errorf("integration face %v must carry its kind (APIIntegrationSetup) on the typed face — the workflow parks on it", integration)
	}
	for _, want := range []string{
		"agent local integration failed",
		"not a provider error",
		"codex round lost a local integration",
		"rmcp: http request failed",
		"Transport channel closed",
	} {
		if !strings.Contains(integration.Error(), want) {
			t.Errorf("integration label %q should contain %q", integration.Error(), want)
		}
	}
	if strings.Contains(integration.Error(), ErrAPIExhausted.Error()) {
		t.Errorf("integration label %q must never carry the exhaustion text — the exhaustion family's workflow-side match is a text match", integration.Error())
	}

	// The auth/config face is the pool-config pattern taken to the
	// credential refusal: a typed wrapper that joins no family — no
	// ErrAPIExhausted membership, hence no failover, no dry-hold, no
	// quota heartbeat — naming the category, its non-retriability, and
	// the next diagnostic action, with the provider's evidence preserved
	// and any credential shape it quoted masked (the payload is
	// provider-issued text that may echo the request's own credentials).
	// Its label never wears the exhaustion wording the workflow's text
	// match would act on, and never says credits: a credential refusal is
	// not a capacity state.
	authConfig := apiReportError(APIAuthConfig, "claude",
		"Failed to authenticate. API Error: 401 Missing Authentication header with key sk-longfixturedeadbeef42")
	if errors.Is(authConfig, ErrAPIExhausted) {
		t.Errorf("auth/config face %v must wrap nothing — a credential refusal joins no provider remediation family", authConfig)
	}
	if errors.Is(authConfig, ErrAgentIntegration) {
		t.Errorf("auth/config face %v must carry no ErrAgentIntegration — a provider credential refusal is not a local integration death", authConfig)
	}
	var authTyped *APIError
	if !errors.As(authConfig, &authTyped) || authTyped.Kind != APIAuthConfig {
		t.Errorf("auth/config face %v must carry its kind (APIAuthConfig) on the typed face — the workflow parks on it", authConfig)
	}
	for _, want := range []string{
		"agent api authentication/configuration rejected",
		"non-retriable",
		"claude round was refused by the provider",
		"fix the provider credentials/endpoint configuration",
		"no retry, failover, or quota wait answers a credential refusal",
		"Failed to authenticate. API Error: 401 Missing Authentication header",
	} {
		if !strings.Contains(authConfig.Error(), want) {
			t.Errorf("auth/config label %q should contain %q", authConfig.Error(), want)
		}
	}
	if strings.Contains(authConfig.Error(), "sk-longfixturedeadbeef42") {
		t.Errorf("auth/config label %q must never carry a credential value — the echoed key renders masked", authConfig.Error())
	}
	if !strings.Contains(authConfig.Error(), "sk-***REDACTED***") {
		t.Errorf("auth/config label %q should mask the echoed key while keeping the diagnostic", authConfig.Error())
	}
	// The behavior statement may name the quota wait only to refuse it;
	// the exhaustion wording itself must never appear.
	for _, forbidden := range []string{"exhaust", "credit balance"} {
		if strings.Contains(authConfig.Error(), forbidden) {
			t.Errorf("auth/config label %q must never speak the capacity vocabulary (%q) — the fix is the wire's configuration, not a wait", authConfig.Error(), forbidden)
		}
	}

	// The integration face redacts too: the captured output is rendered
	// into the park reason and Temporal failure, so a credential shape an
	// agent echoed beside its transport death renders masked while the
	// transport diagnostic survives.
	integrationWithSecret := apiIntegrationError("codex",
		"env dump: ANTHROPIC_API_KEY=sk-longfixturedeadbeef42\nrmcp: http request failed\nTransport channel closed")
	if strings.Contains(integrationWithSecret.Error(), "sk-longfixturedeadbeef42") {
		t.Errorf("integration label %q must never carry a credential value", integrationWithSecret.Error())
	}
	for _, want := range []string{
		"ANTHROPIC_API_KEY=***REDACTED***",
		"Transport channel closed",
	} {
		if !strings.Contains(integrationWithSecret.Error(), want) {
			t.Errorf("integration label %q should contain %q — masked value, preserved diagnostic", integrationWithSecret.Error(), want)
		}
	}
}

// TestAPIErrorKindReads pins the kind reader: a kind-bearing error answers
// through the typed face, directly or through any wrap; any other
// ErrAPIExhausted-family error — the text-marker wraps, the
// both-providers-dry hold, the loop kill — answers exhausted, because the
// family's remediation is theirs; and everything outside the family
// answers no kind at all.
func TestAPIErrorKindReads(t *testing.T) {
	artifact := apiReportError(APIGenerationArtifact, "hands", artifactReport)
	cases := []struct {
		name     string
		err      error
		wantKind APIErrorKind
		wantOK   bool
	}{
		{"typed artifact face", artifact, APIGenerationArtifact, true},
		{"typed artifact through a wrap", fmt.Errorf("review run: %w", artifact), APIGenerationArtifact, true},
		{"typed integration face", apiIntegrationError("codex", "Transport channel closed"), APIIntegrationSetup, true},
		{"typed integration through a wrap", fmt.Errorf("stage implement: %w", apiIntegrationError("codex", "Transport channel closed")), APIIntegrationSetup, true},
		{"typed auth/config face", apiReportError(APIAuthConfig, "claude", "401 Missing Authentication header"), APIAuthConfig, true},
		{"typed auth/config through a wrap", fmt.Errorf("review run: %w", apiReportError(APIAuthConfig, "claude", "401 Missing Authentication header")), APIAuthConfig, true},
		{"the bare family sentinel", ErrAPIExhausted, APIExhausted, true},
		{"family wrap without a typed face", fmt.Errorf("%w: 429 usage limit reached", ErrAPIExhausted), APIExhausted, true},
		{"the loop kill rides the family", fmt.Errorf("%w: pi round repeated the identical tool call %d times: %w", ErrAgentLoop, toolLoopThreshold, ErrAPIExhausted), APIExhausted, true},
		{"slots busy is no api failure", fmt.Errorf("%w: no slot freed within 5m0s", ErrAgentSlotsBusy), 0, false},
		{"stuck kill is no api failure", fmt.Errorf("%w: hands round died on a stuck kill: class stuck: no wire events for 14m0s", ErrAgentStuck), 0, false},
		{"signal kill is no api failure", fmt.Errorf("%w: signal: killed", ErrAgentKilled), 0, false},
		{"ordinary failure", errors.New("agent exploded"), 0, false},
		{"no error", nil, 0, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			kind, ok := apiErrorKind(c.err)
			if kind != c.wantKind || ok != c.wantOK {
				t.Errorf("apiErrorKind(%v) = (%d, %v), want (%d, %v)", c.err, kind, ok, c.wantKind, c.wantOK)
			}
		})
	}
}

// TestTypedAPIErrorRidesKindDetail pins the boundary ride: an error with a
// kind re-renders as a temporal application error whose message carries
// verbatim (every workflow-side text match and park reason reads it
// unchanged) with an empty error type (so Error() renders exactly that
// message), and whose detail data carries the kind — the one typed field
// that crosses the activity→workflow boundary as data rather than text.
// Errors with no kind pass through untouched.
func TestTypedAPIErrorRidesKindDetail(t *testing.T) {
	if err := typedAPIError(nil); err != nil {
		t.Errorf("typedAPIError(nil) = %v, want nil", err)
	}

	// A no-kind error passes through: the sentinel and the message it
	// already carries are its whole story — no application error is
	// minted for it.
	plain := fmt.Errorf("%w: no slot freed within 5m0s", ErrAgentSlotsBusy)
	passed := typedAPIError(plain)
	if !errors.Is(passed, ErrAgentSlotsBusy) {
		t.Errorf("no-kind passthrough %v no longer answers ErrAgentSlotsBusy", passed)
	}
	var passApp *temporal.ApplicationError
	if errors.As(passed, &passApp) {
		t.Errorf("no-kind passthrough %v re-rendered as an application error; only kind-bearing errors ride the typed channel", passed)
	}

	for _, c := range []struct {
		name string
		err  error
		want APIErrorKind
	}{
		{"artifact face", apiReportError(APIGenerationArtifact, "hands", artifactReport), APIGenerationArtifact},
		{"exhausted face", fmt.Errorf("%w: hands round died on an api error: 429 usage limit reached", ErrAPIExhausted), APIExhausted},
		{"integration face", apiIntegrationError("codex", "rmcp: http request failed\nTransport channel closed"), APIIntegrationSetup},
		{"auth/config face", apiReportError(APIAuthConfig, "claude", "Failed to authenticate. API Error: 401 Missing Authentication header"), APIAuthConfig},
	} {
		t.Run(c.name, func(t *testing.T) {
			kindErr := typedAPIError(c.err)
			var appErr *temporal.ApplicationError
			if !errors.As(kindErr, &appErr) {
				t.Fatalf("typedAPIError(%v) = %v, want a temporal application error", c.err, kindErr)
			}
			if appErr.Error() != c.err.Error() {
				t.Errorf("message = %q, want the source message verbatim %q", appErr.Error(), c.err.Error())
			}
			if appErr.Type() != "" {
				t.Errorf("error type = %q, want empty — Error() must render exactly the message", appErr.Type())
			}
			if !appErr.HasDetails() {
				t.Fatalf("application error %q carries no detail data; the kind is the one typed field that crosses the boundary", appErr.Error())
			}
			var got APIErrorKind
			if derr := appErr.Details(&got); derr != nil {
				t.Fatalf("Details: %v", derr)
			}
			if got != c.want {
				t.Errorf("detail kind = %d, want %d", got, c.want)
			}
		})
	}
}

// TestRedactSecrets pins the credential-shape mask: key literals (sk-,
// sk-ant-, sk-proj- bodies of 12+ characters, any casing), bearer values,
// credential-named headers/variables/assignments through the rest of their
// line (multi-token values included), and userinfo in endpoint URLs all
// render masked; a short fixture word, a prose mention of a header without
// a value, an endpoint without embedded credentials, the lines around
// a masked line, and separators spanning a newline all render untouched —
// the redaction is keyed to shapes, never free text, and never crosses a
// line boundary, so it cannot mangle an ordinary diagnostic.
func TestRedactSecrets(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"sk key literal", "bad key sk-longfixturedeadbeef42 refused", "bad key sk-***REDACTED*** refused"},
		{"sk-ant key, mixed-case body", "sk-ant-api03-AbcDefGhiJkl123", "sk-***REDACTED***"},
		{"sk-proj key", "sk-proj-totallysecrettoken99", "sk-***REDACTED***"},
		{"bearer value", "auth: Bearer tokensecretabc123", "auth: bearer ***REDACTED***"},
		{"short fixture key survives", "staged sk-test for the dry run", "staged sk-test for the dry run"},
		{"short fixture key with prefix survives", "sk-ant alone is a prefix, not a key", "sk-ant alone is a prefix, not a key"},
		{"short bearer token survives", "bearer short", "bearer short"},
		{"header without a value survives", "the authorization header was missing", "the authorization header was missing"},
		{"x-api-key header", "x-api-key: sk-longfixturedeadbeef42", "x-api-key: ***REDACTED***"},
		{"variable-name assignment", "ANTHROPIC_API_KEY=sk-longfixturedeadbeef42", "ANTHROPIC_API_KEY=***REDACTED***"},
		{"spaces around the assignment", "OPENAI_API_KEY = sk-longfixturedeadbeef42", "OPENAI_API_KEY = ***REDACTED***"},
		{"end-of-line reach keeps multi-token values", "Authorization: Basic dXNlcjpwYXNzd29yZA== and trailing prose", "Authorization: ***REDACTED***"},
		{"userinfo in endpoint url", "dial https://keylongsecret99@relay.example/v1 failed", "dial https://***REDACTED***@relay.example/v1 failed"},
		{"endpoint without userinfo survives", "connection refused against https://relay.example/v1: dial tcp", "connection refused against https://relay.example/v1: dial tcp"},
		{"mask stops at the line end", "ANTHROPIC_API_KEY=sk-longfixturedeadbeef42\nkept line", "ANTHROPIC_API_KEY=***REDACTED***\nkept line"},
		{"bearer separator cannot cross a newline", "bearer\ntokensecret99", "bearer\ntokensecret99"},
		{"header separator cannot cross a newline", "authorization\n: dXNlcjpwYXNzd29yZA==", "authorization\n: dXNlcjpwYXNzd29yZA=="},
		{"header value on the next line still masks its key shape", "x-api-key\n: sk-longfixturedeadbeef42", "x-api-key\n: sk-***REDACTED***"},
		{"empty string", "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := redactSecrets(c.in); got != c.want {
				t.Errorf("redactSecrets(%q) = %q, want %q", c.in, got, c.want)
			}
		})
	}
}

// keysOf returns a sorted key list — only for failure messages.
func keysOf[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// TestRunJailedAgentActivityAiderOutputTokensOverride pins the
// completion-cap channel for aider rounds: a config.MaxOutputTokensEnv
// export (anthropic.max_output_tokens) replaces both sides of the 8192
// constant per round — the staged metadata's max_output_tokens and the
// settings' extra_params.max_tokens — while a non-positive value is not a
// cap and falls back to the constant. The fallback pins with the env unset
// live in TestRunJailedAgentActivityAiderOpenAIModel; TestMain scrubs the
// ambient var so all pins are host-independent.
func TestRunJailedAgentActivityAiderOutputTokensOverride(t *testing.T) {
	for _, c := range []struct {
		name     string
		envValue string
		wantOut  int
	}{
		{"positive value replaces both sides", "16384", 16384},
		{"non-positive value falls back", "0", aiderMaxOutputTokens},
	} {
		t.Run(c.name, func(t *testing.T) {
			fakeAiderInstall(t, "tree")
			newStubLog(t)
			stubBin(t, "ai-jail", "exit 0")
			t.Setenv("DAEDALUS_AGENT", "aider")
			t.Setenv("OPENAI_MODEL", "glm-selfhost")
			t.Setenv("OPENAI_BASE_URL", "https://selfhost.example/v1")
			t.Setenv(config.MaxOutputTokensEnv, c.envValue)
			wt := gitRepo(t)

			if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
				WorktreePath: wt,
				Prompt:       "fix the bug",
			}); err != nil {
				t.Fatalf("RunJailedAgentActivity: %v", err)
			}

			metadata, err := os.ReadFile(filepath.Join(wt, ".daedalus-aider", "model.metadata.json"))
			if err != nil {
				t.Fatalf("read staged metadata: %v", err)
			}
			var parsed map[string]struct {
				MaxInputTokens  int `json:"max_input_tokens"`
				MaxOutputTokens int `json:"max_output_tokens"`
			}
			if err := json.Unmarshal(metadata, &parsed); err != nil {
				t.Fatalf("staged metadata is not a JSON object keyed by model name: %v\n%s", err, metadata)
			}
			entry, ok := parsed["openai/glm-selfhost"]
			if !ok {
				t.Fatalf("staged metadata keys = %v, want an entry for openai/glm-selfhost", keysOf(parsed))
			}
			if entry.MaxInputTokens != aiderMaxInputTokens || entry.MaxOutputTokens != c.wantOut {
				t.Errorf("staged metadata budget = %d/%d, want %d/%d",
					entry.MaxInputTokens, entry.MaxOutputTokens, aiderMaxInputTokens, c.wantOut)
			}

			settings, err := os.ReadFile(filepath.Join(wt, ".daedalus-aider", "model.settings.yml"))
			if err != nil {
				t.Fatalf("read staged settings: %v", err)
			}
			want := fmt.Sprintf("- name: openai/glm-selfhost\n  extra_params:\n    max_tokens: %d\n", c.wantOut)
			if string(settings) != want {
				t.Errorf("staged settings =\n%s\nwant\n%s", settings, want)
			}
		})
	}
}

// TestRunJailedAgentActivityAiderSamplers pins the sampler channel for
// aider rounds: the DAEDALUS_* exports (config.yaml's openai section) are
// staged into the settings file — top_p, presence_penalty, and
// repetition_penalty at extra_params' top level, top_k and min_p under
// extra_body — every float renders as a YAML float literal (always a
// decimal point, so pyyaml never reads it as a string), a malformed export
// is silently ignored rather than killing the round, and the whole file
// must still parse as YAML with float-typed params.
func TestRunJailedAgentActivityAiderSamplers(t *testing.T) {
	for _, c := range []struct {
		name       string
		topP       string
		wantTopP   string
		wantSubstr string
	}{
		{"set value stages a float literal", "0.95", "0.95", "    top_p: 0.95\n"},
		{"malformed value is ignored", "abc", "", "- name: openai/glm-selfhost\n"},
	} {
		t.Run(c.name, func(t *testing.T) {
			fakeAiderInstall(t, "tree")
			newStubLog(t)
			stubBin(t, "ai-jail", "exit 0")
			t.Setenv("DAEDALUS_AGENT", "aider")
			t.Setenv("OPENAI_MODEL", "glm-selfhost")
			t.Setenv("OPENAI_BASE_URL", "https://selfhost.example/v1")
			t.Setenv(config.TopPEnv, c.topP)
			t.Setenv(config.TemperatureEnv, "0.3")
			t.Setenv(config.TopKEnv, "40")
			wt := gitRepo(t)

			if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
				WorktreePath: wt,
				Prompt:       "fix the bug",
			}); err != nil {
				t.Fatalf("RunJailedAgentActivity: %v", err)
			}

			settings, err := os.ReadFile(filepath.Join(wt, ".daedalus-aider", "model.settings.yml"))
			if err != nil {
				t.Fatalf("read staged settings: %v", err)
			}
			if c.wantTopP == "" {
				if strings.Contains(string(settings), "top_p") {
					t.Errorf("staged settings staged a malformed top_p:\n%s", settings)
				}
			} else if !strings.Contains(string(settings), c.wantSubstr) {
				t.Errorf("staged settings are missing %q:\n%s", c.wantSubstr, settings)
			}
			if !strings.Contains(string(settings), "    extra_body:\n      top_k: 40.0\n") {
				t.Errorf("staged settings are missing the extra_body top_k float literal:\n%s", settings)
			}

			// The file must parse as YAML with float-typed params — the
			// staged file is aider's own settings input, and a string-typed
			// number would ride the wire request as a string.
			var parsed []struct {
				Name        string         `yaml:"name"`
				ExtraParams map[string]any `yaml:"extra_params"`
			}
			if err := yaml.Unmarshal(settings, &parsed); err != nil {
				t.Fatalf("staged settings are not valid YAML: %v\n%s", err, settings)
			}
			if len(parsed) != 1 || parsed[0].Name != "openai/glm-selfhost" {
				t.Fatalf("staged settings parse = %+v, want one openai/glm-selfhost entry", parsed)
			}
			if c.wantTopP == "" {
				if _, ok := parsed[0].ExtraParams["top_p"]; ok {
					t.Errorf("staged extra_params carried top_p for a malformed export: %v", parsed[0].ExtraParams)
				}
			} else if got, ok := parsed[0].ExtraParams["top_p"].(float64); !ok || got != 0.95 {
				t.Errorf("staged extra_params top_p = %#v, want the float 0.95", parsed[0].ExtraParams["top_p"])
			}
			if got, ok := parsed[0].ExtraParams["temperature"].(float64); !ok || got != 0.3 {
				t.Errorf("staged extra_params temperature = %#v, want the float 0.3 (temperature stages independently of top_p)", parsed[0].ExtraParams["temperature"])
			}
			body, ok := parsed[0].ExtraParams["extra_body"].(map[string]any)
			if !ok {
				t.Fatalf("staged extra_params carry no extra_body map: %v", parsed[0].ExtraParams)
			}
			if got, ok := body["top_k"].(float64); !ok || got != 40.0 {
				t.Errorf("staged extra_body top_k = %#v, want the float 40", body["top_k"])
			}
		})
	}
}

// TestRunJailedAiderStreamFlag pins the streaming toggle's argv seam: only
// a strict DAEDALUS_STREAM=on/off — what an explicit stream: true/false
// exports at worker startup — appends aider's --stream/--no-stream pair
// member after the headless flags; unset (or any other value) sends no
// flag so aider follows its own default, and no other agent ever sees one.
func TestRunJailedAiderStreamFlag(t *testing.T) {
	for _, c := range []struct {
		name   string
		stream string
		set    bool
		agent  string
		want   []string
	}{
		{"on appends --stream", "on", true, "aider", []string{"--stream"}},
		{"off appends --no-stream", "off", true, "aider", []string{"--no-stream"}},
		{"unset stays on the default", "", false, "aider", nil},
		{"garbage value ignored", "auto", true, "aider", nil},
		{"off does not leak to claude", "off", true, "claude", nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			if c.set {
				t.Setenv("DAEDALUS_STREAM", c.stream)
			}
			t.Setenv("DAEDALUS_AGENT", c.agent)
			if c.agent == "aider" {
				fakeAiderInstall(t, "tree")
			}
			log := newStubLog(t)
			stubBin(t, "ai-jail", "exit 0")
			wt := t.TempDir()
			if c.agent == "aider" {
				wt = gitRepo(t)
			}

			if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
				WorktreePath: wt,
				Prompt:       "fix the bug",
			}); err != nil {
				t.Fatalf("RunJailedAgentActivity: %v", err)
			}

			calls := readCalls(t, log)
			if len(calls) != 1 {
				t.Fatalf("ai-jail called %d times, want 1", len(calls))
			}
			args := calls[0].Args
			if c.want == nil {
				if slices.Contains(args, "--stream") || slices.Contains(args, "--no-stream") {
					t.Errorf("args %v carry a stream flag, want the agent's own default", args)
				}
				return
			}
			if !slices.Equal(args[len(args)-len(c.want):], c.want) {
				t.Errorf("stream args tail = %v, want %v appended after the headless flags", args[len(args)-len(c.want):], c.want)
			}
		})
	}

	t.Run("thinking and stream flags compose in order", func(t *testing.T) {
		t.Setenv("DAEDALUS_AGENT", "aider")
		t.Setenv("DAEDALUS_THINKING", "off")
		t.Setenv("DAEDALUS_STREAM", "off")
		fakeAiderInstall(t, "tree")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: gitRepo(t),
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		args := calls[0].Args
		tail := args[len(args)-3:]
		if !slices.Equal(tail, []string{"--thinking-tokens", "0", "--no-stream"}) {
			t.Errorf("toggle args tail = %v, want [--thinking-tokens 0 --no-stream]", tail)
		}
	})
}

// TestRunJailedThinkingOffLevers pins the per-agent translation of the one
// thinking-off signal (DAEDALUS_THINKING=off): aider's lever is argv
// (--thinking-tokens 0, appended after the headless flags) and claude's is
// the round env (MAX_THINKING_TOKENS=0, overwriting any preset), while a
// value other than the exact export leaves both agents untouched. pi's
// --thinking off and the no-leak-to-claude argv pin live in
// TestRunJailedPiThinkingFlag; TestMain scrubs the ambient var.
func TestRunJailedThinkingOffLevers(t *testing.T) {
	t.Run("aider gains --thinking-tokens 0", func(t *testing.T) {
		t.Setenv("DAEDALUS_AGENT", "aider")
		t.Setenv("DAEDALUS_THINKING", "off")
		fakeAiderInstall(t, "tree")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: gitRepo(t),
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		args := calls[0].Args
		if n := len(args); n < 2 || args[n-2] != "--thinking-tokens" || args[n-1] != "0" {
			t.Errorf("thinking-off args tail = %v, want --thinking-tokens 0 appended after the headless flags", args)
		}
	})

	t.Run("aider garbage thinking value ignored", func(t *testing.T) {
		t.Setenv("DAEDALUS_AGENT", "aider")
		t.Setenv("DAEDALUS_THINKING", "nope")
		fakeAiderInstall(t, "tree")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: gitRepo(t),
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		for _, call := range readCalls(t, log) {
			if slices.Contains(call.Args, "--thinking-tokens") {
				t.Errorf("args %v carry a thinking flag for a non-export value", call.Args)
			}
		}
	})

	for _, c := range []struct {
		name     string
		thinking string
		want     string
	}{
		{"off overwrites a preset", "off", "0"},
		{"on preserves a preset", "on", "5"},
	} {
		t.Run("claude round env MAX_THINKING_TOKENS "+c.name, func(t *testing.T) {
			t.Setenv("DAEDALUS_AGENT", "claude")
			t.Setenv("DAEDALUS_THINKING", c.thinking)
			t.Setenv("MAX_THINKING_TOKENS", "5")
			log := newStubLog(t)
			stubBin(t, "ai-jail", `echo "ENV:MAX_THINKING_TOKENS=$MAX_THINKING_TOKENS" >> "$STUB_LOG"
exit 0`)

			if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
				WorktreePath: t.TempDir(),
				Prompt:       "fix the bug",
			}); err != nil {
				t.Fatalf("RunJailedAgentActivity: %v", err)
			}

			calls := readCalls(t, log)
			if len(calls) != 1 {
				t.Fatalf("ai-jail called %d times, want 1", len(calls))
			}
			if got := calls[0].Env["MAX_THINKING_TOKENS"]; got != c.want {
				t.Errorf("round env MAX_THINKING_TOKENS = %q under thinking %s, want %q", got, c.thinking, c.want)
			}
		})
	}
}

// TestRunJailedAiderWireThinking pins the aider staging of the wire-level
// disable-thinking signal end to end: a DAEDALUS_OPENAI_THINKING=off
// export (runWorker's openai disable_thinking export, resolved per role by
// wireThinkingEnv into the round env) lands in the staged model settings as
// extra_body chat_template_kwargs {enable_thinking: false} — the Qwen3-
// template convention, under litellm's extra_body like top_k/min_p — with
// the file typed-parsed so the value rides as a real YAML bool. Only the
// strict "off" stages; the reviewer section's knob never arms a dev round
// (the never-cross pin, through the full chain); and the encoding composes
// with the sampler knobs in one extra_body.
func TestRunJailedAiderWireThinking(t *testing.T) {
	parseSettings := func(t *testing.T, wt string) map[string]any {
		t.Helper()
		settings, err := os.ReadFile(filepath.Join(wt, ".daedalus-aider", "model.settings.yml"))
		if err != nil {
			t.Fatalf("read staged settings: %v", err)
		}
		var parsed []struct {
			ExtraParams map[string]any `yaml:"extra_params"`
		}
		if err := yaml.Unmarshal(settings, &parsed); err != nil {
			t.Fatalf("staged settings are not valid YAML: %v\n%s", err, settings)
		}
		if len(parsed) != 1 {
			t.Fatalf("staged settings parse to %d entries, want 1:\n%s", len(settings), settings)
		}
		return parsed[0].ExtraParams
	}
	checkNoStaging := func(t *testing.T, extra map[string]any) {
		t.Helper()
		if body, ok := extra["extra_body"].(map[string]any); ok {
			if _, ok := body["chat_template_kwargs"]; ok {
				t.Errorf("staged extra_body carried chat_template_kwargs: %v", body)
			}
		}
	}

	t.Run("off stages the disable-thinking encoding", func(t *testing.T) {
		t.Setenv("DAEDALUS_AGENT", "aider")
		t.Setenv(config.OpenAIThinkingEnv, "off")
		fakeAiderInstall(t, "tree")
		newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")
		t.Setenv("OPENAI_MODEL", "glm-selfhost")
		t.Setenv("OPENAI_BASE_URL", "https://selfhost.example/v1")
		wt := gitRepo(t)

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		body, ok := parseSettings(t, wt)["extra_body"].(map[string]any)
		if !ok {
			t.Fatal("staged extra_params carry no extra_body map")
		}
		kwargs, ok := body["chat_template_kwargs"].(map[string]any)
		if !ok {
			t.Fatalf("staged extra_body chat_template_kwargs = %v, want the disable-thinking map", body["chat_template_kwargs"])
		}
		if v, ok := kwargs["enable_thinking"].(bool); !ok || v {
			t.Errorf("staged enable_thinking = %v, want the bool false", kwargs["enable_thinking"])
		}
	})

	for _, c := range []struct {
		name    string
		envName string
		envVal  string
	}{
		{"garbage value stages nothing", config.OpenAIThinkingEnv, "nope"},
		{"unset stages nothing", "", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			if c.envName != "" {
				t.Setenv(c.envName, c.envVal)
			}
			t.Setenv("DAEDALUS_AGENT", "aider")
			fakeAiderInstall(t, "tree")
			newStubLog(t)
			stubBin(t, "ai-jail", "exit 0")
			t.Setenv("OPENAI_MODEL", "glm-selfhost")
			t.Setenv("OPENAI_BASE_URL", "https://selfhost.example/v1")
			wt := gitRepo(t)

			if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
				WorktreePath: wt,
				Prompt:       "fix the bug",
			}); err != nil {
				t.Fatalf("RunJailedAgentActivity: %v", err)
			}

			checkNoStaging(t, parseSettings(t, wt))
		})
	}

	t.Run("composes with top_k in one extra_body", func(t *testing.T) {
		t.Setenv("DAEDALUS_AGENT", "aider")
		t.Setenv(config.OpenAIThinkingEnv, "off")
		t.Setenv(config.TopKEnv, "40")
		fakeAiderInstall(t, "tree")
		newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")
		t.Setenv("OPENAI_MODEL", "glm-selfhost")
		t.Setenv("OPENAI_BASE_URL", "https://selfhost.example/v1")
		wt := gitRepo(t)

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		body, ok := parseSettings(t, wt)["extra_body"].(map[string]any)
		if !ok {
			t.Fatal("staged extra_params carry no extra_body map")
		}
		if got, ok := body["top_k"].(float64); !ok || got != 40.0 {
			t.Errorf("staged extra_body top_k = %#v, want the float 40", body["top_k"])
		}
		kwargs, ok := body["chat_template_kwargs"].(map[string]any)
		if !ok {
			t.Fatalf("staged extra_body chat_template_kwargs = %v, want the disable-thinking map beside top_k", body["chat_template_kwargs"])
		}
		if v, ok := kwargs["enable_thinking"].(bool); !ok || v {
			t.Errorf("staged enable_thinking = %v, want the bool false", kwargs["enable_thinking"])
		}
	})
}

// TestRunJailedClaudeMaxOutputEnv pins claude's completion-cap lever: a
// MaxOutputTokensEnv export (anthropic.max_output_tokens riding the round
// env) is re-exported to the jailed claude as CLAUDE_CODE_MAX_OUTPUT_TOKENS,
// an unset export leaves any existing value untouched, and aider never
// gets the var — its route is the staged file, and only claude's builder
// branch re-exports.
func TestRunJailedClaudeMaxOutputEnv(t *testing.T) {
	for _, c := range []struct {
		name   string
		agent  string
		capSet bool
		want   string
	}{
		{"claude re-exports the cap", "claude", true, "16384"},
		{"claude without a cap keeps the ambient value", "claude", false, "ambient"},
		{"aider ignores claude's lever", "aider", true, "ambient"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("DAEDALUS_AGENT", c.agent)
			t.Setenv("CLAUDE_CODE_MAX_OUTPUT_TOKENS", "ambient")
			if c.capSet {
				t.Setenv(config.MaxOutputTokensEnv, "16384")
			}
			if c.agent == "aider" {
				fakeAiderInstall(t, "tree")
			}
			log := newStubLog(t)
			stubBin(t, "ai-jail", `echo "ENV:CLAUDE_CODE_MAX_OUTPUT_TOKENS=$CLAUDE_CODE_MAX_OUTPUT_TOKENS" >> "$STUB_LOG"
exit 0`)
			wt := t.TempDir()
			if c.agent == "aider" {
				wt = gitRepo(t)
			}

			if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
				WorktreePath: wt,
				Prompt:       "fix the bug",
			}); err != nil {
				t.Fatalf("RunJailedAgentActivity: %v", err)
			}

			calls := readCalls(t, log)
			if len(calls) != 1 {
				t.Fatalf("ai-jail called %d times, want 1", len(calls))
			}
			if got := calls[0].Env["CLAUDE_CODE_MAX_OUTPUT_TOKENS"]; got != c.want {
				t.Errorf("round env CLAUDE_CODE_MAX_OUTPUT_TOKENS = %q for %s, want %q", got, c.agent, c.want)
			}
		})
	}
}

// TestRunJailedBugMirrorMount pins the bug-mirror mount seam in
// runJailedRound: with both mirror envs exported, the round argv gains
// --rw-map <mirror>:<worktree>/<bug dir> before the "--" terminator, and
// both host-side dirs (mirror and mountpoint) are created before spawn —
// an empty mountpoint is invisible to git, and an unusable dir fails the
// round here, because a round that ran unmounted would write bug files
// into the real worktree and stage them onto the branch. Either env empty
// means off: the argv stays free of --rw-map and nothing is created. A
// colon in the composed DEST fails the round before spawn for the same
// SOURCE:DEST ambiguity (the worktree root is not load-validated, so the
// composed path is what gets checked).
func TestRunJailedBugMirrorMount(t *testing.T) {
	runRound := func(t *testing.T, wt string) ([]stubCall, error) {
		t.Helper()
		log := newStubLog(t)
		// Pre-create the log so a round that fails before spawn — never
		// invoking ai-jail, hence never appending — parses as zero calls.
		if err := os.WriteFile(log, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		stubBin(t, "ai-jail", "exit 0")
		_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "fix the bug",
		})
		return readCalls(t, log), err
	}

	t.Run("configured mirror appends --rw-map and pre-creates dirs", func(t *testing.T) {
		t.Setenv("DAEDALUS_AGENT", "claude")
		wt := t.TempDir()
		mirror := filepath.Join(t.TempDir(), "mirror")
		t.Setenv(config.BugDirEnv, "backlog/bugs")
		t.Setenv(config.BugMirrorEnv, mirror)

		calls, err := runRound(t, wt)
		if err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		args := calls[0].Args
		i := slices.Index(args, "--rw-map")
		if i == -1 || i+1 >= len(args) {
			t.Fatalf("args %v carry no --rw-map <mirror>:<dir> pair", args)
		}
		want := mirror + ":" + filepath.Join(wt, "backlog/bugs")
		if args[i+1] != want {
			t.Errorf("--rw-map spec = %q, want %q", args[i+1], want)
		}
		if term := slices.Index(args, "--"); term == -1 || term < i {
			t.Errorf("--rw-map at %d is not before the -- terminator in %v", i, args)
		}
		for _, dir := range []string{mirror, filepath.Join(wt, "backlog/bugs")} {
			info, err := os.Stat(dir)
			if err != nil || !info.IsDir() {
				t.Errorf("mount dir %s not created before spawn: %v", dir, err)
			}
		}
	})

	for _, c := range []struct{ name, bugDir, mirrorEnv string }{
		{"both envs empty", "", ""},
		{"dir without mirror", "backlog/bugs", ""},
		{"mirror without dir", "", "/host/bugs"},
	} {
		t.Run("off leaves argv unmounted: "+c.name, func(t *testing.T) {
			t.Setenv("DAEDALUS_AGENT", "claude")
			wt := t.TempDir()
			t.Setenv(config.BugDirEnv, c.bugDir)
			t.Setenv(config.BugMirrorEnv, c.mirrorEnv)

			calls, err := runRound(t, wt)
			if err != nil {
				t.Fatalf("RunJailedAgentActivity: %v", err)
			}
			for _, call := range calls {
				if slices.Contains(call.Args, "--rw-map") {
					t.Errorf("args %v carry --rw-map with the mirror off (%s)", call.Args, c.name)
				}
			}
			if _, err := os.Stat(filepath.Join(wt, "backlog/bugs")); !os.IsNotExist(err) {
				t.Errorf("bug mountpoint created under the worktree while off: %v", err)
			}
		})
	}

	t.Run("colon in the composed mountpoint fails before spawn", func(t *testing.T) {
		t.Setenv("DAEDALUS_AGENT", "claude")
		wt := t.TempDir()
		t.Setenv(config.BugDirEnv, "back:log/bugs")
		t.Setenv(config.BugMirrorEnv, filepath.Join(t.TempDir(), "mirror"))

		calls, err := runRound(t, wt)
		if err == nil || !strings.Contains(err.Error(), "--rw-map") || !strings.Contains(err.Error(), ":") {
			t.Fatalf("RunJailedAgentActivity error = %v, want a mount-spec colon rejection", err)
		}
		if len(calls) != 0 {
			t.Errorf("ai-jail called %d times, want the round to fail before spawn", len(calls))
		}
		if _, serr := os.Stat(filepath.Join(wt, "back:log")); !os.IsNotExist(serr) {
			t.Errorf("colon mountpoint created in the real worktree: %v", serr)
		}
	})

	t.Run("unusable mirror dir fails the round", func(t *testing.T) {
		t.Setenv("DAEDALUS_AGENT", "claude")
		wt := t.TempDir()
		blocker := filepath.Join(t.TempDir(), "notdir")
		if err := os.WriteFile(blocker, []byte("file\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Setenv(config.BugDirEnv, "backlog/bugs")
		t.Setenv(config.BugMirrorEnv, filepath.Join(blocker, "mirror"))

		calls, err := runRound(t, wt)
		if err == nil || !strings.Contains(err.Error(), "prepare bug mirror dir") {
			t.Fatalf("RunJailedAgentActivity error = %v, want a mirror-dir preparation failure", err)
		}
		if len(calls) != 0 {
			t.Errorf("ai-jail called %d times, want the round to fail before spawn", len(calls))
		}
	})

	t.Run("unusable mountpoint fails the round", func(t *testing.T) {
		t.Setenv("DAEDALUS_AGENT", "claude")
		wt := t.TempDir()
		if err := os.WriteFile(filepath.Join(wt, "bugs"), []byte("file\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Setenv(config.BugDirEnv, "bugs")
		t.Setenv(config.BugMirrorEnv, filepath.Join(t.TempDir(), "mirror"))

		calls, err := runRound(t, wt)
		if err == nil || !strings.Contains(err.Error(), "prepare bug dir mountpoint") {
			t.Fatalf("RunJailedAgentActivity error = %v, want a mountpoint preparation failure", err)
		}
		if len(calls) != 0 {
			t.Errorf("ai-jail called %d times, want the round to fail before spawn", len(calls))
		}
	})
}

// TestFolderMounts pins the worker-side grant resolution behind the folder
// mounts: no grants mounts nothing; each grant resolves to an absolute
// path (a relative one against the process working directory) appearing at
// <worktree>/.daedalus-folders/<basename>; identical duplicates collapse;
// and every unusable grant fails with the offending shape named — a
// missing path, a plain file, the filesystem root, a colon (the path
// composes into ai-jail's --rw-map <source>:<dest> spec), and two grants
// sharing a basename, the second shadowing the first inside the sandbox.
func TestFolderMounts(t *testing.T) {
	host := t.TempDir()
	shared := filepath.Join(host, "shared")
	if err := os.MkdirAll(shared, 0o755); err != nil {
		t.Fatal(err)
	}
	wt := t.TempDir()

	t.Run("no grants mounts nothing", func(t *testing.T) {
		mounts, err := FolderMounts(wt, nil)
		if err != nil || mounts != nil {
			t.Errorf("FolderMounts(wt, nil) = %v, %v, want nil/nil", mounts, err)
		}
	})

	t.Run("grant resolves to its basename under the mount root", func(t *testing.T) {
		// A relative grant resolves against the process working directory —
		// the same dir Stat sees, so the grant exists from both spellings.
		cwd, err := os.Getwd()
		if err != nil {
			t.Fatal(err)
		}
		relShared, err := filepath.Rel(cwd, shared)
		if err != nil {
			t.Fatal(err)
		}
		mounts, err := FolderMounts(wt, []string{shared, relShared})
		if err != nil {
			t.Fatalf("FolderMounts: %v", err)
		}
		// The two spellings resolve to the same grant and collapse to one
		// mount.
		want := []FolderMount{{Source: shared, Dest: filepath.Join(wt, foldersMountRoot, "shared")}}
		if !slices.Equal(mounts, want) {
			t.Errorf("FolderMounts = %v, want %v", mounts, want)
		}
	})

	for _, c := range []struct{ name, wantSubstr string }{
		{"missing grant", "no such file or directory"},
		{"filesystem root", "filesystem root"},
		{"colon in grant", "--rw-map"},
	} {
		t.Run(c.name+" fails", func(t *testing.T) {
			bad := filepath.Join(host, "gone")
			switch c.name {
			case "filesystem root":
				bad = "/"
			case "colon in grant":
				bad = filepath.Join(host, "co:lon")
				if err := os.MkdirAll(bad, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			mounts, err := FolderMounts(wt, []string{bad})
			if err == nil || !strings.Contains(err.Error(), c.wantSubstr) {
				t.Errorf("FolderMounts(%q) = %v, %v, want it to name %q", bad, mounts, err, c.wantSubstr)
			}
		})
	}

	t.Run("plain file rejected", func(t *testing.T) {
		file := filepath.Join(host, "brief.md")
		if err := os.WriteFile(file, []byte("x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := FolderMounts(wt, []string{file}); err == nil || !strings.Contains(err.Error(), "is not a directory") {
			t.Errorf("FolderMounts(file) err = %v, want a not-a-directory rejection", err)
		}
	})

	t.Run("shared basename rejected", func(t *testing.T) {
		second := filepath.Join(t.TempDir(), "shared")
		if err := os.MkdirAll(second, 0o755); err != nil {
			t.Fatal(err)
		}
		_, err := FolderMounts(wt, []string{shared, second})
		if err == nil || !strings.Contains(err.Error(), "share the basename") {
			t.Errorf("FolderMounts(two basenames) err = %v, want a basename-collision rejection", err)
		}
	})
}

// TestRunJailedAgentActivityFolderGrants pins the folder-grant round seam
// in runJailedRound: with grants, the argv gains one --rw-map
// <source>:<dest> pair per grant before the "--" terminator and each
// mountpoint is created host-side before spawn (an empty dir is invisible
// to git), while a fresh conversation's prompt is told where the mounts
// landed. A resumed round still mounts but skips the note (it already
// lives in that conversation), a rotted grant fails the round before
// spawn, and the broken-resume fresh retry — which drops the resume flag —
// relays the note its resumed first launch skipped.
func TestRunJailedAgentActivityFolderGrants(t *testing.T) {
	grant := func(t *testing.T) string {
		t.Helper()
		dir := filepath.Join(t.TempDir(), "shared")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	t.Run("grants mount and a fresh prompt is told", func(t *testing.T) {
		scrubBugFilingEnv(t)
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")
		first, second := grant(t), grant(t)
		second = filepath.Join(filepath.Dir(second), "notes")
		if err := os.MkdirAll(second, 0o755); err != nil {
			t.Fatal(err)
		}
		wt := t.TempDir()

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "fix the bug",
			Folders:      []string{first, second},
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		args := calls[0].Args
		for _, src := range []string{first, second} {
			want := src + ":" + filepath.Join(wt, foldersMountRoot, filepath.Base(src))
			i := slices.Index(args, want)
			if i == -1 {
				t.Fatalf("args %v carry no --rw-map spec %q", args, want)
			}
			if args[i-1] != "--rw-map" {
				t.Errorf("spec %q at %d is not a --rw-map value in %v", want, i, args)
			}
			if term := slices.Index(args, "--"); term == -1 || term < i {
				t.Errorf("--rw-map spec at %d is not before the -- terminator in %v", i, args)
			}
			info, err := os.Stat(filepath.Join(wt, foldersMountRoot, filepath.Base(src)))
			if err != nil || !info.IsDir() {
				t.Errorf("mountpoint for %s not created before spawn: %v", src, err)
			}
			// The prompt names the addressable mount path and the host
			// folder behind it — the agent cannot see host paths.
			if !strings.Contains(calls[0].Stdin, filepath.Join(foldersMountRoot, filepath.Base(src))) ||
				!strings.Contains(calls[0].Stdin, src) {
				t.Errorf("prompt %q says nothing about the mount of %s", calls[0].Stdin, src)
			}
		}
		if !strings.HasPrefix(calls[0].Stdin, "fix the bug") {
			t.Errorf("prompt %q does not start with the round's own prompt", calls[0].Stdin)
		}
		// The note fences the grant's role: the mounts are for the
		// brief-mandated bookkeeping alone — work delivered through them
		// never reaches the branch.
		for _, want := range []string{
			"These mounts exist only for the brief-mandated bookkeeping",
			"anything else placed through these mounts never reaches the branch",
		} {
			if !strings.Contains(calls[0].Stdin, want) {
				t.Errorf("prompt %q does not fence the mounts' role (%q)", calls[0].Stdin, want)
			}
		}
	})

	t.Run("no grants mounts nothing", func(t *testing.T) {
		scrubBugFilingEnv(t)
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")
		wt := t.TempDir()

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		for _, call := range readCalls(t, log) {
			if slices.Contains(call.Args, "--rw-map") {
				t.Errorf("args %v carry --rw-map without grants", call.Args)
			}
			if call.Stdin != "fix the bug" {
				t.Errorf("stdin = %q, want the bare prompt", call.Stdin)
			}
		}
		if _, err := os.Stat(filepath.Join(wt, foldersMountRoot)); !os.IsNotExist(err) {
			t.Errorf("mount root created in the worktree without grants: %v", err)
		}
	})

	t.Run("a resumed round mounts but skips the note", func(t *testing.T) {
		scrubBugFilingEnv(t)
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")
		src := grant(t)
		wt := t.TempDir()

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "fix the bug",
			SessionID:    "sess-7",
			Folders:      []string{src},
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		calls := readCalls(t, log)
		if len(calls) != 1 || !slices.Contains(calls[0].Args, "--rw-map") {
			t.Fatalf("resumed args %v carry no folder mount (%d calls)", calls[0].Args, len(calls))
		}
		if calls[0].Stdin != "fix the bug" {
			t.Errorf("resumed prompt = %q, want the bare prompt — the note already lives in the conversation", calls[0].Stdin)
		}
	})

	t.Run("rotted grant fails before spawn", func(t *testing.T) {
		scrubBugFilingEnv(t)
		log := newStubLog(t)
		// Pre-create the log so a round that fails before spawn — never
		// invoking ai-jail, hence never appending — parses as zero calls.
		if err := os.WriteFile(log, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		stubBin(t, "ai-jail", "exit 0")
		wt := t.TempDir()

		_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "fix the bug",
			Folders:      []string{filepath.Join(t.TempDir(), "gone")},
		})
		if err == nil {
			t.Fatal("RunJailedAgentActivity on a rotted grant should fail")
		}
		if calls := readCalls(t, log); len(calls) != 0 {
			t.Errorf("ai-jail called %d times, want the round to fail before spawn", len(calls))
		}
		if _, serr := os.Stat(filepath.Join(wt, foldersMountRoot)); !os.IsNotExist(serr) {
			t.Errorf("mount root created in the real worktree for a failed round: %v", serr)
		}
	})

	t.Run("broken resume's fresh retry relays the note", func(t *testing.T) {
		scrubBugFilingEnv(t)
		fakeHome(t)
		src := grant(t)
		wt := t.TempDir()
		log := newStubLog(t)
		stubBin(t, "ai-jail", `for a in "$@"; do
  if [ "$a" = "sess-dead" ]; then
    echo 'claude: no conversation found with session ID sess-dead' >&2
    exit 1
  fi
done
exit 0`)
		// Live-looking record: the pre-flight passes, claude rejects the
		// resume.
		recordSession(context.Background(), wt, RoleDev, "sess-dead")
		plantTranscript(t, wt, "sess-dead")

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "fix the bug",
			Role:         RoleDev,
			Folders:      []string{src},
			RetryAttempt: true,
		}); err != nil {
			t.Fatalf("broken resume must get one fresh start, got %v", err)
		}

		calls := readCalls(t, log)
		if len(calls) != 2 {
			t.Fatalf("ai-jail called %d times, want 2 (failed resume, fresh retry)", len(calls))
		}
		if calls[0].Stdin != "fix the bug" {
			t.Errorf("resumed attempt prompt = %q, want the bare prompt", calls[0].Stdin)
		}
		if !strings.Contains(calls[1].Stdin, filepath.Join(foldersMountRoot, filepath.Base(src))) {
			t.Errorf("fresh retry prompt %q carries no mounts note", calls[1].Stdin)
		}
		for i, call := range calls {
			if !slices.Contains(call.Args, "--rw-map") {
				t.Errorf("attempt %d args %v carry no folder mount", i, call.Args)
			}
		}
	})
}

// opencodeTestEnv points XDG_DATA_HOME at a fresh temp dir and returns the
// jail args the opencode bridge composes from it: the read-write state-dir
// mount (session database and auth) plus the var pass-through that keeps
// the child's own resolution on the mounted root. Exact-argv pins call it
// so a host's real data home can never leak into the expectation.
func opencodeTestEnv(t *testing.T) []string {
	t.Helper()
	dataHome := t.TempDir()
	t.Setenv("XDG_DATA_HOME", dataHome)
	dir := filepath.Join(dataHome, "opencode")
	// Only the mount segment: the XDG_DATA_HOME rider rides the generic
	// env-rider loop (roundEnvRiders covers it), not the mount.
	return []string{"--rw-map", dir + ":" + dir}
}

// codexTestEnv points CODEX_HOME at a fresh temp dir and returns the jail
// args the codex bridge composes from it — same shape as opencodeTestEnv;
// the CODEX_HOME rider likewise rides the generic env-rider loop.
func codexTestEnv(t *testing.T) []string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("CODEX_HOME", home)
	return []string{"--rw-map", home + ":" + home}
}

// TestCodexJailMounts pins the state-dir resolution behind the codex jail
// mount: CODEX_HOME wins when the operator set it, ~/.codex otherwise, the
// dir is created before spawn (a fresh host has none yet — the mount cannot
// fail on it), the mount is read-write at the host path, and a colon in the
// dir is rejected before it can compose into the --rw-map spec.
func TestCodexJailMounts(t *testing.T) {
	t.Run("CODEX_HOME honored and created", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "operator-codex-home")
		t.Setenv("CODEX_HOME", dir)
		args, err := codexJailMounts()
		if err != nil {
			t.Fatalf("codexJailMounts: %v", err)
		}
		want := []string{"--rw-map", dir + ":" + dir}
		if !slices.Equal(args, want) {
			t.Errorf("codexJailMounts() = %v, want %v", args, want)
		}
		if info, err := os.Stat(dir); err != nil || !info.IsDir() {
			t.Errorf("codex state dir stat err = %v, want the dir created before spawn", err)
		}
	})

	t.Run("default is ~/.codex under the home", func(t *testing.T) {
		t.Setenv("CODEX_HOME", "")
		home := fakeHome(t)
		args, err := codexJailMounts()
		if err != nil {
			t.Fatalf("codexJailMounts: %v", err)
		}
		dir := filepath.Join(home, ".codex")
		want := []string{"--rw-map", dir + ":" + dir}
		if !slices.Equal(args, want) {
			t.Errorf("codexJailMounts() = %v, want %v", args, want)
		}
		if _, err := os.Stat(dir); err != nil {
			t.Errorf("default codex state dir stat err = %v, want it created", err)
		}
	})

	t.Run("colon in the dir rejected", func(t *testing.T) {
		t.Setenv("CODEX_HOME", filepath.Join(t.TempDir(), "weird:dir"))
		if _, err := codexJailMounts(); err == nil || !strings.Contains(err.Error(), "must not contain") {
			t.Errorf("codexJailMounts() err = %v, want the colon-guard rejection", err)
		}
	})

	t.Run("unresolvable home fails", func(t *testing.T) {
		t.Setenv("CODEX_HOME", "")
		t.Setenv("HOME", "")
		if _, err := codexJailMounts(); err == nil || !strings.Contains(err.Error(), "resolve codex state dir") {
			t.Errorf("codexJailMounts() err = %v, want a resolution failure", err)
		}
	})
}

// TestOpencodeJailMounts pins the state-dir resolution behind the opencode
// jail mount: XDG_DATA_HOME wins when the operator set it, the home's
// .local/share otherwise, the <data home>/opencode dir is created before
// spawn, and a colon is rejected before composing the --rw-map spec.
func TestOpencodeJailMounts(t *testing.T) {
	t.Run("XDG_DATA_HOME honored and created", func(t *testing.T) {
		dataHome := t.TempDir()
		t.Setenv("XDG_DATA_HOME", dataHome)
		args, err := opencodeJailMounts()
		if err != nil {
			t.Fatalf("opencodeJailMounts: %v", err)
		}
		dir := filepath.Join(dataHome, "opencode")
		want := []string{"--rw-map", dir + ":" + dir}
		if !slices.Equal(args, want) {
			t.Errorf("opencodeJailMounts() = %v, want %v", args, want)
		}
		if info, err := os.Stat(dir); err != nil || !info.IsDir() {
			t.Errorf("opencode state dir stat err = %v, want the dir created before spawn", err)
		}
	})

	t.Run("default is the home's .local/share", func(t *testing.T) {
		t.Setenv("XDG_DATA_HOME", "")
		home := fakeHome(t)
		args, err := opencodeJailMounts()
		if err != nil {
			t.Fatalf("opencodeJailMounts: %v", err)
		}
		dir := filepath.Join(home, ".local", "share", "opencode")
		want := []string{"--rw-map", dir + ":" + dir}
		if !slices.Equal(args, want) {
			t.Errorf("opencodeJailMounts() = %v, want %v", args, want)
		}
		if _, err := os.Stat(dir); err != nil {
			t.Errorf("default opencode state dir stat err = %v, want it created", err)
		}
	})

	t.Run("colon in the dir rejected", func(t *testing.T) {
		t.Setenv("XDG_DATA_HOME", filepath.Join(t.TempDir(), "weird:root"))
		if _, err := opencodeJailMounts(); err == nil || !strings.Contains(err.Error(), "must not contain") {
			t.Errorf("opencodeJailMounts() err = %v, want the colon-guard rejection", err)
		}
	})

	t.Run("unresolvable home fails", func(t *testing.T) {
		t.Setenv("XDG_DATA_HOME", "")
		t.Setenv("HOME", "")
		if _, err := opencodeJailMounts(); err == nil || !strings.Contains(err.Error(), "resolve opencode state dir") {
			t.Errorf("opencodeJailMounts() err = %v, want a resolution failure", err)
		}
	})
}

// TestPiJailMounts pins the state-tree resolution behind the pi jail
// mount: the mount list carries two read-write maps at their exact host
// paths — ~/.pi first (pi resolves its whole state tree from there and
// carries no override env; the dir is stat'd but never created, since it
// is pi's own install tree, so a missing one is an uninstalled pi, not
// state daedalus could seed), then the managed pi-node runtime root (pi's
// launcher chain ends in a #!/usr/bin/env node script, resolved
// aider-style: LookPath in the worker env, EvalSymlinks, then walk up to
// the first ancestor holding a `current` symlink — only that managed
// layout is supported, anything else fails with the offending path named).
// Every failure chains ErrAgentIntegration: a broken local integration,
// never provider exhaustion.
func TestPiJailMounts(t *testing.T) {
	t.Run("maps ~/.pi and the managed node runtime root", func(t *testing.T) {
		home := piTestHome(t)
		root := stubPiNode(t)
		args, err := piJailMounts()
		if err != nil {
			t.Fatalf("piJailMounts: %v", err)
		}
		dir := filepath.Join(home, ".pi")
		want := []string{"--rw-map", dir + ":" + dir, "--rw-map", root + ":" + root}
		if !slices.Equal(args, want) {
			t.Errorf("piJailMounts() = %v, want %v", args, want)
		}
	})

	t.Run("node missing from PATH fails with ErrAgentIntegration", func(t *testing.T) {
		piTestHome(t)
		t.Setenv("PATH", t.TempDir())
		_, err := piJailMounts()
		if err == nil || !strings.Contains(err.Error(), "resolve node runtime for pi") {
			t.Fatalf("piJailMounts() err = %v, want a node resolution failure", err)
		}
		if !errors.Is(err, ErrAgentIntegration) {
			t.Errorf("piJailMounts() err = %v, want ErrAgentIntegration on the chain", err)
		}
	})

	t.Run("node outside a managed pi-node root fails with the path named", func(t *testing.T) {
		piTestHome(t)
		bin := t.TempDir()
		node := filepath.Join(bin, "node")
		if err := os.WriteFile(node, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
			t.Fatalf("seed stub node: %v", err)
		}
		t.Setenv("PATH", bin)
		_, err := piJailMounts()
		real, evalErr := filepath.EvalSymlinks(node)
		if evalErr != nil {
			t.Fatalf("EvalSymlinks(%s): %v", node, evalErr)
		}
		if err == nil || !strings.Contains(err.Error(), "no managed pi-node root") || !strings.Contains(err.Error(), real) {
			t.Fatalf("piJailMounts() err = %v, want the unsupported layout named by the real binary path %s", err, real)
		}
		if !errors.Is(err, ErrAgentIntegration) {
			t.Errorf("piJailMounts() err = %v, want ErrAgentIntegration on the chain", err)
		}
	})

	t.Run("colon in the node runtime root rejected", func(t *testing.T) {
		piTestHome(t)
		// PATH itself splits at colons, so the coloned root must stay out
		// of the PATH entry — the only route to the guard is a clean PATH
		// whose symlink hop lands node inside a coloned root that holds a
		// `current` symlink of its own.
		root := filepath.Join(t.TempDir(), "weird:root")
		bin := filepath.Join(root, "v1", "bin")
		if err := os.MkdirAll(bin, 0o755); err != nil {
			t.Fatalf("seed pi-node bin dir: %v", err)
		}
		if err := os.WriteFile(filepath.Join(bin, "node"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
			t.Fatalf("seed stub node: %v", err)
		}
		if err := os.Symlink("v1", filepath.Join(root, "current")); err != nil {
			t.Fatalf("seed pi-node current symlink: %v", err)
		}
		entry := t.TempDir()
		if err := os.Symlink(filepath.Join(root, "v1"), filepath.Join(entry, "current")); err != nil {
			t.Fatalf("seed PATH symlink hop: %v", err)
		}
		t.Setenv("PATH", filepath.Join(entry, "current", "bin"))
		_, err := piJailMounts()
		if err == nil || !strings.Contains(err.Error(), "must not contain") || !strings.Contains(err.Error(), root) {
			t.Errorf("piJailMounts() err = %v, want the colon-guard rejection naming %s", err, root)
		}
		if !errors.Is(err, ErrAgentIntegration) {
			t.Errorf("piJailMounts() err = %v, want ErrAgentIntegration on the chain", err)
		}
	})

	t.Run("missing dir fails with the path named, creating nothing", func(t *testing.T) {
		home := fakeHome(t)
		dir := filepath.Join(home, ".pi")
		_, err := piJailMounts()
		if err == nil || !strings.Contains(err.Error(), "unavailable") || !strings.Contains(err.Error(), dir) {
			t.Fatalf("piJailMounts() err = %v, want the missing %s named", err, dir)
		}
		if !errors.Is(err, ErrAgentIntegration) {
			t.Errorf("piJailMounts() err = %v, want ErrAgentIntegration on the chain", err)
		}
		if _, statErr := os.Stat(dir); !os.IsNotExist(statErr) {
			t.Errorf("pi state dir stat err = %v, want the resolution to create nothing", statErr)
		}
	})

	t.Run("colon in the dir rejected", func(t *testing.T) {
		t.Setenv("HOME", filepath.Join(t.TempDir(), "weird:home"))
		_, err := piJailMounts()
		if err == nil || !strings.Contains(err.Error(), "must not contain") {
			t.Errorf("piJailMounts() err = %v, want the colon-guard rejection", err)
		}
		if !errors.Is(err, ErrAgentIntegration) {
			t.Errorf("piJailMounts() err = %v, want ErrAgentIntegration on the chain", err)
		}
	})

	t.Run("unresolvable home fails", func(t *testing.T) {
		t.Setenv("HOME", "")
		_, err := piJailMounts()
		if err == nil || !strings.Contains(err.Error(), "resolve pi state dir") {
			t.Errorf("piJailMounts() err = %v, want a resolution failure", err)
		}
		if !errors.Is(err, ErrAgentIntegration) {
			t.Errorf("piJailMounts() err = %v, want ErrAgentIntegration on the chain", err)
		}
	})
}

// TestRunJailedPiRoundMountsStateDir pins the jail argv seam the ai-jail
// 3.x default forced: a pi round maps its host ~/.pi tree read-write before
// the -- terminator (the preset bridge that used to do it is off by
// default) with the managed node runtime root riding as the second map
// (resolved against a stub layout, never the ambient PATH), a claude round
// — whose preset still bridges — carries no --rw-map at all, and a pi
// round on a host without ~/.pi fails before launch on the integration
// face instead of starting a round whose launcher dies at execve inside
// the jail.
func TestRunJailedPiRoundMountsStateDir(t *testing.T) {
	runRound := func(t *testing.T, agent string) ([]stubCall, error) {
		t.Helper()
		log := newStubLog(t)
		// Pre-create the log so a round that fails before spawn — never
		// invoking ai-jail, hence never appending — parses as zero calls.
		if err := os.WriteFile(log, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		stubBin(t, "ai-jail", "exit 0")
		t.Setenv("DAEDALUS_AGENT", agent)
		_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		})
		return readCalls(t, log), err
	}

	t.Run("pi round maps ~/.pi read-write before the terminator", func(t *testing.T) {
		scrubBugFilingEnv(t)
		home := piTestHome(t)
		stubPiNode(t)
		calls, err := runRound(t, "pi")
		if err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		args := calls[0].Args
		i := slices.Index(args, "--rw-map")
		if i == -1 || i+1 >= len(args) {
			t.Fatalf("args %v carry no --rw-map for pi's state dir", args)
		}
		dir := filepath.Join(home, ".pi")
		want := dir + ":" + dir
		if args[i+1] != want {
			t.Errorf("--rw-map spec = %q, want %q (read-write at the host path pi resolves it from)", args[i+1], want)
		}
		if term := slices.Index(args, "--"); term == -1 || term < i {
			t.Errorf("--rw-map at %d is not before the -- terminator in %v", i, args)
		}
	})

	t.Run("claude round stays unmounted", func(t *testing.T) {
		scrubBugFilingEnv(t)
		piTestHome(t)
		calls, err := runRound(t, "claude")
		if err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		if slices.Contains(calls[0].Args, "--rw-map") {
			t.Errorf("claude args %v carry a --rw-map, want the agent-state preset bridging alone", calls[0].Args)
		}
	})

	t.Run("missing ~/.pi fails the round before launch on the integration face", func(t *testing.T) {
		scrubBugFilingEnv(t)
		fakeHome(t)
		calls, err := runRound(t, "pi")
		if err == nil || !errors.Is(err, ErrAgentIntegration) {
			t.Fatalf("RunJailedAgentActivity err = %v, want the integration face", err)
		}
		if len(calls) != 0 {
			t.Errorf("ai-jail called %d times, want the round failed before launch (%v)", len(calls), calls)
		}
	})
}

// TestAgentResumeFlag pins the resume-capability table: claude, pi,
// opencode, codex, and hands take an id-addressable resume (codex and
// hands via a subcommand, so their flag is empty — agentResumeArgs
// composes that shape), while aider has none and its rounds
// ignore a set SessionID.
func TestAgentResumeFlag(t *testing.T) {
	for _, c := range []struct {
		agent string
		flag  string
		ok    bool
	}{
		{"claude", "--resume", true},
		{"pi", "--session", true},
		{"opencode", "-s", true},
		{"codex", "", true},
		{"hands", "", true},
		{"aider", "", false},
	} {
		flag, ok := agentResumeFlag(c.agent)
		if flag != c.flag || ok != c.ok {
			t.Errorf("agentResumeFlag(%s) = %q, %v; want %q, %v", c.agent, flag, ok, c.flag, c.ok)
		}
	}
}

// TestJailedAgentCLIRemovedAgentRejectsLoudly pins the amp removal's
// in-flight face: a recorded Agent="amp" resolves to an error naming the
// removal and the -cli restart path — never a silent fallback that would
// run the round on a different CLI and drop its recorded session.
func TestJailedAgentCLIRemovedAgentRejectsLoudly(t *testing.T) {
	selected, _, _, err := jailedAgentCLI("amp")
	if err == nil {
		t.Fatalf("jailedAgentCLI(amp) = %q, nil error; want the loud removal rejection", selected)
	}
	if !strings.Contains(err.Error(), "removed") || !strings.Contains(err.Error(), "-cli") {
		t.Errorf("jailedAgentCLI(amp) error = %q, want the removal notice naming the -cli restart path", err)
	}
}

// TestAgentResumeArgs pins the per-CLI resume compose: claude and pi take
// the generic [flag, id] prefix ahead of their fixed args, while opencode,
// codex, and hands resume only after their subcommand, so the whole
// post-`--` argv is composed — subcommand, resume tokens, and the fixed
// headless set embedded.
func TestAgentResumeArgs(t *testing.T) {
	for _, c := range []struct {
		name      string
		agent     string
		id        string
		agentArgs []string
		want      []string
	}{
		{"claude", "claude", "sess-1", []string{"--output-format", "json"},
			[]string{"--resume", "sess-1", "--output-format", "json"}},
		{"pi", "pi", "sess-2", []string{"-p"},
			[]string{"--session", "sess-2", "-p"}},
		{"opencode", "opencode", "oc-3", nil,
			[]string{"run", "-s", "oc-3", "--auto"}},
		{"codex", "codex", "cx-4", nil,
			[]string{"exec", "resume", "cx-4", "-", "--dangerously-bypass-approvals-and-sandbox"}},
		{"hands", "hands", "h-5", nil,
			[]string{"resume", "h-5", "--format", "json"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := agentResumeArgs(c.agent, c.id, c.agentArgs)
			if !slices.Equal(got, c.want) {
				t.Errorf("agentResumeArgs(%s, %s) = %v, want %v", c.agent, c.id, got, c.want)
			}
		})
	}
}

// TestCodexRoundStagesProvider pins the runJailedRound wiring end to end:
// a codex round served by the openai section launches ai-jail with the
// state-dir bridge and the staged -c overrides (appended after the headless
// set, where the exec subcommand defines them), a codex round with no
// openai exports launches with no -c/-m at all, and a half-specified
// section fails the round before launch.
func TestCodexRoundStagesProvider(t *testing.T) {
	t.Run("openai-served round carries the staged overrides", func(t *testing.T) {
		scrubBugFilingEnv(t)
		cxMount := codexTestEnv(t)
		t.Setenv("DAEDALUS_AGENT", "codex")
		t.Setenv("OPENAI_BASE_URL", "https://selfhost.example/v1")
		t.Setenv("OPENAI_API_KEY", "sk-local")
		t.Setenv("OPENAI_MODEL", "glm-selfhost")
		t.Setenv("OPENAI_API_BASE", "https://selfhost.example/v1")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "echo CODEX-OUTPUT; exit 0")

		res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		})
		if err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}
		if res.Text != "CODEX-OUTPUT\n" {
			t.Errorf("result.Text = %q, want the raw plain-mode output", res.Text)
		}

		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		want := slices.Concat(
			[]string{"--worktree",
				"--no-save-config",
				"--allow-host",
				"selfhost.example"},
			roundEnvRiders(calls[0].Env),
			[]string{"--mask",
				".claude/settings.json",
				"--mask",
				".claude/settings.local.json",
				"--mask",
				homeClaudeMask(t)},
			cxMount,
			[]string{"--",
				"codex",
				"exec",
				"--dangerously-bypass-approvals-and-sandbox"},
			stagedCodexArgs("https://selfhost.example/v1", true, "glm-selfhost"),
		)
		assertArgs(t, calls[0].Args, want, "ai-jail")
	})

	t.Run("plain round launches with no overrides", func(t *testing.T) {
		scrubBugFilingEnv(t)
		cxMount := codexTestEnv(t)
		t.Setenv("DAEDALUS_AGENT", "codex")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		assertArgs(t, calls[0].Args, slices.Concat(
			[]string{"--worktree",
				"--no-save-config",
				"--allow-host",
				"api.openai.com"},
			roundEnvRiders(calls[0].Env),
			[]string{"--mask",
				".claude/settings.json",
				"--mask",
				".claude/settings.local.json",
				"--mask",
				homeClaudeMask(t)},
			cxMount,
			[]string{"--",
				"codex",
				"exec",
				"--dangerously-bypass-approvals-and-sandbox"},
		), "ai-jail")
	})

	t.Run("ambient key without url fails before launch", func(t *testing.T) {
		scrubBugFilingEnv(t)
		codexTestEnv(t)
		t.Setenv("DAEDALUS_AGENT", "codex")
		t.Setenv("OPENAI_API_KEY", "sk-ambient")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		})
		if err == nil {
			t.Fatal("RunJailedAgentActivity = nil error, want the unbridgeable-shape failure")
		}
		if !strings.Contains(err.Error(), "without a base URL") {
			t.Errorf("error = %q, want the codex no-base-URL guard message", err)
		}
		if _, statErr := os.Stat(log); !os.IsNotExist(statErr) {
			calls := readCalls(t, log)
			t.Errorf("ai-jail called %d times, want the round failed before launch (%v)", len(calls), calls)
		}
	})

	t.Run("url without model fails before launch", func(t *testing.T) {
		scrubBugFilingEnv(t)
		codexTestEnv(t)
		t.Setenv("DAEDALUS_AGENT", "codex")
		t.Setenv("OPENAI_BASE_URL", "https://selfhost.example/v1")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		})
		if err == nil {
			t.Fatal("RunJailedAgentActivity = nil error, want the unbridgeable-shape failure")
		}
		if !strings.Contains(err.Error(), "without openai.model") {
			t.Errorf("error = %q, want the codex no-model guard message", err)
		}
		if _, statErr := os.Stat(log); !os.IsNotExist(statErr) {
			calls := readCalls(t, log)
			t.Errorf("ai-jail called %d times, want the round failed before launch (%v)", len(calls), calls)
		}
	})
}

// TestCodexRoundAPIErrorText pins the plain-text face classification: a
// codex round that exits 0 with a litellm marker in its output is a failed
// round (ErrAPIExhausted), never a silent success — codex joined aider and
// opencode in the exit-0 marker match.
func TestCodexRoundAPIErrorText(t *testing.T) {
	codexTestEnv(t)
	t.Setenv("DAEDALUS_AGENT", "codex")
	newStubLog(t)
	stubBin(t, "ai-jail", "printf 'litellm.ratelimiterror: 429\n'; exit 0")

	_, err := runJailed(context.Background(), "codex", t.TempDir(), "do things")
	if !errors.Is(err, ErrAPIExhausted) {
		t.Fatalf("runJailed error = %v, want ErrAPIExhausted", err)
	}
	if !strings.Contains(err.Error(), "codex round reported an api error and exited clean") {
		t.Errorf("error = %q, want the exit-0 marker classification", err)
	}
}

// argvCarriesPair reports whether args holds flag immediately followed by
// value — the shape every ai-jail egress grant and env rider takes.
func argvCarriesPair(args []string, flag, value string) bool {
	for i := 0; i+1 < len(args); i++ {
		if args[i] == flag && args[i+1] == value {
			return true
		}
	}
	return false
}

// TestJailEgressHosts pins the filtered-egress derivation table: the host
// of a staged base URL is the grant (hostname only — path and port never
// ride), the agent's serving channel gets its public API host when and
// only when that channel stages no base URL (trigger is URL absence, the
// keyless ambient posture and the default-authed otel path included —
// never credential presence), hands takes either wire through its staged
// provider and has no unconditional default, OPENAI_API_BASE is the
// legacy spelling of the openai URL, a failover swap of the base URL
// moves the grant, both channels behind one host collapse into one entry,
// 127.0.0.1/localhost forward their port while unbridgeable loopback
// addresses fail loud on a strict channel and skip best-effort, the
// capture endpoint and the go/proxy ambients are best-effort, strictness
// follows the serving channel, and a staged strict URL without a usable
// target fails rather than grant a guess.
func TestJailEgressHosts(t *testing.T) {
	t.Run("derivation table", func(t *testing.T) {
		cases := []struct {
			name        string
			agent       string
			env         []string
			wantHosts   []string
			wantPrivate []string
			wantPorts   []int
		}{
			{"custom anthropic url grants its host", "claude", []string{"ANTHROPIC_BASE_URL=https://relay.example/v1", "ANTHROPIC_API_KEY=sk"}, []string{"relay.example"}, nil, nil},
			{"claude key without url grants the channel default", "claude", []string{"ANTHROPIC_API_KEY=sk"}, []string{"api.anthropic.com"}, nil, nil},
			{"claude model without url grants the channel default", "claude", []string{"ANTHROPIC_MODEL=glm"}, []string{"api.anthropic.com"}, nil, nil},
			{"claude nothing staged still grants the channel default", "claude", nil, []string{"api.anthropic.com"}, nil, nil},
			{"claude auth token alone grants the channel default, trigger is url absence", "claude", []string{"ANTHROPIC_AUTH_TOKEN=sk"}, []string{"api.anthropic.com"}, nil, nil},
			{"custom openai url grants its host, port stripped", "codex", []string{"OPENAI_BASE_URL=https://selfhost.example:8443/v1", "OPENAI_API_KEY=sk"}, []string{"selfhost.example"}, nil, nil},
			{"legacy openai api-base grants its host", "codex", []string{"OPENAI_API_BASE=https://legacy.example/v1", "OPENAI_API_KEY=sk"}, []string{"legacy.example"}, nil, nil},
			{"openai base url wins over the legacy spelling", "codex", []string{"OPENAI_BASE_URL=https://new.example/v1", "OPENAI_API_BASE=https://legacy.example/v1", "OPENAI_API_KEY=sk"}, []string{"new.example"}, nil, nil},
			{"codex key without url grants the channel default", "codex", []string{"OPENAI_API_KEY=sk"}, []string{"api.openai.com"}, nil, nil},
			{"codex model without url grants the channel default", "codex", []string{"OPENAI_MODEL=glm"}, []string{"api.openai.com"}, nil, nil},
			{"codex nothing staged still grants the channel default", "codex", nil, []string{"api.openai.com"}, nil, nil},
			{"openai-wire agent with a bare anthropic credential grants both defaults", "pi", []string{"ANTHROPIC_API_KEY=sk"}, []string{"api.openai.com", "api.anthropic.com"}, nil, nil},
			{"claude staging only openai tooling vars skips the openai default", "claude", []string{"OPENAI_MODEL=glm"}, []string{"api.anthropic.com"}, nil, nil},
			{"unused-channel openai url still grants its host beside the anthropic default", "claude", []string{"OPENAI_BASE_URL=https://selfhost.example/v1", "OPENAI_API_KEY=sk"}, []string{"selfhost.example", "api.anthropic.com"}, nil, nil},
			{"hands stages no unconditional default", "hands", nil, nil, nil, nil},
			{"hands anthropic credential without url grants the anthropic default", "hands", []string{"ANTHROPIC_API_KEY=sk"}, []string{"api.anthropic.com"}, nil, nil},
			{"hands openai credential without url grants the openai default", "hands", []string{"OPENAI_API_KEY=sk"}, []string{"api.openai.com"}, nil, nil},
			{"hands custom openai url grants its host", "hands", []string{"OPENAI_BASE_URL=https://selfhost.example/v1", "OPENAI_API_KEY=sk"}, []string{"selfhost.example"}, nil, nil},
			{"hands custom anthropic url grants its host", "hands", []string{"ANTHROPIC_BASE_URL=https://relay.example/v1", "ANTHROPIC_API_KEY=sk"}, []string{"relay.example"}, nil, nil},
			{"both channels behind one host collapse", "claude", []string{"ANTHROPIC_BASE_URL=https://relay.example/v1", "ANTHROPIC_API_KEY=sk", "OPENAI_BASE_URL=https://relay.example:8443/v1", "OPENAI_API_KEY=sk"}, []string{"relay.example"}, nil, nil},
			{"failover-swapped url grants the swapped host", "claude", []string{"ANTHROPIC_BASE_URL=https://backup.example", "ANTHROPIC_API_KEY=sk-backup"}, []string{"backup.example"}, nil, nil},
			{"relay-staged anthropic base url forwards its port, default suppressed", "claude", []string{"ANTHROPIC_BASE_URL=http://127.0.0.1:7778/relay/w/anthropic", "ANTHROPIC_API_KEY=sk"}, nil, nil, []int{7778}},
			{"localhost gateway forwards its port", "codex", []string{"OPENAI_BASE_URL=http://localhost:1234/v1", "OPENAI_API_KEY=sk"}, nil, nil, []int{1234}},
			{"hostname stays a plain allow-host", "claude", []string{"ANTHROPIC_BASE_URL=https://selfhost.example/v1", "ANTHROPIC_API_KEY=sk"}, []string{"selfhost.example"}, nil, nil},
			{"private ip gets the private-host grant", "claude", []string{"ANTHROPIC_BASE_URL=http://192.168.1.10:8000", "ANTHROPIC_API_KEY=sk"}, nil, []string{"192.168.1.10"}, nil},
			{"cgnat address gets the private-host grant", "claude", []string{"ANTHROPIC_BASE_URL=http://100.64.1.1:8000", "ANTHROPIC_API_KEY=sk"}, nil, []string{"100.64.1.1"}, nil},
			{"relay and gateway ports collapse", "claude", []string{"ANTHROPIC_BASE_URL=http://127.0.0.1:7778/a", "OPENAI_BASE_URL=http://localhost:7778/b", "ANTHROPIC_API_KEY=sk", "OPENAI_API_KEY=sk"}, nil, nil, []int{7778}},
			// pi/opencode staging resolve the staged base URL through the
			// slim tool relay AFTER this derivation's env lookups, so the
			// staged dial targets a listener no env base URL names — the
			// relay's own staged URL must forward its port beside whatever
			// the env carries (the capture relay on a different loopback
			// port here). An opencode round always carries the models.dev
			// catalog host beside the derivation (the catalog host case
			// below) — the old-contract re-pin keeps that pinned here.
			{"slim tool relay url forwards its port beside the env base url", "opencode", []string{"OPENAI_BASE_URL=http://127.0.0.1:7778/relay/daedalus/openai/api/v1", "OPENAI_API_KEY=sk", config.ToolRelayURLEnv + "=http://127.0.0.1:39429/relay/daedalus/openai/api/v1"}, []string{"models.opencode.ai"}, nil, []int{7778, 39429}},
			{"slim tool relay url alone forwards its port", "pi", []string{"OPENAI_BASE_URL=https://selfhost.example/v1", "OPENAI_API_KEY=sk", config.ToolRelayURLEnv + "=http://127.0.0.1:39429/relay/pi/openai/v1"}, []string{"selfhost.example"}, nil, []int{39429}},
			{"malformed slim tool relay url skips silently", "claude", []string{"ANTHROPIC_API_KEY=sk", config.ToolRelayURLEnv + "=not-a-url"}, []string{"api.anthropic.com"}, nil, nil},
			// The models.dev catalog host (dev item 7): opencode fetches it
			// at boot from a hardcoded endpoint no env URL names, and an
			// ungranted fetch stalls every jailed opencode round ~24
			// minutes on jail DNS retries. Best-effort, opencode-only.
			{"opencode grants the models.dev catalog host beside the serving defaults", "opencode", []string{"OPENAI_BASE_URL=https://selfhost.example/v1", "OPENAI_API_KEY=sk"}, []string{"selfhost.example", "models.opencode.ai"}, nil, nil},
			{"claude does not grant the models.dev catalog host", "claude", []string{"ANTHROPIC_API_KEY=sk"}, []string{"api.anthropic.com"}, nil, nil},
		}
		for _, tc := range cases {
			gotHosts, gotPrivate, gotPorts, err := jailEgressHosts(tc.env, tc.agent, "")
			if err != nil {
				t.Errorf("%s: jailEgressHosts error = %v, want none", tc.name, err)
				continue
			}
			if !slices.Equal(gotHosts, tc.wantHosts) || !slices.Equal(gotPrivate, tc.wantPrivate) || !slices.Equal(gotPorts, tc.wantPorts) {
				t.Errorf("%s: jailEgressHosts = (%v, %v, %v), want (%v, %v, %v)", tc.name, gotHosts, gotPrivate, gotPorts, tc.wantHosts, tc.wantPrivate, tc.wantPorts)
			}
		}
	})

	// Strictness follows the serving channel: a malformed or unbridgeable
	// URL on the channel the agent actually dials fails the round before
	// launch — a grant derived from it would be a guess, and no reachable
	// grant exists for a loopback --forward-port cannot bridge — while the
	// unused channel's junk skips silently. Hands is strict on both.
	t.Run("strict on the serving channel, silent on the unused one", func(t *testing.T) {
		cases := []struct {
			name  string
			agent string
			env   []string
			want  string
		}{
			{"claude hostless anthropic url fails", "claude", []string{"ANTHROPIC_BASE_URL=not-a-url", "ANTHROPIC_API_KEY=sk"}, "carries no host"},
			{"codex hostless openai url fails", "codex", []string{"OPENAI_BASE_URL=not-a-url", "OPENAI_API_KEY=sk"}, "carries no host"},
			{"hands hostless openai api-base fails", "hands", []string{"OPENAI_API_BASE=not-a-url", "OPENAI_API_KEY=sk"}, "carries no host"},
			{"codex hostless anthropic url skips silently", "codex", []string{"ANTHROPIC_BASE_URL=not-a-url", "OPENAI_API_KEY=sk"}, ""},
			{"claude hostless openai url skips silently", "claude", []string{"ANTHROPIC_API_KEY=sk", "OPENAI_BASE_URL=not-a-url"}, ""},
			{"claude unbridgeable loopback url fails loud", "claude", []string{"ANTHROPIC_BASE_URL=http://127.0.0.2:9000"}, "cannot bridge"},
			{"codex ipv6 loopback url fails loud", "codex", []string{"OPENAI_BASE_URL=http://[::1]:8123"}, "cannot bridge"},
			{"hands unbridgeable loopback url fails on either channel", "hands", []string{"ANTHROPIC_BASE_URL=http://127.0.0.2:9000"}, "cannot bridge"},
			{"codex unbridgeable anthropic loopback skips silently", "codex", []string{"ANTHROPIC_BASE_URL=http://127.0.0.2:9000", "OPENAI_API_KEY=sk"}, ""},
			{"claude link-local url fails loud", "claude", []string{"ANTHROPIC_BASE_URL=http://169.254.1.1:8000"}, "link-local"},
			{"codex metadata address fails loud", "codex", []string{"OPENAI_BASE_URL=http://169.254.169.254"}, "link-local"},
			{"hands link-local url fails on either channel", "hands", []string{"OPENAI_API_BASE=http://169.254.1.1:8000", "OPENAI_API_KEY=sk"}, "link-local"},
			{"codex link-local anthropic url skips silently", "codex", []string{"ANTHROPIC_BASE_URL=http://169.254.1.1:8000", "OPENAI_API_KEY=sk"}, ""},
		}
		for _, tc := range cases {
			hosts, private, ports, err := jailEgressHosts(tc.env, tc.agent, "")
			if tc.want == "" {
				if err != nil {
					t.Errorf("%s: jailEgressHosts error = %v, want a silent skip", tc.name, err)
					continue
				}
				if len(hosts) == 0 && len(private) == 0 && len(ports) == 0 {
					t.Errorf("%s: jailEgressHosts granted nothing, want the serving channel's default", tc.name)
				}
				continue
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("%s: jailEgressHosts = (%v, %v, %v, %v), want the %q failure", tc.name, hosts, private, ports, err, tc.want)
			}
		}
	})

	// A portless loopback URL still names a concrete listener through its
	// scheme default — http forwards 80, https 443 — while an unknown
	// scheme has no derivable port: strict fails loud, best-effort skips.
	t.Run("portless loopback urls derive their scheme default port", func(t *testing.T) {
		hosts, private, ports, err := jailEgressHosts([]string{"ANTHROPIC_BASE_URL=http://127.0.0.1/v1", "ANTHROPIC_API_KEY=sk"}, "claude", "")
		if err != nil || len(hosts) != 0 || len(private) != 0 || !slices.Equal(ports, []int{80}) {
			t.Errorf("portless http loopback = (%v, %v, %v, %v), want (nil, nil, 80, nil)", hosts, private, ports, err)
		}
		_, _, ports, err = jailEgressHosts([]string{"ANTHROPIC_BASE_URL=https://127.0.0.1"}, "claude", "")
		if err != nil || !slices.Equal(ports, []int{443}) {
			t.Errorf("portless https loopback = (%v, %v), want (443, nil)", ports, err)
		}
		if _, _, _, err = jailEgressHosts([]string{"ANTHROPIC_BASE_URL=ftp://127.0.0.1"}, "claude", ""); err == nil || !strings.Contains(err.Error(), "no derivable port") {
			t.Errorf("unknown-scheme portless loopback error = %v, want the no-derivable-port failure", err)
		}
	})

	// The capture endpoint is loopback by construction and rides the same
	// listener as the relay: it forwards its port beside the channel
	// default (otel staging never suppresses the default — the
	// default-authed path stages no URL). It is best-effort — a value
	// without a usable target skips silently, and so does an unbridgeable
	// loopback one, unlike the strict provider URLs.
	t.Run("capture endpoint forwards its port and skips best-effort garbage", func(t *testing.T) {
		env := []string{"ANTHROPIC_API_KEY=sk"}
		hosts, _, ports, err := jailEgressHosts(env, "claude", "http://127.0.0.1:7778/v1/metrics")
		if err != nil || !slices.Equal(hosts, []string{"api.anthropic.com"}) || !slices.Equal(ports, []int{7778}) {
			t.Errorf("jailEgressHosts with capture endpoint = (%v, %v, %v), want (api.anthropic.com, 7778, nil)", hosts, ports, err)
		}
		_, _, ports, _ = jailEgressHosts(env, "claude", "")
		if len(ports) != 0 {
			t.Errorf("jailEgressHosts without a capture endpoint forwarded %v, want none", ports)
		}
		hosts, _, ports, err = jailEgressHosts(env, "claude", "not-a-url")
		if err != nil || !slices.Equal(hosts, []string{"api.anthropic.com"}) || len(ports) != 0 {
			t.Errorf("jailEgressHosts with a hostless capture endpoint = (%v, %v, %v), want the channel default only and the endpoint skipped silently", hosts, ports, err)
		}
		_, _, ports, err = jailEgressHosts(env, "claude", "http://127.0.0.2:9000/x")
		if err != nil || len(ports) != 0 {
			t.Errorf("jailEgressHosts with an unbridgeable capture endpoint = (%v, %v), want it skipped silently", ports, err)
		}
	})

	// GOPROXY (every CSV entry that parses to a usable URL — a mid-round
	// fallthrough to a later mirror must not die on egress; direct/off and
	// scheme-less segments skip) and HTTPS_PROXY (uppercase first,
	// net/http's precedence) are operator ambients a cold jailed go test
	// may need: granted when parseable, skipped silently when not — a
	// proxy must carry its scheme — and never failing the round.
	t.Run("go proxy and https proxy grant best-effort", func(t *testing.T) {
		cases := []struct {
			name        string
			env         []string
			wantHosts   []string
			wantPrivate []string
			wantPorts   []int
		}{
			{"goproxy csv head grants its host", []string{"GOPROXY=https://proxy.example/v1,direct", "ANTHROPIC_API_KEY=sk"}, []string{"api.anthropic.com", "proxy.example"}, nil, nil},
			{"direct head grants nothing", []string{"GOPROXY=direct", "ANTHROPIC_API_KEY=sk"}, []string{"api.anthropic.com"}, nil, nil},
			{"usable entry behind off still grants", []string{"GOPROXY=off,https://proxy.example", "ANTHROPIC_API_KEY=sk"}, []string{"api.anthropic.com", "proxy.example"}, nil, nil},
			{"multi-entry chain grants every usable url, skips direct and off", []string{"GOPROXY=https://p1.example,direct,https://p2.example,off", "ANTHROPIC_API_KEY=sk"}, []string{"api.anthropic.com", "p1.example", "p2.example"}, nil, nil},
			{"scheme-less goproxy skips", []string{"GOPROXY=127.0.0.1:8080,direct", "ANTHROPIC_API_KEY=sk"}, []string{"api.anthropic.com"}, nil, nil},
			{"loopback goproxy forwards its port", []string{"GOPROXY=http://127.0.0.1:8080,direct", "ANTHROPIC_API_KEY=sk"}, []string{"api.anthropic.com"}, nil, []int{8080}},
			{"unknown-scheme portless loopback goproxy skips", []string{"GOPROXY=ftp://127.0.0.1", "ANTHROPIC_API_KEY=sk"}, []string{"api.anthropic.com"}, nil, nil},
			{"unbridgeable loopback goproxy skips", []string{"GOPROXY=http://127.0.0.2:8080,direct", "ANTHROPIC_API_KEY=sk"}, []string{"api.anthropic.com"}, nil, nil},
			{"link-local goproxy head skips", []string{"GOPROXY=http://169.254.1.1:8000,direct", "ANTHROPIC_API_KEY=sk"}, []string{"api.anthropic.com"}, nil, nil},
			{"https proxy grants its host", []string{"HTTPS_PROXY=https://proxy.example:3128", "ANTHROPIC_API_KEY=sk"}, []string{"api.anthropic.com", "proxy.example"}, nil, nil},
			{"lowercase https proxy grants when uppercase is absent", []string{"https_proxy=https://proxy.example:3128", "ANTHROPIC_API_KEY=sk"}, []string{"api.anthropic.com", "proxy.example"}, nil, nil},
			{"uppercase https proxy wins when both are spelled", []string{"HTTPS_PROXY=https://upper.example:3128", "https_proxy=https://lower.example:3128", "ANTHROPIC_API_KEY=sk"}, []string{"api.anthropic.com", "upper.example"}, nil, nil},
			{"scheme-less https proxy skips", []string{"HTTPS_PROXY=127.0.0.1:3128", "ANTHROPIC_API_KEY=sk"}, []string{"api.anthropic.com"}, nil, nil},
			{"hostless best-effort urls skip where a provider url fails", []string{"GOPROXY=not-a-url", "HTTPS_PROXY=also-junk", "ANTHROPIC_API_KEY=sk"}, []string{"api.anthropic.com"}, nil, nil},
		}
		for _, tc := range cases {
			gotHosts, gotPrivate, gotPorts, err := jailEgressHosts(tc.env, "claude", "")
			if err != nil {
				t.Errorf("%s: jailEgressHosts error = %v, want none", tc.name, err)
				continue
			}
			if !slices.Equal(gotHosts, tc.wantHosts) || !slices.Equal(gotPrivate, tc.wantPrivate) || !slices.Equal(gotPorts, tc.wantPorts) {
				t.Errorf("%s: jailEgressHosts = (%v, %v, %v), want (%v, %v, %v)", tc.name, gotHosts, gotPrivate, gotPorts, tc.wantHosts, tc.wantPrivate, tc.wantPorts)
			}
		}
	})
}

// TestJailArgvEgressPosture pins the composed argv's egress and rider
// posture end to end — the ai-jail 3.x break class: --network must never
// return to the argv (3.x made it unrestricted and mutually exclusive
// with --allow-host, killing every round at execve), an ambient provider
// stray outside the round-env allowlist must not open a rider, relay and
// otel staging turn the loopback listener into --forward-port instead of
// a dead allow-host, and a staged hostless provider URL fails the round
// before ai-jail is ever invoked.
func TestJailArgvEgressPosture(t *testing.T) {
	t.Run("no network flag on claude and codex rounds", func(t *testing.T) {
		scrubBugFilingEnv(t)
		fakeHome(t)
		t.Setenv("ANTHROPIC_API_KEY", "sk-local")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}
		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		if contains(calls[0].Args, "--network") {
			t.Errorf("claude argv %v carries --network, want filtered --allow-host egress only", calls[0].Args)
		}
		if contains(calls[0].Args, "--forward-port") {
			t.Errorf("metrics-off argv %v carries a --forward-port, want none", calls[0].Args)
		}
		if !argvCarriesPair(calls[0].Args, "--allow-host", "api.anthropic.com") {
			t.Errorf("claude argv %v carries no --allow-host api.anthropic.com grant", calls[0].Args)
		}
	})

	t.Run("codex round keeps the same posture on the openai side", func(t *testing.T) {
		scrubBugFilingEnv(t)
		codexTestEnv(t)
		t.Setenv("DAEDALUS_AGENT", "codex")
		t.Setenv("OPENAI_BASE_URL", "https://selfhost.example/v1")
		t.Setenv("OPENAI_API_KEY", "sk-local")
		t.Setenv("OPENAI_MODEL", "glm-selfhost")
		t.Setenv("OPENAI_API_BASE", "https://selfhost.example/v1")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}
		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		if contains(calls[0].Args, "--network") {
			t.Errorf("codex argv %v carries --network, want filtered --allow-host egress only", calls[0].Args)
		}
		if !argvCarriesPair(calls[0].Args, "--allow-host", "selfhost.example") {
			t.Errorf("codex argv %v carries no --allow-host selfhost.example grant", calls[0].Args)
		}
		// AgentEnv exports OPENAI_API_BASE alongside OPENAI_BASE_URL, so a
		// real openai-served round carries four openai riders — the legacy
		// spelling's rider drops only if the staging loses the var.
		if !argvCarriesPair(calls[0].Args, "--env", "OPENAI_API_BASE") {
			t.Errorf("codex argv %v carries no rider for the legacy OPENAI_API_BASE spelling", calls[0].Args)
		}
	})

	t.Run("relay-staged round forwards the relay port instead of a dead loopback allow-host", func(t *testing.T) {
		scrubBugFilingEnv(t)
		fakeHome(t)
		t.Setenv("ANTHROPIC_BASE_URL", "https://primary.example")
		t.Setenv("ANTHROPIC_API_KEY", "sk-primary")
		t.Setenv("DAEDALUS_WORKER_NAME", "w-jail")
		t.Setenv(config.MetricsRelayAnthropicEnv, "http://127.0.0.1:7778")
		t.Setenv(config.MetricsRelayTokenEnv, "regtok")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}
		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		if argvCarriesPair(calls[0].Args, "--allow-host", "127.0.0.1") {
			t.Errorf("relay-staged argv %v grants a dead loopback allow-host", calls[0].Args)
		}
		if argvCarriesPair(calls[0].Args, "--allow-host", "primary.example") {
			t.Errorf("relay-staged argv %v still grants the rewritten provider host", calls[0].Args)
		}
		if !argvCarriesPair(calls[0].Args, "--forward-port", "7778") {
			t.Errorf("relay-staged argv %v carries no --forward-port for the relay listener", calls[0].Args)
		}
		if !argvCarriesPair(calls[0].Args, "--env", "ANTHROPIC_API_KEY") {
			t.Errorf("relay-staged argv %v carries no key rider", calls[0].Args)
		}
	})

	t.Run("claude otel round grants the provider host plus the capture forward-port", func(t *testing.T) {
		writeVersionBin(t, "claude", "2.1.304 (Claude Code)\n")
		otelProbeOnce = sync.Once{}
		otelCapable = nil
		t.Cleanup(func() { otelProbeOnce = sync.Once{}; otelCapable = nil })
		scrubBugFilingEnv(t)
		fakeHome(t)
		t.Setenv("ANTHROPIC_API_KEY", "sk-local")
		t.Setenv(config.MetricsOtelEndpointEnv, "http://127.0.0.1:7778/v1/metrics")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}
		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		if !argvCarriesPair(calls[0].Args, "--allow-host", "api.anthropic.com") {
			t.Errorf("otel argv %v carries no provider host grant", calls[0].Args)
		}
		if !argvCarriesPair(calls[0].Args, "--forward-port", "7778") {
			t.Errorf("otel argv %v carries no capture-endpoint forward-port", calls[0].Args)
		}
	})

	t.Run("codex otel round grants the same pair with the endpoint riding argv", func(t *testing.T) {
		writeVersionBin(t, "codex", "codex-cli 0.160.0\n")
		otelProbeOnce = sync.Once{}
		otelCapable = nil
		t.Cleanup(func() { otelProbeOnce = sync.Once{}; otelCapable = nil })
		scrubBugFilingEnv(t)
		codexTestEnv(t)
		t.Setenv("DAEDALUS_AGENT", "codex")
		t.Setenv("OPENAI_BASE_URL", "https://selfhost.example/v1")
		t.Setenv("OPENAI_API_KEY", "sk-local")
		t.Setenv("OPENAI_MODEL", "glm-selfhost")
		t.Setenv("OPENAI_API_BASE", "https://selfhost.example/v1")
		t.Setenv(config.MetricsOtelEndpointEnv, "http://127.0.0.1:7778/v1/metrics")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}
		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		if !argvCarriesPair(calls[0].Args, "--allow-host", "selfhost.example") {
			t.Errorf("otel argv %v carries no provider host grant", calls[0].Args)
		}
		if !argvCarriesPair(calls[0].Args, "--forward-port", "7778") {
			t.Errorf("otel argv %v carries no capture-endpoint forward-port", calls[0].Args)
		}
		// The codex round's endpoint never stages into the env (it rides
		// argv overrides) — the grant arrives via the captureEndpoint
		// parameter, proven by the argv overrides riding alongside.
		if !slices.Contains(calls[0].Args, `otel.environment="daedalus"`) {
			t.Errorf("otel argv %v carries no codex -c otel overrides", calls[0].Args)
		}
	})

	t.Run("ambient provider stray outside the round-env allowlist rides no rider", func(t *testing.T) {
		scrubBugFilingEnv(t)
		fakeHome(t)
		t.Setenv("ANTHROPIC_API_KEY", "sk-local")
		// An operator's ambient export: ANTHROPIC_AUTH_TOKEN is not in
		// config.RoundEnvVars — so composition must not open a rider
		// for it even though the invocation env carries it.
		t.Setenv("ANTHROPIC_AUTH_TOKEN", "sk-ambient-stray")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}
		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		if argvCarriesPair(calls[0].Args, "--env", "ANTHROPIC_AUTH_TOKEN") {
			t.Errorf("ambient ANTHROPIC_AUTH_TOKEN leaked a rider into %v", calls[0].Args)
		}
		if !argvCarriesPair(calls[0].Args, "--env", "ANTHROPIC_API_KEY") {
			t.Errorf("staged key lost its rider in %v", calls[0].Args)
		}
	})

	t.Run("openai model-only staging rides its rider but no openai default on the anthropic channel", func(t *testing.T) {
		scrubBugFilingEnv(t)
		fakeHome(t)
		t.Setenv("ANTHROPIC_API_KEY", "sk-local")
		t.Setenv("OPENAI_MODEL", "glm-tooling")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}
		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		// The channel default is per serving channel: claude dials the
		// anthropic wire, so its URL absence — not the openai side's
		// staging — decides, and the openai default never fires here.
		if !argvCarriesPair(calls[0].Args, "--allow-host", "api.anthropic.com") {
			t.Errorf("argv %v carries no anthropic channel default", calls[0].Args)
		}
		if argvCarriesPair(calls[0].Args, "--allow-host", "api.openai.com") {
			t.Errorf("argv %v carries an openai default beside the anthropic serving channel", calls[0].Args)
		}
		if !argvCarriesPair(calls[0].Args, "--env", "OPENAI_MODEL") {
			t.Errorf("staged OPENAI_MODEL lost its rider in %v", calls[0].Args)
		}
		if argvCarriesPair(calls[0].Args, "--env", "OPENAI_API_KEY") {
			t.Errorf("unstaged OPENAI_API_KEY gained a rider in %v", calls[0].Args)
		}
	})

	t.Run("unbridgeable loopback url fails the round loud before launch", func(t *testing.T) {
		scrubBugFilingEnv(t)
		fakeHome(t)
		t.Setenv("ANTHROPIC_API_KEY", "sk-local")
		t.Setenv("ANTHROPIC_BASE_URL", "http://127.0.0.2:9000")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		})
		if err == nil {
			t.Fatal("RunJailedAgentActivity = nil error, want the unbridgeable-loopback failure")
		}
		if !strings.Contains(err.Error(), "cannot bridge") {
			t.Errorf("error = %q, want the loopback bridge failure", err)
		}
		if _, statErr := os.Stat(log); !os.IsNotExist(statErr) {
			calls := readCalls(t, log)
			t.Errorf("ai-jail called %d times, want the round failed before launch (%v)", len(calls), calls)
		}
	})

	// The egress derivation hoists above the concurrency-slot wait: with
	// the slot held, a doomed egress target still fails fast with the
	// egress error — never queued for five minutes to die at the same
	// diagnosis.
	t.Run("egress failure preempts the slot wait", func(t *testing.T) {
		scrubBugFilingEnv(t)
		fakeHome(t)
		t.Setenv("ANTHROPIC_API_KEY", "sk-local")
		t.Setenv("ANTHROPIC_BASE_URL", "not-a-url")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		lim := agentLimiter()
		lim <- struct{}{}
		defer func() { <-lim }()
		prevWait := slotWaitTimeout
		slotWaitTimeout = 50 * time.Millisecond
		t.Cleanup(func() { slotWaitTimeout = prevWait })

		start := time.Now()
		_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		})
		if err == nil {
			t.Fatal("RunJailedAgentActivity = nil error, want the hostless-URL failure")
		}
		if !strings.Contains(err.Error(), "carries no host") {
			t.Errorf("error = %q, want the egress derivation to preempt the slot wait (ErrAgentSlotsBusy after %v would mean it queued first)", err, time.Since(start))
		}
		if _, statErr := os.Stat(log); !os.IsNotExist(statErr) {
			calls := readCalls(t, log)
			t.Errorf("ai-jail called %d times, want the round failed before launch (%v)", len(calls), calls)
		}
	})
}

// TestWindowPreflight pins the round-start gate's arithmetic and its
// gate-off edges: no staged window (absent, unparseable, or non-positive)
// means no arithmetic to refuse on and the gate stays closed; the boundary
// is the biased-high chars/4 estimate against window minus the 4096-token
// output reserve, with an estimate exactly at the budget passing and the
// first estimate step over refused — the refusal wrapping the
// ErrPromptOverWindow sentinel and naming the numbers the operator needs
// (agent, estimate, window, reserve).
func TestWindowPreflight(t *testing.T) {
	// Estimate is ceil(len/4): a 16384-char prompt estimates 4096, a
	// 16388-char prompt 4097.
	const atBudget = 16384
	const oneOver = 16388
	for _, c := range []struct {
		name    string
		env     []string
		prompt  string
		wantErr bool
	}{
		{"no window staged", nil, strings.Repeat("x", oneOver), false},
		{"unparseable window", []string{config.ContextTokensEnv + "=big"}, strings.Repeat("x", oneOver), false},
		{"zero window", []string{config.ContextTokensEnv + "=0"}, strings.Repeat("x", oneOver), false},
		{"negative window", []string{config.ContextTokensEnv + "=-5"}, strings.Repeat("x", oneOver), false},
		{"estimate at the budget passes", []string{config.ContextTokensEnv + "=8192"}, strings.Repeat("x", atBudget), false},
		{"surrounding whitespace parsed", []string{config.ContextTokensEnv + "  =  8192  "}, strings.Repeat("x", atBudget), false},
		{"one estimate step over refused", []string{config.ContextTokensEnv + "=8192"}, strings.Repeat("x", oneOver), true},
	} {
		err := windowPreflight(c.prompt, c.env, "pi")
		if got := err != nil; got != c.wantErr {
			t.Errorf("%s: windowPreflight = %v, wantErr %v", c.name, err, c.wantErr)
		}
		if !c.wantErr {
			continue
		}
		if !errors.Is(err, ErrPromptOverWindow) {
			t.Errorf("%s: error does not wrap the sentinel: %v", c.name, err)
		}
		for _, want := range []string{
			"pi round refused before launch",
			"~4097 tokens",
			"window 8192",
			"reserve 4096",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%s: error %q should contain %q", c.name, err, want)
			}
		}
	}
}

// TestRunJailedAgentActivityWindowPreflightRefusesBeforeLaunch pins the
// gate at the activity boundary: a round whose prompt cannot fit the
// staged window is refused with ErrPromptOverWindow before ai-jail ever
// spawns (no launch, no slot wait — the stub log stays empty), while the
// same round with the gate off (no window staged) or with room in the
// budget launches normally.
func TestRunJailedAgentActivityWindowPreflightRefusesBeforeLaunch(t *testing.T) {
	for _, c := range []struct {
		name    string
		window  string
		wantErr bool
	}{
		{"window one over the reserve refuses the tiny prompt", "4097", true},
		{"no window staged, gate off", "", false},
		{"window with room launches", "131072", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			piTestHome(t)
			stubPiNode(t)
			log := newStubLog(t)
			stubBin(t, "ai-jail", `printf '%s\n' '{"type":"session","id":"sess-ok"}' '{"type":"message_end","message":{"content":[{"type":"text","text":"done"}]}}'
exit 0`)
			t.Setenv("DAEDALUS_AGENT", "pi")
			if c.window != "" {
				t.Setenv(config.ContextTokensEnv, c.window)
			}

			_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
				WorktreePath: t.TempDir(),
				Prompt:       "fix the bug",
				Role:         RoleDev,
			})
			if c.wantErr {
				if !errors.Is(err, ErrPromptOverWindow) {
					t.Fatalf("error = %v, want ErrPromptOverWindow", err)
				}
				if _, statErr := os.Stat(log); !os.IsNotExist(statErr) {
					calls := readCalls(t, log)
					t.Errorf("ai-jail called %d times, want the round refused before launch (%v)", len(calls), calls)
				}
				return
			}
			if err != nil {
				t.Fatalf("RunJailedAgentActivity: %v", err)
			}
			calls := readCalls(t, log)
			if len(calls) != 1 {
				t.Fatalf("ai-jail called %d times, want 1", len(calls))
			}
		})
	}
}

// jailedPiRoundEnv is the serving provider's environment a jailed pi round
// arrives with, staged fixed (never os.Environ) like every round-boundary
// pin; PATH carries the stub dir so the stub's own commands resolve inside
// the child. Deliberately openai-free: an OPENAI_* export would send the
// round through stagePiProvider (a ~/.pi staging these pins do not test).
func jailedPiRoundEnv() []string {
	return []string{
		"ANTHROPIC_BASE_URL=https://pi.example",
		"ANTHROPIC_API_KEY=sk-pi",
		"ANTHROPIC_MODEL=pi-model",
		"PATH=" + os.Getenv("PATH"),
	}
}

// TestPiRoundKillsIdenticalToolLoop pins the loop kill at the round
// boundary: a pi round whose structured stream carries three consecutive
// identical tool calls — fresh generated ids, same tool and arguments, the
// degenerate livelock that only its budget would ever end — is killed
// mid-run and classified ErrAgentLoop wrapping ErrAPIExhausted (the
// exhaustion family: provider failover, then the fresh-session retry), not
// ErrAgentKilled (whose continuation reply would resume the very
// conversation that looped). The collection buffer keeps its role: the
// killed round's stdout still carries the stream.
func TestPiRoundKillsIdenticalToolLoop(t *testing.T) {
	if !signalsPermitted() {
		t.Skip("environment forbids signals; the watcher's group kill cannot fire here")
	}
	piTestHome(t)
	stubPiNode(t)
	newStubLog(t)
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"session","id":"sess-loop"}'
i=0
while true; do
  printf '%s\n' "{\"type\":\"tool_execution_start\",\"id\":\"call-$i\",\"toolName\":\"bash\",\"args\":{\"command\":\"ls\"}}"
  i=$((i+1))
  sleep 0.02
done`)
	// A bounded context: a watcher that never fires leaves the stub
	// looping forever — fail the pin in 30s instead of hanging the suite.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	res, err := runJailedRound(ctx, jailedPiRoundEnv(), "", "pi", t.TempDir(), "round prompt")
	if !errors.Is(err, ErrAgentLoop) {
		t.Fatalf("error = %v, want ErrAgentLoop", err)
	}
	if !errors.Is(err, ErrAPIExhausted) {
		t.Errorf("error = %v, want the ErrAgentLoop wrap to carry ErrAPIExhausted (the exhaustion family's remediation)", err)
	}
	if errors.Is(err, ErrAgentKilled) {
		t.Errorf("error = %v, want the loop face to outrank the killed face", err)
	}
	if want := fmt.Sprintf("pi round repeated the identical tool call %d times", toolLoopThreshold); !strings.Contains(err.Error(), want) {
		t.Errorf("error %q should contain %q", err, want)
	}
	if !strings.Contains(res.Stdout, "tool_execution_start") {
		t.Errorf("killed round stdout = %q, want the streamed events (the tee must keep the collection buffer's role)", res.Stdout)
	}
}

// TestPiRoundToleratesSubLoopCalls pins the threshold's underside at the
// round boundary: a clean-exiting pi round with two identical calls (one
// legitimate retry of a flaky command) succeeds, and so does one whose
// identical calls are split by a distinct call — the streak resets, the
// count is not cumulative — with the stream still collected.
func TestPiRoundToleratesSubLoopCalls(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"two identical calls succeed", `printf '%s\n' \
  '{"type":"session","id":"sess-ok"}' \
  '{"type":"tool_execution_start","id":"c1","toolName":"bash","args":{"command":"ls"}}' \
  '{"type":"tool_execution_start","id":"c2","toolName":"bash","args":{"command":"ls"}}'
exit 0`},
		{"a distinct call resets the streak", `printf '%s\n' \
  '{"type":"session","id":"sess-reset"}' \
  '{"type":"tool_execution_start","id":"c1","toolName":"bash","args":{"command":"ls"}}' \
  '{"type":"tool_execution_start","id":"c2","toolName":"bash","args":{"command":"ls"}}' \
  '{"type":"tool_execution_start","id":"c3","toolName":"edit","args":{"path":"a.go"}}' \
  '{"type":"tool_execution_start","id":"c4","toolName":"bash","args":{"command":"ls"}}' \
  '{"type":"tool_execution_start","id":"c5","toolName":"bash","args":{"command":"ls"}}'
exit 0`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			piTestHome(t)
			stubPiNode(t)
			newStubLog(t)
			stubBin(t, "ai-jail", c.body)
			res, err := runJailedRound(context.Background(), jailedPiRoundEnv(), "", "pi", t.TempDir(), "round prompt")
			if err != nil {
				t.Fatalf("runJailedRound: %v", err)
			}
			if !strings.Contains(res.Stdout, `"id":"c2"`) {
				t.Errorf("stdout = %q, want the round's stream collected through the tee", res.Stdout)
			}
		})
	}
}

// TestClaudeRoundRunsUnwrappedByLoopWatcher pins the agent gate: only pi
// rounds tee through the loop watcher — a claude round printing the same
// identical-call stream is not killed (it holds still past where a
// watcher's kill would have landed) and exits clean.
func TestClaudeRoundRunsUnwrappedByLoopWatcher(t *testing.T) {
	newStubLog(t)
	stubBin(t, "ai-jail", `printf '%s\n' \
  '{"type":"tool_execution_start","id":"c1","toolName":"bash","args":{"command":"ls"}}' \
  '{"type":"tool_execution_start","id":"c2","toolName":"bash","args":{"command":"ls"}}' \
  '{"type":"tool_execution_start","id":"c3","toolName":"bash","args":{"command":"ls"}}'
sleep 0.3
exit 0`)
	if _, err := runJailedRound(context.Background(), jailedPiRoundEnv(), "", "claude", t.TempDir(), "round prompt"); err != nil {
		t.Fatalf("runJailedRound: %v", err)
	}
}

// TestNoDeliveryCapturedText pins the salvage extractor: the text between
// the envelope markers, outer whitespace trimmed; "" for a nil error, a
// plain error, a no-delivery wrap without an envelope, and anything past
// the end marker — the cut is a slice, never a trim of the whole error.
func TestNoDeliveryCapturedText(t *testing.T) {
	plan := "Sub-task 1 (implement, adder.go): add the adder."
	enveloped := func(text string) error {
		return fmt.Errorf("%w: hands round died on a no-delivery kill: class no-delivery: strikes\n%s\n%s\n%s",
			ErrAgentNoDelivery, noDeliveryCaptureBegin, text, noDeliveryCaptureEnd)
	}
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"nil", nil, ""},
		{"plain error", errors.New("no envelope here"), ""},
		{"sentinel without an envelope", fmt.Errorf("%w: hands round died on a no-delivery kill", ErrAgentNoDelivery), ""},
		{"unrelated error carrying stray text", errors.New("loose prose, no markers"), ""},
		{"envelope extracts the plan", enveloped(plan), plan},
		{"outer whitespace is trimmed", enveloped("\n  " + plan + "  \n"), plan},
		{"multi-line plan survives intact", enveloped("line one\nline two\nline three"), "line one\nline two\nline three"},
		{"content past the end marker is cut off", errors.New(enveloped(plan).Error() + "\ntrailer"), plan},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := NoDeliveryCapturedText(c.err); got != c.want {
				t.Errorf("NoDeliveryCapturedText(%v) = %q, want %q", c.err, got, c.want)
			}
		})
	}
}

// TestMatchesAnyDigitBoundary pins the all-digit markers' boundary rule on
// the exhausted-text scan: "402" hits "HTTP 402" and "error: 402" and a
// string-edge hit, but never the 402 inside a digit run — the live
// misclassification where a hands round's session uuid (…2a8464029e36)
// classified the round as api-exhausted. A digit-adjacent hit never masks a
// later clean one (the scan resumes past its first byte), non-digit markers
// keep the plain substring with no boundary rule, and the match stays
// case-insensitive.
func TestMatchesAnyDigitBoundary(t *testing.T) {
	cases := []struct {
		name    string
		s       string
		markers []string
		want    bool
	}{
		{"bare status hit", "error: 402", []string{"402"}, true},
		{"status in prose hits", "server said HTTP 402 today", []string{"402"}, true},
		{"string-start hit", "402 payment required", []string{"402"}, true},
		{"string-end hit", "payment required: 402", []string{"402"}, true},
		{"uuid digit run never hits", "session conv-2a8464029e36 closed", []string{"402"}, false},
		{"digit-adjacent on both sides never hits", "14022", []string{"402"}, false},
		{"swallowed occurrence never hits", "4024", []string{"402"}, false},
		{"blocked hit never masks a later clean one", "uuid 2a8464029e36 then HTTP 402", []string{"402"}, true},
		{"two adjacent runs never compose a hit", "402402", []string{"402"}, false},
		{"other four-digit statuses behave alike", "exit code 1429 recorded", []string{"429"}, false},
		{"marker after a space still hits", "exit code: 429", []string{"429"}, true},
		// The live shape, against the production marker list: a no-delivery
		// kill whose stream carries only session uuids must stay generic.
		{"production list stays deaf to uuid digit runs",
			"session conv-2a8464029e36, class no-delivery: 2 strikes",
			apiExhaustionMarkers, false},
		{"production list still hears a real exhaustion",
			"provider said HTTP 429: overloaded",
			apiExhaustionMarkers, true},
		// Non-digit markers keep the plain substring: letters cannot hide
		// inside a digit run, so there is nothing to bound.
		{"non-digit marker keeps the plain substring", "xrate limitx", []string{"rate limit"}, true},
		{"non-digit marker matches in prose", "RATE LIMIT reached for key", apiExhaustionMarkers, true},
		{"non-digit marker unbounded still matches mid-word", "quota8x", []string{"quota"}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := matchesAny(c.s, c.markers); got != c.want {
				t.Errorf("matchesAny(%q) = %v, want %v", c.s, got, c.want)
			}
		})
	}
}

// fakeCellarInstall lays out a Homebrew-shaped ai-memory install under a
// fresh temp dir and prepends the launcher's bin dir to PATH, the way
// LookPath finds the real install on the host the option targets:
// <prefix>/bin/ai-memory (symlink) -> <prefix>/Cellar/ai-memory/<version>/bin/ai-memory.
// Layout "cellar" is that supported shape; "flat" parks the resolved
// launcher outside any /Cellar/ component; "cellar-colon" is the supported
// shape under a prefix whose path carries a colon (the mount-spec guard
// must catch it at the consumer). It returns the bin dir LookPath
// hits and the brew prefix the Cellar layout resolves under — the values
// the ai-memory mounts compose from.
func fakeCellarInstall(t *testing.T, layout string) (binDir, prefix string) {
	t.Helper()
	root := t.TempDir()
	binDir = filepath.Join(root, "homebrew", "bin")
	prefix = filepath.Join(root, "homebrew")
	var real string
	switch layout {
	case "cellar":
		real = filepath.Join(prefix, "Cellar", "ai-memory", "1.2.3", "bin", "ai-memory")
	case "cellar-colon":
		// The supported shape under a prefix whose path carries a colon.
		// A colon splits a PATH entry on Unix, so the bin dir LookPath
		// hits is a clean-named dir whose launcher symlink resolves into
		// the colon prefix — the guard must fire after resolution, not
		// die at LookPath.
		prefix = filepath.Join(root, "home:brew")
		binDir = filepath.Join(root, "brewbin")
		real = filepath.Join(prefix, "Cellar", "ai-memory", "1.2.3", "bin", "ai-memory")
	case "flat":
		real = filepath.Join(root, "opt", "ai-memory", "current", "ai-memory")
	default:
		t.Fatalf("fake cellar install: unknown layout %q", layout)
	}
	if err := os.MkdirAll(filepath.Dir(real), 0o755); err != nil {
		t.Fatalf("fake ai-memory install: %v", err)
	}
	if err := os.WriteFile(real, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatalf("fake ai-memory install: %v", err)
	}
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatalf("fake ai-memory install: %v", err)
	}
	if err := os.Symlink(real, filepath.Join(binDir, "ai-memory")); err != nil {
		t.Fatalf("fake ai-memory install: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return binDir, prefix
}

// TestCodexMCPPorts pins the config-derived MCP forwarding derivation: the
// mounted codex config's [mcp_servers.<name>] url entries yield a port
// only when they name a bridgeable host loopback listener — 127.0.0.1 or
// localhost, an explicit port or the scheme default — while other loopback
// addresses (no --forward-port can bridge them), remote hosts, portless
// non-http schemes, and stdio servers (a command, no url) yield nothing;
// repeated ports dedupe; a config naming no MCP server — a fresh host's
// absent config.toml included — yields no ports and no error; and an
// unreadable config fails with the path named rather than launch a round
// whose servers would die silently.
func TestCodexMCPPorts(t *testing.T) {
	t.Run("derivation table", func(t *testing.T) {
		for _, c := range []struct {
			name      string
			config    string
			wantPorts []int
		}{
			{
				"loopback explicit port",
				"[mcp_servers.ai-memory]\nurl = \"http://127.0.0.1:45921/mcp\"\n",
				[]int{45921},
			},
			{
				"localhost spelling",
				"[mcp_servers.gateway]\nurl = 'http://localhost:45922/sse'\n",
				[]int{45922},
			},
			{
				"portless http and https derive the scheme defaults",
				"[mcp_servers.a]\nurl = \"http://127.0.0.1/v1\"\n[mcp_servers.b]\nurl = \"https://localhost/mcp\"\n",
				[]int{80, 443},
			},
			{
				"remote host never forwards",
				"[mcp_servers.remote]\nurl = \"https://selfhost.example:9999/mcp\"\n",
				nil,
			},
			{
				"unbridgeable loopback address never forwards",
				"[mcp_servers.odd]\nurl = \"http://127.0.0.2:7777/mcp\"\n",
				nil,
			},
			{
				"stdio server (a command, no url) yields nothing",
				"[mcp_servers.local]\ncommand = \"/opt/tools/serve\"\nargs = [\"--port\", \"8080\"]\n",
				nil,
			},
			{
				"url outside an mcp_servers table is not an MCP server",
				"[profile.default]\nmodel = \"glm\"\nurl = \"http://127.0.0.1:45921/v1\"\n",
				nil,
			},
			{
				"a table after the servers closes the listening window",
				"[mcp_servers.a]\nurl = \"http://127.0.0.1:45921/mcp\"\n[profile.default]\nurl = \"http://127.0.0.1:45999/v1\"\n",
				[]int{45921},
			},
			{
				"comments and blank lines are skipped",
				"# the memory integration\n\n[mcp_servers.ai-memory]\n# unreachable from the sandbox without the forward\nurl = \"http://127.0.0.1:45921/mcp\"\n",
				[]int{45921},
			},
			{
				"a trailing comment after the closing quote is cut, a # inside the value stays",
				"[mcp_servers.a]\nurl = \"http://127.0.0.1:45921/mcp\" # the memory integration\n[mcp_servers.b]\nurl = \"http://127.0.0.1:45923/mcp#frag\"\n",
				[]int{45921, 45923},
			},
			{
				"two servers on one port dedupe to one forward",
				"[mcp_servers.a]\nurl = \"http://127.0.0.1:45921/a\"\n[mcp_servers.b]\nurl = \"http://localhost:45921/b\"\n",
				[]int{45921},
			},
			{
				"two servers on distinct ports keep both, in file order",
				"[mcp_servers.a]\nurl = \"http://127.0.0.1:45921/a\"\n[mcp_servers.b]\nurl = \"http://127.0.0.1:45922/b\"\n",
				[]int{45921, 45922},
			},
			{
				"unparseable url skips silently",
				"[mcp_servers.a]\nurl = \"://not a url\"\n",
				nil,
			},
			{
				"an invalid explicit port is a parse failure: the url skips silently",
				"[mcp_servers.a]\nurl = \"http://127.0.0.1:notaport/mcp\"\n",
				nil,
			},
			{
				"portless unknown scheme yields nothing",
				"[mcp_servers.a]\nurl = \"ssh://127.0.0.1\"\n",
				nil,
			},
			{
				"an empty config yields no ports",
				"# codex config with no servers\nmodel = \"glm\"\n",
				nil,
			},
		} {
			t.Run(c.name, func(t *testing.T) {
				dir := t.TempDir()
				t.Setenv("CODEX_HOME", dir)
				if err := os.WriteFile(filepath.Join(dir, "config.toml"), []byte(c.config), 0o644); err != nil {
					t.Fatalf("write config.toml: %v", err)
				}
				ports, err := codexMCPPorts()
				if err != nil {
					t.Fatalf("codexMCPPorts: %v", err)
				}
				if !slices.Equal(ports, c.wantPorts) {
					t.Errorf("codexMCPPorts() = %v, want %v", ports, c.wantPorts)
				}
			})
		}
	})

	t.Run("absent config yields no ports and no error", func(t *testing.T) {
		t.Setenv("CODEX_HOME", t.TempDir())
		ports, err := codexMCPPorts()
		if err != nil {
			t.Fatalf("codexMCPPorts: %v", err)
		}
		if len(ports) != 0 {
			t.Errorf("codexMCPPorts() = %v, want none on a fresh host", ports)
		}
	})

	t.Run("unreadable config fails with the path named", func(t *testing.T) {
		dir := t.TempDir()
		t.Setenv("CODEX_HOME", dir)
		// A directory named config.toml is unreadable as a file — the
		// round must fail before launch, never run without its forwards.
		if err := os.MkdirAll(filepath.Join(dir, "config.toml"), 0o755); err != nil {
			t.Fatalf("mkdir config.toml: %v", err)
		}
		_, err := codexMCPPorts()
		if err == nil || !strings.Contains(err.Error(), "read codex config") || !strings.Contains(err.Error(), "config.toml") {
			t.Errorf("codexMCPPorts() err = %v, want the read failure naming the config path", err)
		}
	})
}

// TestCodexMCPPortsFromEnv pins the jailed-round builder's env-carried
// half of the MCP-forward policy: unset and empty mean the worker derived
// no ports — no forwards and no error, the load-bearing absence the
// symmetric unset and the daemon-spawn scrub keep true — while any
// malformed or non-positive part fails with the var named. The only
// legitimate writer is the worker's own export, so garbage names a bug or
// tampering and must fail the round rather than degrade into a silently
// forward-less one; a bad part fails the whole set past a valid port for
// the same reason. The happy path is pinned end to end through
// stageCodexMCPPortsEnv by TestCodexRoundForwardsConfiguredMCPPorts.
func TestCodexMCPPortsFromEnv(t *testing.T) {
	t.Run("unset and empty mean no ports and no error", func(t *testing.T) {
		old, had := os.LookupEnv(config.CodexMCPPortsEnv)
		t.Cleanup(func() {
			if had {
				os.Setenv(config.CodexMCPPortsEnv, old)
			} else {
				os.Unsetenv(config.CodexMCPPortsEnv)
			}
		})
		os.Unsetenv(config.CodexMCPPortsEnv)
		ports, err := codexMCPPortsFromEnv()
		if err != nil || len(ports) != 0 {
			t.Errorf("codexMCPPortsFromEnv() with the var unset = (%v, %v), want no ports and no error", ports, err)
		}
		t.Setenv(config.CodexMCPPortsEnv, "")
		ports, err = codexMCPPortsFromEnv()
		if err != nil || len(ports) != 0 {
			t.Errorf("codexMCPPortsFromEnv() with the var empty = (%v, %v), want no ports and no error", ports, err)
		}
	})

	t.Run("a malformed or non-positive part fails with the var named", func(t *testing.T) {
		for _, c := range []struct {
			name string
			env  string
		}{
			{"garbage", "garbage"},
			{"a bad part fails the whole set past a valid port", "45921,x"},
			{"zero is not a port", "0"},
			{"negative is not a port", "-5"},
		} {
			t.Run(c.name, func(t *testing.T) {
				t.Setenv(config.CodexMCPPortsEnv, c.env)
				ports, err := codexMCPPortsFromEnv()
				if err == nil || !strings.Contains(err.Error(), config.CodexMCPPortsEnv) {
					t.Errorf("codexMCPPortsFromEnv(%s=%q) = (%v, %v), want a failure naming %s", config.CodexMCPPortsEnv, c.env, ports, err, config.CodexMCPPortsEnv)
				}
			})
		}
	})
}

// forwardPortArgs collects the values of every --forward-port pair in an
// ai-jail argv, in order — the shape the MCP-forward and dedupe pins
// assert on.
func forwardPortArgs(args []string) []string {
	var ports []string
	for i := 0; i+1 < len(args); i++ {
		if args[i] == "--forward-port" {
			ports = append(ports, args[i+1])
		}
	}
	return ports
}

// stageCodexMCPPortsEnv derives the staged CODEX_HOME config's MCP ports
// through the exported resolution and exports them the way runWorker does
// at worker start (comma-joined on the env var) — the only channel the
// jailed-round builder reads: the derivation is worker-side by design
// (the mounted config.toml is round-writable), so a round-level test
// without the export leaves the config-derived half of the forwarding
// policy dead.
func stageCodexMCPPortsEnv(t *testing.T) {
	t.Helper()
	ports, err := CodexMCPPorts()
	if err != nil {
		t.Fatalf("CodexMCPPorts: %v", err)
	}
	parts := make([]string, len(ports))
	for i, p := range ports {
		parts[i] = strconv.Itoa(p)
	}
	t.Setenv(config.CodexMCPPortsEnv, strings.Join(parts, ","))
}

// TestCodexRoundForwardsConfiguredMCPPorts pins the jailed codex round's
// MCP policy end to end: the loopback ports the mounted config.toml
// declares are the only MCP forwards the argv carries — derived, never a
// hardcoded or ambient port — a port a staged provider URL already
// forwards is not granted twice, and a config naming no server adds no
// forward while the ~/.codex state mount itself stays present (auth and
// rollout tracking ride it regardless).
func TestCodexRoundForwardsConfiguredMCPPorts(t *testing.T) {
	t.Run("config-declared loopback ports ride the argv", func(t *testing.T) {
		scrubBugFilingEnv(t)
		home := t.TempDir()
		t.Setenv("CODEX_HOME", home)
		cfg := "# the host's memory integration\n\n[mcp_servers.ai-memory]\nurl = \"http://127.0.0.1:45921/mcp\"\n\n[mcp_servers.gateway]\nurl = \"http://localhost:45922/sse\"\n\n[profile.default]\nmodel = \"glm\"\nurl = \"https://not-a-listener.example\"\n"
		if err := os.WriteFile(filepath.Join(home, "config.toml"), []byte(cfg), 0o644); err != nil {
			t.Fatalf("write config.toml: %v", err)
		}
		stageCodexMCPPortsEnv(t)
		t.Setenv("DAEDALUS_AGENT", "codex")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		if got := forwardPortArgs(calls[0].Args); !slices.Equal(got, []string{"45921", "45922"}) {
			t.Errorf("forward ports = %v, want exactly the two config-derived ones", got)
		}
		if !argvCarriesPair(calls[0].Args, "--rw-map", home+":"+home) {
			t.Errorf("argv %v must keep the codex state mount", calls[0].Args)
		}
	})

	t.Run("a staged provider port is not forwarded twice", func(t *testing.T) {
		scrubBugFilingEnv(t)
		codexTestEnv(t)
		dir, err := codexStateDir()
		if err != nil {
			t.Fatalf("codexStateDir: %v", err)
		}
		cfg := "[mcp_servers.ai-memory]\nurl = \"http://127.0.0.1:45923/mcp\"\n[mcp_servers.other]\nurl = \"http://127.0.0.1:45924/mcp\"\n"
		if err := os.WriteFile(filepath.Join(dir, "config.toml"), []byte(cfg), 0o644); err != nil {
			t.Fatalf("write config.toml: %v", err)
		}
		stageCodexMCPPortsEnv(t)
		t.Setenv("DAEDALUS_AGENT", "codex")
		t.Setenv("OPENAI_BASE_URL", "http://127.0.0.1:45923/v1")
		t.Setenv("OPENAI_API_KEY", "sk-local")
		t.Setenv("OPENAI_MODEL", "glm-selfhost")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		// 45923 is already forwarded by the staged provider URL's grant;
		// the config-declared server on the same listener must not mint a
		// second one. 45924 rides only because the config declares it.
		if got := forwardPortArgs(calls[0].Args); !slices.Equal(got, []string{"45923", "45924"}) {
			t.Errorf("forward ports = %v, want 45923 once (staged) plus 45924 (config-declared)", got)
		}
	})

	t.Run("no declaration adds no forward, state mount stays", func(t *testing.T) {
		scrubBugFilingEnv(t)
		// Off-shape hygiene: a stale worker export on the host would mint
		// forwards the un-declaring config never named, and an armed
		// ai-memory export would break the exact argv — empty means off.
		t.Setenv(config.CodexMCPPortsEnv, "")
		t.Setenv(config.AIMemoryStateEnv, "")
		cxMount := codexTestEnv(t)
		t.Setenv("DAEDALUS_AGENT", "codex")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		if got := forwardPortArgs(calls[0].Args); len(got) != 0 {
			t.Errorf("forward ports = %v, want none — a config naming no MCP server grants nothing", got)
		}
		assertArgs(t, calls[0].Args, slices.Concat(
			[]string{"--worktree", "--no-save-config", "--allow-host", "api.openai.com"},
			roundEnvRiders(calls[0].Env),
			[]string{"--mask",
				".claude/settings.json",
				"--mask",
				".claude/settings.local.json",
				"--mask",
				homeClaudeMask(t)},
			cxMount,
			[]string{"--", "codex", "exec", "--dangerously-bypass-approvals-and-sandbox"},
		), "ai-jail")
	})
}

// TestAIMemoryJailMounts pins the jailed ai-memory option's mount
// resolution: the installed command resolves through LookPath and its
// symlinks, a Homebrew Cellar install is recognized by its /Cellar/ marker
// and maps the whole brew prefix read-only at its host path (the launcher
// is a symlink into Cellar, and the Cellar tool may need the prefix's own
// interpreters), the state dir maps read-write at its host path and is
// created before spawn (the mount needs a real target), and every other
// layout — and a colon in either path — fails with the offending path
// named rather than launch a round known to be missing the command.
func TestAIMemoryJailMounts(t *testing.T) {
	t.Run("cellar install maps the prefix and the state dir", func(t *testing.T) {
		_, prefix := fakeCellarInstall(t, "cellar")
		stateDir := filepath.Join(t.TempDir(), "ai-memory-store")
		args, err := aiMemoryJailMounts(stateDir)
		if err != nil {
			t.Fatalf("aiMemoryJailMounts: %v", err)
		}
		want := []string{"--map", prefix + ":" + prefix, "--rw-map", stateDir + ":" + stateDir}
		if !slices.Equal(args, want) {
			t.Errorf("aiMemoryJailMounts() = %v, want %v", args, want)
		}
		if info, err := os.Stat(stateDir); err != nil || !info.IsDir() {
			t.Errorf("ai-memory state dir stat err = %v, want the dir created before spawn", err)
		}
	})

	t.Run("non-cellar layout rejected", func(t *testing.T) {
		fakeCellarInstall(t, "flat")
		if _, err := aiMemoryJailMounts(filepath.Join(t.TempDir(), "store")); err == nil ||
			!strings.Contains(err.Error(), "does not match") || !strings.Contains(err.Error(), "Cellar") {
			t.Errorf("aiMemoryJailMounts() err = %v, want a layout rejection naming the supported shape", err)
		}
	})

	t.Run("missing command rejected", func(t *testing.T) {
		t.Setenv("PATH", t.TempDir())
		if _, err := aiMemoryJailMounts(filepath.Join(t.TempDir(), "store")); err == nil ||
			!strings.Contains(err.Error(), "resolve ai-memory on PATH") {
			t.Errorf("aiMemoryJailMounts() err = %v, want a PATH resolution failure", err)
		}
	})

	t.Run("colon in the state dir rejected", func(t *testing.T) {
		fakeCellarInstall(t, "cellar")
		stateDir := filepath.Join(t.TempDir(), "weird:store")
		if _, err := aiMemoryJailMounts(stateDir); err == nil || !strings.Contains(err.Error(), "must not contain") {
			t.Errorf("aiMemoryJailMounts() err = %v, want the colon-guard rejection (the config load rejects it too; this is the consumer's defense in depth)", err)
		}
	})

	t.Run("colon in the brew prefix rejected", func(t *testing.T) {
		fakeCellarInstall(t, "cellar-colon")
		if _, err := aiMemoryJailMounts(filepath.Join(t.TempDir(), "store")); err == nil ||
			!strings.Contains(err.Error(), "ai-memory prefix") || !strings.Contains(err.Error(), "must not contain") {
			t.Errorf("aiMemoryJailMounts() err = %v, want the prefix's colon-guard rejection (the --map spec composes from it)", err)
		}
	})
}

// TestRunJailedAIMemoryOption pins the option's arming at the round level:
// an armed round (DAEDALUS_AI_MEMORY_STATE exported, the worker's
// config-driven channel) mounts the command and its store for any agent —
// memory is a capability of the shared launcher, not an agent branch — a
// round whose option is armed but whose command cannot resolve fails
// before launch (an armed option never degrades into a silently
// memory-less round), and an unarmed round's argv carries no program map
// at all (the absence is load-bearing; every pre-existing exact-argv pin
// runs with the var scrubbed and pins the off shape byte for byte). No
// test here or elsewhere invokes ai-memory: the stubs stand in for the
// jail and the agent, and the command is never executed.
func TestRunJailedAIMemoryOption(t *testing.T) {
	t.Run("armed round mounts the command for claude and codex", func(t *testing.T) {
		for _, agent := range []string{"claude", "codex"} {
			t.Run(agent, func(t *testing.T) {
				scrubBugFilingEnv(t)
				if agent == "codex" {
					codexTestEnv(t)
				}
				_, prefix := fakeCellarInstall(t, "cellar")
				stateDir := filepath.Join(t.TempDir(), "ai-memory-store")
				t.Setenv(config.AIMemoryStateEnv, stateDir)
				t.Setenv("DAEDALUS_AGENT", agent)
				log := newStubLog(t)
				stubBin(t, "ai-jail", "exit 0")

				if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
					WorktreePath: t.TempDir(),
					Prompt:       "fix the bug",
				}); err != nil {
					t.Fatalf("RunJailedAgentActivity: %v", err)
				}

				calls := readCalls(t, log)
				if len(calls) != 1 {
					t.Fatalf("ai-jail called %d times, want 1", len(calls))
				}
				if !argvCarriesPair(calls[0].Args, "--map", prefix+":"+prefix) {
					t.Errorf("%s argv %v must map the brew prefix read-only", agent, calls[0].Args)
				}
				if !argvCarriesPair(calls[0].Args, "--rw-map", stateDir+":"+stateDir) {
					t.Errorf("%s argv %v must map the state dir read-write", agent, calls[0].Args)
				}
				if len(forwardPortArgs(calls[0].Args)) != 0 {
					t.Errorf("%s argv %v forwards ports; the armed option rides the command interface only — never a port for ai-memory", agent, calls[0].Args)
				}
			})
		}
	})

	t.Run("armed but unresolvable fails before launch", func(t *testing.T) {
		scrubBugFilingEnv(t)
		t.Setenv("PATH", t.TempDir())
		t.Setenv(config.AIMemoryStateEnv, filepath.Join(t.TempDir(), "ai-memory-store"))
		t.Setenv("DAEDALUS_AGENT", "claude")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		})
		if err == nil || !strings.Contains(err.Error(), "resolve ai-memory on PATH") {
			t.Fatalf("RunJailedAgentActivity error = %v, want the armed option's resolution failure", err)
		}
		if _, statErr := os.Stat(log); !os.IsNotExist(statErr) {
			calls := readCalls(t, log)
			t.Errorf("ai-jail called %d times, want the round failed before launch (%v)", len(calls), calls)
		}
	})

	t.Run("unarmed round maps no program", func(t *testing.T) {
		scrubBugFilingEnv(t)
		// Off-shape hygiene, same as the exact-argv MCP pin: empty means
		// off for both worker exports.
		t.Setenv(config.CodexMCPPortsEnv, "")
		t.Setenv(config.AIMemoryStateEnv, "")
		t.Setenv("DAEDALUS_AGENT", "claude")
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}

		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		if slices.Contains(calls[0].Args, "--map") {
			t.Errorf("unarmed argv %v carries a program map; off must stay byte-identical to the historical shape", calls[0].Args)
		}
	})
}

// TestFinalOutputLine pins the exit-0 classifier's line selection: the
// last NON-EMPTY line of the captured output, trimmed — blank and
// whitespace-only trailing lines never mask the real final line, and a
// stream of nothing answers empty.
func TestFinalOutputLine(t *testing.T) {
	for _, c := range []struct {
		name string
		out  string
		want string
	}{
		{"single line with its newline", "work done\n", "work done"},
		{"single line without its newline", "work done", "work done"},
		{"the last of several lines", "noise\nrmcp: transport died\nwork finished\n", "work finished"},
		{"trailing blank lines never mask the final line", "work finished\n\n\n", "work finished"},
		{"whitespace-only trailing line skipped", "work finished\n   \n", "work finished"},
		{"the final line is trimmed", "earlier\n\tlast words  \n", "last words"},
		{"carriage returns trim with the whitespace", "work done\r\n", "work done"},
		{"empty output", "", ""},
		{"newlines only", "\n\n", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := finalOutputLine(c.out); got != c.want {
				t.Errorf("finalOutputLine(%q) = %q, want %q", c.out, got, c.want)
			}
		})
	}
}

// TestFailureTail pins the rendered-failure trimming: output under the cap
// rides verbatim; output over the cap answers the last maxFailureTailBytes
// bytes advanced to the first newline so the first kept line is whole — the
// multi-KB ai-jail access-report banner is head noise and never masks the
// exit-time error line at the tail.
func TestFailureTail(t *testing.T) {
	for _, c := range []struct {
		name string
		out  string
		want string
	}{
		{"short output rides verbatim", "tiny", "tiny"},
		{"empty output", "", ""},
		{"exactly at the cap is unchanged", strings.Repeat("a", maxFailureTailBytes), strings.Repeat("a", maxFailureTailBytes)},
		{"over the cap cut mid-line keeps the whole first kept line", strings.Repeat("z", maxFailureTailBytes) + "alpha\nbeta\n", "beta\n"},
		{"over the cap with no newline returns the whole tail", strings.Repeat("w", maxFailureTailBytes+5), strings.Repeat("w", maxFailureTailBytes)},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := failureTail(c.out); got != c.want {
				t.Errorf("failureTail(%q) = %q, want %q", c.out, got, c.want)
			}
		})
	}
}

// TestCodexRoundIntegrationClassification pins the local-integration face
// of the plain-text classification: a round that ENDS on its MCP transport
// death is ErrAgentIntegration — its own sentinel, no ErrAPIExhausted
// membership, so no failover, no dry-hold, no quota heartbeat — with the
// captured output carried verbatim and the integration kind on the typed
// face; mid-stream integration noise beside completed work stays a healthy
// round (the recorded 2026-11-15 shape: codex reported the transport
// failure and finished anyway); a genuine provider error still ending on
// its marker stays ErrAPIExhausted byte-identically; and on the failed
// (nonzero-exit) path the integration markers outrank the exhaustion text
// scan only when they own the final line — mid-output integration noise
// beside a provider death stays exhaustion, the recorded provider shape.
func TestCodexRoundIntegrationClassification(t *testing.T) {
	stage := func(t *testing.T, body string) (jailResult, error) {
		t.Helper()
		scrubBugFilingEnv(t)
		codexTestEnv(t)
		t.Setenv("DAEDALUS_AGENT", "codex")
		newStubLog(t)
		stubBin(t, "ai-jail", body)
		return runJailed(context.Background(), "codex", t.TempDir(), "do things")
	}

	t.Run("clean exit ending on the transport death is the integration face", func(t *testing.T) {
		res, err := stage(t, "printf 'worked on the task\nrmcp: http request failed for http://127.0.0.1:45921/mcp\nTransport channel closed\n'; exit 0")
		if err == nil {
			t.Fatal("runJailed = nil error, want the integration face")
		}
		if !errors.Is(err, ErrAgentIntegration) {
			t.Errorf("error = %v, want ErrAgentIntegration on the chain", err)
		}
		if errors.Is(err, ErrAPIExhausted) {
			t.Errorf("error = %v must carry no ErrAPIExhausted membership — an MCP transport death joins no provider remediation family", err)
		}
		if kind, ok := apiErrorKind(err); !ok || kind != APIIntegrationSetup {
			t.Errorf("apiErrorKind = (%d, %v), want (APIIntegrationSetup, true)", kind, ok)
		}
		for _, want := range []string{
			"not a provider error",
			"codex round lost a local integration",
			"http request failed",
			"Transport channel closed",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q should contain %q — the captured diagnostic rides the face", err, want)
			}
		}
		if !strings.Contains(res.Stdout, "worked on the task") {
			t.Errorf("result stdout = %q, want the round's output returned beside the error", res.Stdout)
		}
	})

	t.Run("mid-stream integration noise beside completed work stays healthy", func(t *testing.T) {
		res, err := stage(t, "printf 'rmcp: transport channel closed against http://127.0.0.1:45921/mcp\nThe task is complete.\n'; exit 0")
		if err != nil {
			t.Fatalf("runJailed error = %v, want the recorded healthy shape (the round reported the failure and finished)", err)
		}
		if !strings.Contains(res.Stdout, "The task is complete.") {
			t.Errorf("result stdout = %q, want the full output preserved", res.Stdout)
		}
	})

	t.Run("a provider marker quoted mid-output never mints exhaustion", func(t *testing.T) {
		// The forge in miniature: an agent-authored diff or review prose
		// quoting a litellm line is output the round carried, not a face it
		// ended on — the whole-output match would have classified exactly
		// this as a dead provider.
		res, err := stage(t, "printf 'the fix removes the retry loop\n- litellm.ratelimiterror: 429 handling\n+ a single backoff helper\nDone.\n'; exit 0")
		if err != nil {
			t.Fatalf("runJailed error = %v, want a healthy round — a quoted marker line is not a failure face", err)
		}
		if !strings.Contains(res.Stdout, "Done.") {
			t.Errorf("result stdout = %q, want the full output preserved", res.Stdout)
		}
	})

	t.Run("a provider error ending on its marker stays exhaustion", func(t *testing.T) {
		_, err := stage(t, "printf 'half the work done\nlitellm.ratelimiterror: 429\n'; exit 0")
		if !errors.Is(err, ErrAPIExhausted) {
			t.Fatalf("error = %v, want ErrAPIExhausted — the narrowing must not soften a genuine provider failure", err)
		}
		if errors.Is(err, ErrAgentIntegration) {
			t.Errorf("error = %v must carry no ErrAgentIntegration membership", err)
		}
		if !strings.Contains(err.Error(), "codex round reported an api error and exited clean") {
			t.Errorf("error = %q, want the historical clean-exit classification", err)
		}
	})

	t.Run("integration outranks exhaustion on the same final line", func(t *testing.T) {
		_, err := stage(t, "printf 'litellm.ratelimiterror: 429 mid-round\nrmcp transport died: litellm.internalservererror\n'; exit 0")
		if !errors.Is(err, ErrAgentIntegration) {
			t.Fatalf("error = %v, want the integration face — a final line in both marker sets is the integration's", err)
		}
		if errors.Is(err, ErrAPIExhausted) {
			t.Errorf("error = %v must carry no ErrAPIExhausted membership", err)
		}
	})

	t.Run("failed round ending on the transport death is the integration face", func(t *testing.T) {
		_, err := stage(t, "printf 'rmcp: http request failed\nTransport channel closed\n'; exit 3")
		if !errors.Is(err, ErrAgentIntegration) {
			t.Fatalf("error = %v, want ErrAgentIntegration — the failed path holds the same final-line rule", err)
		}
		if errors.Is(err, ErrAPIExhausted) {
			t.Errorf("error = %v must carry no ErrAPIExhausted membership", err)
		}
	})

	t.Run("mid-output integration noise beside a provider death stays exhaustion", func(t *testing.T) {
		_, err := stage(t, "printf 'rmcp: transport channel closed mid-round\n' >&2; printf 'litellm.ratelimiterror: 429\n' >&2; exit 7")
		if !errors.Is(err, ErrAPIExhausted) {
			t.Fatalf("error = %v, want ErrAPIExhausted — a provider death owns its round even with integration noise earlier in the stream", err)
		}
		if errors.Is(err, ErrAgentIntegration) {
			t.Errorf("error = %v must carry no ErrAgentIntegration membership — the final line names the provider, not the integration", err)
		}
	})

	t.Run("captured integration diagnostics render redacted", func(t *testing.T) {
		_, err := stage(t, "printf 'env dump: ANTHROPIC_API_KEY=sk-longfixturedeadbeef42\nworked on the task\nrmcp: http request failed\nTransport channel closed\n'; exit 0")
		if !errors.Is(err, ErrAgentIntegration) {
			t.Fatalf("error = %v, want ErrAgentIntegration", err)
		}
		if strings.Contains(err.Error(), "sk-longfixturedeadbeef42") {
			t.Errorf("rendered integration face carries a credential value: %q", err.Error())
		}
		for _, want := range []string{
			"ANTHROPIC_API_KEY=***REDACTED***",
			"Transport channel closed",
			"worked on the task",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("rendered integration face %q should contain %q — credential masked, diagnostics preserved", err.Error(), want)
			}
		}
	})

	t.Run("a plain-text 401 rejection classifies nothing", func(t *testing.T) {
		// The auth/config category is a structured-report verdict: the
		// recorded 401 rode a claude result event. Plain output that merely
		// quotes a rejection line has no structured report behind it, so
		// like every unstructured text it mints no category — the round
		// stays the ordinary bounded failure it was, its evidence carried
		// verbatim (credentials masked). No exhaustion: a credential
		// refusal is not a capacity state, and "401" is in no marker set.
		_, err := stage(t, "printf 'Failed to authenticate. API Error: 401 Missing Authentication header\n'; exit 4")
		if err == nil {
			t.Fatal("runJailed = nil error, want the ordinary failure")
		}
		for _, family := range []error{ErrAPIExhausted, ErrAgentIntegration} {
			if errors.Is(err, family) {
				t.Errorf("error = %v must carry no %v membership — a quoted rejection line classifies nothing on the plain-text path", err, family)
			}
		}
		if kind, ok := apiErrorKind(err); ok {
			t.Errorf("apiErrorKind = (%d, true), want no kind — ambiguous text never mints a category", kind)
		}
		if !strings.Contains(err.Error(), "401 Missing Authentication header") {
			t.Errorf("error %q should keep the evidence verbatim", err)
		}
	})
}

// TestOpencodeRoundAPIErrorFace pins the bare provider face of the failed
// (nonzero-exit) round classification: opencode carries no structured
// report (agentAPIError answers none for it), so its death face is read
// from the output text — and the recorded live shape, an ANSI-colored bare
// "Error: Provider returned error" with no status code and no litellm
// class, joins the provider family through the apiErrorTextMarkers scan:
// ErrAPIExhausted on the chain with the exhaustion kind on the typed face
// (failover, quota heartbeats, park past the ceiling — the documented
// `daedalus continue` contract). The color escapes ride the face verbatim
// — the match is a lowercased substring they cannot break — and the
// rendered reason leads with the death line itself, not with ai-jail's
// access-report banner.
func TestOpencodeRoundAPIErrorFace(t *testing.T) {
	scrubBugFilingEnv(t)
	opencodeTestEnv(t)
	newStubLog(t)
	stubBin(t, "ai-jail", `printf '%s\n' '▸ Landlock: fully enforced'
printf '%s\n' '- [ERROR] OPEN: host environment variable PATH'
printf '%s\n' 'User-approved host environment names: none'
printf '\033[91m\033[1mError: Provider returned error\033[0m\n'
exit 1`)
	t.Setenv("DAEDALUS_AGENT", "opencode")

	_, err := runJailed(context.Background(), "opencode", t.TempDir(), "do things")
	if err == nil {
		t.Fatal("runJailed = nil error, want the exhaustion classification")
	}
	if !errors.Is(err, ErrAPIExhausted) {
		t.Fatalf("error = %v, want ErrAPIExhausted — the bare provider face joins the family once its marker is listed", err)
	}
	if kind, ok := apiErrorKind(err); !ok || kind != APIExhausted {
		t.Errorf("apiErrorKind = (%d, %v), want (APIExhausted, true) — the kind rides the typed face to the workflow dispatch", kind, ok)
	}
	face := "\x1b[91m\x1b[1mError: Provider returned error\x1b[0m"
	if !strings.Contains(err.Error(), "exit status 1: "+face+": ") {
		t.Errorf("rendered reason %q should lead with the death face right after the wrap prefix, before any banner content", err.Error())
	}
	if !strings.Contains(err.Error(), "[ERROR] OPEN: host environment variable PATH") {
		t.Errorf("rendered reason %q should keep the banner content below the death face for diagnosis", err.Error())
	}
}

// TestJailedRoundFailureLeadsWithDeathLine pins the reason composition of
// the failed-round wraps on a face matching no marker (the plain wrap, and
// its exhaustion twin beside it): the rendered failure leads with the
// round's final output line ahead of the failureTail remainder, so a round
// that died at its first provider call leads its workflow failure reason
// with the death face instead of ai-jail's access-report banner — the
// [ERROR]-tagged advisory lines read as a jail failure when they lead, and
// the actual cause is the last line. The banner stays in the message below
// the death line for diagnosis.
func TestJailedRoundFailureLeadsWithDeathLine(t *testing.T) {
	scrubBugFilingEnv(t)
	opencodeTestEnv(t)
	newStubLog(t)
	stubBin(t, "ai-jail", `printf '%s\n' '▸ Landlock: fully enforced'
printf '%s\n' '- [ERROR] OPEN: host environment variable PATH'
printf '%s\n' 'User-approved host environment names: none'
printf '%s\n' 'Error: unrecognized death face'
exit 1`)
	t.Setenv("DAEDALUS_AGENT", "opencode")

	_, err := runJailed(context.Background(), "opencode", t.TempDir(), "do things")
	if err == nil {
		t.Fatal("runJailed = nil error, want the plain failure wrap")
	}
	if errors.Is(err, ErrAPIExhausted) {
		t.Fatalf("error = %v must carry no ErrAPIExhausted — a face matching no marker stays the plain wrap this pin composes", err)
	}
	if !strings.HasPrefix(err.Error(), "ai-jail agent run: exit status 1: Error: unrecognized death face: ") {
		t.Errorf("plain wrap %q should lead with the death line right after the wrap prefix", err.Error())
	}
	if !strings.Contains(err.Error(), "[ERROR] OPEN: host environment variable PATH") {
		t.Errorf("plain wrap %q should keep the banner content below the death line for diagnosis", err.Error())
	}
}

// TestPlainHTTPEgressWarns pins the Q1→B staging warn: a plain-http
// provider base URL granted through the filtered proxy's allow-host
// channel is the 405 wall's own staging shape — the CONNECT-only proxy
// answers a plain-http dial to an allowed host 405 before any provider
// code runs — so staging warns (never refuses; egress enforcement stays
// single-sourced in ai-jail) naming the scheme, the host, and the
// limitation. A loopback target stages as a --forward-port TCP bridge,
// method-agnostic, and never warns; nor does an https URL, a host the
// derivation never granted, or a URL value already warned (the
// OPENAI_BASE_URL/OPENAI_API_BASE pair a stage keeps in lockstep warns
// once).
func TestPlainHTTPEgressWarns(t *testing.T) {
	// The composed face — grants derived from the env exactly as the
	// staging call site does (jailEgressHosts then plainHTTPEgressWarns).
	t.Run("a plain-http url on a granted host warns once", func(t *testing.T) {
		env := []string{"OPENAI_BASE_URL=http://maestro.example:8090/v1", "OPENAI_API_KEY=sk", "OPENAI_MODEL=qwen4"}
		hosts, private, ports, err := jailEgressHosts(env, "codex", "")
		if err != nil {
			t.Fatalf("jailEgressHosts: %v", err)
		}
		if !slices.Equal(hosts, []string{"maestro.example"}) || len(private) != 0 || len(ports) != 0 {
			t.Fatalf("jailEgressHosts = (%v, %v, %v), want the host grant the warn rides", hosts, private, ports)
		}
		warns := plainHTTPEgressWarns(env, hosts, private)
		if len(warns) != 1 {
			t.Fatalf("plainHTTPEgressWarns = %v, want exactly one line", warns)
		}
		for _, want := range []string{"OPENAI_BASE_URL", "http://maestro.example:8090/v1", "405", "CONNECT-only"} {
			if !strings.Contains(warns[0], want) {
				t.Errorf("warning %q lacks %q — the line must name the var, the URL, and the proxy's method wall", warns[0], want)
			}
		}
	})

	t.Run("a loopback target never warns", func(t *testing.T) {
		env := []string{"OPENAI_BASE_URL=http://127.0.0.1:7778/v1", "OPENAI_API_KEY=sk"}
		hosts, private, ports, err := jailEgressHosts(env, "codex", "")
		if err != nil {
			t.Fatalf("jailEgressHosts: %v", err)
		}
		if len(hosts) != 0 || len(private) != 0 || !slices.Equal(ports, []int{7778}) {
			t.Fatalf("jailEgressHosts = (%v, %v, %v), want the forward-port channel alone", hosts, private, ports)
		}
		if warns := plainHTTPEgressWarns(env, hosts, private); len(warns) != 0 {
			t.Errorf("plainHTTPEgressWarns = %v, want none — the TCP bridge is method-agnostic", warns)
		}
	})

	t.Run("an anthropic url warns naming its var", func(t *testing.T) {
		env := []string{"ANTHROPIC_BASE_URL=http://relay.example/v1", "ANTHROPIC_API_KEY=sk"}
		hosts, private, _, err := jailEgressHosts(env, "claude", "")
		if err != nil {
			t.Fatalf("jailEgressHosts: %v", err)
		}
		warns := plainHTTPEgressWarns(env, hosts, private)
		if len(warns) != 1 || !strings.Contains(warns[0], "ANTHROPIC_BASE_URL") || !strings.Contains(warns[0], "http://relay.example/v1") {
			t.Errorf("plainHTTPEgressWarns = %v, want one line naming ANTHROPIC_BASE_URL and the URL", warns)
		}
	})

	// The direct face — the warn's own gates, no derivation involved.
	t.Run("the warn gates", func(t *testing.T) {
		cases := []struct {
			name  string
			env   []string
			hosts []string
			want  int
		}{
			{"an https url never warns", []string{"OPENAI_BASE_URL=https://selfhost.example/v1"}, []string{"selfhost.example"}, 0},
			{"a host the derivation never granted stays silent", []string{"OPENAI_BASE_URL=http://other.example/v1"}, []string{"api.openai.com"}, 0},
			{"no staged provider url warns nothing", []string{"OPENAI_API_KEY=sk"}, []string{"api.openai.com"}, 0},
			{"the lockstep base/api-base pair warns once", []string{"OPENAI_BASE_URL=http://same.example/v1", "OPENAI_API_BASE=http://same.example/v1"}, []string{"same.example"}, 1},
			{"distinct url values warn each", []string{"OPENAI_BASE_URL=http://one.example/v1", "OPENAI_API_BASE=http://two.example/v1"}, []string{"one.example", "two.example"}, 2},
		}
		for _, tc := range cases {
			warns := plainHTTPEgressWarns(tc.env, tc.hosts, nil)
			if len(warns) != tc.want {
				t.Errorf("%s: plainHTTPEgressWarns = %v, want %d lines", tc.name, warns, tc.want)
			}
		}
	})
}
