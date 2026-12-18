package main

import (
	"os/exec"
	"testing"

	historypb "go.temporal.io/api/history/v1"

	"github.com/ozzono/daedalus/internal/workflows"
)

// TestContinueAgent pins the continue-time agent resolver: an explicit
// -cli override wins; the original run's recorded agent carries (the
// documented inheritance — the same site the branch prefix rides); an
// unset original (a pre-field run, or one whose rounds rode the worker's
// DAEDALUS_AGENT) pins the continue-time config's agent, so the pinned
// choice travels in this input and every later continue inherits it
// instead of silently re-drifting with worker restarts.
func TestContinueAgent(t *testing.T) {
	for _, c := range []struct {
		name        string
		cliOverride string
		prevAgent   string
		configAgent string
		want        string
	}{
		{"the explicit override wins", "pi", "hands", "opencode", "pi"},
		{"the original run's agent carries over a drifted config", "", "hands", "opencode", "hands"},
		{"an unset original pins the config's agent", "", "", "opencode", "opencode"},
		{"an unset original with an unset config stays unset", "", "", "", ""},
		{"the override wins over an empty original", "codex", "", "hands", "codex"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := continueAgent(c.cliOverride, c.prevAgent, c.configAgent); got != c.want {
				t.Errorf("continueAgent(%q, %q, %q) = %q, want %q", c.cliOverride, c.prevAgent, c.configAgent, got, c.want)
			}
		})
	}
}

// TestContinuePipelineAgentInheritance pins the inheritance at the dispatch
// itself: the restarted run's input carries the original run's recorded
// agent — not the continue-time config's — so a config `agent:` flip
// between the original run and the continue can never silently switch the
// continued run's agent (the live defect across the freshness-wedge
// continuations: hands → opencode). An explicit -cli on the continue
// invocation overrides the inherited value, and a pre-field original
// (empty Agent in the started input) resolves through the continue-time
// config exactly like a fresh run.
func TestContinuePipelineAgentInheritance(t *testing.T) {
	repo := initGitRepo(t)
	git := func(args ...string) {
		t.Helper()
		full := append([]string{"-C", repo, "-c", "user.email=test@example.com", "-c", "user.name=test"}, args...)
		if out, err := exec.Command("git", full...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	// The preserved aborted branch is verifyBranch's precondition — the
	// resume path's own gate, not this pin's subject.
	git("commit", "--allow-empty", "--quiet", "-m", "seed")
	git("branch", "aborted/issue-42")

	// continueRun dispatches a continue of workflow wf whose original input
	// carried prevAgent, under a harness config whose agent is
	// configAgent, with (or without) the -cli override. It returns the
	// input the restart was dispatched with.
	continueRun := func(t *testing.T, prevAgent, configAgent, cliOverride string) workflows.PipelineInput {
		t.Helper()
		prior := workflows.PipelineInput{
			RepoPath:   repo,
			IssueID:    "42",
			Prompt:     "implement the feature",
			BaseBranch: "aborted/issue-42",
			Agent:      prevAgent,
		}
		fake := &continueFrontend{histories: map[string][]*historypb.HistoryEvent{
			"wf": {startedInputEvent(t, prior)},
		}}
		cfgYAML := ""
		if configAgent != "" {
			cfgYAML = "agent: " + configAgent + "\n"
		}
		cfg := serveContinueFakeConfig(t, fake, cfgYAML)
		captureStdout(t, func() {
			if err := continuePipeline(cfg, "wf", "carry on", true, cliOverride); err != nil {
				t.Fatalf("continuePipeline: %v", err)
			}
		})
		if len(fake.starts) != 1 {
			t.Fatalf("continue issued %d starts, want 1", len(fake.starts))
		}
		return dispatchedInput(t, fake.starts[0])
	}

	t.Run("the continued run keeps the original run's agent", func(t *testing.T) {
		got := continueRun(t, "hands", "opencode", "")
		if got.Agent != "hands" {
			t.Errorf("dispatched Agent = %q, want the original run's hands — a config agent flip must not silently switch the continued run", got.Agent)
		}
	})

	t.Run("an explicit -cli on the continue overrides the inheritance", func(t *testing.T) {
		got := continueRun(t, "hands", "opencode", "pi")
		if got.Agent != "pi" {
			t.Errorf("dispatched Agent = %q, want the explicit pi override", got.Agent)
		}
	})

	t.Run("a pre-field original resolves through the continue-time config", func(t *testing.T) {
		got := continueRun(t, "", "opencode", "")
		if got.Agent != "opencode" {
			t.Errorf("dispatched Agent = %q, want the config's opencode — an unset original pins the continue-time config's agent, so the choice travels and later continues inherit it", got.Agent)
		}
	})
}
