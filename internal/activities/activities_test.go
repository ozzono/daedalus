package activities

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/ozzono/daedalus/internal/config"
)

// stubCall records one invocation of a stubbed binary: its working directory,
// the arguments it was called with, what it received on stdin, and select
// environment variables.
type stubCall struct {
	Cwd   string
	Args  []string
	Stdin string
	Env   map[string]string
}

// newStubLog creates a fresh invocation log and points $STUB_LOG at it.
func newStubLog(t *testing.T) string {
	t.Helper()
	log := filepath.Join(t.TempDir(), "stub.log")
	t.Setenv("STUB_LOG", log)
	return log
}

// scrubBugFilingEnv pins the bug-filing channel off for argv and prompt
// pins: the jail composes --rw-map from DAEDALUS_BUG_DIR/DAEDALUS_BUG_MIRROR
// whenever both are set, so a host that exports them — any live daedalus
// worker serving a config with bug_filing enabled — would otherwise leak its
// mirror into these expectations.
func scrubBugFilingEnv(t *testing.T) {
	t.Helper()
	t.Setenv(config.BugDirEnv, "")
	t.Setenv(config.BugMirrorEnv, "")
}

// stubBin installs an executable shell script named name earlier on PATH.
// Each invocation appends "=== CALL ===", "CWD=<pwd>", one "ARG:<arg>" line
// per argument (newlines escaped as \x1e, so multi-line arguments like agent
// prompts survive the line-based log), one "STDIN:<data>" line (same
// escaping), and one "ENV:<key>=<value>" line per interesting variable to
// $STUB_LOG, then runs the extra shell body.
//
// The log path travels inside the script text, not the environment: the
// round-env allow-list gate strips STUB_LOG at the sandbox door (a test
// transport must never widen the production allow-list), so the script
// stages its own copy at startup and every $STUB_LOG reference — preamble
// and body alike — resolves without any ambient passthrough. The bake
// happens at creation time, so stubBin must be called after newStubLog.
//
// For a command production runs outside the stubbed round — the
// attribution preflight's `opencode session list`, shelled before any
// launch — its invocations must stay out of the logged count: use
// silentBin.
func stubBin(t *testing.T, name, body string) {
	t.Helper()
	dir := t.TempDir()
	script := `#!/bin/sh
STUB_LOG=` + strconv.Quote(os.Getenv("STUB_LOG")) + `
export STUB_LOG
echo "=== CALL ===" >> "$STUB_LOG"
echo "CWD=$(pwd)" >> "$STUB_LOG"
for a in "$@"; do
  printf 'ARG:' >> "$STUB_LOG"
  printf '%s' "$a" | tr '\n' '\036' >> "$STUB_LOG"
  printf '\n' >> "$STUB_LOG"
done
printf 'STDIN:' >> "$STUB_LOG"
cat | tr '\n' '\036' >> "$STUB_LOG"
printf '\n' >> "$STUB_LOG"
echo "ENV:ANTHROPIC_API_KEY=$ANTHROPIC_API_KEY" >> "$STUB_LOG"
echo "ENV:ANTHROPIC_BASE_URL=$ANTHROPIC_BASE_URL" >> "$STUB_LOG"
echo "ENV:ANTHROPIC_MODEL=$ANTHROPIC_MODEL" >> "$STUB_LOG"
echo "ENV:ANTHROPIC_DEFAULT_HAIKU_MODEL=$ANTHROPIC_DEFAULT_HAIKU_MODEL" >> "$STUB_LOG"
echo "ENV:OPENAI_BASE_URL=$OPENAI_BASE_URL" >> "$STUB_LOG"
echo "ENV:OPENAI_API_BASE=$OPENAI_API_BASE" >> "$STUB_LOG"
echo "ENV:OPENAI_API_KEY=$OPENAI_API_KEY" >> "$STUB_LOG"
echo "ENV:OPENAI_MODEL=$OPENAI_MODEL" >> "$STUB_LOG"
echo "ENV:OPENCODE_CONFIG=$OPENCODE_CONFIG" >> "$STUB_LOG"
echo "ENV:AIDER_MODEL=$AIDER_MODEL" >> "$STUB_LOG"
echo "ENV:AIDER_WEAK_MODEL=$AIDER_WEAK_MODEL" >> "$STUB_LOG"
echo "ENV:AIDER_EDITOR_MODEL=$AIDER_EDITOR_MODEL" >> "$STUB_LOG"
env | sed 's/^/ENV:/' >> "$STUB_LOG"
` + body + "\n"
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatalf("write stub %s: %v", name, err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// silentBin installs an executable shell script named name earlier on PATH
// that runs body and logs nothing. stubBin's preamble appends a
// "=== CALL ===" block to $STUB_LOG on every invocation — including a
// command the code under test runs outside the stubbed round, like the
// attribution preflight's session list — which would land in a log whose
// count a test pins at the round's launches alone. A host binary can never
// pollute that log either way: the path is baked into the stub's script
// text, so only stub-installed scripts know it.
func silentBin(t *testing.T, name, body string) {
	t.Helper()
	dir := t.TempDir()
	script := "#!/bin/sh\n" + body + "\n"
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatalf("write stub %s: %v", name, err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// readCalls parses a stub invocation log written by stubBin.
func readCalls(t *testing.T, log string) []stubCall {
	t.Helper()
	data, err := os.ReadFile(log)
	if err != nil {
		t.Fatalf("read stub log: %v", err)
	}
	var calls []stubCall
	for line := range strings.SplitSeq(string(data), "\n") {
		switch {
		case line == "=== CALL ===":
			calls = append(calls, stubCall{Env: map[string]string{}})
		case strings.HasPrefix(line, "CWD="):
			if n := len(calls); n > 0 {
				calls[n-1].Cwd = strings.TrimPrefix(line, "CWD=")
			}
		case strings.HasPrefix(line, "ARG:"):
			if n := len(calls); n > 0 {
				arg := strings.TrimPrefix(line, "ARG:")
				calls[n-1].Args = append(calls[n-1].Args, strings.ReplaceAll(arg, "\x1e", "\n"))
			}
		case strings.HasPrefix(line, "STDIN:"):
			if n := len(calls); n > 0 {
				calls[n-1].Stdin = strings.ReplaceAll(strings.TrimPrefix(line, "STDIN:"), "\x1e", "\n")
			}
		case strings.HasPrefix(line, "ENV:"):
			if n := len(calls); n > 0 {
				kv := strings.SplitN(strings.TrimPrefix(line, "ENV:"), "=", 2)
				calls[n-1].Env[kv[0]] = kv[1]
			}
		}
	}
	return calls
}

// TestSetProcessGroup pins the child-process containment: own process group
// (so a cancel kills the whole tree, not just the direct child), a Cancel
// hook, and a WaitDelay bound (so a descendant that escaped the group with
// the output pipes cannot hang Wait forever).
func TestSetProcessGroup(t *testing.T) {
	cmd := exec.CommandContext(context.Background(), "true")
	setProcessGroup(cmd)
	if !cmd.SysProcAttr.Setpgid {
		t.Error("Setpgid = false, want the child in its own process group")
	}
	if cmd.Cancel == nil {
		t.Error("Cancel = nil, want a group-kill cancel hook")
	}
	if cmd.WaitDelay != pipeDrainDelay {
		t.Errorf("WaitDelay = %v, want %v", cmd.WaitDelay, pipeDrainDelay)
	}
}

// TestRunJailedSweepsDescendantsAfterCleanExit pins the post-round sweep: a
// signalsPermitted reports whether this process may signal its own children.
// Sandboxed environments may forbid kill(2) outright (EPERM on signal-0
// probes of fresh children), which makes any group-sweep verification
// impossible — the sweep's own SIGKILL bounces off the same restriction.
func signalsPermitted() bool {
	// Short-lived even when the cleanup kill bounces (signal-forbidding
	// sandboxes deny it too), so a skip costs a second, not the child's
	// full lifetime.
	cmd := exec.Command("sleep", "1")
	if err := cmd.Start(); err != nil {
		return false
	}
	defer func() {
		_ = syscall.Kill(cmd.Process.Pid, syscall.SIGKILL)
		_, _ = cmd.Process.Wait()
	}()
	return syscall.Kill(cmd.Process.Pid, 0) == nil
}

// TestRunJailedSweepsDescendantsAfterCleanExit pins the post-round sweep: a
// child that exits cleanly while leaving a same-group descendant running
// (a crashed jail, a test runner that backgrounded workers) must not orphan
// it — the round kills the whole group once the child is gone. The
// descendant inherits and holds the output pipes, so this also pins that
// the round still succeeds (ErrWaitDelay is a success) with the output
// printed before the child exited. Liveness is probed via a heartbeat file
// the descendant appends to, not kill(pid, 0) — signal permissions vary
// between environments, file growth does not.
func TestRunJailedSweepsDescendantsAfterCleanExit(t *testing.T) {
	if !signalsPermitted() {
		t.Skip("environment forbids signals; the group sweep cannot be verified here")
	}
	newStubLog(t)
	beat := os.Getenv("STUB_LOG") + ".beat"
	// The stub backgrounds a heartbeat loop (same process group, outlives
	// the stub's clean exit, holds the pipes open) and exits 0.
	stubBin(t, "ai-jail", `while true; do echo x >> "`+beat+`"; sleep 0.1; done &
echo done; exit 0`)

	res, err := runJailed(context.Background(), "", t.TempDir(), "do things")
	if err != nil {
		t.Fatalf("runJailed: %v", err)
	}
	if res.Stdout != "done\n" {
		t.Errorf("Stdout = %q, want the child's pre-exit output despite the pipe-holding descendant", res.Stdout)
	}

	size := func() int64 {
		info, err := os.Stat(beat)
		if err != nil {
			t.Fatalf("stat heartbeat file: %v", err)
		}
		return info.Size()
	}
	// killGroup runs before runJailed returns; give the dead loop a moment
	// to prove it stays dead, then require the heartbeat to have stopped.
	before := size()
	time.Sleep(1 * time.Second)
	if after := size(); after != before {
		t.Errorf("descendant heartbeat still growing after the round ended (%d -> %d bytes): the group sweep missed it",
			before, after)
	}
}

func fakeHome(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	return home
}

// fakeGitWorktree creates the stale-worktree fixture the cleanup tests use:
// the per-issue worktree directory with a .git entry, so preserveAbortedWork
// treats it as a real worktree and the preservation sequence runs. A
// directory without .git is a husk — cleanup skips preservation for it, a
// shape TestCleanupSkipsGitlessHusk pins on its own.
func fakeGitWorktree(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(path, 0o755); err != nil {
		t.Fatal(err)
	}
	git := filepath.Join(path, ".git")
	if err := os.WriteFile(git, []byte("gitdir: /repo/.git/worktrees/issue-42\n"), 0o644); err != nil {
		t.Fatalf("write %s: %v", git, err)
	}
}

// samePath compares two paths up to symlinks: macOS temp directories are
// reachable as both /var/folders/... and /private/var/folders/..., and a
// subprocess may report either form as its working directory.
func samePath(a, b string) bool {
	ra, erra := filepath.EvalSymlinks(a)
	rb, errb := filepath.EvalSymlinks(b)
	if erra != nil || errb != nil {
		return a == b
	}
	return ra == rb
}

// assertArgs reports a strict element-by-element comparison of a recorded
// call's arguments.
func assertArgs(t *testing.T, got, want []string, context string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s args = %v, want %v", context, got, want)
	}
}

// roundEnvRiders computes the --env rider segment the jail composition
// emits for a recorded call: every config.RoundEnvVars member present in
// the call's environment rides, in RoundEnvVars order — production
// iterates the same allowlist over the same post-allowlist env, so this
// is exactly the emitted segment. Hermeticity choice for the exact-argv
// pins: the rider collapse vouches the whole ambient base (PATH, HOME,
// USER, …), which varies per host — computing the segment from the
// recorded env keeps the pins host-stable while still pinning the
// contract ("RoundEnvVars ∩ round env rides, in vouch order") instead of
// enumerating one host's ambient set. Names in except are skipped — for a
// var staged onto the env only after argv composition (the opencode
// bridge's OPENCODE_CONFIG, which rides the bridge's own --env), where
// the recorded env carries it but the composed rider set does not.
func roundEnvRiders(env map[string]string, except ...string) []string {
	var riders []string
	for _, name := range config.RoundEnvVars() {
		if env[name] != "" && !slices.Contains(except, name) {
			riders = append(riders, "--env", name)
		}
	}
	return riders
}

// contains reports whether any argument in args contains substr.
func contains(args []string, substr string) bool {
	for _, a := range args {
		if strings.Contains(a, substr) {
			return true
		}
	}
	return false
}

// homeClaudeMask returns the argv value expected for the operator-level
// ~/.claude/settings.json mask that runJailedRoundFolders appends, resolved
// from the ambient $HOME the same way the implementation resolves it.
func homeClaudeMask(t *testing.T) string {
	t.Helper()
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatalf("resolve home: %v", err)
	}
	return filepath.Join(home, ".claude", "settings.json")
}

func TestWorktreePathFor(t *testing.T) {
	home := fakeHome(t)

	got, err := WorktreePathFor("daedalus", "42")
	if err != nil {
		t.Fatalf("WorktreePathFor: %v", err)
	}
	if want := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42"); got != want {
		t.Errorf("WorktreePathFor(daedalus, 42) = %q, want %q", got, want)
	}
}

// TestWorktreePathForRejectsBadSegments guards against path traversal: both
// segments become filesystem components and are later passed to os.RemoveAll.
func TestWorktreePathForRejectsBadSegments(t *testing.T) {
	fakeHome(t)
	for _, bad := range []string{"..", ".", "a/b", `a\b`, ""} {
		if _, err := WorktreePathFor("daedalus", bad); err == nil {
			t.Errorf("issue id %q should be rejected", bad)
		}
		if _, err := WorktreePathFor(bad, "42"); err == nil {
			t.Errorf("task queue %q should be rejected", bad)
		}
	}
}

// TestPreflightWorktreeRoot verifies the worker-startup probe creates the
// worktree root and leaves no probe file behind.
func TestPreflightWorktreeRoot(t *testing.T) {
	home := fakeHome(t)

	if err := PreflightWorktreeRoot("daedalus"); err != nil {
		t.Fatalf("PreflightWorktreeRoot: %v", err)
	}
	root := filepath.Join(home, ".daedalus", "worktrees", "daedalus")
	if info, err := os.Stat(root); err != nil || !info.IsDir() {
		t.Errorf("worktree root %s missing after preflight (err=%v)", root, err)
	}
	if _, err := os.Stat(filepath.Join(root, ".write-probe")); err == nil {
		t.Errorf("probe file left behind in %s", root)
	}
}

// TestPreflightWorktreeRootRejectsBadQueue mirrors the path-traversal guard
// on task queue segments.
func TestPreflightWorktreeRootRejectsBadQueue(t *testing.T) {
	fakeHome(t)
	if err := PreflightWorktreeRoot(".."); err == nil {
		t.Error("task queue .. should be rejected")
	}
}

func TestCreateWorktreeActivity(t *testing.T) {
	home := fakeHome(t)
	log := newStubLog(t)
	stubBin(t, "git", `if [ "$3" = "rev-parse" ]; then printf 'abc123def456\n'; fi
exit 0`)

	worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
	fakeGitWorktree(t, worktreePath)
	stale := filepath.Join(worktreePath, "stale.txt")
	if err := os.WriteFile(stale, []byte("leftover"), 0o644); err != nil {
		t.Fatal(err)
	}

	out, err := CreateWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42-123",
	})
	if err != nil {
		t.Fatalf("CreateWorktreeActivity: %v", err)
	}
	if out.WorktreePath != worktreePath {
		t.Errorf("WorktreePath = %q, want %q", out.WorktreePath, worktreePath)
	}
	// The branch's starting sha rides the output — the review rounds'
	// empty-diff detector anchors on it.
	if out.BaseHead != "abc123def456" {
		t.Errorf("BaseHead = %q, want the branch's starting sha", out.BaseHead)
	}

	// The stale directory must be gone before git worktree add ran.
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Errorf("stale worktree dir still present (stat err = %v)", err)
	}

	calls := readCalls(t, log)
	if len(calls) != 11 {
		t.Fatalf("git called %d times, want 11 (preserve list, add, commit, checkout probe, drop aborted, rename, remove, prune, stale sweep, worktree add, base sha)", len(calls))
	}
	// A stale worktree from a crashed run is preserved, not discarded: its
	// contents are committed and its branch renamed to aborted/issue-42.
	assertArgs(t, calls[0].Args, []string{"-C", "/repo", "branch", "--list", "daedalus/issue-42-*", "--format=%(refname:short)"}, "finalized check")
	assertArgs(t, calls[1].Args, []string{"-C", worktreePath, "add", "-A"}, "preserve stage")
	// Authorship defaults to false: the preserve commit carries the
	// worker's git config, not a forced identity. WorkflowID is unset here,
	// so the commit carries the id-less fallback message — the workflow
	// pins the id-bearing form.
	assertArgs(t, calls[2].Args, []string{"-C", worktreePath,
		"commit", "-m", "daedalus: run closed without approval"}, "preserve commit")
	assertArgs(t, calls[3].Args, []string{"-C", "/repo", "worktree", "list", "--porcelain"}, "aborted checkout probe")
	assertArgs(t, calls[4].Args, []string{"-C", "/repo", "branch", "-D", "aborted/issue-42"}, "drop previous aborted")
	assertArgs(t, calls[5].Args, []string{"-C", worktreePath, "branch", "-m", "aborted/issue-42"}, "preserve rename")
	assertArgs(t, calls[6].Args, []string{"-C", "/repo", "worktree", "remove", worktreePath, "--force"}, "pre-clean remove")
	assertArgs(t, calls[7].Args, []string{"-C", "/repo", "worktree", "prune"}, "pre-clean prune")
	assertArgs(t, calls[8].Args, []string{"-C", "/repo", "branch", "--list", "feat/issue-42-*", "--format=%(refname:short)"}, "pre-clean stale branch sweep")
	assertArgs(t, calls[9].Args, []string{"-C", "/repo", "worktree", "add", worktreePath, "-b", "feat/issue-42-123"}, "worktree add")
	assertArgs(t, calls[10].Args, []string{"-C", worktreePath, "rev-parse", "--verify", "-q", "HEAD"}, "base sha record")
}

// TestCreateWorktreeActivityUnbornHeadLeavesBaseUnrecorded pins the degrade:
// a zero-commit repo's worktree has no HEAD to resolve (`worktree add -b`
// infers --orphan), the base sha stays unrecorded, and the creation itself
// still succeeds — the empty-diff detector is an addition, never a
// creation failure.
func TestCreateWorktreeActivityUnbornHeadLeavesBaseUnrecorded(t *testing.T) {
	home := fakeHome(t)
	newStubLog(t)
	stubBin(t, "git", `if [ "$3" = "rev-parse" ]; then exit 1; fi
exit 0`)

	worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
	fakeGitWorktree(t, worktreePath)

	out, err := CreateWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42-123",
	})
	if err != nil {
		t.Fatalf("CreateWorktreeActivity must succeed without a resolvable HEAD: %v", err)
	}
	if out.WorktreePath != worktreePath {
		t.Errorf("WorktreePath = %q, want %q", out.WorktreePath, worktreePath)
	}
	if out.BaseHead != "" {
		t.Errorf("BaseHead = %q, want empty (an unborn HEAD has no sha to record)", out.BaseHead)
	}
}

// TestCreateWorktreeFromAbortedBase pins the continued-run path: the new
// worktree branches from the preserved aborted/ branch, which is then
// deleted — its commits live on the new in-flight branch — and the
// deliverable-base anchor (the merge-base against the repository's
// checked-out branch) is recorded in between, so the review collection's
// branch-diff fallback can reach the preserved commits after the ref is
// gone.
func TestCreateWorktreeFromAbortedBase(t *testing.T) {
	home := fakeHome(t)
	log := newStubLog(t)
	// The deliverable-base resolve prints the repository's checked-out
	// branch (the merge-base's second endpoint); everything else succeeds
	// silently. argv is: -C <path> <subcmd> ... — the subcommand is $3.
	stubBin(t, "git", `if [ "$3" = "symbolic-ref" ]; then printf 'master\n'; fi
exit 0`)
	worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")

	if _, err := CreateWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42-123",
		BaseBranch: "aborted/issue-42",
	}); err != nil {
		t.Fatalf("CreateWorktreeActivity: %v", err)
	}

	calls := readCalls(t, log)
	if len(calls) != 9 {
		t.Fatalf("git called %d times, want 9 (preserve list, remove, prune, stale sweep, add, deliverable anchor resolve, merge-base, drop base, base sha)", len(calls))
	}
	assertArgs(t, calls[4].Args, []string{"-C", "/repo", "worktree", "add", worktreePath, "-b", "feat/issue-42-123", "aborted/issue-42"}, "worktree add from base")
	// The deliverable-base anchor rides between the add and the drop: the
	// merge-base of the new branch tip against the repository's
	// checked-out branch is computed while the tip stands, and the anchor
	// survives the aborted ref's deletion (the review collection's
	// branch-diff fallback reads it).
	assertArgs(t, calls[5].Args, []string{"-C", "/repo", "symbolic-ref", "-q", "--short", "HEAD"}, "deliverable anchor resolve")
	assertArgs(t, calls[6].Args, []string{"-C", worktreePath, "merge-base", "HEAD", "master"}, "deliverable merge-base")
	assertArgs(t, calls[7].Args, []string{"-C", "/repo", "branch", "-D", "aborted/issue-42"}, "drop consumed base")
	assertArgs(t, calls[8].Args, []string{"-C", worktreePath, "rev-parse", "--verify", "-q", "HEAD"}, "base sha record")
}

// TestAuthorshipIdentityForced pins the authorship opt-in: with
// Authorship true, both commits daedalus makes on its own behalf — the
// aborted-work preserve commit and the approved-deliverable commit — run
// with the forced "daedalus <daedalus@local>" identity, passed before the
// subcommand so git applies it as config overrides.
func TestAuthorshipIdentityForced(t *testing.T) {
	home := fakeHome(t)
	log := newStubLog(t)
	// The dirty status report keeps finalize's commit path live (the create
	// and preserve paths never run `git status`, so only finalize sees it).
	stubBin(t, "git", `if [ "$3" = "status" ]; then printf 'M  approved.txt\n'; fi
exit 0`)
	worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
	fakeGitWorktree(t, worktreePath)
	identity := []string{"-c", "user.name=daedalus", "-c", "user.email=daedalus@local"}

	in := WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42-123",
		Authorship: true,
	}
	// A stale worktree makes the create path run the preserve commit.
	if _, err := CreateWorktreeActivity(context.Background(), in); err != nil {
		t.Fatalf("CreateWorktreeActivity: %v", err)
	}
	calls := readCalls(t, log)
	// commitAuthorArgs comes first in the argv — global git options are
	// order-independent ahead of the subcommand.
	assertArgs(t, calls[2].Args, append(append([]string{}, identity...),
		"-C", worktreePath,
		"commit", "-m", "daedalus: run closed without approval"), "preserve commit")

	if _, err := FinalizeWorktreeActivity(context.Background(), in); err != nil {
		t.Fatalf("FinalizeWorktreeActivity: %v", err)
	}
	calls = readCalls(t, log)
	assertArgs(t, calls[len(calls)-2].Args, append(append([]string{}, identity...),
		"-C", worktreePath, "commit", "-m", "daedalus: issue 42"), "finalize commit")
}

func TestCreateWorktreeActivityHealsStaleRegistration(t *testing.T) {
	home := fakeHome(t)
	log := newStubLog(t)
	// worktree remove fails ("not a working tree") but prune and add succeed.
	// argv is: -C <repo> worktree <subcommand> ... — the subcommand is $4.
	stubBin(t, "git", `if [ "$4" = "remove" ]; then echo "fatal: not a working tree" >&2; exit 1; fi
exit 0`)

	worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
	fakeGitWorktree(t, worktreePath)

	out, err := CreateWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42-123",
	})
	if err != nil {
		t.Fatalf("CreateWorktreeActivity must tolerate stale registration: %v", err)
	}
	if out.WorktreePath != worktreePath {
		t.Errorf("WorktreePath = %q, want %q", out.WorktreePath, worktreePath)
	}

	calls := readCalls(t, log)
	if len(calls) != 11 {
		t.Fatalf("git called %d times, want 11", len(calls))
	}
	if _, err := os.Stat(worktreePath); !os.IsNotExist(err) {
		t.Errorf("stale directory should be removed even when git remove failed (stat err = %v)", err)
	}
}

func TestCreateWorktreeActivityGitFailure(t *testing.T) {
	fakeHome(t)
	newStubLog(t)
	stubBin(t, "git", `if [ "$4" = "add" ]; then echo 'fatal: bad repo' >&2; exit 3; fi
exit 0`)

	_, err := CreateWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42",
	})
	if err == nil {
		t.Fatal("want error when git worktree add fails")
	}
	if !strings.Contains(err.Error(), "git worktree add") {
		t.Errorf("error %q should mention the failing command", err)
	}
}

// cleanWorktreeSweepOutput shows what deleteStaleBranches does with listed
// stale branches: each is deleted. The daedalus/ finalized check lists empty
// and the worktree is absent, so nothing is preserved.
func TestCleanupWorktreeActivitySweepsStaleBranches(t *testing.T) {
	fakeHome(t)
	log := newStubLog(t)
	// branch --list reports two stale in-flight branches from crashed runs;
	// argv here is: -C repo branch --list <pattern> — the pattern is $5.
	stubBin(t, "git", `case "$5" in
  feat/*) printf 'feat/issue-42-111\nfeat/issue-42-222\n'; exit 0 ;;
esac
exit 0`)

	err := CleanupWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42-7",
	})
	if err != nil {
		t.Fatalf("CleanupWorktreeActivity: %v", err)
	}

	calls := readCalls(t, log)
	// finalized check, remove, prune, list, -D, -D
	if len(calls) != 6 {
		t.Fatalf("git called %d times, want 6 (finalized check, remove, prune, list, 2 stale deletes)", len(calls))
	}
	assertArgs(t, calls[0].Args, []string{"-C", "/repo", "branch", "--list", "daedalus/issue-42-*", "--format=%(refname:short)"}, "finalized check")
	assertArgs(t, calls[3].Args, []string{"-C", "/repo", "branch", "--list", "feat/issue-42-*", "--format=%(refname:short)"}, "stale branch sweep")
	assertArgs(t, calls[4].Args, []string{"-C", "/repo", "branch", "-D", "feat/issue-42-111"}, "stale branch delete 1")
	assertArgs(t, calls[5].Args, []string{"-C", "/repo", "branch", "-D", "feat/issue-42-222"}, "stale branch delete 2")
}

// TestCleanupPreservesAbortedWork pins the preservation contract: without a
// finalized daedalus/ branch, the worktree's contents are committed and the
// in-flight branch renamed to aborted/issue-42 for `daedalus continue`.
func TestCleanupPreservesAbortedWork(t *testing.T) {
	home := fakeHome(t)
	log := newStubLog(t)
	stubBin(t, "git", "exit 0")
	worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
	fakeGitWorktree(t, worktreePath)

	if err := CleanupWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42-7",
	}); err != nil {
		t.Fatalf("CleanupWorktreeActivity: %v", err)
	}

	calls := readCalls(t, log)
	if len(calls) != 9 {
		t.Fatalf("git called %d times, want 9 (list, add, commit, checkout probe, drop aborted, rename, remove, prune, sweep)", len(calls))
	}
	assertArgs(t, calls[1].Args, []string{"-C", worktreePath, "add", "-A"}, "preserve stage")
	if !contains(calls[2].Args, "closed without approval") {
		t.Errorf("commit %v should carry the preservation message", calls[2].Args)
	}
	assertArgs(t, calls[3].Args, []string{"-C", "/repo", "worktree", "list", "--porcelain"}, "aborted checkout probe")
	assertArgs(t, calls[4].Args, []string{"-C", "/repo", "branch", "-D", "aborted/issue-42"}, "drop previous aborted")
	assertArgs(t, calls[5].Args, []string{"-C", worktreePath, "branch", "-m", "aborted/issue-42"}, "preserve rename")
	if _, err := os.Stat(worktreePath); !os.IsNotExist(err) {
		t.Errorf("worktree dir should be removed after preservation (stat err = %v)", err)
	}
}

// TestCleanupPreservesAbortedWorkWithWorkflowID pins the id-bearing
// preservation message: when the input carries the run's workflow id (set
// by the workflow from its own execution id), the preserve commit names it
// so `git log` on an aborted/ branch identifies the run that made it. The
// id is opaque text carried verbatim into a single -m argv element — it
// never meets a shell or a path, so no escaping applies.
func TestCleanupPreservesAbortedWorkWithWorkflowID(t *testing.T) {
	home := fakeHome(t)
	log := newStubLog(t)
	stubBin(t, "git", "exit 0")
	worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
	fakeGitWorktree(t, worktreePath)

	if err := CleanupWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42-7",
		WorkflowID: "feature-dev/issue-42-1",
	}); err != nil {
		t.Fatalf("CleanupWorktreeActivity: %v", err)
	}

	calls := readCalls(t, log)
	if len(calls) != 9 {
		t.Fatalf("git called %d times, want 9 (list, add, commit, checkout probe, drop aborted, rename, remove, prune, sweep)", len(calls))
	}
	assertArgs(t, calls[2].Args, []string{"-C", worktreePath, "commit",
		"-m", "daedalus: workflow feature-dev/issue-42-1 closed without approval"}, "preserve commit")
}

// TestCleanupPreservesAbortedWorkApprovedVerdict pins the verdict-aware
// preserve label (approved-failure): an approved run that died at a
// bookkeeping step exits through the same failure-path cleanup, and its
// snapshot commit must state what actually happened — the approved fate,
// never the false "closed without approval" label a status-or-commit
// reader would misjudge the run by. The preservation sequence around the
// message is unchanged.
func TestCleanupPreservesAbortedWorkApprovedVerdict(t *testing.T) {
	home := fakeHome(t)
	log := newStubLog(t)
	stubBin(t, "git", "exit 0")
	worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
	fakeGitWorktree(t, worktreePath)

	if err := CleanupWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:        "/repo",
		TaskQueue:       "daedalus",
		IssueID:         "42",
		BranchName:      "feat/issue-42-7",
		WorkflowID:      "feature-dev/issue-42-1",
		VerdictApproved: true,
	}); err != nil {
		t.Fatalf("CleanupWorktreeActivity: %v", err)
	}

	calls := readCalls(t, log)
	if len(calls) != 9 {
		t.Fatalf("git called %d times, want 9 (list, add, commit, checkout probe, drop aborted, rename, remove, prune, sweep)", len(calls))
	}
	assertArgs(t, calls[1].Args, []string{"-C", worktreePath, "add", "-A"}, "preserve stage")
	assertArgs(t, calls[2].Args, []string{"-C", worktreePath, "commit",
		"-m", "daedalus: workflow feature-dev/issue-42-1 approved; preserved after a bookkeeping failure"}, "preserve commit")
	assertArgs(t, calls[5].Args, []string{"-C", worktreePath, "branch", "-m", "aborted/issue-42"}, "preserve rename")
}

// TestCleanupPreservesAbortedWorkApprovedVerdictNoWorkflowID pins the
// id-less approved wording: the same verdict-aware fate composes the
// fallback message direct calls (and any id-less input) get, mirroring the
// id-bearing form's "closed without approval" fallback above.
func TestCleanupPreservesAbortedWorkApprovedVerdictNoWorkflowID(t *testing.T) {
	home := fakeHome(t)
	log := newStubLog(t)
	stubBin(t, "git", "exit 0")
	worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
	fakeGitWorktree(t, worktreePath)

	if err := CleanupWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:        "/repo",
		TaskQueue:       "daedalus",
		IssueID:         "42",
		BranchName:      "feat/issue-42-7",
		VerdictApproved: true,
	}); err != nil {
		t.Fatalf("CleanupWorktreeActivity: %v", err)
	}

	calls := readCalls(t, log)
	if len(calls) != 9 {
		t.Fatalf("git called %d times, want 9 (list, add, commit, checkout probe, drop aborted, rename, remove, prune, sweep)", len(calls))
	}
	assertArgs(t, calls[2].Args, []string{"-C", worktreePath, "commit",
		"-m", "daedalus: run approved; preserved after a bookkeeping failure"}, "preserve commit")
}

// TestCleanupSkipsGitlessHusk pins the stale-husk contract: a worktree
// directory left without .git (only .daedalus/ litter, say) is stale state
// itself — there is no git work in it to preserve, and staging there would
// fail every later run of the issue with "not a git repository". Cleanup
// must skip preservation entirely and sweep the husk away before the
// worktree is recreated.
func TestCleanupSkipsGitlessHusk(t *testing.T) {
	home := fakeHome(t)
	log := newStubLog(t)
	stubBin(t, "git", "exit 0")
	worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
	if err := os.MkdirAll(filepath.Join(worktreePath, ".daedalus"), 0o755); err != nil {
		t.Fatal(err)
	}

	if err := CleanupWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42-7",
	}); err != nil {
		t.Fatalf("CleanupWorktreeActivity: %v", err)
	}

	calls := readCalls(t, log)
	// Finalized check, remove, prune, stale sweep — and crucially no
	// stage/commit/rename: nothing in the husk is git work worth saving.
	if len(calls) != 4 {
		t.Fatalf("git called %d times, want 4 (finalized check, remove, prune, sweep)", len(calls))
	}
	assertArgs(t, calls[0].Args, []string{"-C", "/repo", "branch", "--list", "daedalus/issue-42-*", "--format=%(refname:short)"}, "finalized check")
	assertArgs(t, calls[1].Args, []string{"-C", "/repo", "worktree", "remove", worktreePath, "--force"}, "pre-clean remove")
	assertArgs(t, calls[2].Args, []string{"-C", "/repo", "worktree", "prune"}, "pre-clean prune")
	assertArgs(t, calls[3].Args, []string{"-C", "/repo", "branch", "--list", "feat/issue-42-*", "--format=%(refname:short)"}, "stale branch sweep")
	if _, err := os.Stat(worktreePath); !os.IsNotExist(err) {
		t.Errorf("gitless husk should be swept away (stat err = %v)", err)
	}
}

// TestCleanupPreservesAbortedWorkForeignCheckout pins the collision path:
// when the canonical aborted branch is checked out in another worktree, git
// bars both its deletion and its force-update, so the snapshot must land
// under the first free suffixed name instead — and the held branch must be
// left untouched.
func TestCleanupPreservesAbortedWorkForeignCheckout(t *testing.T) {
	cases := []struct {
		name    string
		gitStub string
		want    string
	}{
		{
			name: "first free suffix",
			// worktree list reports the canonical aborted branch checked
			// out elsewhere; every rev-parse probe fails, i.e. no suffixed
			// ref exists yet, so -2 is free. (argv: -C repo <sub> … — the
			// probed ref is $6, after --verify --quiet.)
			gitStub: `case "$3" in
  worktree) printf 'worktree /elsewhere\nbranch refs/heads/aborted/issue-42\n'; exit 0 ;;
  rev-parse) exit 1 ;;
esac
exit 0`,
			want: "aborted/issue-42-2",
		},
		{
			name: "taken suffixes are skipped",
			// rev-parse answers "exists" only for -2, so the probe walks
			// past it to -3.
			gitStub: `case "$3" in
  worktree) printf 'branch refs/heads/aborted/issue-42\n'; exit 0 ;;
  rev-parse) [ "$6" = "refs/heads/aborted/issue-42-2" ] && exit 0; exit 1 ;;
esac
exit 0`,
			want: "aborted/issue-42-3",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			home := fakeHome(t)
			log := newStubLog(t)
			stubBin(t, "git", c.gitStub)
			worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
			fakeGitWorktree(t, worktreePath)

			if err := CleanupWorktreeActivity(context.Background(), WorktreeInput{
				RepoPath:   "/repo",
				TaskQueue:  "daedalus",
				IssueID:    "42",
				BranchName: "feat/issue-42-7",
			}); err != nil {
				t.Fatalf("CleanupWorktreeActivity: %v", err)
			}

			var renamed bool
			for _, call := range readCalls(t, log) {
				if reflect.DeepEqual(call.Args, []string{"-C", "/repo", "branch", "-D", "aborted/issue-42"}) {
					t.Errorf("the held canonical aborted branch must not be deleted: %v", call.Args)
				}
				if contains(call.Args, "-m") && contains(call.Args, c.want) {
					renamed = true
				}
			}
			if !renamed {
				t.Errorf("snapshot should be renamed to the free suffixed name %s", c.want)
			}
			if _, err := os.Stat(worktreePath); !os.IsNotExist(err) {
				t.Errorf("worktree dir should be removed after preservation (stat err = %v)", err)
			}
		})
	}
}

// typedKindRide pins the boundary contract on an activity return: an error
// carrying a taxonomy kind crosses the activity→workflow boundary as the
// typed application error (typedAPIError) — the wrap chains are flattened
// there, so the sentinel memberships an in-activity error answers no
// longer hold on the return — whose message carries verbatim and whose
// detail data decodes the kind. For the exhausted kind the message must
// also keep the family wrap text: the workflow's rescue routes on it
// (workflows.isAPIExhaustion), while the backoff dispatches on the decoded
// kind — the two halves of the routing that survive the boundary.
func typedKindRide(t *testing.T, err error, want APIErrorKind) {
	t.Helper()
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) {
		t.Fatalf("error = %v, want the typed application-error ride across the activity boundary (kind %d)", err, want)
	}
	var kind APIErrorKind
	if !appErr.HasDetails() {
		t.Fatalf("application error %q carries no detail data; the kind is the one typed field that crosses the boundary", appErr.Error())
	}
	if derr := appErr.Details(&kind); derr != nil {
		t.Fatalf("Details: %v", derr)
	}
	if kind != want {
		t.Errorf("detail kind = %d, want %d", kind, want)
	}
	if want == APIExhausted && !strings.Contains(appErr.Error(), ErrAPIExhausted.Error()) {
		t.Errorf("error %q must keep the family wrap text the workflow-side text match reads", appErr.Error())
	}
}

// TestRunJailedAPIExhaustion pins the halt labeling: when the agent CLI
// fails with quota/rate-limit output, the error names ErrAPIExhausted (as
// message text, riding the typed exhaustion kind across the boundary —
// typedKindRide) so the failure reads as "resume later" rather than a code
// bug.
func TestRunJailedAPIExhaustion(t *testing.T) {
	newStubLog(t)
	stubBin(t, "ai-jail", "echo 'credit balance too low' >&2; exit 1")

	_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "do things",
	})
	if err == nil {
		t.Fatal("want error when the agent api is exhausted")
	}
	typedKindRide(t, err, APIExhausted)
	if !strings.Contains(err.Error(), "credit balance too low") {
		t.Errorf("error %q should keep the provider's message", err)
	}
}

// TestRunJailedKilledClassifiedByWaitStatus pins that a process death by
// signal is classified from the wait status, ahead of any output-text
// marker: a killed round that printed exhaustion phrases mid-run must not
// park the run in the quota heartbeat, and the classified error must carry
// no output — agent text must not be able to forge or bury the verdict.
func TestRunJailedKilledClassifiedByWaitStatus(t *testing.T) {
	newStubLog(t)
	stubBin(t, "ai-jail", `echo 'usage limit reached, 429'; kill -9 $$`)

	_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "do things",
	})
	if err == nil {
		t.Fatal("want error when the agent is killed")
	}
	if !errors.Is(err, ErrAgentKilled) {
		t.Errorf("error %v should wrap ErrAgentKilled", err)
	}
	if errors.Is(err, ErrAPIExhausted) {
		t.Errorf("signal death must outrank output-text exhaustion markers: %v", err)
	}
	if strings.Contains(err.Error(), "usage limit reached") {
		t.Errorf("classified kill error must not embed agent output: %q", err)
	}
}

// TestRunJailedKillMarkerInOutputNotForged is the flip side: a round that
// merely *prints* the kill sentinel's text and fails normally must not be
// classified as killed — the classification comes from the wait status,
// never from output.
func TestRunJailedKillMarkerInOutputNotForged(t *testing.T) {
	newStubLog(t)
	stubBin(t, "ai-jail", "echo '"+ErrAgentKilled.Error()+" (quoted in a log)'; exit 1")

	_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "do things",
	})
	if err == nil {
		t.Fatal("want error from the failing agent")
	}
	if errors.Is(err, ErrAgentKilled) {
		t.Errorf("output text must not forge a kill classification: %v", err)
	}
	if !strings.Contains(err.Error(), ErrAgentKilled.Error()+" (quoted in a log)") {
		t.Errorf("generic failure should still carry the output: %q", err)
	}
}

// TestRunJailedClaudeAPIErrorResultRescued pins the img-upload face:
// a claude round that exits 1 with a structured result event declaring
// terminal_reason "api_error" — a provider rejection, not a task failure —
// is classified ErrAPIExhausted so the flow is rescued (failover, then the
// hourly heartbeat) instead of failing the run and wiping the worktree.
func TestRunJailedClaudeAPIErrorResultRescued(t *testing.T) {
	scrubBugFilingEnv(t)
	newStubLog(t)
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","terminal_reason":"api_error","result":"API Error: 400 this model always engages in thinking"}'; exit 1`)

	_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "do things",
	})
	// The api_error result routes to the rescue, not a fatal wipe: the
	// exhaustion wrap rides the typed kind across the boundary.
	typedKindRide(t, err, APIExhausted)
	if !strings.Contains(err.Error(), "API Error: 400") {
		t.Errorf("error %q should keep the provider's message", err)
	}
}

// TestRunJailedClaudeAuthConfigResultParked pins the recorded incident's
// face: a claude round whose structured result quotes the provider's 401
// "Missing Authentication header" refusal classifies as the auth/config
// kind — the category, the provider's evidence, and the next diagnostic
// action ride the boundary — never the exhaustion rescue whose five
// hourly heartbeats once taught an operator to fix the wrong layer. A
// credential refusal carries no family text: the workflow's text-match
// fallback must stay deaf to it.
func TestRunJailedClaudeAuthConfigResultParked(t *testing.T) {
	scrubBugFilingEnv(t)
	newStubLog(t)
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","terminal_reason":"api_error","result":"Failed to authenticate. API Error: 401 Missing Authentication header"}'; exit 1`)

	_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "do things",
	})
	typedKindRide(t, err, APIAuthConfig)
	for _, want := range []string{
		"authentication/configuration rejected",
		"non-retriable",
		"401 Missing Authentication header",
		"fix the provider credentials/endpoint configuration",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q should contain %q — the category, its behavior, and the next diagnostic action ride the boundary", err, want)
		}
	}
	if strings.Contains(err.Error(), ErrAPIExhausted.Error()) {
		t.Errorf("auth/config label %q must never carry the family text — the workflow's exhaustion text match would claim it", err.Error())
	}
	if strings.Contains(err.Error(), "exhaust") {
		t.Errorf("auth/config label %q must never wear the exhaustion wording", err)
	}
}

// TestRunJailedClaudeQuotaResultStaysExhausted pins the boundary the
// auth/config face must not swallow: a claude round whose structured
// result quotes a genuine quota/rate-limit response keeps the exhaustion
// face — the bounded five-heartbeat retry is quota's remediation, and a
// 429 line carries no rejection signature.
func TestRunJailedClaudeQuotaResultStaysExhausted(t *testing.T) {
	scrubBugFilingEnv(t)
	newStubLog(t)
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","terminal_reason":"api_error","result":"API Error: 429 rate limit exceeded, retry later"}'; exit 1`)

	_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "do things",
	})
	typedKindRide(t, err, APIExhausted)
	if !strings.Contains(err.Error(), ErrAPIExhausted.Error()) {
		t.Errorf("quota face %q must keep the family wrap text the workflow's rescue routes on", err)
	}
	if strings.Contains(err.Error(), "authentication/configuration rejected") {
		t.Errorf("quota face %q must never wear the auth/config wording", err)
	}
}

// TestRunJailedPiAuthConfigCleanExitParked pins pi's auth/config face:
// pi folds a credential refusal into a message_end with stopReason
// "error" and still exits 0 — the standing error's errorMessage carries
// the rejection signature, so the round classifies as the auth/config
// kind, not exhaustion.
func TestRunJailedPiAuthConfigCleanExitParked(t *testing.T) {
	scrubBugFilingEnv(t)
	piTestHome(t)
	stubPiNode(t)
	t.Setenv("DAEDALUS_AGENT", "pi")
	newStubLog(t)
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"message_end","message":{"stopReason":"error","errorMessage":"invalid api key: the serving wire refused the credentials"}}'; exit 0`)

	_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "do things",
	})
	typedKindRide(t, err, APIAuthConfig)
	if !strings.Contains(err.Error(), "invalid api key") {
		t.Errorf("error %q should keep pi's rejection evidence", err)
	}
	if strings.Contains(err.Error(), ErrAPIExhausted.Error()) {
		t.Errorf("auth/config label %q must never carry the family text", err.Error())
	}
}

// TestRunJailedKilledAPIErrorResultNotForged pins the ranking: a signaled
// death outranks even the structured api_error report, exactly as it
// outranks the output-text markers — a killed round that printed an
// api_error result mid-run stays in the kill classification, not the
// rescue heartbeat.
func TestRunJailedKilledAPIErrorResultNotForged(t *testing.T) {
	scrubBugFilingEnv(t)
	newStubLog(t)
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","terminal_reason":"api_error"}'; kill -9 $$`)

	_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "do things",
	})
	if !errors.Is(err, ErrAgentKilled) {
		t.Fatalf("error %v should wrap ErrAgentKilled", err)
	}
	if errors.Is(err, ErrAPIExhausted) {
		t.Errorf("signal death must outrank the structured api_error report: %v", err)
	}
}

// TestRunJailedPiAPIErrorCleanExitRescued pins pi's face: pi folds a
// provider failure into a message_end with stopReason "error" and still
// exits 0 — the round must be classified a failed round (ErrAPIExhausted),
// not today's silent success carrying an error-shaped body.
func TestRunJailedPiAPIErrorCleanExitRescued(t *testing.T) {
	scrubBugFilingEnv(t)
	piTestHome(t)
	stubPiNode(t)
	t.Setenv("DAEDALUS_AGENT", "pi")
	newStubLog(t)
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"message_end","message":{"content":[{"type":"text","text":"working"}]}}' '{"type":"message_end","message":{"stopReason":"error","errorMessage":"provider 500"}}'; exit 0`)

	_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "do things",
	})
	// pi's error stopReason on a clean exit must not pass as success: the
	// failed-round wrap rides the typed kind across the boundary.
	typedKindRide(t, err, APIExhausted)
	if !strings.Contains(err.Error(), "provider 500") {
		t.Errorf("error %q should keep pi's errorMessage", err)
	}
}

// TestRunJailedPiAutoRetriedErrorCleared pins the authority rule: pi writes
// an error message_end the moment one completion fails — before its own
// auto-retry has had its chance — so an error followed by a clean end is a
// healthy round (the last message_end decides), not a rescue.
func TestRunJailedPiAutoRetriedErrorCleared(t *testing.T) {
	scrubBugFilingEnv(t)
	piTestHome(t)
	stubPiNode(t)
	t.Setenv("DAEDALUS_AGENT", "pi")
	newStubLog(t)
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"message_end","message":{"stopReason":"error","errorMessage":"transient 500"}}' '{"type":"message_end","message":{"content":[{"type":"text","text":"recovered"}]}}'; exit 0`)

	res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "do things",
	})
	if err != nil {
		t.Fatalf("round with a cleared error = %v, want success", err)
	}
	if res.Text != "recovered" {
		t.Errorf("res.Text = %q, want the clean end's text", res.Text)
	}
}

// TestRunJailedAPIErrorCleanExitOnlyPlainFaces pins the success-path rule:
// aider and opencode — plain-text faces whose API failures surface as
// litellm/connection error text in otherwise-successful output — get
// classified on a clean exit and ride the typed exhaustion kind across the
// boundary; claude and pi, structured faces, must not: text an agent
// printed cannot decide their healthy rounds, which pass clean with no
// application error minted for the unkinded passthrough.
func TestRunJailedAPIErrorCleanExitOnlyPlainFaces(t *testing.T) {
	scrubBugFilingEnv(t)
	piTestHome(t)
	cases := []struct {
		name     string
		agent    string
		out      string
		wantKind APIErrorKind // 0: the text must not classify the round at all
	}{
		{"aider litellm marker", "aider", "litellm.ratelimiterror: provider 429", APIExhausted},
		{"opencode connection error", "opencode", "api connection error: dial failed", APIExhausted},
		{"claude text must not forge", "claude", "api connection error: dial failed", 0},
		{"pi text must not forge", "pi", "litellm.ratelimiterror: provider 429", 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("DAEDALUS_AGENT", c.agent)
			if c.agent == "pi" {
				// A pi round resolves the node runtime before launch —
				// against a stub layout, never the ambient PATH.
				stubPiNode(t)
			}
			wt := t.TempDir()
			if c.agent == "aider" {
				// The aider face pre-resolves the real install
				// (aiderJailMounts) and stages a git scratch dir; fake both so
				// the round reaches ai-jail.
				fakeAiderInstall(t, "tree")
				wt = gitRepo(t)
			}
			newStubLog(t)
			stubBin(t, "ai-jail", "printf '%s\\n' '"+c.out+"'; exit 0")

			_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
				WorktreePath: wt,
				Prompt:       "do things",
			})
			if c.wantKind == 0 {
				// A structured face is decided by its structured report
				// alone: the printed text forges nothing, so the healthy
				// round passes clean — the unkinded passthrough mints no
				// application error and carries no exhaustion face.
				if err != nil {
					t.Fatalf("round = %v, want a clean pass — text cannot decide a structured face", err)
				}
				return
			}
			typedKindRide(t, err, c.wantKind)
			if !strings.Contains(err.Error(), c.out) {
				t.Errorf("error %q should keep the marker text the classification matched", err)
			}
		})
	}
}

// TestRunJailedGenuineFailureNotRescued pins the boundary: a plain task
// failure — no structured api_error report, no marker hit — keeps today's
// outcome, a generic error that fails the run, so the rescue never masks a
// genuine agent failure.
func TestRunJailedGenuineFailureNotRescued(t *testing.T) {
	scrubBugFilingEnv(t)
	newStubLog(t)
	stubBin(t, "ai-jail", "echo 'tests failed: 3 broken'; exit 1")

	_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "do things",
	})
	if err == nil {
		t.Fatal("want error from a genuinely failing round")
	}
	if errors.Is(err, ErrAPIExhausted) {
		t.Errorf("a plain failure must not route into the api-error rescue: %v", err)
	}
}

// TestRunJailedFailureOutputNeverCarriesCredentialValue pins the redaction
// on every plain-text failure wrap: a round's captured output is the one
// place an agent could have echoed the request's own credentials (an
// environment dump quoting ANTHROPIC_API_KEY, a provider error quoting a
// bearer token, an endpoint with the key in its userinfo), so no rendered
// error carries a credential value — each sentinel shape renders masked,
// the surrounding diagnostic survives verbatim, and a short fixture word
// like "sk-test" is not a credential shape and stays untouched.
func TestRunJailedFailureOutputNeverCarriesCredentialValue(t *testing.T) {
	const sentinelKey = "sk-longfixturedeadbeef42"
	const sentinelBearer = "Bearer tokensecretabc123"
	const sentinelHeader = "ANTHROPIC_API_KEY=" + sentinelKey
	const sentinelURL = "https://keylongsecret99@relay.example/v1"
	out := "diagnostic evidence kept: 401 Missing Authentication header\n" +
		sentinelKey + "\n" + sentinelBearer + "\n" + sentinelHeader + "\n" +
		sentinelURL + "\nand sk-test is not a credential shape\n"

	cases := []struct {
		name     string
		agent    string
		cleanEnv bool
		body     string
		wantKind APIErrorKind
	}{
		{"exhausted text wrap", "claude", false,
			"printf 'credit balance too low\n" + out + "' >&2; exit 1", APIExhausted},
		{"generic failure wrap", "claude", false,
			"printf '" + out + "' >&2; exit 1", 0},
		{"clean-exit exhaustion wrap", "opencode", true,
			// The clean-exit classification reads the final non-empty line
			// only, so the round must end on its marker — the sentinels ride
			// the output body the wrap redacts.
			"printf '" + out + "litellm.ratelimiterror: 429\n'; exit 0", APIExhausted},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			scrubBugFilingEnv(t)
			if c.cleanEnv {
				fakeHome(t)
				t.Setenv("DAEDALUS_AGENT", c.agent)
			}
			newStubLog(t)
			stubBin(t, "ai-jail", c.body)

			_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
				WorktreePath: t.TempDir(),
				Prompt:       "do things",
			})
			if c.wantKind == 0 {
				if err == nil {
					t.Fatal("want error from the failing round")
				}
			} else {
				typedKindRide(t, err, c.wantKind)
			}
			msg := err.Error()
			for _, secret := range []string{sentinelKey, sentinelBearer, "tokensecretabc123", sentinelHeader, sentinelURL, "keylongsecret99"} {
				if strings.Contains(msg, secret) {
					t.Errorf("rendered error carries the credential sentinel %q: %q", secret, msg)
				}
			}
			for _, want := range []string{
				"sk-***REDACTED***",
				"bearer ***REDACTED***",
				"ANTHROPIC_API_KEY=***REDACTED***",
				"https://***REDACTED***@relay.example/v1",
				"401 Missing Authentication header",
				"sk-test is not a credential shape",
			} {
				if !strings.Contains(msg, want) {
					t.Errorf("rendered error %q should contain %q — the diagnostic survives, only the credential value is masked", msg, want)
				}
			}
		})
	}
}

// TestRunJailedUnverifiedCliFacesClassifyNothing pins the follow-up's
// classification rule: neither the unrecognized_model warning that rides
// around healthy rounds nor a dead-session message ("No conversation found
// with session ID") is provider evidence — no marker set matches them, so
// a round carrying one stays the ordinary bounded failure it was: no quota
// recovery, no auth/config park, no integration verdict. The stale-session
// shape in particular never reached a model request; the fresh-start
// fallback owns it (brokenResume pins its classification).
func TestRunJailedUnverifiedCliFacesClassifyNothing(t *testing.T) {
	cases := []struct {
		name string
		line string
	}{
		{"unrecognized_model warning", `[claude-code:unrecognized_model] {"model":"glm-5.3-flash","query_source":"sdk"}`},
		{"stale-session message", "No conversation found with session ID: da1bd429-dd6d-4b82-8551-dd28cab95072"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			scrubBugFilingEnv(t)
			newStubLog(t)
			stubBin(t, "ai-jail", "printf '"+c.line+"\nround failed for its own reasons\n' >&2; exit 1")

			_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
				WorktreePath: t.TempDir(),
				Prompt:       "do things",
			})
			if err == nil {
				t.Fatal("want error from the failing round")
			}
			for _, family := range []error{ErrAPIExhausted, ErrAgentIntegration} {
				if errors.Is(err, family) {
					t.Errorf("unverified CLI face must not classify as %v: %v", family, err)
				}
			}
			if !strings.Contains(err.Error(), c.line) {
				t.Errorf("error %q should carry the evidence verbatim — the classification is nothing, the diagnostic stays", err)
			}
		})
	}
}

// TestAgentAPIErrorClassify pins agentAPIError's classification table:
// only a structured report decides — pi's last message_end (an error still
// standing at stream end, its errorMessage or a shape fallback), the
// claude result event, hands's last failed event (retriable, or any class
// whose reason carries a transient provider serving signature or an
// authentication/configuration rejection signature) — and chat text or
// unstructured agents never do. Each report also carries its taxonomy kind
// beside the text: a retriable hands event whose reason is a model-output
// artifact (the incomplete_tool_call family, generationArtifactReason) is
// the generation-artifact kind; a report whose text carries an
// authentication/configuration rejection signature (authConfigRejection —
// the recorded 401 "Missing Authentication header") is the auth/config
// kind, retriable or cross-class alike, on all three structured faces;
// every other report — retriable otherwise, the transient rider, pi,
// claude — is exhaustion (their remediation is the family's); no report is
// kind 0.
func TestAgentAPIErrorClassify(t *testing.T) {
	cases := []struct {
		name     string
		agent    string
		stdout   string
		want     string
		wantKind APIErrorKind
	}{
		{"claude api_error result", "claude",
			`{"type":"result","terminal_reason":"api_error","result":"boom"}`,
			"terminal_reason api_error: boom", APIExhausted},
		{"claude healthy result", "claude",
			`{"type":"result","result":"done"}`, "", 0},
		{"claude non-result events ignored", "claude",
			"not json\n" + `{"type":"system","subtype":"init"}`, "", 0},
		{"pi error standing", "pi",
			`{"type":"message_end","message":{"stopReason":"error","errorMessage":"p500"}}`, "p500", APIExhausted},
		{"pi error standing without a message", "pi",
			`{"type":"message_end","message":{"stopReason":"error"}}`, "stopReason error", APIExhausted},
		{"pi error then clean end", "pi",
			`{"type":"message_end","message":{"stopReason":"error"}}` + "\n" +
				`{"type":"message_end","message":{}}`, "", 0},
		{"pi clean stream", "pi",
			`{"type":"message_end","message":{"content":[{"type":"text","text":"done"}]}}`, "", 0},
		{"hands retriable failure", "hands",
			`{"kind":"failed","payload":{"class":"retriable","reason":"connection refused"}}`,
			"class retriable: connection refused", APIExhausted},
		// The generation-artifact face: a retriable hands event whose
		// reason names a model-output artifact — the work is good and the
		// generation was not, so the kind must say artifact (the workflow's
		// short re-run), never exhaustion (the hourly crawl whose premise,
		// a dry provider, is false here). Matched on the artifact's shapes
		// only: the underscore token, its spaced prose, any casing.
		{"hands retriable generation artifact (the underscore token)", "hands",
			`{"kind":"failed","payload":{"class":"retriable","reason":"incomplete_tool_call: the tool call arrived truncated"}}`,
			"class retriable: incomplete_tool_call: the tool call arrived truncated", APIGenerationArtifact},
		{"hands retriable generation artifact (the spaced prose)", "hands",
			`{"kind":"failed","payload":{"class":"retriable","reason":"the serving wire refused the incomplete tool call mid-stream"}}`,
			"class retriable: the serving wire refused the incomplete tool call mid-stream", APIGenerationArtifact},
		{"hands retriable generation artifact ignores case", "hands",
			`{"kind":"failed","payload":{"class":"retriable","reason":"Incomplete_Tool_Call while streaming the turn"}}`,
			"class retriable: Incomplete_Tool_Call while streaming the turn", APIGenerationArtifact},
		// Near-miss phrasings stay out of the artifact family and their
		// rounds ride the exhaustion face — the bounded mis-bucket the
		// shape match accepts until a live round's reason grows the family.
		{"hands retriable near-miss stem stays exhaustion", "hands",
			`{"kind":"failed","payload":{"class":"retriable","reason":"incomplete_tool: the turn arrived truncated"}}`,
			"class retriable: incomplete_tool: the turn arrived truncated", APIExhausted},
		{"hands retriable reordered artifact prose stays exhaustion", "hands",
			`{"kind":"failed","payload":{"class":"retriable","reason":"tool call incomplete: retry the turn"}}`,
			"class retriable: tool call incomplete: retry the turn", APIExhausted},
		{"hands last retriable wins", "hands",
			`{"kind":"failed","payload":{"class":"retriable","reason":"first try"}}` + "\n" +
				`{"kind":"failed","payload":{"class":"retriable","reason":"second try"}}`,
			"class retriable: second try", APIExhausted},
		// hands's failed events are stream-terminal (probe-pinned
		// 2026-10-25: always the stream's last line, exit 1 — internal
		// retries are silent, so nothing real ever follows a failed
		// event), making last-wins the guard's totality semantics, not a
		// pi-mirror standing rule. This row pins the guard's shape on
		// that documented-unreachable shape so a future edit that
		// "mirrors pi" by clearing on a later event fails here
		// deliberately, and a genuine contract change updates the row
		// consciously.
		{"hands last-wins is total past any later event", "hands",
			`{"kind":"failed","payload":{"class":"retriable","reason":"first try"}}` + "\n" +
				`{"kind":"started","payload":{"session":"s-9"}}` + "\n" +
				`{"kind":"delivered","payload":{"payload":{"summary":"done"}}}`,
			"class retriable: first try", APIExhausted},
		// The transient-serving reclassification: a non-retriable failed
		// event whose reason names a transient provider state reports
		// anyway — the harness cannot know a serving stack's vocabulary,
		// and the 409 unload-pending wedge reached this parser as class
		// terminal while the server answered minutes later. The rider is
		// unchanged by the taxonomy: a reclassified transient is the
		// exhaustion face, never a kind of its own.
		{"hands 409 unload-pending reclassifies a terminal round", "hands",
			`{"kind":"failed","payload":{"class":"terminal","reason":"409 Model glm-selfhost is busy; cannot start work while unload is pending (try again shortly)"}}`,
			"provider transient (declared terminal): 409 Model glm-selfhost is busy; cannot start work while unload is pending (try again shortly)", APIExhausted},
		{"hands a classless failed event reclassifies as none", "hands",
			`{"kind":"failed","payload":{"reason":"502 bad gateway"}}`,
			"provider transient (declared none): 502 bad gateway", APIExhausted},
		{"hands 429 reclassifies a round-level class", "hands",
			`{"kind":"failed","payload":{"class":"no-delivery","reason":"429 rate limited"}}`,
			"provider transient (declared no-delivery): 429 rate limited", APIExhausted},
		{"hands 409 without the unload phrase keeps its class", "hands",
			`{"kind":"failed","payload":{"class":"terminal","reason":"409 conflicting session write"}}`, "", 0},
		// The auth/config faces: a rejection signature in a structured
		// report is the auth/config kind — never exhaustion, whose hourly
		// crawl once absorbed the recorded 401 and sent an operator fixing
		// the wrong layer. Matched on the status word and the rejection
		// vocabulary only, so quota lines (429, credit balance) keep the
		// exhaustion face and a 401 inside a larger number is not a word.
		{"claude 401 result is the auth/config face", "claude",
			`{"type":"result","terminal_reason":"api_error","result":"Failed to authenticate. API Error: 401 Missing Authentication header"}`,
			"terminal_reason api_error: Failed to authenticate. API Error: 401 Missing Authentication header", APIAuthConfig},
		{"claude invalid-key result is the auth/config face", "claude",
			`{"type":"result","terminal_reason":"api_error","result":"invalid api key provided"}`,
			"terminal_reason api_error: invalid api key provided", APIAuthConfig},
		{"claude 429 result stays exhaustion", "claude",
			`{"type":"result","terminal_reason":"api_error","result":"API Error: 429 rate limit exceeded"}`,
			"terminal_reason api_error: API Error: 429 rate limit exceeded", APIExhausted},
		{"claude 401 inside a larger number stays exhaustion", "claude",
			`{"type":"result","terminal_reason":"api_error","result":"request 4012 was rejected"}`,
			"terminal_reason api_error: request 4012 was rejected", APIExhausted},
		{"pi 401 errorMessage is the auth/config face", "pi",
			`{"type":"message_end","message":{"stopReason":"error","errorMessage":"Failed to authenticate. API Error: 401 Missing Authentication header"}}`,
			"Failed to authenticate. API Error: 401 Missing Authentication header", APIAuthConfig},
		{"pi 429 errorMessage stays exhaustion", "pi",
			`{"type":"message_end","message":{"stopReason":"error","errorMessage":"provider 429 rate limited"}}`,
			"provider 429 rate limited", APIExhausted},
		{"hands retriable auth rejection keeps its report shape", "hands",
			`{"kind":"failed","payload":{"class":"retriable","reason":"401 Missing Authentication header"}}`,
			"class retriable: 401 Missing Authentication header", APIAuthConfig},
		{"hands cross-class auth rejection reclassifies", "hands",
			`{"kind":"failed","payload":{"class":"terminal","reason":"authentication_error: the wire's key was refused"}}`,
			"provider auth/config rejection (declared terminal): authentication_error: the wire's key was refused", APIAuthConfig},
		{"hands classless auth rejection reclassifies as none", "hands",
			`{"kind":"failed","payload":{"reason":"missing authentication header"}}`,
			"provider auth/config rejection (declared none): missing authentication header", APIAuthConfig},
		{"hands 401 inside a larger number keeps its class", "hands",
			`{"kind":"failed","payload":{"class":"terminal","reason":"request 4012 rejected"}}`, "", 0},
		// The recorded healthy-shape warning: the unrecognized_model line
		// rides around healthy and failed rounds alike — a CLI warning is
		// never an authoritative terminal verdict, so it classifies nothing
		// (no model change, no dry-hold, no quota recovery).
		{"claude unrecognized_model warning beside a healthy result classifies nothing", "claude",
			`[claude-code:unrecognized_model] {"model":"glm-5.3-flash","query_source":"sdk"}` + "\n" +
				`{"type":"result","result":"done"}`, "", 0},
		{"hands a code inside a larger number is not a status", "hands",
			`{"kind":"failed","payload":{"class":"terminal","reason":"error 4290 sub-codes"}}`, "", 0},
		// The retriable branch decides first: a retriable event whose
		// reason is a transient serving state keeps its face and its kind
		// is plain exhaustion — the artifact question never reaches it,
		// and the transient rider never overrides a declared-retriable
		// class.
		{"hands retriable keeps its face even on a transient reason", "hands",
			`{"kind":"failed","payload":{"class":"retriable","reason":"503 upstream unavailable"}}`,
			"class retriable: 503 upstream unavailable", APIExhausted},
		{"hands last failed event wins across classes", "hands",
			`{"kind":"failed","payload":{"class":"retriable","reason":"first try"}}` + "\n" +
				`{"kind":"failed","payload":{"class":"terminal","reason":"409 unload is pending; model busy"}}`,
			"provider transient (declared terminal): 409 unload is pending; model busy", APIExhausted},
		{"hands no-delivery stays generic", "hands",
			`{"kind":"failed","payload":{"class":"no-delivery","reason":"loop guard"}}`, "", 0},
		{"hands terminal class stays generic", "hands",
			`{"kind":"failed","payload":{"class":"terminal","reason":"unusable response"}}`, "", 0},
		{"hands clean stream", "hands",
			`{"kind":"started","payload":{"session":"s"}}` + "\n" +
				`{"kind":"delivered","payload":{"payload":{"summary":"done"}}}`, "", 0},
		{"hands non-json lines ignored", "hands", "not json", "", 0},
		{"aider has no structured face", "aider", "litellm.apitimeouterror", "", 0},
		{"opencode has no structured face", "opencode", "api connection error", "", 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, kind := agentAPIError(c.agent, c.stdout)
			if got != c.want {
				t.Errorf("agentAPIError(%q, %q) = %q, want %q", c.agent, c.stdout, got, c.want)
			}
			if kind != c.wantKind {
				t.Errorf("agentAPIError(%q, %q) kind = %d, want %d", c.agent, c.stdout, kind, c.wantKind)
			}
		})
	}
}

// TestTransientProviderReason pins the serving-stack vocabulary the hands
// reclassification reads: 429 and the 5xx gateway codes are transient as
// bare words, 409 only with the unload phrase (matched on the stem, any
// casing — rewordings of the same serving state still hit, a genuine
// conflict never does), a code inside a larger number is not a word, and
// the absence of any code is not transient — an untracked class must stay
// the round-level verdict it was.
func TestTransientProviderReason(t *testing.T) {
	cases := []struct {
		name   string
		reason string
		want   bool
	}{
		{"429 rate limit is transient", "429 too many requests", true},
		{"502 gateway is transient", "502 bad gateway", true},
		{"503 overloaded is transient", "server said 503 overloaded", true},
		{"504 upstream timeout is transient", "504 gateway timeout", true},
		{"409 with the unload phrase is transient", "409 Model m is busy; cannot start work while unload is pending", true},
		{"409 reworded still carries the stem", "409 cannot start work while UNLOAD is pending for m", true},
		{"409 without the phrase is a real conflict", "409 conflicting session write", false},
		{"500 is not in the vocabulary", "500 internal server error", false},
		{"a code inside a larger number is not a word", "error 4290 sub-codes", false},
		{"no code at all is not transient", "unusable response shape", false},
		{"empty reason is not transient", "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := transientProviderReason(c.reason); got != c.want {
				t.Errorf("transientProviderReason(%q) = %v, want %v", c.reason, got, c.want)
			}
		})
	}
}

// TestAuthConfigRejection pins the credential-rejection vocabulary the
// auth/config reclassification reads: the 401 status word as a bare word
// (by definition a credential/configuration refusal, never a capacity
// state) and the rejection phrases, any casing; a code inside a larger
// number is not a word; quota and transient codes carry no rejection
// evidence, so their rounds keep their own categories; an unverified CLI
// warning (the unrecognized_model line that rides around healthy rounds)
// and a dead-session message are not rejection evidence; and ambiguous
// text stays out — the category parks the run for the operator, so a false
// park would bench a healthy provider under a wrong label.
func TestAuthConfigRejection(t *testing.T) {
	cases := []struct {
		name   string
		reason string
		want   bool
	}{
		{"the recorded 401 face", "Failed to authenticate. API Error: 401 Missing Authentication header", true},
		{"bare 401 status word", "401", true},
		{"missing authentication phrase", "missing authentication header", true},
		{"invalid api key, spaced", "invalid api key provided", true},
		{"invalid_api_key, underscored", "invalid_api_key: refused", true},
		{"invalid x-api-key", "invalid x-api-key header", true},
		{"authentication error, spaced", "authentication error: bad credentials", true},
		{"authentication_error, underscored", "authentication_error", true},
		{"unauthorized, any casing", "Unauthorized", true},
		{"a code inside a larger number is not a word", "error 4012 sub-codes", false},
		{"429 quota carries no rejection evidence", "429 too many requests", false},
		{"credit balance carries no rejection evidence", "credit balance too low", false},
		{"503 transient carries no rejection evidence", "503 upstream unavailable", false},
		{"409 conflict carries no rejection evidence", "409 conflicting session write", false},
		{"an unverified CLI warning is not rejection evidence", `[claude-code:unrecognized_model] {"model":"glm-5.3-flash","query_source":"sdk"}`, false},
		{"a dead-session message is not rejection evidence", "No conversation found with session ID: da1bd429", false},
		{"plain task failure stays out", "tests failed: 3 broken", false},
		{"empty reason stays out", "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := authConfigRejection(c.reason); got != c.want {
				t.Errorf("authConfigRejection(%q) = %v, want %v", c.reason, got, c.want)
			}
		})
	}
}

// TestReferencesPath pins the straggler matcher's boundary rule: the
// per-issue worktree path matches itself, its files, and argument
// boundaries — never a longer sibling (issue-4 vs issue-42) or a word that
// merely contains the path as a substring.
func TestReferencesPath(t *testing.T) {
	const wt = "/wt/alpha/issue-4"
	cases := []struct {
		argv string
		want bool
	}{
		{wt, true},
		{"vim " + wt, true},
		{"vim " + wt + "/sub/dir/file.go", true},
		{"tail -f " + wt + "/log", true},
		{`grep "` + wt + `" -r .`, true},
		{"/wt/alpha/issue-42", false},              // sibling: longer id
		{"/wt/alpha/issue-42/sub", false},          // sibling's file
		{"vim /wt/alpha/issue-4xyz", false},        // path inside a longer word
		{"echo /wt/alpha/issue-4-and-more", false}, // path prefix of a longer token
		{"flutter test", false},                    // no reference at all
		{"/backup/copy-of" + wt, true},             // pinned as-is: the matcher has an end boundary but
		// no start boundary, so a path merely *ending* with the worktree
		// string (a copy filed under another root) still matches —
		// contrived given home-anchored worktree paths, but that is the
		// current semantics, not an accident of this table.
		{"", false},
	}
	for _, c := range cases {
		if got := referencesPath(c.argv, wt); got != c.want {
			t.Errorf("referencesPath(%q, %q) = %v, want %v", c.argv, wt, got, c.want)
		}
	}
}

// TestCleanupPreserveRecoversFromStaleIndexLock pins that a stale
// index.lock — the state a killed round's git leaves behind — is swept and
// staging retried, instead of wedging every later cleanup of the issue.
func TestCleanupPreserveRecoversFromStaleIndexLock(t *testing.T) {
	home := fakeHome(t)
	log := newStubLog(t)
	worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
	fakeGitWorktree(t, worktreePath)
	lock := filepath.Join(t.TempDir(), "index.lock")
	if err := os.WriteFile(lock, []byte("stale"), 0o644); err != nil {
		t.Fatal(err)
	}
	counter := filepath.Join(t.TempDir(), "adds")
	// argv: -C <wt> <sub> …; add fails exactly once (the lock), then the
	// retry after the sweep succeeds. rev-parse hands back the lock's
	// path so the sweep can remove it.
	stubBin(t, "git", `case "$3" in
  rev-parse) printf '%s\n' "`+lock+`"; exit 0 ;;
  add) n=$(cat "`+counter+`" 2>/dev/null || echo 0); n=$((n+1)); echo $n > "`+counter+`"; [ "$n" -gt 1 ] && exit 0; exit 1 ;;
esac
exit 0`)

	if err := CleanupWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42-7",
	}); err != nil {
		t.Fatalf("CleanupWorktreeActivity: %v", err)
	}

	var adds int
	for _, c := range readCalls(t, log) {
		if len(c.Args) >= 4 && c.Args[2] == "add" {
			adds++
		}
	}
	if adds != 2 {
		t.Fatalf("git add called %d times, want 2 (locked, then retried after sweep)", adds)
	}
	if _, err := os.Stat(lock); !os.IsNotExist(err) {
		t.Errorf("stale index.lock should be removed (stat err = %v)", err)
	}
}

// TestCleanupPreserveRenameFallback pins that a rename failure with
// nothing at stake (detached HEAD, or the old aborted ref survived its
// best-effort delete) falls back to pointing the aborted ref at HEAD — the
// commit holds the work — instead of wedging the issue's cleanup.
func TestCleanupPreserveRenameFallback(t *testing.T) {
	home := fakeHome(t)
	newStubLog(t)
	worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
	fakeGitWorktree(t, worktreePath)
	// argv: -C <path> branch <flag> …; every rename (-m) fails, forcing
	// the -f fallback.
	stubBin(t, "git", `case "$3" in
  branch) [ "$4" = "-m" ] && exit 1 ;;
esac
exit 0`)

	if err := CleanupWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42-7",
	}); err != nil {
		t.Fatalf("CleanupWorktreeActivity: %v", err)
	}
}

// TestCleanupPreserveFailureAbortsBeforeDeletion pins the ordering
// guarantee "deletion must never outrun preservation": a staging failure
// (retry already exhausted, no stale lock to sweep) or a commit failure
// that is not a clean "nothing to commit" tree aborts the cleanup before
// any removal step — no `worktree remove`, no prune, and the worktree
// directory itself is left on disk — so unsaved work survives for the next
// run instead of being deleted.
func TestCleanupPreserveFailureAbortsBeforeDeletion(t *testing.T) {
	cases := []struct {
		name    string
		gitStub string
		wantErr string
	}{
		{
			name: "stage failure",
			// add fails and rev-parse reports no lock (empty output), so
			// there is nothing to sweep and no retry: a genuine failure.
			gitStub: `case "$3" in
  add) exit 1 ;;
esac
exit 0`,
			wantErr: "preserve aborted work (stage)",
		},
		{
			name: "commit failure",
			// The commit fails with output that is not "nothing to
			// commit": the work was not saved. (Authorship defaults to
			// false, so the commit subcommand sits at $3, right after -C.)
			gitStub: `case "$3" in
  commit) echo 'error: unable to write object'; exit 1 ;;
esac
exit 0`,
			wantErr: "preserve aborted work (commit)",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			home := fakeHome(t)
			log := newStubLog(t)
			worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
			fakeGitWorktree(t, worktreePath)
			stubBin(t, "git", c.gitStub)

			err := CleanupWorktreeActivity(context.Background(), WorktreeInput{
				RepoPath:   "/repo",
				TaskQueue:  "daedalus",
				IssueID:    "42",
				BranchName: "feat/issue-42-7",
			})
			if err == nil {
				t.Fatal("want cleanup to abort when preservation fails")
			}
			if !strings.Contains(err.Error(), c.wantErr) {
				t.Errorf("error %q should name the failed preserve step %q", err, c.wantErr)
			}
			for _, call := range readCalls(t, log) {
				if len(call.Args) >= 3 && call.Args[2] == "worktree" {
					t.Errorf("removal ran despite failed preservation: %v", call.Args)
				}
			}
			if _, err := os.Stat(worktreePath); err != nil {
				t.Errorf("worktree dir must survive a failed preservation (stat err = %v)", err)
			}
		})
	}
}

// TestCleanupPreserveToleratesNothingToCommit pins the one commit failure
// that is not an abort: a clean tree ("nothing to commit") holds no work to
// lose, so preservation proceeds — the rename still runs and the cleanup
// completes, removing the worktree directory.
func TestCleanupPreserveToleratesNothingToCommit(t *testing.T) {
	home := fakeHome(t)
	log := newStubLog(t)
	// Authorship defaults to false, so the commit subcommand sits at $3,
	// right after -C.
	stubBin(t, "git", `case "$3" in
  commit) echo 'nothing to commit, working tree clean'; exit 1 ;;
esac
exit 0`)
	worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
	fakeGitWorktree(t, worktreePath)

	if err := CleanupWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42-7",
	}); err != nil {
		t.Fatalf("CleanupWorktreeActivity: %v", err)
	}
	var renamed bool
	for _, call := range readCalls(t, log) {
		if contains(call.Args, "aborted/issue-42") && contains(call.Args, "-m") {
			renamed = true
		}
	}
	if !renamed {
		t.Errorf("clean tree should still be renamed to the aborted branch")
	}
	if _, err := os.Stat(worktreePath); !os.IsNotExist(err) {
		t.Errorf("worktree dir should be removed after cleanup (stat err = %v)", err)
	}
}

// TestStragglersInClassifiesTableEntries pins which processes the sweep
// targets: of a stubbed ps table, exactly those whose command line
// references the worktree at a path boundary — never a longer sibling's
// path, a longer word around the path, or processes elsewhere entirely.
func TestStragglersInClassifiesTableEntries(t *testing.T) {
	newStubLog(t)
	wt := t.TempDir()
	stubBin(t, "ps", `printf '%s\n' \
" 111 /bin/sh `+wt+`/repo/tool --watch" \
" 112 `+wt+`/repo/tool" \
" 12345 tail -f `+wt+`2/build.log" \
" 12346 vim /backup/copy`+wt+`x" \
" 12347 make -C /elsewhere" \
" not-a-pid command `+wt+`"`)

	lines, pids := stragglersIn(log.NewStructuredLogger(
		slog.New(slog.NewTextHandler(io.Discard, nil))), wt)

	if len(pids) != 2 || pids[0] != 111 || pids[1] != 112 {
		t.Errorf("pids = %v, want [111 112] (the watcher and the bare worktree command)", pids)
	}
	if len(lines) != len(pids) {
		t.Errorf("lines (%d) and pids (%d) should stay paired", len(lines), len(pids))
	}
}

// TestKillWorktreeStragglersSweepsReferencingProcesses pins the sweep's
// observable effect: a live process whose command line references the
// worktree path is SIGKILLed — a real one, listed by a stubbed ps table
// (the real ps is not usable from every environment the tests run in).
func TestKillWorktreeStragglersSweepsReferencingProcesses(t *testing.T) {
	if !signalsPermitted() {
		t.Skip("environment forbids signals; the sweep's kill cannot be verified here")
	}
	newStubLog(t)
	wt := t.TempDir()
	// A real, disposable process for the sweep to kill.
	straggler := exec.Command("/bin/sleep", "60")
	if err := straggler.Start(); err != nil {
		t.Fatal(err)
	}
	pid := straggler.Process.Pid
	// Death is observed through the wait status, not kill(pid, 0): an
	// unreaped child stays a zombie and the probe keeps succeeding long
	// after the SIGKILL landed. reap waits the child exactly once on
	// every path (assertion, timeout, and cleanup).
	waited := make(chan error, 1)
	var reapOnce sync.Once
	reap := func() {
		reapOnce.Do(func() { waited <- straggler.Wait() })
	}
	t.Cleanup(func() {
		_ = syscall.Kill(pid, syscall.SIGKILL)
		reap()
	})
	stubBin(t, "ps", `printf '%s\n' " `+strconv.Itoa(pid)+` /bin/sh `+wt+`/repo/tool --watch"`)

	killWorktreeStragglers(log.NewStructuredLogger(
		slog.New(slog.NewTextHandler(io.Discard, nil))), wt)

	go reap()
	select {
	case err := <-waited:
		if sig := deathSignal(err); sig == "" {
			t.Errorf("straggler %d did not die to a signal (wait err: %v)", pid, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("straggler %d still alive after the sweep", pid)
	}
}

func TestRunJailedAgentActivity(t *testing.T) {
	scrubBugFilingEnv(t)
	log := newStubLog(t)
	stubBin(t, "ai-jail", "echo AGENT-OUTPUT; exit 0")
	t.Setenv("ANTHROPIC_API_KEY", "sk-test")

	worktree := t.TempDir()
	result, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: worktree,
		Prompt:       "fix the bug",
	})
	if err != nil {
		t.Fatalf("RunJailedAgentActivity: %v", err)
	}
	// Plain (non stream-json) output falls back to the raw stdout.
	if result.Text != "AGENT-OUTPUT\n" {
		t.Errorf("result.Text = %q, want the raw fallback output", result.Text)
	}

	calls := readCalls(t, log)
	if len(calls) != 1 {
		t.Fatalf("ai-jail called %d times, want 1", len(calls))
	}
	// The prompt must travel via stdin, not argv; the agent runs with json
	// output so its text comes back structured (stream-json needs
	// --verbose, which ai-jail's flag guard rejects). The rider segment is
	// computed from the recorded env (see roundEnvRiders): with the staged
	// key it is the ambient base plus ANTHROPIC_API_KEY, in vouch order.
	assertArgs(t, calls[0].Args, slices.Concat(
		[]string{
			"--worktree",
			"--no-save-config",
			"--allow-host",
			"api.anthropic.com",
		},
		roundEnvRiders(calls[0].Env),
		[]string{
			"--mask",
			".claude/settings.json",
			"--mask",
			".claude/settings.local.json",
			"--mask",
			homeClaudeMask(t),
			"--",
			"claude",
			"--output-format",
			"json",
			"-p",
			"--dangerously-skip-permissions",
		},
	), "ai-jail")
	if calls[0].Stdin != "fix the bug" {
		t.Errorf("ai-jail stdin = %q, want the prompt", calls[0].Stdin)
	}
	if !samePath(calls[0].Cwd, worktree) {
		t.Errorf("ai-jail cwd = %q, want %q", calls[0].Cwd, worktree)
	}
	if got := calls[0].Env["ANTHROPIC_API_KEY"]; got != "sk-test" {
		t.Errorf("ai-jail ANTHROPIC_API_KEY = %q, want injected via environment", got)
	}
	for _, arg := range calls[0].Args {
		if strings.Contains(arg, "sk-test") {
			t.Errorf("API key leaked into argv: %q", arg)
		}
	}
}

// TestRunJailedAgentActivityResume pins the session-continuity path: a set
// SessionID makes the claude round resume that conversation (--resume before
// the headless flags, after the agent's own flags), and the reported
// session_id flows back through AgentRunResult for the next round.
func TestRunJailedAgentActivityResume(t *testing.T) {
	scrubBugFilingEnv(t)
	log := newStubLog(t)
	script := `printf '%s\n' '{"type":"result","subtype":"success","result":"resumed work","session_id":"sess-7"}'; exit 0`
	stubBin(t, "ai-jail", script)

	result, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "address the review comments",
		SessionID:    "sess-7",
	})
	if err != nil {
		t.Fatalf("RunJailedAgentActivity: %v", err)
	}
	if result.Text != "resumed work" {
		t.Errorf("result.Text = %q, want %q", result.Text, "resumed work")
	}
	if result.SessionID != "sess-7" {
		t.Errorf("result.SessionID = %q, want %q", result.SessionID, "sess-7")
	}

	calls := readCalls(t, log)
	if len(calls) != 1 {
		t.Fatalf("ai-jail called %d times, want 1", len(calls))
	}
	// Nothing is staged, and the anthropic channel default still fires —
	// the trigger is the channel's URL absence, not credential presence.
	assertArgs(t, calls[0].Args, slices.Concat(
		[]string{"--worktree", "--no-save-config", "--allow-host", "api.anthropic.com"},
		roundEnvRiders(calls[0].Env),
		[]string{
			"--mask",
			".claude/settings.json",
			"--mask",
			".claude/settings.local.json",
			"--mask",
			homeClaudeMask(t),
			"--",
			"claude",
			"--resume",
			"sess-7",
			"--output-format",
			"json",
			"-p",
			"--dangerously-skip-permissions",
		},
	), "ai-jail")
}

// TestRunJailedAgentActivityMasksHomeSettings pins that the operator-level
// ~/.claude/settings.json mask resolves from $HOME at invocation time — not
// a build-host constant — and is appended after the worktree-relative
// masks: the jail's home passthrough would otherwise let the operator's own
// settings env block override the worker-injected provider env in every
// jailed round.
func TestRunJailedAgentActivityMasksHomeSettings(t *testing.T) {
	scrubBugFilingEnv(t)
	log := newStubLog(t)
	stubBin(t, "ai-jail", "echo AGENT-OUTPUT; exit 0")
	t.Setenv("ANTHROPIC_API_KEY", "sk-test")
	home := filepath.Join(t.TempDir(), "operator-home")
	t.Setenv("HOME", home)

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
	args := calls[0].Args
	cutoff := slices.Index(args, "--")
	if cutoff < 0 {
		t.Fatalf("ai-jail args have no -- separator: %q", args)
	}
	assertArgs(t, args[:cutoff], slices.Concat(
		[]string{"--worktree", "--no-save-config", "--allow-host", "api.anthropic.com"},
		roundEnvRiders(calls[0].Env),
		[]string{
			"--mask",
			".claude/settings.json",
			"--mask",
			".claude/settings.local.json",
			"--mask",
			filepath.Join(home, ".claude", "settings.json"),
		},
	), "ai-jail pre-agent flags")
}

// TestRunJailedAgentActivityHomeUnresolved pins the fail-fast path: an
// unresolvable home directory fails the round before ai-jail launches,
// rather than starting a jail without the home settings mask.
func TestRunJailedAgentActivityHomeUnresolved(t *testing.T) {
	scrubBugFilingEnv(t)
	log := newStubLog(t)
	stubBin(t, "ai-jail", "echo AGENT-OUTPUT; exit 0")
	t.Setenv("HOME", "")

	_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "fix the bug",
	})
	if err == nil || !strings.Contains(err.Error(), "resolve home directory") {
		t.Fatalf("err = %v, want a resolve-home-directory failure", err)
	}
	if _, statErr := os.Stat(log); !os.IsNotExist(statErr) {
		t.Errorf("ai-jail launched despite unresolved home (stub log exists)")
	}
}

// TestRunJailedAgentActivityResumeOtherAgents pins the per-CLI resume
// compose: opencode and codex take their resume tokens after the run/exec
// subcommand, so the activity hands over the whole post-`--` argv
// (agentResumeArgs — subcommand and headless flags embedded, and codex's
// provider staging still trails the headless set).
func TestRunJailedAgentActivityResumeOtherAgents(t *testing.T) {
	t.Run("opencode resumes via run -s", func(t *testing.T) {
		scrubBugFilingEnv(t)
		ocMount := opencodeTestEnv(t)
		log := newStubLog(t)
		stubBin(t, "ai-jail", "echo OUTPUT; exit 0")
		t.Setenv("DAEDALUS_AGENT", "opencode")

		res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
			SessionID:    "sess-7",
		})
		if err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}
		if res.Text != "OUTPUT\n" {
			t.Errorf("result.Text = %q, want the raw plain-mode output", res.Text)
		}
		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		assertArgs(t, calls[0].Args, slices.Concat(
			[]string{"--worktree", "--no-save-config", "--allow-host", "api.openai.com", "--allow-host", "models.opencode.ai"},
			roundEnvRiders(calls[0].Env),
			[]string{"--mask", ".claude/settings.json", "--mask", ".claude/settings.local.json",
				"--mask", homeClaudeMask(t)},
			ocMount,
			[]string{"--", "opencode", "run", "-s", "sess-7", "--auto"},
		), "ai-jail")
	})

	t.Run("codex resumes via exec resume, staging trails", func(t *testing.T) {
		scrubBugFilingEnv(t)
		cxMount := codexTestEnv(t)
		log := newStubLog(t)
		stubBin(t, "ai-jail", "echo OUTPUT; exit 0")
		t.Setenv("DAEDALUS_AGENT", "codex")
		t.Setenv("OPENAI_BASE_URL", "https://selfhost.example/v1")
		t.Setenv("OPENAI_API_KEY", "sk-local")
		t.Setenv("OPENAI_MODEL", "glm-selfhost")
		t.Setenv("OPENAI_API_BASE", "https://selfhost.example/v1")

		res, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: t.TempDir(),
			Prompt:       "fix the bug",
			SessionID:    "sess-7",
		})
		if err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}
		if res.Text != "OUTPUT\n" {
			t.Errorf("result.Text = %q, want the raw plain-mode output", res.Text)
		}
		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("ai-jail called %d times, want 1", len(calls))
		}
		assertArgs(t, calls[0].Args, append(slices.Concat(
			[]string{"--worktree", "--no-save-config",
				"--allow-host", "selfhost.example"},
			roundEnvRiders(calls[0].Env),
			[]string{"--mask", ".claude/settings.json", "--mask", ".claude/settings.local.json",
				"--mask", homeClaudeMask(t)},
			cxMount,
			[]string{"--", "codex", "exec", "resume", "sess-7", "-",
				"--dangerously-bypass-approvals-and-sandbox"},
		), stagedCodexArgs("https://selfhost.example/v1", true, "glm-selfhost")...), "ai-jail")
	})
}

// TestAgentConcurrency pins the env parsing behind the concurrency cap:
// positive values pass through; unset, malformed, and non-positive values
// fall back to the config default.
func TestAgentConcurrency(t *testing.T) {
	cases := []struct {
		env  string
		set  bool
		want int
	}{
		{"", false, config.DefaultMaxConcurrentAgentRuns},
		{"1", true, 1},
		{"4", true, 4},
		{"not-a-number", true, config.DefaultMaxConcurrentAgentRuns},
		{"0", true, config.DefaultMaxConcurrentAgentRuns},
		{"-3", true, config.DefaultMaxConcurrentAgentRuns},
	}
	for _, tc := range cases {
		if tc.set {
			t.Setenv("DAEDALUS_MAX_CONCURRENT_AGENT_RUNS", tc.env)
		} else {
			t.Setenv("DAEDALUS_MAX_CONCURRENT_AGENT_RUNS", "")
		}
		if got := agentConcurrency(); got != tc.want {
			t.Errorf("agentConcurrency() with env %q = %d, want %d", tc.env, got, tc.want)
		}
	}
}

// TestRunJailedSlotWaitBounded pins the bounded slot wait: a round queued
// behind a full limiter gives up after slotWaitTimeout with
// ErrAgentSlotsBusy — never by burning its StartToClose budget — and the
// agent is not launched at all.
func TestRunJailedSlotWaitBounded(t *testing.T) {
	old := slotWaitTimeout
	slotWaitTimeout = 100 * time.Millisecond
	t.Cleanup(func() { slotWaitTimeout = old })

	// Occupy every slot the process-wide limiter has. agentLimiter is a
	// sync.Once, so the cap is whatever the first caller in this test
	// binary initialized; cap(lim) is the truth either way.
	lim := agentLimiter()
	for i := 0; i < cap(lim); i++ {
		lim <- struct{}{}
	}
	t.Cleanup(func() {
		for i := 0; i < cap(lim); i++ {
			<-lim
		}
	})

	// The stub would record a call if the bound failed and the round
	// launched; the assertions below catch that via the error text.
	log := newStubLog(t)
	stubBin(t, "ai-jail", "echo SHOULD-NOT-RUN; exit 0")

	done := make(chan error, 1)
	go func() {
		_, err := runJailed(context.Background(), "", t.TempDir(), "do things")
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrAgentSlotsBusy) {
			t.Fatalf("runJailed error = %v, want ErrAgentSlotsBusy", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("runJailed did not give up within the bounded slot wait")
	}
	// The stub log only exists once ai-jail has run at all; absent is the
	// expected zero-call outcome.
	if _, err := os.Stat(log); err == nil {
		if calls := readCalls(t, log); len(calls) != 0 {
			t.Fatalf("ai-jail ran while no slot was free: %d call(s)", len(calls))
		}
	}
}

// TestRunJailedAgentActivityOpenCode pins the opencode path: DAEDALUS_AGENT
// switches the jailed CLI, the headless flags replace claude's, no
// stream-json is requested, the state dir is bridged into the jail
// (opencodeTestEnv — session db and auth), and the plain output is taken
// as-is.
func TestRunJailedAgentActivityOpenCode(t *testing.T) {
	scrubBugFilingEnv(t)
	ocMount := opencodeTestEnv(t)
	log := newStubLog(t)
	stubBin(t, "ai-jail", "echo OPENCODE-OUTPUT; exit 0")
	t.Setenv("DAEDALUS_AGENT", "opencode")

	worktree := t.TempDir()
	result, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: worktree,
		Prompt:       "fix the bug",
	})
	if err != nil {
		t.Fatalf("RunJailedAgentActivity: %v", err)
	}
	if result.Text != "OPENCODE-OUTPUT\n" {
		t.Errorf("result.Text = %q, want the raw plain-mode output", result.Text)
	}
	if result.Thinking != "" {
		t.Errorf("result.Thinking = %q, want empty (plain output has no thinking)", result.Thinking)
	}

	calls := readCalls(t, log)
	if len(calls) != 1 {
		t.Fatalf("ai-jail called %d times, want 1", len(calls))
	}
	// opencode dials the openai wire; with no openai URL staged the
	// channel default fires.
	assertArgs(t, calls[0].Args, slices.Concat(
		[]string{"--worktree", "--no-save-config", "--allow-host", "api.openai.com", "--allow-host", "models.opencode.ai"},
		roundEnvRiders(calls[0].Env),
		[]string{"--mask",
			".claude/settings.json",
			"--mask",
			".claude/settings.local.json",
			"--mask",
			homeClaudeMask(t)},
		ocMount,
		[]string{"--",
			"opencode",
			"run",
			"--auto",
		},
	), "ai-jail")
	if calls[0].Stdin != "fix the bug" {
		t.Errorf("ai-jail stdin = %q, want the prompt", calls[0].Stdin)
	}
}

// TestRunJailedAgentActivityAgentOverride pins the -cli precedence: a run
// whose Agent is set (run -cli/--cli) picks the jailed CLI over the worker's
// DAEDALUS_AGENT — here the worker runs claude while the run asks for
// opencode, and opencode's headless flag set (plus its state-dir bridge) is
// what reaches ai-jail.
func TestRunJailedAgentActivityAgentOverride(t *testing.T) {
	scrubBugFilingEnv(t)
	ocMount := opencodeTestEnv(t)
	log := newStubLog(t)
	stubBin(t, "ai-jail", "echo OPENCODE-OUTPUT; exit 0")
	t.Setenv("DAEDALUS_AGENT", "claude")

	if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "fix the bug",
		Agent:        "opencode",
	}); err != nil {
		t.Fatalf("RunJailedAgentActivity: %v", err)
	}

	calls := readCalls(t, log)
	if len(calls) != 1 {
		t.Fatalf("ai-jail called %d times, want 1", len(calls))
	}
	assertArgs(t, calls[0].Args, slices.Concat(
		[]string{"--worktree", "--no-save-config", "--allow-host", "api.openai.com", "--allow-host", "models.opencode.ai"},
		roundEnvRiders(calls[0].Env),
		[]string{"--mask",
			".claude/settings.json",
			"--mask",
			".claude/settings.local.json",
			"--mask",
			homeClaudeMask(t)},
		ocMount,
		[]string{"--",
			"opencode",
			"run",
			"--auto",
		},
	), "ai-jail")
}

// TestRunJailedAgentActivityWithoutKey pins the no-key behavior: an unset
// API key is not an error — the agent is simply launched and left to
// authenticate on its own (worker-inherited env or its own login).
func TestRunJailedAgentActivityWithoutKey(t *testing.T) {
	newStubLog(t)
	stubBin(t, "ai-jail", "exit 0")
	t.Setenv("ANTHROPIC_API_KEY", "")

	if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "do things",
	}); err != nil {
		t.Fatalf("agent run without a key must not fail, got %v", err)
	}
}

func TestRunJailedAgentActivityFailure(t *testing.T) {
	newStubLog(t)
	stubBin(t, "ai-jail", "echo 'jail rejected' >&2; exit 1")

	_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "do things",
	})
	if err == nil {
		t.Fatal("want error when ai-jail fails")
	}
	if !strings.Contains(err.Error(), "jail rejected") {
		t.Errorf("error %q should contain stderr on failure", err)
	}
}

// TestRunJailedAgentActivityStreamJSON pins the stream-json path: thinking
// and text blocks from assistant messages land in the activity result, other
// stream lines are ignored.
func TestRunJailedAgentActivityStreamJSON(t *testing.T) {
	newStubLog(t)
	script := `printf '%s\n' ` +
		`'{"type":"system","subtype":"init"}' ` +
		`'{"type":"assistant","message":{"content":[{"type":"thinking","thinking":"plan the change"}]}}' ` +
		`'{"type":"assistant","message":{"content":[{"type":"text","text":"did the change"}]}}' ` +
		`'{"type":"result","subtype":"success","result":"did the change"}'; exit 0`
	stubBin(t, "ai-jail", script)

	result, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "fix the bug",
	})
	if err != nil {
		t.Fatalf("RunJailedAgentActivity: %v", err)
	}
	if result.Thinking != "plan the change" {
		t.Errorf("result.Thinking = %q, want %q", result.Thinking, "plan the change")
	}
	if result.Text != "did the change" {
		t.Errorf("result.Text = %q, want %q", result.Text, "did the change")
	}
}

// TestParseAgentStreamJSONFormat pins the --output-format json path: the
// single result object's Result field becomes the text and its session_id
// is reported for later rounds to resume.
func TestParseAgentStreamJSONFormat(t *testing.T) {
	thinking, text, session := parseAgentStream(
		`{"type":"result","subtype":"success","result":"did the change","session_id":"abc123"}`)
	if thinking != "" {
		t.Errorf("thinking = %q, want empty", thinking)
	}
	if text != "did the change" {
		t.Errorf("text = %q, want %q", text, "did the change")
	}
	if session != "abc123" {
		t.Errorf("session = %q, want %q", session, "abc123")
	}
}

// TestParseAgentStreamNoise pins tolerance: non-JSON lines and non-assistant
// events are skipped rather than fatal.
func TestParseAgentStreamNoise(t *testing.T) {
	stdout := "not json at all\n" +
		`{"type":"stream_event","event":{"type":"content_block_delta"}}` + "\n" +
		`{"type":"assistant","message":{"content":[{"type":"text","text":"ok"}]}}` + "\n"
	thinking, text, session := parseAgentStream(stdout)
	if thinking != "" {
		t.Errorf("thinking = %q, want empty", thinking)
	}
	if text != "ok" {
		t.Errorf("text = %q, want %q", text, "ok")
	}
	if session != "" {
		t.Errorf("session = %q, want empty (no event carried one)", session)
	}
}

// TestParseReviewVerdict pins the verdict protocol: the last non-empty line
// decides, NEEDS_MAINTAINER parks for a maintainer, anything not exactly
// APPROVED counts as changes requested, and a missing marker is flagged as
// NoVerdict — still a changes-requested round, but one the workflow counts
// against its strike budget. A real marker (any verdict, including
// CHANGES_REQUESTED) is never NoVerdict.
func TestParseReviewVerdict(t *testing.T) {
	cases := []struct {
		name            string
		out             string
		approved        bool
		needsMaintainer bool
		rebuild         bool
		noVerdict       bool
		comments        string
	}{
		{"approved", "Looks good.\nAPPROVED\n", true, false, false, false, "Looks good."},
		{"changes requested", "Do X.\nCHANGES_REQUESTED", false, false, false, false, "Do X."},
		{"needs maintainer", "Need a secret.\nNEEDS_MAINTAINER", false, true, false, false, "Need a secret."},
		{"rebuild", "handler drops the error path.\nREBUILD", false, false, true, false, "handler drops the error path."},
		{"trailing blank lines", "fine\nAPPROVED\n\n\n", true, false, false, false, "fine"},
		{"no marker keeps whole output", "the error path is untested", false, false, false, true, "the error path is untested"},
		{"lowercase is not approved", "fine\napproved", false, false, false, true, "fine\napproved"},
		{"lowercase is not a maintainer halt", "fine\nneeds_maintainer", false, false, false, true, "fine\nneeds_maintainer"},
		{"lowercase is not a rebuild", "fine\nrebuild", false, false, false, true, "fine\nrebuild"},
		// The run 01a1ff36 failure shape: the verdict word wrapped in a
		// markdown heading is not a verdict line, whatever the word —
		// exactly-token matching degrades it to NoVerdict (still a
		// changes-requested round, but counted against the strike budget),
		// with the whole output — heading included — riding back as comments.
		{"markdown-embedded is no verdict", "the plan skips validation\n### **CHANGES_REQUESTED**:", false, false, false, true, "the plan skips validation\n### **CHANGES_REQUESTED**:"},
		{"empty output is verdictless", "", false, false, false, true, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := parseReviewVerdict(tc.out)
			if got.Approved != tc.approved {
				t.Errorf("Approved = %v, want %v", got.Approved, tc.approved)
			}
			if got.NeedsMaintainer != tc.needsMaintainer {
				t.Errorf("NeedsMaintainer = %v, want %v", got.NeedsMaintainer, tc.needsMaintainer)
			}
			if got.Rebuild != tc.rebuild {
				t.Errorf("Rebuild = %v, want %v", got.Rebuild, tc.rebuild)
			}
			if got.NoVerdict != tc.noVerdict {
				t.Errorf("NoVerdict = %v, want %v", got.NoVerdict, tc.noVerdict)
			}
			if got.Comments != tc.comments {
				t.Errorf("Comments = %q, want %q", got.Comments, tc.comments)
			}
		})
	}
}

func TestRunJailedReviewerActivityApproved(t *testing.T) {
	log := newStubLog(t)
	// git -C <wt> add -N -A, then git -C <wt> diff HEAD prints the diff, then
	// git -C <wt> reset -q restores the index.
	// argv: -C <wt> <subcmd> ... — the subcommand is $3.
	stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M foo.go\n'; fi
exit 0`)
	stubBin(t, "ai-jail", `printf 'Looks good.\nAPPROVED\n'; exit 0`)

	worktree := t.TempDir()
	res, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
		WorktreePath: worktree,
		Focus:        "the implementation",
	})
	if err != nil {
		t.Fatalf("RunJailedReviewerActivity: %v", err)
	}
	if !res.Approved {
		t.Error("Approved = false, want true")
	}
	if res.Comments != "Looks good." {
		t.Errorf("Comments = %q, want %q", res.Comments, "Looks good.")
	}

	calls := readCalls(t, log)
	if len(calls) != 7 {
		t.Fatalf("%d subprocess calls, want 7 (diff digest's add/diff HEAD/reset, then the prompt diff's add/diff HEAD/reset, then ai-jail)", len(calls))
	}
	assertArgs(t, calls[0].Args, []string{"-C", worktree, "add", "-N", "-A"}, "digest git add")
	assertArgs(t, calls[1].Args, []string{"-C", worktree, "diff", "HEAD"}, "digest git diff")
	assertArgs(t, calls[2].Args, []string{"-C", worktree, "reset", "-q"}, "digest git reset")
	assertArgs(t, calls[3].Args, []string{"-C", worktree, "add", "-N", "-A"}, "git add")
	assertArgs(t, calls[4].Args, []string{"-C", worktree, "diff", "HEAD"}, "git diff")
	assertArgs(t, calls[5].Args, []string{"-C", worktree, "reset", "-q"}, "git reset")

	// The result carries the round's diff digest — the sha256 of exactly
	// the diff text both collections gathered (the stub prints it each
	// time).
	wantDigest := sha256.Sum256([]byte("M foo.go\n"))
	if res.DiffDigest != hex.EncodeToString(wantDigest[:]) {
		t.Errorf("DiffDigest = %q, want the sha256 of the collected diff", res.DiffDigest)
	}

	// The reviewer prompt must carry the focus, the diff, and the verdict
	// instructions — via stdin, like every prompt.
	jailed := calls[6]
	for _, want := range []string{"the implementation", "M foo.go", "APPROVED", "CHANGES_REQUESTED"} {
		if !strings.Contains(jailed.Stdin, want) {
			t.Errorf("reviewer prompt should mention %q", want)
		}
	}
	if strings.Contains(jailed.Stdin, "Latest test run output") {
		t.Error("reviewer prompt should not mention test output when none was given")
	}
}

func TestRunJailedReviewerActivityChangesRequested(t *testing.T) {
	log := newStubLog(t)
	stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'A foo_test.go\n'; fi
exit 0`)
	stubBin(t, "ai-jail", `printf 'Cover the error path.\nCHANGES_REQUESTED\n'; exit 0`)

	res, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
		WorktreePath: t.TempDir(),
		Focus:        "the test suite",
		TestLogs:     "--- FAIL: TestBoom",
	})
	if err != nil {
		t.Fatalf("RunJailedReviewerActivity: %v", err)
	}
	if res.Approved {
		t.Error("Approved = true, want false")
	}
	if res.Comments != "Cover the error path." {
		t.Errorf("Comments = %q, want %q", res.Comments, "Cover the error path.")
	}

	calls := readCalls(t, log)
	if len(calls) != 7 {
		t.Fatalf("%d subprocess calls, want 7 (diff digest's add/diff HEAD/reset, then the prompt diff's add/diff HEAD/reset, then ai-jail)", len(calls))
	}
	// Test logs given to the reviewer must reach its prompt.
	for _, want := range []string{"Latest test run output", "--- FAIL: TestBoom"} {
		if !strings.Contains(calls[6].Stdin, want) {
			t.Errorf("reviewer prompt should mention %q", want)
		}
	}
}

// TestRunJailedReviewerActivityPlanReview pins the plan-review framing's
// ride from ReviewInput to the rendered reviewer prompt: PlanReview true
// swaps the blind-collection NO-DIFF contract for the plan-verification
// one (repository inspection in scope, the judge-the-plan phase rule, the
// plan-shaped verdict contract) — without it, an empty-diff plan round
// would render the failed-collection guard and park every plan review.
func TestRunJailedReviewerActivityPlanReview(t *testing.T) {
	log := newStubLog(t)
	stubBin(t, "git", `exit 0`)
	stubBin(t, "ai-jail", `printf 'The plan is sound.\nAPPROVED\n'; exit 0`)

	res, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
		WorktreePath: t.TempDir(),
		Focus:        "the plan for this run. The task:\n\nship the widget\n\nThe plan:\n\nSub-task 1: build the widget.",
		Role:         RoleDevReview,
		PlanReview:   true,
	})
	if err != nil {
		t.Fatalf("RunJailedReviewerActivity: %v", err)
	}
	if !res.Approved {
		t.Errorf("Approved = false (comments %q), want the plan review to run and approve", res.Comments)
	}

	calls := readCalls(t, log)
	if len(calls) == 0 {
		t.Fatal("no subprocess calls recorded, want the jailed reviewer round")
	}
	jailed := calls[len(calls)-1]
	if jailed.Args[0] != "--worktree" {
		t.Fatalf("last call args %v, want the ai-jail round", jailed.Args)
	}
	for _, want := range []string{
		"NO DIFF — by design, not by failure",
		"Verifying the plan against the repository is this review's job",
		"this is the plan-review phase, so you write no code, change no files, and judge the plan only",
		"the plan for this run",
		"Sub-task 1: build the widget.",
	} {
		if !strings.Contains(jailed.Stdin, want) {
			t.Errorf("reviewer prompt should carry the plan-verification framing and the plan itself (%q)", want)
		}
	}
	for _, ban := range []string{
		"Do not search the worktree",
		"the collection failed and the verdict is NEEDS_MAINTAINER, naming the empty diff",
		"Verifying the claim against the repository is this review's job",
	} {
		if strings.Contains(jailed.Stdin, ban) {
			t.Errorf("reviewer prompt must not carry %q", ban)
		}
	}
}

// TestRunJailedReviewerActivityAgentOverride pins the reviewer-side -cli
// plumbing: ReviewInput.Agent picks the jailed CLI for the review round too,
// over the worker's DAEDALUS_AGENT.
//
// The opencode round's attribution bookkeeping shells out to `opencode
// session list` — the pre-launch snapshot, watcher ticks while the round
// runs, and the post-round sweep — so neither the call count nor the
// ai-jail index is stable: the total depends on host timing. The jail call
// is asserted by identification (its --worktree argv), and the attribution
// polling is pinned on its deterministic legs (the snapshot and the sweep)
// rather than an exact total.
func TestRunJailedReviewerActivityAgentOverride(t *testing.T) {
	scrubBugFilingEnv(t)
	ocMount := opencodeTestEnv(t)
	log := newStubLog(t)
	fakeOpencodeList(t, "[]") // the attribution list: hermetic, empty, instant
	stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M foo.go\n'; fi
exit 0`)
	stubBin(t, "ai-jail", `printf 'Looks good.\nAPPROVED\n'; exit 0`)
	t.Setenv("DAEDALUS_AGENT", "claude")

	if _, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
		WorktreePath: t.TempDir(),
		Focus:        "the implementation",
		Agent:        "opencode",
	}); err != nil {
		t.Fatalf("RunJailedReviewerActivity: %v", err)
	}

	calls := readCalls(t, log)
	jail := -1
	lists := 0
	for i, call := range calls {
		if len(call.Args) > 0 && call.Args[0] == "--worktree" {
			if jail >= 0 {
				t.Fatalf("ai-jail called twice: %v and %v", calls[jail].Args, call.Args)
			}
			jail = i
			continue
		}
		if len(call.Args) >= 2 && call.Args[0] == "session" && call.Args[1] == "list" {
			lists++
		}
	}
	if jail < 0 {
		t.Fatalf("no ai-jail call among %d subprocess calls: %v", len(calls), calls)
	}
	assertArgs(t, calls[jail].Args, slices.Concat(
		[]string{"--worktree", "--no-save-config", "--allow-host", "api.openai.com", "--allow-host", "models.opencode.ai"},
		roundEnvRiders(calls[jail].Env),
		[]string{"--mask",
			".claude/settings.json",
			"--mask",
			".claude/settings.local.json",
			"--mask",
			homeClaudeMask(t)},
		ocMount,
		[]string{"--",
			"opencode",
			"run",
			"--auto",
		},
	), "review jail")
	// The attribution polling's deterministic legs: the pre-launch snapshot
	// and the post-round sweep each consult the session list exactly once;
	// the 2s watcher ticks between them land only as host timing allows,
	// which is why no exact total is pinned.
	if lists < 2 {
		t.Errorf("%d `opencode session list` calls, want at least the snapshot and the post-round sweep", lists)
	}
}

// TestRunJailedReviewerActivityThinking pins the reviewer CoT capture: a
// reviewer whose stream is structured (claude's schema) carries its native
// thinking into ReviewResult.Thinking beside the parsed verdict — the -cot
// view's preferred source — while a plain-text reviewer's round leaves it
// empty rather than guessing an inline split.
func TestRunJailedReviewerActivityThinking(t *testing.T) {
	t.Run("a stream-json reviewer's native thinking is captured", func(t *testing.T) {
		log := newStubLog(t)
		stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M foo.go\n'; fi
exit 0`)
		stubBin(t, "ai-jail", `printf '%s\n' '{"type":"assistant","message":{"content":[{"type":"thinking","thinking":"reviewer native reasoning"}]}}'
printf '%s\n' '{"type":"assistant","message":{"content":[{"type":"text","text":"Looks good.\nAPPROVED"}]}}'
printf '%s\n' '{"type":"result","subtype":"success","result":"Looks good.\nAPPROVED","session_id":"rev-sess","total_cost_usd":0.2,"duration_ms":900}'
exit 0`)

		res, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
			WorktreePath: t.TempDir(),
			Focus:        "the implementation",
		})
		if err != nil {
			t.Fatalf("RunJailedReviewerActivity: %v", err)
		}
		if !res.Approved || res.Comments != "Looks good." {
			t.Errorf("verdict = (approved %v, comments %q), want the parsed APPROVED with its comments", res.Approved, res.Comments)
		}
		if res.Thinking != "reviewer native reasoning" {
			t.Errorf("Thinking = %q, want the stream's thinking block", res.Thinking)
		}
		if res.SessionID != "rev-sess" {
			t.Errorf("SessionID = %q, want the stream's session", res.SessionID)
		}

		calls := readCalls(t, log)
		if len(calls) != 7 {
			t.Fatalf("%d subprocess calls, want 7 (diff digest's add/diff HEAD/reset, then the prompt diff's add/diff HEAD/reset, then ai-jail)", len(calls))
		}
	})

	t.Run("a plain-text reviewer captures no thinking", func(t *testing.T) {
		newStubLog(t)
		stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M foo.go\n'; fi
exit 0`)
		stubBin(t, "ai-jail", `printf 'Looks good.\nAPPROVED\n'; exit 0`)

		res, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
			WorktreePath: t.TempDir(),
			Focus:        "the implementation",
		})
		if err != nil {
			t.Fatalf("RunJailedReviewerActivity: %v", err)
		}
		if !res.Approved {
			t.Error("Approved = false, want true")
		}
		if res.Thinking != "" {
			t.Errorf("Thinking = %q, want empty (plain text carries no separable CoT)", res.Thinking)
		}
	})
}

// TestRunJailedReviewerActivityStderrNoise pins the stdout-only verdict rule:
// stderr written after a genuine APPROVED must not flip the verdict.
func TestRunJailedReviewerActivityStderrNoise(t *testing.T) {
	newStubLog(t)
	stubBin(t, "git", "exit 0")
	stubBin(t, "ai-jail", `printf 'Fine.\nAPPROVED\n'; printf 'some jail progress noise\n' >&2; exit 0`)

	res, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
		WorktreePath: t.TempDir(),
		Focus:        "the implementation",
	})
	if err != nil {
		t.Fatalf("RunJailedReviewerActivity: %v", err)
	}
	if !res.Approved {
		t.Error("Approved = false, want true — stderr must not affect the verdict")
	}
	if res.Comments != "Fine." {
		t.Errorf("Comments = %q, want %q", res.Comments, "Fine.")
	}
}

// TestRunJailedReviewerActivityResume pins the reviewer's session continuity:
// a set SessionID resumes the prior review conversation (--resume before the
// headless flags), the reviewer runs with the structured output mode (so the
// verdict is parsed from the json result's text), and the session_id comes
// back on the verdict for the next round of the same role.
func TestRunJailedReviewerActivityResume(t *testing.T) {
	scrubBugFilingEnv(t)
	log := newStubLog(t)
	stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M foo.go\n'; fi
exit 0`)
	script := `printf '%s\n' '{"type":"result","subtype":"success","result":"Addressed.\nAPPROVED","session_id":"rev-9"}'; exit 0`
	stubBin(t, "ai-jail", script)

	res, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
		WorktreePath: t.TempDir(),
		Focus:        "the implementation",
		SessionID:    "rev-9",
	})
	if err != nil {
		t.Fatalf("RunJailedReviewerActivity: %v", err)
	}
	if !res.Approved {
		t.Error("Approved = false, want true (verdict parsed from the json result text)")
	}
	if res.Comments != "Addressed." {
		t.Errorf("Comments = %q, want %q", res.Comments, "Addressed.")
	}
	if res.SessionID != "rev-9" {
		t.Errorf("SessionID = %q, want %q", res.SessionID, "rev-9")
	}

	calls := readCalls(t, log)
	if len(calls) != 7 {
		t.Fatalf("%d subprocess calls, want 7 (diff digest's add/diff HEAD/reset, then the prompt diff's add/diff HEAD/reset, then ai-jail)", len(calls))
	}
	assertArgs(t, calls[6].Args, slices.Concat(
		[]string{"--worktree", "--no-save-config", "--allow-host", "api.anthropic.com"},
		roundEnvRiders(calls[6].Env),
		[]string{
			"--mask",
			".claude/settings.json",
			"--mask",
			".claude/settings.local.json",
			"--mask",
			homeClaudeMask(t),
			"--",
			"claude",
			"--resume",
			"rev-9",
			"--output-format",
			"json",
			"-p",
			"--dangerously-skip-permissions",
		},
	), "ai-jail")
}

func TestFinalizeWorktreeActivity(t *testing.T) {
	home := fakeHome(t)
	log := newStubLog(t)
	// A dirty status report keeps the commit path live: a stubbed-clean tree
	// is the empty-round skip pinned by TestFinalizeWorktreeActivityEmptyTree.
	stubBin(t, "git", `if [ "$3" = "status" ]; then printf 'M  approved.txt\n'; fi
exit 0`)
	worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")

	preserved, err := FinalizeWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42-123",
	})
	if err != nil {
		t.Fatalf("FinalizeWorktreeActivity: %v", err)
	}
	if preserved != "daedalus/issue-42-123" {
		t.Errorf("preserved branch = %q, want daedalus/issue-42-123", preserved)
	}

	calls := readCalls(t, log)
	if len(calls) != 4 {
		t.Fatalf("git called %d times, want 4 (add, status, commit, branch -m)", len(calls))
	}
	assertArgs(t, calls[0].Args, []string{"-C", worktreePath, "add", "-A"}, "finalize add")
	assertArgs(t, calls[1].Args, []string{"-C", worktreePath, "status", "--porcelain"}, "dirty check")
	if !contains(calls[2].Args, "commit") || !contains(calls[2].Args, "daedalus: issue 42") {
		t.Errorf("finalize commit args = %v, want a commit with the issue message", calls[2].Args)
	}
	assertArgs(t, calls[3].Args, []string{"-C", worktreePath, "branch", "-m", "daedalus/issue-42-123"}, "branch rename")
}

// TestFinalizeWorktreeActivityCustomPrefix pins the per-run prefix: the
// deliverable branch lands under BranchPrefix instead of the default
// daedalus/ namespace.
func TestFinalizeWorktreeActivityCustomPrefix(t *testing.T) {
	home := fakeHome(t)
	log := newStubLog(t)
	stubBin(t, "git", `if [ "$3" = "status" ]; then printf 'M  approved.txt\n'; fi
exit 0`)
	worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")

	preserved, err := FinalizeWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:     "/repo",
		TaskQueue:    "daedalus",
		IssueID:      "42",
		BranchName:   "feat/issue-42-123",
		BranchPrefix: "team/ship",
	})
	if err != nil {
		t.Fatalf("FinalizeWorktreeActivity: %v", err)
	}
	if preserved != "team/ship/issue-42-123" {
		t.Errorf("preserved branch = %q, want team/ship/issue-42-123", preserved)
	}

	calls := readCalls(t, log)
	if len(calls) != 4 {
		t.Fatalf("git called %d times, want 4 (add, status, commit, branch -m)", len(calls))
	}
	assertArgs(t, calls[3].Args, []string{"-C", worktreePath, "branch", "-m", "team/ship/issue-42-123"}, "branch rename")
}

// TestFinalizeWorktreeActivityJailStage pins finalize's jail opt-in: only a
// TaskTouchesJail run force-stages the worktree's .ai-jail (invisible to
// `add -A` where the repo ignores the file), and only when it carries
// content — the jail's untouched empty drop must not ship as a commit. The
// stubbed tree stays clean throughout, so the committed case is precisely
// the jail-content deliverable: an authored spec alone carries the
// otherwise empty round through commit and rename, while every other shape
// skips both and returns the in-flight branch.
func TestFinalizeWorktreeActivityJailStage(t *testing.T) {
	for _, tc := range []struct {
		name         string
		touchesJail  bool
		writeSpec    bool
		spec         string
		wantForceAdd bool
		wantCalls    int
		wantBranch   string
	}{
		{name: "authored spec force-staged and committed", touchesJail: true, writeSpec: true, spec: "grant read /etc\n", wantForceAdd: true, wantCalls: 5, wantBranch: "daedalus/issue-42-123"},
		{name: "empty untouched drop skips commit", touchesJail: true, writeSpec: true, wantCalls: 2, wantBranch: "feat/issue-42-123"},
		{name: "missing spec skips commit", touchesJail: true, wantCalls: 2, wantBranch: "feat/issue-42-123"},
		{name: "no flag keeps plain staging, skips commit", touchesJail: false, writeSpec: true, spec: "out-of-scope edit\n", wantCalls: 2, wantBranch: "feat/issue-42-123"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := fakeHome(t)
			log := newStubLog(t)
			stubBin(t, "git", "exit 0")
			worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
			if err := os.MkdirAll(worktreePath, 0o755); err != nil {
				t.Fatal(err)
			}
			if tc.writeSpec {
				if err := os.WriteFile(filepath.Join(worktreePath, ".ai-jail"), []byte(tc.spec), 0o644); err != nil {
					t.Fatal(err)
				}
			}

			branch, err := FinalizeWorktreeActivity(context.Background(), WorktreeInput{
				RepoPath:        "/repo",
				TaskQueue:       "daedalus",
				IssueID:         "42",
				BranchName:      "feat/issue-42-123",
				TaskTouchesJail: tc.touchesJail,
			})
			if err != nil {
				t.Fatalf("FinalizeWorktreeActivity: %v", err)
			}
			if branch != tc.wantBranch {
				t.Errorf("returned branch = %q, want %q", branch, tc.wantBranch)
			}

			calls := readCalls(t, log)
			if len(calls) != tc.wantCalls {
				t.Fatalf("git called %d times, want %d (add, [force add,] status[, commit, branch -m])", len(calls), tc.wantCalls)
			}
			assertArgs(t, calls[0].Args, []string{"-C", worktreePath, "add", "-A"}, "plain stage")
			if tc.wantForceAdd {
				assertArgs(t, calls[1].Args, []string{"-C", worktreePath, "add", "-f", "--", ".ai-jail"}, "force stage")
			}
		})
	}
}

// TestCleanupFinalizedCheckUsesRunPrefix pins that the is-this-run-finalized
// check looks under the run's own prefix: a deliverable preserved under a
// custom prefix still suppresses the aborted-work snapshot.
func TestCleanupFinalizedCheckUsesRunPrefix(t *testing.T) {
	home := fakeHome(t)
	log := newStubLog(t)
	// branch --list under the run's prefix reports the preserved deliverable;
	// argv: -C repo branch --list <pattern> — the pattern is $5.
	stubBin(t, "git", `case "$5" in
  team/ship/*) printf 'team/ship/issue-42-1\n'; exit 0 ;;
esac
exit 0`)
	// The real worktree path CleanupWorktreeActivity stats, so the preserve
	// sequence is genuinely reachable and only the prefix check can suppress it.
	worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
	fakeGitWorktree(t, worktreePath)

	if err := CleanupWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:     "/repo",
		TaskQueue:    "daedalus",
		IssueID:      "42",
		BranchName:   "feat/issue-42-7",
		BranchPrefix: "team/ship",
	}); err != nil {
		t.Fatalf("CleanupWorktreeActivity: %v", err)
	}

	calls := readCalls(t, log)
	// Finalized check, in-flight delete, remove, prune, stale sweep — and
	// crucially no preserve commit / aborted rename, despite the worktree
	// directory still existing.
	if len(calls) != 5 {
		t.Fatalf("git called %d times, want 5 (finalized check, drop in-flight, remove, prune, sweep)", len(calls))
	}
	assertArgs(t, calls[0].Args, []string{"-C", "/repo", "branch", "--list", "team/ship/issue-42-*", "--format=%(refname:short)"}, "finalized check")
	assertArgs(t, calls[1].Args, []string{"-C", "/repo", "branch", "-D", "feat/issue-42-7"}, "drop in-flight branch")
}

// TestCleanupFinalizedCheckIgnoresOtherPrefixes is the mirror of
// TestCleanupFinalizedCheckUsesRunPrefix: a deliverable finalized under a
// different prefix must not suppress this run's aborted-work snapshot.
func TestCleanupFinalizedCheckIgnoresOtherPrefixes(t *testing.T) {
	home := fakeHome(t)
	log := newStubLog(t)
	// branch --list reports a deliverable only under daedalus/, not the run's
	// team/ship prefix; argv: -C repo branch --list <pattern> — $5.
	stubBin(t, "git", `case "$5" in
  daedalus/*) printf 'daedalus/issue-42-1\n'; exit 0 ;;
esac
exit 0`)
	// The real worktree path, so the preserve sequence is genuinely reachable
	// and only the prefix check could suppress it.
	worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
	fakeGitWorktree(t, worktreePath)

	if err := CleanupWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:     "/repo",
		TaskQueue:    "daedalus",
		IssueID:      "42",
		BranchName:   "feat/issue-42-7",
		BranchPrefix: "team/ship",
	}); err != nil {
		t.Fatalf("CleanupWorktreeActivity: %v", err)
	}

	calls := readCalls(t, log)
	if len(calls) != 9 {
		t.Fatalf("git called %d times, want 9 (list, add, commit, checkout probe, drop aborted, rename, remove, prune, sweep)", len(calls))
	}
	assertArgs(t, calls[0].Args, []string{"-C", "/repo", "branch", "--list", "team/ship/issue-42-*", "--format=%(refname:short)"}, "finalized check")
	assertArgs(t, calls[5].Args, []string{"-C", worktreePath, "branch", "-m", "aborted/issue-42"}, "preserve rename")
}

// TestCleanupRejectsReservedBranchPrefix pins the trust boundary: a workflow
// input whose BranchPrefix collides with a reserved namespace fails loudly
// before any git runs, so it can neither suppress the aborted-work snapshot
// nor delete the in-flight branch.
func TestCleanupRejectsReservedBranchPrefix(t *testing.T) {
	fakeHome(t)
	log := newStubLog(t)
	stubBin(t, "git", "exit 0")

	err := CleanupWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:     "/repo",
		TaskQueue:    "daedalus",
		IssueID:      "42",
		BranchName:   "feat/issue-42-7",
		BranchPrefix: "feat",
	})
	if err == nil || !strings.Contains(err.Error(), "reserved") {
		t.Fatalf("want reserved-namespace rejection, got %v", err)
	}
	// The stub log only exists once git runs; its absence is the assertion.
	if _, err := os.Stat(log); !os.IsNotExist(err) {
		t.Errorf("git ran despite the reserved prefix (stat err = %v)", err)
	}
}

// TestFinalizeWorktreeActivityEmptyTree pins the empty approved round: a
// clean tree (nothing staged, no jail content) is a completed round, not a
// failure — finalize skips the commit and rename, returning the in-flight
// branch name so the run completes green. The stub fails any commit, so a
// regression to the unconditional commit surfaces here as the old
// "commit approved work" error instead of silently re-failing live runs.
func TestFinalizeWorktreeActivityEmptyTree(t *testing.T) {
	home := fakeHome(t)
	log := newStubLog(t)
	stubBin(t, "git", `case " $* " in *" commit "*) echo 'nothing to commit, working tree clean' >&2; exit 1 ;; esac
exit 0`)
	worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")

	branch, err := FinalizeWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42-123",
	})
	if err != nil {
		t.Fatalf("FinalizeWorktreeActivity on a clean tree: %v", err)
	}
	if branch != "feat/issue-42-123" {
		t.Errorf("returned branch = %q, want the in-flight feat/issue-42-123", branch)
	}

	calls := readCalls(t, log)
	if len(calls) != 2 {
		t.Fatalf("git called %d times, want 2 (add, status)", len(calls))
	}
	assertArgs(t, calls[0].Args, []string{"-C", worktreePath, "add", "-A"}, "stage")
	assertArgs(t, calls[1].Args, []string{"-C", worktreePath, "status", "--porcelain"}, "clean-tree check")
}

// goWorktree returns a temp worktree carrying a go.mod marker so the static
// detection resolves `go test ./...`.
func goWorktree(t *testing.T) string {
	t.Helper()
	wt := t.TempDir()
	if err := os.WriteFile(filepath.Join(wt, "go.mod"), []byte("module example.com/x\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return wt
}

// TestNativeTestsDeclaredCommand pins the precedence: a .daedalus.yaml
// declaration wins over every detection, and stays unprobed — the repo
// owner's word carries no existence check, so the single recorded call is
// the suite run itself (a probe would add a `command -v` call ahead of
// it, and a runner missing from the worker's PATH could not veto it).
func TestNativeTestsDeclaredCommand(t *testing.T) {
	log := newStubLog(t)
	stubBin(t, "sh", "echo 'suite green'; exit 0")

	wt := t.TempDir()
	if err := os.WriteFile(filepath.Join(wt, "go.mod"), []byte("module x\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wt, ".daedalus.yaml"), []byte("tests: pnpm test --filter ui\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	result, err := RunNativeTestsActivity(context.Background(), wt, "")
	if err != nil {
		t.Fatalf("RunNativeTestsActivity: %v", err)
	}
	if !result.Passed {
		t.Error("Passed = false, want true")
	}
	if result.Command != "sh -c pnpm test --filter ui" {
		t.Errorf("Command = %q, want the declared command", result.Command)
	}
	calls := readCalls(t, log)
	if len(calls) != 1 || !contains(calls[0].Args, "pnpm") {
		t.Errorf("sh calls = %+v, want the declared command", calls)
	}
}

// TestNativeTestsMakefileTargets pins the Makefile fallback: whichever of
// test-ui / test-api the Makefile declares, in that order.
func TestNativeTestsMakefileTargets(t *testing.T) {
	log := newStubLog(t)
	stubBin(t, "make", "echo 'ui+api green'; exit 0")

	wt := t.TempDir()
	mk := "build:\n\tgo build ./...\n\ntest-ui:\n\tnpx vitest run\n\ntest-api:\n\tnpx pytest api\n"
	if err := os.WriteFile(filepath.Join(wt, "Makefile"), []byte(mk), 0o644); err != nil {
		t.Fatal(err)
	}

	result, err := RunNativeTestsActivity(context.Background(), wt, "")
	if err != nil {
		t.Fatalf("RunNativeTestsActivity: %v", err)
	}
	if !result.Passed {
		t.Error("Passed = false, want true")
	}
	if result.Command != "make test-ui test-api" {
		t.Errorf("Command = %q, want make test-ui test-api", result.Command)
	}
	calls := readCalls(t, log)
	if len(calls) != 2 {
		t.Fatalf("make called %d times, want 2 (the -n existence probe, then the suite)", len(calls))
	}
	assertArgs(t, calls[0].Args, []string{"-n", "test-ui", "test-api"}, "probe")
	assertArgs(t, calls[1].Args, []string{"test-ui", "test-api"}, "suite")

	// A Makefile with only test-api runs only that target.
	wt2 := t.TempDir()
	if err := os.WriteFile(filepath.Join(wt2, "Makefile"), []byte("test-api:\n\tpytest api\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	argv, _, ok := detectedTestCommand(wt2)
	if !ok || strings.Join(argv, " ") != "make test-api" {
		t.Errorf("detectedTestCommand = %v, %v; want make test-api", argv, ok)
	}
}

// TestNativeTestsMakefileTestRuleWins pins the static-detection precedence:
// a Makefile declaring a plain `test:` rule wins over the single-language
// defaults — a repo that composes its own suite means to run the
// composition, not the bare default its primary language would suggest —
// and over the split test-ui/test-api fallback too.
func TestNativeTestsMakefileTestRuleWins(t *testing.T) {
	log := newStubLog(t)
	stubBin(t, "make", "echo 'suite green'; exit 0")

	wt := t.TempDir()
	if err := os.WriteFile(filepath.Join(wt, "go.mod"), []byte("module example.com/x\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mk := "build:\n\tgo build ./...\n\ntest:\n\tgo test ./...\n\tgo vet ./...\n\ntest-ui:\n\tnpx vitest run\n"
	if err := os.WriteFile(filepath.Join(wt, "Makefile"), []byte(mk), 0o644); err != nil {
		t.Fatal(err)
	}

	result, err := RunNativeTestsActivity(context.Background(), wt, "")
	if err != nil {
		t.Fatalf("RunNativeTestsActivity: %v", err)
	}
	if !result.Passed {
		t.Error("Passed = false, want true")
	}
	if result.Command != "make test" {
		t.Errorf("Command = %q, want make test — the repo's own composition", result.Command)
	}
	calls := readCalls(t, log)
	if len(calls) != 2 {
		t.Fatalf("make called %d times, want 2 (the -n existence probe, then the suite)", len(calls))
	}
	assertArgs(t, calls[0].Args, []string{"-n", "test"}, "probe")
	assertArgs(t, calls[1].Args, []string{"test"}, "suite")
	if !samePath(calls[1].Cwd, wt) {
		t.Errorf("suite cwd = %q, want %q", calls[1].Cwd, wt)
	}
}

// TestDetectedTestCommandMakefilePrecedence pins the detection boundary the
// end-to-end siblings run through: the plain `test:` rule beats every
// single-language marker, an assignment sharing the prefix (`test:=v`,
// POSIX `test::=v`) is a variable rather than a rule and leaves the
// language default in place, and the split test-ui/test-api fallback stays
// the tail — a Go repo whose Makefile splits its suites still resolves the
// Go default.
func TestDetectedTestCommandMakefilePrecedence(t *testing.T) {
	// A `test:` rule beats each of the single-language markers.
	for _, marker := range []struct{ name, content string }{
		{"go.mod", "module example.com/x\n"},
		{"package.json", `{"scripts":{"test":"vitest run"}}`},
		{"pyproject.toml", "[tool.pytest.ini_options]\n"},
	} {
		wt := t.TempDir()
		if err := os.WriteFile(filepath.Join(wt, "Makefile"), []byte("test:\n\tnpm test\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(wt, marker.name), []byte(marker.content), 0o644); err != nil {
			t.Fatal(err)
		}
		if argv, _, ok := detectedTestCommand(wt); !ok || strings.Join(argv, " ") != "make test" {
			t.Errorf("%s + test: rule → detectedTestCommand = %v, %v; want make test", marker.name, argv, ok)
		}
	}

	// Assignment-only lines claim nothing: the Go default survives a
	// Makefile whose test-prefixed lines are variables — the glued
	// `:=`/`::=` forms and the target-specific `test: X := 3` form alike —
	// and a Makefile carrying nothing but a target-specific assignment is
	// not detected at all (the repo falls through to discovery, never to a
	// `make test` nothing can run).
	wt := t.TempDir()
	if err := os.WriteFile(filepath.Join(wt, "go.mod"), []byte("module example.com/x\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wt, "Makefile"), []byte("test:=\ntest::=\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if argv, _, ok := detectedTestCommand(wt); !ok || strings.Join(argv, " ") != "go test ./..." {
		t.Errorf("test:= Makefile → detectedTestCommand = %v, %v; want go test ./...", argv, ok)
	}
	// The spaced-colon spelling is the same declared rule: a Go repo whose
	// Makefile says `test :` gets make test, not the bare Go default.
	wtSpaced := t.TempDir()
	if err := os.WriteFile(filepath.Join(wtSpaced, "go.mod"), []byte("module example.com/x\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wtSpaced, "Makefile"), []byte("test :\n\tgo test ./...\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if argv, _, ok := detectedTestCommand(wtSpaced); !ok || strings.Join(argv, " ") != "make test" {
		t.Errorf("spaced `test :` Makefile → detectedTestCommand = %v, %v; want make test", argv, ok)
	}
	// `test` named among several targets on one rule line is the same
	// declared rule: a Go repo whose Makefile says `lint test:` gets
	// make test, not the bare Go default.
	wtMulti := t.TempDir()
	if err := os.WriteFile(filepath.Join(wtMulti, "go.mod"), []byte("module example.com/x\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wtMulti, "Makefile"), []byte("lint test:\n\tnpm test\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if argv, _, ok := detectedTestCommand(wtMulti); !ok || strings.Join(argv, " ") != "make test" {
		t.Errorf("multi-name `lint test:` Makefile → detectedTestCommand = %v, %v; want make test", argv, ok)
	}
	assignOnly := t.TempDir()
	if err := os.WriteFile(filepath.Join(assignOnly, "Makefile"), []byte("test: X := 3\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if argv, _, ok := detectedTestCommand(assignOnly); ok {
		t.Errorf("target-specific-assignment Makefile → detectedTestCommand = %v, %v; want no detection", argv, ok)
	}

	// The split-target fallback is still the tail: go.mod wins over a
	// test-ui-only Makefile.
	wt2 := t.TempDir()
	if err := os.WriteFile(filepath.Join(wt2, "go.mod"), []byte("module example.com/x\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wt2, "Makefile"), []byte("test-ui:\n\tnpx vitest run\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if argv, _, ok := detectedTestCommand(wt2); !ok || strings.Join(argv, " ") != "go test ./..." {
		t.Errorf("go.mod + test-ui Makefile → detectedTestCommand = %v, %v; want go test ./...", argv, ok)
	}
}

// TestDetectedTestCommandMarkers pins the marker each detection tier
// reports: the file (and rule/script) the command resolved from, carried
// so a failed existence probe can name its source in the resolution
// error. The marker text is operator-facing — it lands verbatim in the
// park reason a maintainer reads.
func TestDetectedTestCommandMarkers(t *testing.T) {
	for _, c := range []struct {
		name       string
		files      map[string]string
		wantArgv   string
		wantMarker string
	}{
		{
			name:       "Makefile test rule",
			files:      map[string]string{"Makefile": "test:\n\tnpm test\n"},
			wantArgv:   "make test",
			wantMarker: "Makefile (test: rule)",
		},
		{
			name:       "go.mod",
			files:      map[string]string{"go.mod": "module example.com/x\n"},
			wantArgv:   "go test ./...",
			wantMarker: "go.mod",
		},
		{
			name:       "package.json test script",
			files:      map[string]string{"package.json": `{"scripts":{"test":"vitest run"}}`},
			wantArgv:   "npm test",
			wantMarker: "package.json (test script)",
		},
		{
			name:       "pyproject.toml",
			files:      map[string]string{"pyproject.toml": "[tool.pytest.ini_options]\n"},
			wantArgv:   "pytest -q",
			wantMarker: "pyproject.toml",
		},
		{
			name:       "pytest.ini",
			files:      map[string]string{"pytest.ini": "[pytest]\n"},
			wantArgv:   "pytest -q",
			wantMarker: "pytest.ini",
		},
		{
			name:       "setup.cfg",
			files:      map[string]string{"setup.cfg": "[tool:pytest]\n"},
			wantArgv:   "pytest -q",
			wantMarker: "setup.cfg",
		},
		{
			name:       "Makefile split targets",
			files:      map[string]string{"Makefile": "test-api:\n\tpytest api\n"},
			wantArgv:   "make test-api",
			wantMarker: "Makefile (test-ui/test-api rules)",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			wt := t.TempDir()
			for name, content := range c.files {
				if err := os.WriteFile(filepath.Join(wt, name), []byte(content), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			argv, marker, ok := detectedTestCommand(wt)
			if !ok || strings.Join(argv, " ") != c.wantArgv || marker != c.wantMarker {
				t.Errorf("detectedTestCommand = %v, %q, %v; want %q from %q", argv, marker, ok, c.wantArgv, c.wantMarker)
			}
		})
	}
	// No marker anywhere: detection misses, the marker empty with it.
	wt := t.TempDir()
	if argv, marker, ok := detectedTestCommand(wt); ok || marker != "" || argv != nil {
		t.Errorf("bare repo → detectedTestCommand = %v, %q, %v; want no detection", argv, marker, ok)
	}
}

// TestNativeTestsDetectedCommandProbed pins the existence probe on the
// static path: a detected command is trusted only after probeTestCommand
// verifies its runner — a make candidate dry-run probed (`make -n` ahead
// of its arguments, in the worktree), every other candidate resolved from
// the worktree's PATH the way a shell would — and a failed probe is a
// resolution error wrapping ErrSuiteRunnerMissing that names the command,
// the marker it resolved from, and the .daedalus.yaml escape hatch. The
// error ends resolution: no suite runs (a command-not-found let through
// would gate as a red exit-127 baseline nothing could pass) and no
// discovery round runs (a NONE there would vacuously drop the gate).
func TestNativeTestsDetectedCommandProbed(t *testing.T) {
	t.Run("passing probe runs the suite", func(t *testing.T) {
		log := newStubLog(t)
		stubBin(t, "make", "echo 'suite green'; exit 0")
		wt := t.TempDir()
		if err := os.WriteFile(filepath.Join(wt, "Makefile"), []byte("test:\n\tnpm test\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		result, err := RunNativeTestsActivity(context.Background(), wt, "")
		if err != nil {
			t.Fatalf("RunNativeTestsActivity: %v", err)
		}
		if !result.Passed {
			t.Error("Passed = false, want true")
		}
		if result.Command != "make test" {
			t.Errorf("Command = %q, want make test", result.Command)
		}
		calls := readCalls(t, log)
		if len(calls) != 2 {
			t.Fatalf("make called %d times, want 2 (the -n existence probe, then the suite)", len(calls))
		}
		assertArgs(t, calls[0].Args, []string{"-n", "test"}, "probe")
		if !samePath(calls[0].Cwd, wt) {
			t.Errorf("probe cwd = %q, want the worktree", calls[0].Cwd)
		}
		assertArgs(t, calls[1].Args, []string{"test"}, "suite")
		if !samePath(calls[1].Cwd, wt) {
			t.Errorf("suite cwd = %q, want the worktree", calls[1].Cwd)
		}
	})

	t.Run("failing probe is ErrSuiteRunnerMissing, never a suite or a discovery round", func(t *testing.T) {
		log := newStubLog(t)
		stubBin(t, "make", "exit 3")
		// Discovery must never be reached on a failed probe; the stub makes
		// a degradation visible in the log instead of launching a real round.
		stubBin(t, "ai-jail", "exit 0")
		wt := t.TempDir()
		if err := os.WriteFile(filepath.Join(wt, "Makefile"), []byte("test:\n\tnpm test\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		_, err := RunNativeTestsActivity(context.Background(), wt, "")
		if !errors.Is(err, ErrSuiteRunnerMissing) {
			t.Fatalf("err = %v, want ErrSuiteRunnerMissing — a missing runner is a resolution error, not a red suite", err)
		}
		for _, want := range []string{
			`"make test"`,
			"Makefile (test: rule)",
			".daedalus.yaml",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("err %q should contain %q", err, want)
			}
		}
		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("%d stub calls, want 1 (the probe alone — no suite run, no discovery round)", len(calls))
		}
		assertArgs(t, calls[0].Args, []string{"-n", "test"}, "probe")
	})

	t.Run("bare-name marker probes the PATH-resolved runner", func(t *testing.T) {
		log := newStubLog(t)
		stubBin(t, "go", "echo 'suite green'; exit 0")
		// No sh stub: the existence probe must hit the real shell — a blind
		// sh stub would pass the probe vacuously for any runner.
		wt := goWorktree(t)

		result, err := RunNativeTestsActivity(context.Background(), wt, "")
		if err != nil {
			t.Fatalf("RunNativeTestsActivity: %v", err)
		}
		if !result.Passed {
			t.Error("Passed = false, want true")
		}
		if result.Command != "go test ./..." {
			t.Errorf("Command = %q, want go test ./...", result.Command)
		}
		calls := readCalls(t, log)
		if len(calls) != 1 {
			t.Fatalf("go called %d times, want 1 (the suite alone — the probe resolves the runner through the unstubbed shell)", len(calls))
		}
		assertArgs(t, calls[0].Args, []string{"test", "./..."}, "suite")
		if !samePath(calls[0].Cwd, wt) {
			t.Errorf("suite cwd = %q, want the worktree", calls[0].Cwd)
		}
	})
}

// TestMakefileHasTarget pins the rule recognition itself: `test:` at line
// start is a rule — bare, with prerequisites, or in the POSIX double-colon
// form — and make's whitespace tolerance between the name and the colon is
// honored, so `test :`, `test\t:`, and the spaced double-colon `test ::`
// are the same rule. A rule line may name several targets before one colon
// (make creates a rule for every name on the line), so a match in any
// pre-colon name counts, with leading spaces tolerated — while a name that
// merely extends the target or sits in prerequisite position does not. Any
// `=` in the line rejects it as a variable assignment, never a rule: the
// glued forms (`test:=v`, POSIX `test::=v`), their spaced spellings
// (`test := v`, `test : X := 3`), the target-specific assignments
// (`test: X := 3`, `test: GOFLAGS = -race`, keyword forms included), a
// plain assignment whose value carries the colon (`X = foo test: bar` — its
// `=` precedes the colon), and — the literal scan's documented divergence —
// an `=` inside a $(…) prereq reference, which make would parse as a rule
// but whose expanded prereqs are unbuildable, so the rejection is a safe
// fall-through. Comment text is stripped before matching (make drops
// "#"-to-end-of-line before parsing): a commented rule is not one, and an
// `=` inside a trailing comment no longer poisons a real rule. A define
// body is variable value text, never rules — a `test:` between define and
// endef does not count, one after the body does. A rule after an assignment
// is still found, and a tab-indented recipe line is never a rule, even when
// the echoed text is rule-shaped.
func TestMakefileHasTarget(t *testing.T) {
	for _, c := range []struct {
		mk   string
		want bool
	}{
		{"test:\n\tgo test ./...", true},
		{"test: unit integration\n\tgo test ./...", true},
		{"test::\n\tgo test ./...", true},
		// Whitespace between the name and the colon — make treats all of
		// these as the same rule (GNU-make-probed).
		{"test :\n\tgo test ./...", true},
		{"test : unit integration\n\tgo test ./...", true},
		{"test\t:\n\tgo test ./...", true},
		{"test ::\n\tgo test ./...", true},
		// Several targets on one rule line: make creates a rule for every
		// name, so the target matching any pre-colon name counts — with
		// leading spaces tolerated too, while a name merely extending the
		// target or sitting in prerequisite position never does.
		{"all test: unit\n\tgo test ./...", true},
		{"test all : unit\n\tgo test ./...", true},
		{"lint test check:\n\tgo test ./...", true},
		{"  test:\n\tgo test ./...", true},
		{"testbar foo:\n\ttrue", false},
		{"all: test\n\ttrue", false},
		// Comment text never matches: make strips "#"-to-end-of-line as a
		// comment before parsing, so a commented rule is not one — and an
		// "=" inside a trailing comment no longer poisons a real rule.
		{"# test:", false},
		{"contest: # test:\n\ttrue", false},
		{"test: unit # e2e=1\n\tgo test ./...", true},
		// A define body is variable value text, never rules — a "test:"
		// between define and endef is not a rule, one after the body is.
		{"define X\ntest:\nendef\n", false},
		{"define X :=\ntest:\nendef\n", false},
		{"define X\ntest:\nendef\ntest:\n\tgo test ./...", true},
		{"endef\ntest:\n\tgo test ./...", true},
		{"test:=x", false},
		{"test := x", false},
		{"test:=$(shell date)\nlint:\n\tgolangci-lint run", false},
		{"test::=x", false},
		// Target-specific variable assignments — the "=" sits in a
		// prerequisite position, so a prefix-shaped exclusion misses them.
		{"test: X := 3", false},
		{"test: GOFLAGS = -race", false},
		{"test: override X = 1", false},
		{"test: export X = 1", false},
		{"test : X := 3", false},
		// The literal scan also rejects this rule-shaped line ("=" inside
		// the $(…)); documented safe fall-through, per the helper's comment.
		{"test: $(shell echo a=b)", false},
		{"test:=x\ntest:\n\tgo test ./...", true},
		{"contest:\n\ttrue", false},
		{"testx :\n\ttrue", false},
		{"\ttest:\n\tgo test ./...", false},
		// A recipe line is never a rule, even when the echoed text is
		// rule-shaped.
		{"all:\n\techo 'test:'", false},
		// A plain assignment whose value carries the colon is an
		// assignment: its "=" precedes the colon, so the whole line
		// rejects.
		{"X = foo test: bar", false},
		{"X := foo test: bar", false},
		{".PHONY: test\n", false},
	} {
		if got := makefileHasTarget(c.mk, "test"); got != c.want {
			t.Errorf("makefileHasTarget(%q) = %v, want %v", c.mk, got, c.want)
		}
	}
}

// TestNativeTestsAIDiscovery pins the general fallback: with no static
// markers, a short jailed agent round names the command — and the reply is
// only trusted after the existence probe passes, so the suite round runs
// the model's word only when its runner is verifiable.
func TestNativeTestsAIDiscovery(t *testing.T) {
	log := newStubLog(t)
	stubBin(t, "ai-jail",
		`printf '%s\n' '{"type":"result","subtype":"success","result":"make test-ui test-api"}'; exit 0`)
	// The probe stub: `make -n test-ui test-api` must reach make (and only
	// make — the probe dry-runs, it never executes the suite). The reply's
	// targets are deliberately the ones static detection scans for: the
	// probe is what vouches for them here, since a Makefile carrying them
	// would short-circuit discovery entirely.
	stubBin(t, "make", "exit 0")
	stubBin(t, "sh", "echo 'suite green'; exit 0")

	result, err := RunNativeTestsActivity(context.Background(), t.TempDir(), "")
	if err != nil {
		t.Fatalf("RunNativeTestsActivity: %v", err)
	}
	if !result.Passed {
		t.Error("Passed = false, want true")
	}
	if result.Command != "sh -c make test-ui test-api" {
		t.Errorf("Command = %q, want the AI-discovered command", result.Command)
	}
	calls := readCalls(t, log)
	if len(calls) != 3 {
		t.Fatalf("called %d times, want 3 (discovery + dry-run probe + test run)", len(calls))
	}
	// The probe is a dry run: -n is inserted before the reply's own
	// arguments, so a real make would resolve the targets without
	// executing their recipes.
	assertArgs(t, calls[1].Args, []string{"-n", "test-ui", "test-api"}, "existence probe")
	assertArgs(t, calls[2].Args, []string{"-c", "make test-ui test-api"}, "suite run")
}

// TestNativeTestsAIDiscoveryAgentOverride pins that the run's -cli selection
// reaches the discovery round too: with nothing static detection claims, the
// discovery jail runs the overridden agent — not the worker's DAEDALUS_AGENT
// claude. The Makefile carries a `check:` target — a rule static detection
// ignores (only `test:`, test-ui, test-api are claimed) — so the probed
// reply is real without discovery being short-circuited.
func TestNativeTestsAIDiscoveryAgentOverride(t *testing.T) {
	scrubBugFilingEnv(t)
	ocMount := opencodeTestEnv(t)
	log := newStubLog(t)
	stubBin(t, "ai-jail",
		`printf '%s\n' '{"type":"result","subtype":"success","result":"make check"}'; exit 0`)
	stubBin(t, "sh", "echo 'suite green'; exit 0")
	t.Setenv("DAEDALUS_AGENT", "claude")
	wt := t.TempDir()
	if err := os.WriteFile(filepath.Join(wt, "Makefile"), []byte("check:\n\techo 'suite green'\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := RunNativeTestsActivity(context.Background(), wt, "opencode"); err != nil {
		t.Fatalf("RunNativeTestsActivity: %v", err)
	}

	calls := readCalls(t, log)
	if len(calls) != 2 {
		t.Fatalf("called %d times, want 2 (discovery + test run)", len(calls))
	}
	assertArgs(t, calls[0].Args, slices.Concat(
		[]string{"--worktree", "--no-save-config", "--allow-host", "api.openai.com", "--allow-host", "models.opencode.ai"},
		roundEnvRiders(calls[0].Env),
		[]string{"--mask",
			".claude/settings.json",
			"--mask",
			".claude/settings.local.json",
			"--mask",
			homeClaudeMask(t)},
		ocMount,
		[]string{"--",
			"opencode",
			"run",
			"--auto",
		},
	), "discovery jail")
}

// TestFirstCommandLine pins the reply hygiene: fences and backticks are
// stripped, the first command-shaped line wins, and banner chrome
// (decorative rules, bullets) is skipped rather than ending the scan.
func TestFirstCommandLine(t *testing.T) {
	for _, c := range []struct {
		in, want string
	}{
		{"make test-ui", "make test-ui"},
		{"```sh\nmake test-ui\n```", "make test-ui"},
		{"`npm test`", "npm test"},
		{"\n\npytest -q\nplus more", "pytest -q"},
		{"```\nnothing usable\n", "nothing usable"},
		// Banner chrome precedes the reply in raw stdout: decorative
		// rules and bullet lines are skipped, the reply after them wins.
		{"──────\nmake test-ui", "make test-ui"},
		{"======\ngo test ./...", "go test ./..."},
		{"* nothing detected\nmake test", "make test"},
		// Shell-plausible punctuation starters stay commands.
		{"./gradlew check", "./gradlew check"},
		{"/usr/bin/make -k test", "/usr/bin/make -k test"},
		{"~/bin/run-tests", "~/bin/run-tests"},
		{"$RUN_ALL", "$RUN_ALL"},
		{"$(make test)", "$(make test)"},
		// A decorative rule alone is not a command.
		{"──────", ""},
	} {
		if got := firstCommandLine(c.in); got != c.want {
			t.Errorf("firstCommandLine(%q) = %q, want %q", c.in, got, c.want)
		}
	}
	if got := firstCommandLine(""); got != "" {
		t.Errorf("firstCommandLine(empty) = %q, want empty", got)
	}
}

// TestNativeTestsAIDiscoveryNone pins the NONE contract: an agent round
// answering NONE — bare, case-folded, sentence-punctuated, dressed with
// prose, or preceded by banner chrome — means the repository has no test
// suite at all, so discovery fails with ErrNoSuite (the distinct
// classification the preflight gate passes vacuously) instead of turning
// the word into a suite command, and no suite round runs.
func TestNativeTestsAIDiscoveryNone(t *testing.T) {
	for _, reply := range []string{
		"NONE",
		"none",
		"NONE.",
		"NONE — no test suite",
		// Banner chrome preceding the verdict in the reply itself. The
		// newline is JSON-escaped so the stubbed stdout stays valid JSON.
		"──────\\nNONE",
	} {
		log := newStubLog(t)
		stubBin(t, "ai-jail",
			`printf '%s\n' '{"type":"result","subtype":"success","result":"`+reply+`"}'; exit 0`)
		stubBin(t, "sh", "echo 'suite would run'; exit 0")

		_, err := RunNativeTestsActivity(context.Background(), t.TempDir(), "")
		if !errors.Is(err, ErrNoSuite) {
			t.Errorf("reply %q: err = %v, want ErrNoSuite", reply, err)
		}
		if calls := readCalls(t, log); len(calls) != 1 {
			t.Errorf("reply %q: %d stub calls, want 1 (discovery alone — no suite run)", reply, len(calls))
		}
	}
}

// TestNativeTestsAIDiscoveryFabricatedRunner pins the parroting fix
// (wa-termo 2026-09-26): a model answering `make test` for a repo with no
// Makefile is a fabrication, not a red baseline — the probe rejects it, one
// re-discovery round runs, and the verdict degrades to ErrNoSuite (the
// vacuous gate pass), never to a suite command. Nothing but the two
// discovery rounds runs.
func TestNativeTestsAIDiscoveryFabricatedRunner(t *testing.T) {
	log := newStubLog(t)
	stubBin(t, "ai-jail",
		`printf '%s\n' '{"type":"result","subtype":"success","result":"make test"}'; exit 0`)
	stubBin(t, "sh", "echo 'suite would run'; exit 0")

	// Empty repo: no Makefile, so real `make -n test` fails the probe and
	// the same hallucination comes back on the retry round.
	_, err := RunNativeTestsActivity(context.Background(), t.TempDir(), "")
	if !errors.Is(err, ErrNoSuite) {
		t.Errorf("err = %v, want ErrNoSuite — a fabricated runner must degrade to suite-less", err)
	}
	calls := readCalls(t, log)
	if len(calls) != 2 {
		t.Errorf("%d stub calls, want 2 (discovery + the one probe-fail retry)", len(calls))
	}
	for i, c := range calls {
		if len(c.Args) == 0 || c.Args[0] != "--worktree" {
			t.Errorf("call %d args = %v, want another jailed discovery round — no suite may run", i, c.Args)
		}
	}
}

// TestNativeTestsAIDiscoveryProbeRetry pins that a failed probe buys
// exactly one re-discovery round and a verified second answer is trusted:
// round 1 parrots `make test` into a repo with no Makefile, round 2 names
// the repo's real relative entrypoint. No sh stub — the probe and the
// suite run must hit the real shell, so the self-logging entrypoint stands
// in for the suite.
func TestNativeTestsAIDiscoveryProbeRetry(t *testing.T) {
	log := newStubLog(t)
	// The stub answers per invocation: the first call logs 1 marker, the
	// retry 2 — so the fabricated reply goes out first, the real one on
	// the retry.
	stubBin(t, "ai-jail", `if [ "$(grep -c '=== CALL ===' "$STUB_LOG")" -gt 1 ]; then
  printf '%s\n' '{"type":"result","subtype":"success","result":"./run-tests"}'
else
  printf '%s\n' '{"type":"result","subtype":"success","result":"make test"}'
fi
exit 0`)
	wt := t.TempDir()
	entry := "#!/bin/sh\necho '=== CALL ===' >> \"$STUB_LOG\"\necho \"CWD=$(pwd)\" >> \"$STUB_LOG\"\necho 'fake suite green'\nexit 0\n"
	if err := os.WriteFile(filepath.Join(wt, "run-tests"), []byte(entry), 0o755); err != nil {
		t.Fatal(err)
	}

	result, err := RunNativeTestsActivity(context.Background(), wt, "")
	if err != nil {
		t.Fatalf("RunNativeTestsActivity: %v", err)
	}
	if !result.Passed {
		t.Error("Passed = false, want true")
	}
	if result.Command != "sh -c ./run-tests" {
		t.Errorf("Command = %q, want the retry round's verified entrypoint", result.Command)
	}
	calls := readCalls(t, log)
	if len(calls) != 3 {
		t.Fatalf("%d stub calls, want 3 (two discovery rounds + the suite run)", len(calls))
	}
	if calls[2].Cwd != wt {
		t.Errorf("suite cwd = %q, want the worktree", calls[2].Cwd)
	}
}

// TestProbeTestCommand pins the existence probe itself: a make candidate is
// dry-run probed against the repo's real Makefile (a missing target is a
// fabrication), every other runner is resolved the way a shell would be —
// PATH lookup for bare names, an executability check for paths, with a
// leading ~ expanded against $HOME — and an empty candidate is false.
func TestProbeTestCommand(t *testing.T) {
	ctx := context.Background()
	wt := t.TempDir()
	if err := os.WriteFile(filepath.Join(wt, "Makefile"), []byte("check:\n\techo 'suite green'\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wt, "run-tests"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wt, "run-tests-noexec"), []byte("#!/bin/sh\nexit 0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	t.Setenv("HOME", home)
	if err := os.MkdirAll(filepath.Join(home, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, "bin", "run-tests"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	for _, c := range []struct {
		cmd  string
		want bool
	}{
		{"make check", true},
		{"make no-such-target", false},
		{"sh", true},
		{"definitely-not-a-runner-xyz", false},
		{"./run-tests", true},
		{"./run-tests-noexec", false},
		{"./missing", false},
		{"~/bin/run-tests", true},
		{"~/bin/missing", false},
		{"", false},
	} {
		if got := probeTestCommand(ctx, wt, c.cmd); got != c.want {
			t.Errorf("probeTestCommand(%q) = %v, want %v", c.cmd, got, c.want)
		}
	}
}

// TestLastAiderReply pins the chat-history reply extraction: the text after
// the LAST `#### ` heading wins (the file accumulates one heading + reply
// pair per round), the `> …` chrome lines (banner echo, the Tokens tally)
// are dropped, and the result is trimmed. An unparsable file — no heading
// at all, or a heading followed only by chrome — yields "".
func TestLastAiderReply(t *testing.T) {
	for _, c := range []struct {
		name, in, want string
	}{
		{
			name: "latest round wins, chrome dropped, trimmed",
			in: "#### first prompt\n" +
				"> Aider v0.86.2\n" +
				"make old\n" +
				"#### second prompt\n" +
				"> Aider v0.86.2\n" +
				"> Tokens: 1.2k sent, 42 received\n" +
				"\n" +
				"make check\n" +
				"\n",
			want: "make check",
		},
		{
			name: "no heading at all",
			in:   "just prose\nmake check\n",
			want: "",
		},
		{
			name: "heading followed only by chrome",
			in:   "#### a prompt\n> Aider v0.86.2\n> Tokens: 5 sent\n",
			want: "",
		},
		{
			name: "empty file",
			in:   "",
			want: "",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := lastAiderReply(c.in); got != c.want {
				t.Errorf("lastAiderReply(%q) = %q, want %q", c.in, got, c.want)
			}
		})
	}
}

// TestNativeTestsAIDiscoveryAiderHistory pins the aider reply channel on
// discovery rounds: aider's raw stdout is all banner chrome whose
// command-shaped lines ("Aider v0.86.2") win the shape scan, shadowing the
// reply (wa-termo 2026-09-26) — so the reply is taken from the appended
// bytes of .daedalus-aider/chat.history.md instead. A repo-planted history
// file must not forge the reply: only bytes the round appended count.
func TestNativeTestsAIDiscoveryAiderHistory(t *testing.T) {
	t.Run("reply comes from the appended history, not the banner", func(t *testing.T) {
		fakeAiderInstall(t, "tree")
		newStubLog(t)
		// The jail stub runs with the worktree as its cwd; appending to the
		// history file here is what aider itself does mid-round. The
		// Makefile backs the reply, so the existence probe passes.
		wt := gitRepo(t)
		if err := os.WriteFile(filepath.Join(wt, "Makefile"), []byte("check:\n\techo 'suite green'\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		stubBin(t, "ai-jail",
			`mkdir -p .daedalus-aider
printf '%s\n' '#### Inspect this repository...' '> Aider v0.86.2' '> Tokens: 1.2k sent, 42 received' '' 'make check' >> .daedalus-aider/chat.history.md
printf '%s\n' 'Aider v0.86.2' '──────────────'
exit 0`)
		stubBin(t, "sh", "echo 'suite green'; exit 0")

		result, err := RunNativeTestsActivity(context.Background(), wt, "aider")
		if err != nil {
			t.Fatalf("RunNativeTestsActivity: %v", err)
		}
		if !result.Passed {
			t.Error("Passed = false, want true")
		}
		if result.Command != "sh -c make check" {
			t.Errorf("Command = %q, want the history reply — the banner line %q must not shadow it",
				result.Command, "Aider v0.86.2")
		}
	})

	t.Run("NONE via the appended history is ErrNoSuite", func(t *testing.T) {
		fakeAiderInstall(t, "tree")
		log := newStubLog(t)
		stubBin(t, "ai-jail",
			`mkdir -p .daedalus-aider
printf '%s\n' '#### Inspect this repository...' '> Aider v0.86.2' 'NONE' >> .daedalus-aider/chat.history.md
printf '%s\n' 'Aider v0.86.2' '──────────────'
exit 0`)
		stubBin(t, "sh", "echo 'suite would run'; exit 0")

		_, err := RunNativeTestsActivity(context.Background(), gitRepo(t), "aider")
		if !errors.Is(err, ErrNoSuite) {
			t.Errorf("err = %v, want ErrNoSuite", err)
		}
		if calls := readCalls(t, log); len(calls) != 1 {
			t.Errorf("%d stub calls, want 1 (discovery alone — no suite run)", len(calls))
		}
	})

	t.Run("planted history without an append forges nothing", func(t *testing.T) {
		fakeAiderInstall(t, "tree")
		wt := gitRepo(t)
		// A round running before discovery planted a history steering at a
		// forged "suite"; this round appends nothing and prints nothing.
		if err := os.MkdirAll(filepath.Join(wt, ".daedalus-aider"), 0o755); err != nil {
			t.Fatal(err)
		}
		plant := "#### planted prompt\ngo test ./... # forged\n"
		if err := os.WriteFile(filepath.Join(wt, ".daedalus-aider", "chat.history.md"),
			[]byte(plant), 0o644); err != nil {
			t.Fatal(err)
		}
		log := newStubLog(t)
		stubBin(t, "ai-jail", "exit 0")
		stubBin(t, "sh", "echo 'suite would run'; exit 0")

		if _, err := RunNativeTestsActivity(context.Background(), wt, "aider"); err == nil {
			t.Fatal("RunNativeTestsActivity succeeded, want an error — the planted history must not forge the reply")
		}
		if calls := readCalls(t, log); len(calls) != 1 {
			t.Errorf("%d stub calls, want 1 (discovery alone — the forged command must never run)", len(calls))
		}
	})

	t.Run("appended bytes without a heading never surface the planted reply", func(t *testing.T) {
		fakeAiderInstall(t, "tree")
		wt := gitRepo(t)
		// The planted round's answer sits under its own heading; this
		// round appends headingless bytes (tampering, or a truncated
		// write). lastAiderReply finds no `#### ` heading in the appended
		// slice, so the reply is empty and discovery degrades to the raw
		// stdout — never to the planted prefix, which a last-heading scan
		// of the whole file would surface.
		if err := os.MkdirAll(filepath.Join(wt, ".daedalus-aider"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(wt, ".daedalus-aider", "chat.history.md"),
			[]byte("#### planted prompt\ngo test ./... # forged\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		log := newStubLog(t)
		stubBin(t, "ai-jail",
			`printf 'make check\n' >> .daedalus-aider/chat.history.md
printf '%s\n' 'Aider v0.86.2' '──────────────'
exit 0`)
		// No sh stub: the probe (and any suite run) must hit the real
		// shell, so this stays discriminating — a blind sh stub would pass
		// the probe vacuously for any runner.

		// The degraded stdout is the banner itself ("Aider v0.86.2"), and
		// the probe now catches it: the banner is not a runner that exists,
		// both rounds' candidates fail the probe, and the verdict degrades
		// to NONE — the planted reply never surfaces, and nothing runs.
		_, err := RunNativeTestsActivity(context.Background(), wt, "aider")
		if !errors.Is(err, ErrNoSuite) {
			t.Errorf("err = %v, want ErrNoSuite — the fabricated banner reply must degrade to suite-less", err)
		}
		calls := readCalls(t, log)
		if len(calls) != 2 {
			t.Errorf("%d stub calls, want 2 (both discovery rounds — one probe retry, no suite run)", len(calls))
		}
	})

	t.Run("no history file falls back to stdout", func(t *testing.T) {
		fakeAiderInstall(t, "tree")
		newStubLog(t)
		// An older aider run (or any parse miss): no reply channel, so the
		// raw stdout is the reply. The Makefile backs it for the probe.
		wt := gitRepo(t)
		if err := os.WriteFile(filepath.Join(wt, "Makefile"), []byte("check:\n\techo 'suite green'\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		stubBin(t, "ai-jail", "echo 'make check'; exit 0")
		stubBin(t, "sh", "echo 'suite green'; exit 0")

		result, err := RunNativeTestsActivity(context.Background(), wt, "aider")
		if err != nil {
			t.Fatalf("RunNativeTestsActivity: %v", err)
		}
		if result.Command != "sh -c make check" {
			t.Errorf("Command = %q, want the stdout fallback", result.Command)
		}
	})

	t.Run("opencode ignores the history channel", func(t *testing.T) {
		log := newStubLog(t)
		// opencode has no reply channel wired (ponytail): even with an
		// appended history sitting there, its reply is the raw stdout. No
		// sh stub — the probe and suite run hit the real shell, and the
		// cargo stub doubles as the probe's PATH hit for `command -v`.
		stubBin(t, "ai-jail",
			`mkdir -p .daedalus-aider
printf '%s\n' '#### a prompt' 'make from-history' >> .daedalus-aider/chat.history.md
echo 'cargo test'
exit 0`)
		stubBin(t, "cargo", "echo 'suite green'; exit 0")

		result, err := RunNativeTestsActivity(context.Background(), t.TempDir(), "opencode")
		if err != nil {
			t.Fatalf("RunNativeTestsActivity: %v", err)
		}
		if result.Command != "sh -c cargo test" {
			t.Errorf("Command = %q, want the stdout reply — the history channel is aider's alone", result.Command)
		}
		calls := readCalls(t, log)
		if len(calls) != 2 {
			t.Errorf("%d stub calls, want 2 (discovery + suite run via cargo)", len(calls))
		}
	})
}

func TestRunNativeTestsActivityPass(t *testing.T) {
	log := newStubLog(t)
	stubBin(t, "go", "echo 'ok all packages'; exit 0")

	worktree := goWorktree(t)
	result, err := RunNativeTestsActivity(context.Background(), worktree, "")
	if err != nil {
		t.Fatalf("RunNativeTestsActivity: %v", err)
	}
	if !result.Passed {
		t.Error("Passed = false, want true on exit 0")
	}
	if !strings.Contains(result.Logs, "ok all packages") {
		t.Errorf("logs %q should contain test output", result.Logs)
	}

	calls := readCalls(t, log)
	if len(calls) != 1 {
		t.Fatalf("go called %d times, want 1", len(calls))
	}
	assertArgs(t, calls[0].Args, []string{"test", "./..."}, "go")
	if !samePath(calls[0].Cwd, worktree) {
		t.Errorf("go cwd = %q, want %q", calls[0].Cwd, worktree)
	}
}

func TestRunNativeTestsActivityFail(t *testing.T) {
	newStubLog(t)
	stubBin(t, "go", "echo 'FAIL: TestBoom'; exit 1")

	result, err := RunNativeTestsActivity(context.Background(), goWorktree(t), "")
	if err != nil {
		t.Fatalf("test failure must not be a system error, got %v", err)
	}
	if result.Passed {
		t.Error("Passed = true, want false on non-zero exit")
	}
	if !strings.Contains(result.Logs, "FAIL: TestBoom") {
		t.Errorf("logs %q should contain failure output", result.Logs)
	}
}

// TestRunNativeTestsActivityCarriesUnderLimitLogsComplete pins that native
// test output at or under the transport limit (testOutputTailLimit) reaches
// the activity result complete — no truncation marker, no byte bound — so a
// tests-fix round digests the whole failure, head and tail alike. Over-limit
// output follows the other contract: boundedOutput reduces it to both ends
// — the first and last testOutputTailLimit bytes around a marker — with the
// complete record already in the task log (pinned on RunTestSuiteActivity
// and on boundedOutput directly).
func TestRunNativeTestsActivityCarriesUnderLimitLogsComplete(t *testing.T) {
	newStubLog(t)
	stubBin(t, "go", `head -c 100000 /dev/zero | tr '\0' 'x'; echo 'FAIL: at the end'; exit 1`)

	result, err := RunNativeTestsActivity(context.Background(), goWorktree(t), "")
	if err != nil {
		t.Fatalf("RunNativeTestsActivity: %v", err)
	}
	if result.Passed {
		t.Error("Passed = true, want false")
	}
	if strings.Contains(result.Logs, "[... earlier output truncated ...]") {
		t.Error("logs carry a truncation marker; output must travel complete")
	}
	if !strings.Contains(result.Logs, "FAIL: at the end") {
		t.Error("logs should keep the tail (where failures live)")
	}
	if len(result.Logs) < 100000 {
		t.Errorf("logs length %d lost the bulk of a 100000-byte run", len(result.Logs))
	}
}

func TestRunNativeTestsActivitySystemError(t *testing.T) {
	// A non-executable `go` that is the ONLY go on PATH makes exec itself
	// fail (not an exit status) — that is a system error, not "tests failed".
	// PATH must contain nothing else: LookPath skips non-executable entries
	// and would otherwise find the real toolchain further down.
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "go"), []byte("not executable"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)

	result, err := RunNativeTestsActivity(context.Background(), goWorktree(t), "")
	if err == nil {
		t.Fatal("want system error when go cannot be executed")
	}
	if result.Passed || result.Logs != "" {
		t.Errorf("result = %+v, want zero value on system error", result)
	}
}

func TestCleanupWorktreeActivity(t *testing.T) {
	home := fakeHome(t)
	log := newStubLog(t)
	stubBin(t, "git", "exit 0")

	err := CleanupWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42-7",
	})
	if err != nil {
		t.Fatalf("CleanupWorktreeActivity: %v", err)
	}

	worktreePath := filepath.Join(home, ".daedalus", "worktrees", "daedalus", "issue-42")
	calls := readCalls(t, log)
	// No worktree dir and no finalized branch: nothing to preserve, so the
	// flow is finalized check, remove, prune, stale sweep.
	if len(calls) != 4 {
		t.Fatalf("git called %d times, want 4 (finalized check, remove, prune, stale sweep)", len(calls))
	}
	assertArgs(t, calls[0].Args, []string{"-C", "/repo", "branch", "--list", "daedalus/issue-42-*", "--format=%(refname:short)"}, "finalized check")
	assertArgs(t, calls[1].Args, []string{"-C", "/repo", "worktree", "remove", worktreePath, "--force"}, "remove")
	assertArgs(t, calls[2].Args, []string{"-C", "/repo", "worktree", "prune"}, "prune")
	assertArgs(t, calls[3].Args, []string{"-C", "/repo", "branch", "--list", "feat/issue-42-*", "--format=%(refname:short)"}, "stale branch sweep")
}

func TestCleanupWorktreeActivityToleratesUnregistered(t *testing.T) {
	fakeHome(t)
	log := newStubLog(t)
	// remove fails ("is not a working tree"); prune and branch must still run.
	stubBin(t, "git", `if [ "$4" = "remove" ]; then echo "fatal: is not a working tree" >&2; exit 1; fi
exit 0`)

	err := CleanupWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42-7",
	})
	if err != nil {
		t.Fatalf("cleanup must tolerate an unregistered worktree: %v", err)
	}

	calls := readCalls(t, log)
	if len(calls) != 4 {
		t.Fatalf("git called %d times, want 4 (finalized check, remove attempted, prune and sweep still run)", len(calls))
	}
	assertArgs(t, calls[2].Args, []string{"-C", "/repo", "worktree", "prune"}, "prune after failed remove")
}

func TestCleanupWorktreeActivityPruneFailure(t *testing.T) {
	fakeHome(t)
	newStubLog(t)
	stubBin(t, "git", `if [ "$4" = "prune" ]; then echo "fatal: locked" >&2; exit 1; fi
exit 0`)

	err := CleanupWorktreeActivity(context.Background(), WorktreeInput{
		RepoPath:   "/repo",
		TaskQueue:  "daedalus",
		IssueID:    "42",
		BranchName: "feat/issue-42-7",
	})
	if err == nil || !strings.Contains(err.Error(), "worktree prune") {
		t.Fatalf("want prune failure surfaced, got %v", err)
	}
}

// TestParseAgentUsage pins the raw capture contract: the terminal result
// event's cost, token counts, and duration_ms land in Usage untouched (raw
// figures only — aggregation computes deltas); a stream without a result
// event (opencode's plain text) reports a zero Usage; a result without
// metrics does too, leaving the caller's wall-clock fallback in charge of
// Duration.
func TestParseAgentUsage(t *testing.T) {
	resultEvent := `{"type":"result","subtype":"success","result":"done",` +
		`"total_cost_usd":0.25,"duration_ms":42000,` +
		`"usage":{"input_tokens":100,"output_tokens":50,` +
		`"cache_read_input_tokens":10,"cache_creation_input_tokens":20}}`
	want := Usage{
		CostUSD: 0.25, Duration: 42 * time.Second,
		InputTokens: 100, OutputTokens: 50,
		CacheReadTokens: 10, CacheWriteTokens: 20,
	}
	for _, c := range []struct {
		name   string
		stdout string
		want   Usage
	}{
		{"json result event", resultEvent + "\n", want},
		{"stream-json noise then result", "{\"type\":\"system\",\"subtype\":\"init\"}\n" + resultEvent + "\n", want},
		{"plain text, no result event", "AGENT-OUTPUT\n", Usage{}},
		{"result without metrics", "{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"done\"}\n", Usage{}},
	} {
		if got := parseAgentUsage(c.stdout); got != c.want {
			t.Errorf("%s: parseAgentUsage = %+v, want %+v", c.name, got, c.want)
		}
	}
}

// TestRunJailedAgentActivityCapturesUsage pins the round-level stamping:
// the CLI-reported metrics land in the result's Usage with the worker's
// name, so history aggregates per worker.
func TestRunJailedAgentActivityCapturesUsage(t *testing.T) {
	newStubLog(t)
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","subtype":"success","result":"done","total_cost_usd":0.25,"duration_ms":42000,"usage":{"input_tokens":100,"output_tokens":50,"cache_read_input_tokens":10,"cache_creation_input_tokens":20}}'; exit 0`)
	t.Setenv("ANTHROPIC_API_KEY", "sk-test")
	t.Setenv("DAEDALUS_WORKER_NAME", "worker-a")

	result, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "fix the bug",
	})
	if err != nil {
		t.Fatalf("RunJailedAgentActivity: %v", err)
	}
	want := Usage{
		Worker:           "worker-a",
		CostUSD:          0.25,
		Duration:         42 * time.Second,
		InputTokens:      100,
		OutputTokens:     50,
		CacheReadTokens:  10,
		CacheWriteTokens: 20,
	}
	if result.Usage != want {
		t.Errorf("Usage = %+v, want %+v", result.Usage, want)
	}
}

// TestRunJailedAgentActivityUsageFallsBackToWallClock pins the fallback: a
// CLI without a result event (plain text) still reports the worker's
// measured wall time and name — zero cost and tokens, never a zero
// duration.
func TestRunJailedAgentActivityUsageFallsBackToWallClock(t *testing.T) {
	newStubLog(t)
	stubBin(t, "ai-jail", "echo AGENT-OUTPUT; exit 0")
	t.Setenv("ANTHROPIC_API_KEY", "sk-test")
	t.Setenv("DAEDALUS_WORKER_NAME", "worker-a")

	result, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "fix the bug",
	})
	if err != nil {
		t.Fatalf("RunJailedAgentActivity: %v", err)
	}
	u := result.Usage
	if u.Worker != "worker-a" {
		t.Errorf("Usage.Worker = %q, want worker-a", u.Worker)
	}
	if u.Duration <= 0 {
		t.Errorf("Usage.Duration = %v, want the measured wall time", u.Duration)
	}
	if u.CostUSD != 0 || u.InputTokens != 0 || u.OutputTokens != 0 {
		t.Errorf("Usage = %+v, want zero cost and tokens for a CLI without a result event", u)
	}
}

// TestRunJailedReviewerActivityCapturesUsage pins the review-round
// counterpart: the reviewer's verdict carries the same raw Usage.
func TestRunJailedReviewerActivityCapturesUsage(t *testing.T) {
	newStubLog(t)
	// git -C <wt> add -N -A, then git -C <wt> diff prints the diff.
	stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M foo.go\n'; fi
exit 0`)
	stubBin(t, "ai-jail", `printf '%s\n' '{"type":"result","subtype":"success","result":"Looks good.\nAPPROVED","total_cost_usd":0.75,"duration_ms":30000,"usage":{"input_tokens":10,"output_tokens":5}}'; exit 0`)
	t.Setenv("ANTHROPIC_API_KEY", "sk-test")
	t.Setenv("DAEDALUS_WORKER_NAME", "worker-b")

	verdict, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
		WorktreePath: t.TempDir(),
		Focus:        "the implementation",
	})
	if err != nil {
		t.Fatalf("RunJailedReviewerActivity: %v", err)
	}
	if !verdict.Approved {
		t.Error("Approved = false, want true")
	}
	want := Usage{
		Worker:       "worker-b",
		CostUSD:      0.75,
		Duration:     30 * time.Second,
		InputTokens:  10,
		OutputTokens: 5,
	}
	if verdict.Usage != want {
		t.Errorf("Usage = %+v, want %+v", verdict.Usage, want)
	}
}

// TestResolveTestCommandActivityQuotesCommand pins the handoff to the test
// queue: the resolved argv is re-quoted element-wise, so the test worker's
// outer shell (`sh -c "cd <wt> && <command>"`) runs the inner command
// nativeTestCommand meant — including one with a space or single quote —
// rather than splitting it.
func TestResolveTestCommandActivityQuotesCommand(t *testing.T) {
	log := newStubLog(t)
	// The payload command must survive the outer shell it is re-run under,
	// so a stub pnpm records how the inner command was split.
	stubBin(t, "pnpm", "exit 0")
	wt := t.TempDir()
	if err := os.WriteFile(filepath.Join(wt, ".daedalus.yaml"),
		[]byte("tests: pnpm test --filter 'ui suite'\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	command, err := ResolveTestCommandActivity(context.Background(), wt, "")
	if err != nil {
		t.Fatalf("ResolveTestCommandActivity: %v", err)
	}
	want := `'sh' '-c' 'pnpm test --filter '\''ui suite'\'''`
	if command != want {
		t.Errorf("command = %q, want %q", command, want)
	}
	// Re-running the command the way the test worker does must reach the
	// inner `sh -c` and split its payload into the intended words — a bare
	// join would run `pnpm` with sh's own flags instead.
	cmd := exec.Command("sh", "-c", "cd "+shellQuote(wt)+" && "+command)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("re-running the quoted command: %v: %s", err, out)
	}
	calls := readCalls(t, log)
	pnpm := calls[len(calls)-1]
	assertArgs(t, pnpm.Args, []string{"test", "--filter", "ui suite"}, "inner command words")
	if !samePath(pnpm.Cwd, wt) {
		t.Errorf("inner command cwd = %q, want %q", pnpm.Cwd, wt)
	}
}

// TestRunTestSuiteActivity pins the dumb-runner contract: the command runs
// in the worktree, a passing suite is green, a failing suite is a red round
// (never a system error) with its output captured, and an empty command is
// refused before anything runs.
func TestRunTestSuiteActivity(t *testing.T) {
	t.Run("pass runs in the worktree", func(t *testing.T) {
		newStubLog(t)
		wt := t.TempDir()
		if err := os.WriteFile(filepath.Join(wt, "marker.txt"), []byte("here"), 0o644); err != nil {
			t.Fatal(err)
		}
		res, err := RunTestSuiteActivity(context.Background(), TestRunInput{
			WorktreePath: wt,
			Command:      "test -f marker.txt && echo 'suite green'",
		})
		if err != nil {
			t.Fatalf("RunTestSuiteActivity: %v", err)
		}
		if !res.Passed {
			t.Error("Passed = false, want true on exit 0")
		}
		if res.Command != "test -f marker.txt && echo 'suite green'" {
			t.Errorf("Command = %q, want the input command echoed back", res.Command)
		}
		if !strings.Contains(res.Logs, "suite green") {
			t.Errorf("logs %q should contain suite output", res.Logs)
		}
	})

	t.Run("failing suite is a red round, not an error", func(t *testing.T) {
		newStubLog(t)
		res, err := RunTestSuiteActivity(context.Background(), TestRunInput{
			WorktreePath: t.TempDir(),
			Command:      "echo 'FAIL: TestBoom' >&2; exit 3",
		})
		if err != nil {
			t.Fatalf("test failure must not be a system error, got %v", err)
		}
		if res.Passed {
			t.Error("Passed = true, want false on non-zero exit")
		}
		if !strings.Contains(res.Logs, "FAIL: TestBoom") {
			t.Errorf("logs %q should contain failure output", res.Logs)
		}
	})

	t.Run("empty command is a system error", func(t *testing.T) {
		newStubLog(t)
		if _, err := RunTestSuiteActivity(context.Background(), TestRunInput{
			WorktreePath: t.TempDir(),
			Command:      "   ",
		}); err == nil || !strings.Contains(err.Error(), "empty test command") {
			t.Fatalf("want empty-command error, got %v", err)
		}
	})
}

// hugeSuiteCommand returns a shell command whose combined output is a HEAD
// sentinel line, fill bytes of filler, and a tail sentinel line —
// deterministic byte total, head and tail straddling the transport bound —
// plus that total for marker assertions. exitCode picks the verdict: 1
// makes a red round, 0 a green one.
func hugeSuiteCommand(exitCode int) (command string, head, tail string, total int) {
	head, tail = "HEAD-SENTINEL", "THE-END-SENTINEL"
	const fill = 600000
	command = fmt.Sprintf("printf '%s\\n'; head -c %d /dev/zero | tr '\\0' 'y'; printf '\\n%s\\n'; exit %d", head, fill, tail, exitCode)
	total = len(head) + 1 + fill + 1 + len(tail) + 1
	return command, head, tail, total
}

// TestBoundedOutput pins the transport-bounding contract at the function
// level: output that fits the limit travels byte-identical; larger output
// keeps both ends — exactly the first testOutputTailLimit bytes, then a
// marker line (the true total size, the fact of the cut, and when one was
// written the path holding the complete record), then exactly the final
// testOutputTailLimit bytes — so the head (where a multi-package suite's
// failure blocks live) and the tail (where the summary trails last) both
// survive the bound.
func TestBoundedOutput(t *testing.T) {
	t.Run("fits the limit, travels complete", func(t *testing.T) {
		out := strings.Repeat("x", testOutputTailLimit-1)
		for _, path := range []string{"", "/tmp/daedalus/wf.log"} {
			if got := boundedOutput(path, out); got != out {
				t.Errorf("boundedOutput(%q) bounded output that fits the limit (got %d bytes, want %d, byte-identical)", path, len(got), len(out))
			}
		}
	})

	t.Run("exactly the limit, travels complete", func(t *testing.T) {
		out := strings.Repeat("x", testOutputTailLimit)
		if got := boundedOutput("/tmp/daedalus/wf.log", out); got != out {
			t.Errorf("boundedOutput bounded output at exactly the limit (got %d bytes, want %d, byte-identical)", len(got), len(out))
		}
	})

	t.Run("over the limit keeps both ends around the marker", func(t *testing.T) {
		head, tail := "HEAD-SENTINEL\n", "THE-END-SENTINEL\n"
		out := head + strings.Repeat("y", testOutputTailLimit) + tail
		got := boundedOutput("", out)
		if !strings.HasPrefix(got, out[:testOutputTailLimit]) {
			t.Errorf("bounded output lost the head: the first %d bytes must travel verbatim (where multi-package failure blocks live)", testOutputTailLimit)
		}
		if !strings.HasSuffix(got, out[len(out)-testOutputTailLimit:]) {
			t.Errorf("bounded output lost the tail: the last %d bytes must travel verbatim (where the summary trails)", testOutputTailLimit)
		}
		wantMarker := fmt.Sprintf("[daedalus: suite output exceeds the transport limit — %d bytes total; the middle is cut, the first and last %d bytes follow]\n",
			len(out), testOutputTailLimit)
		if want := out[:testOutputTailLimit] + wantMarker + out[len(out)-testOutputTailLimit:]; got != want {
			t.Errorf("bounded output = %d bytes, want %d — the first %d bytes, the marker, then the last %d bytes",
				len(got), len(want), testOutputTailLimit, testOutputTailLimit)
		}
	})

	t.Run("over the limit names the full record", func(t *testing.T) {
		out := strings.Repeat("y", testOutputTailLimit+10)
		const path = "/tmp/daedalus/wf-1.log"
		got := boundedOutput(path, out)
		if !strings.Contains(got, fmt.Sprintf("; full output: %s]", path)) {
			t.Errorf("marker does not name the path holding the complete record: %q", path)
		}
		wantMarker := fmt.Sprintf("[daedalus: suite output exceeds the transport limit — %d bytes total; the middle is cut, the first and last %d bytes follow; full output: %s]\n",
			len(out), testOutputTailLimit, path)
		if want := out[:testOutputTailLimit] + wantMarker + out[len(out)-testOutputTailLimit:]; got != want {
			t.Errorf("bounded output = %d bytes, want %d — the first %d bytes, the marker naming %q, then the last %d bytes",
				len(got), len(want), testOutputTailLimit, path, testOutputTailLimit)
		}
	})

	t.Run("1 byte over the limit", func(t *testing.T) {
		out := strings.Repeat("x", testOutputTailLimit+1)
		got := boundedOutput("", out)
		wantMarker := fmt.Sprintf("[daedalus: suite output exceeds the transport limit — %d bytes total; the middle is cut, the first and last %d bytes follow]\n",
			len(out), testOutputTailLimit)
		want := out[:testOutputTailLimit] + wantMarker + out[len(out)-testOutputTailLimit:]
		if got != want {
			t.Errorf("bounded output = %d, want %d:\n got: %s\nwant: %s",
				len(got), len(want), got, want)
		}
		if !strings.HasPrefix(got, out[:testOutputTailLimit]) {
			t.Errorf("bounded output lost the head (first %d bytes)", testOutputTailLimit)
		}
		if !strings.HasSuffix(got, out[len(out)-testOutputTailLimit:]) {
			t.Errorf("bounded output lost the tail (last %d bytes)", testOutputTailLimit)
		}
	})

	t.Run("empty output travels complete", func(t *testing.T) {
		out := ""
		for _, path := range []string{"", "/tmp/daedalus/wf.log"} {
			if got := boundedOutput(path, out); got != out {
				t.Errorf("boundedOutput(%q) empty output (got %d bytes, want %d, byte-identical)", path, len(got), len(out))
			}
		}
	})
}

// firstLine returns everything up to the first newline of s (all of s when
// it has none), for readable assertions on bounded output.
func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

// TestRunTestSuiteActivityHugeOutputTaskLogAndBoundedLogs pins the
// payload-limit contract end to end, inside a real activity context: a red
// round's over-limit output lands complete in the run's task log BEFORE the
// result is bounded (the record never loses a byte), the bounded Logs keep
// both ends around the marker, and the red round — dumping off, here —
// still dumps the complete record into the worktree's default
// .daedalus/test-output dir, whose path the marker names. A failing suite
// stays a red round, not a system error.
func TestRunTestSuiteActivityHugeOutputTaskLogAndBoundedLogs(t *testing.T) {
	dir := useTaskLogDir(t)
	command, head, tail, total := hugeSuiteCommand(1)
	wt := t.TempDir()

	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(RunTestSuiteActivity)
	v, err := env.ExecuteActivity(RunTestSuiteActivity, TestRunInput{
		WorktreePath: wt,
		Command:      command,
	})
	if err != nil {
		t.Fatalf("a failing suite must not be a system error, got %v", err)
	}
	var res TestResult
	if err := v.Get(&res); err != nil {
		t.Fatalf("decode TestResult: %v", err)
	}
	if res.Passed {
		t.Error("Passed = true, want false on non-zero exit")
	}
	if !strings.Contains(res.Logs, head) {
		t.Error("bounded logs lost the head (where multi-package failure blocks live)")
	}
	if !strings.Contains(res.Logs, tail) {
		t.Error("bounded logs lost the tail (where the summary trails)")
	}
	if !strings.Contains(res.Logs, fmt.Sprintf("%d bytes total", total)) {
		t.Errorf("marker does not name the true output size %d (logs %d bytes)", total, len(res.Logs))
	}
	m := regexp.MustCompile(`full output: ([^\]]+)\]`).FindStringSubmatch(res.Logs)
	if m == nil {
		t.Fatalf("marker does not name the complete record (logs %d bytes)", len(res.Logs))
	}
	if m[1] != res.DumpPath {
		t.Errorf("marker names %q, want the dump path %q", m[1], res.DumpPath)
	}
	if dumpRe := regexp.MustCompile(`^\.daedalus/test-output/\d{8}-\d{6}\.log$`); !dumpRe.MatchString(res.DumpPath) {
		t.Fatalf("DumpPath = %q, want the default-dir dump a red round writes even with dumping off", res.DumpPath)
	}
	data, err := os.ReadFile(filepath.Join(wt, res.DumpPath))
	if err != nil {
		t.Fatalf("the dump (%q) is not readable: %v", res.DumpPath, err)
	}
	if record := string(data); !strings.Contains(record, head) || !strings.Contains(record, tail) {
		t.Errorf("the dump lacks the complete record (head or tail missing): %d bytes, want %d", len(record), total)
	}
	// The task log still holds the complete record, written before anything
	// was bounded.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("task-log dir holds %d entries, want the one suite log", len(entries))
	}
	data, err = os.ReadFile(filepath.Join(dir, entries[0].Name()))
	if err != nil {
		t.Fatal(err)
	}
	if record := string(data); !strings.Contains(record, head) || !strings.Contains(record, tail) {
		t.Errorf("the task log lacks the complete record (head or tail missing): %d bytes", len(record))
	}
}

// TestRunTestSuiteActivityHugeOutputNoTaskLog pins the unit-test path:
// outside a real activity context no task log exists, and a green round
// with dumping off still dumps the complete record into the worktree's
// default .daedalus/test-output dir — so over-limit output still bounds,
// the marker names the worktree dump (never the nonexistent task log), no
// task-log file appears, and the dump itself holds the whole record the
// bounded Logs cut the middle from.
func TestRunTestSuiteActivityHugeOutputNoTaskLog(t *testing.T) {
	dir := useTaskLogDir(t)
	command, head, tail, total := hugeSuiteCommand(0)
	wt := t.TempDir()

	res, err := RunTestSuiteActivity(context.Background(), TestRunInput{
		WorktreePath: wt,
		Command:      command,
	})
	if err != nil {
		t.Fatalf("RunTestSuiteActivity: %v", err)
	}
	if !res.Passed {
		t.Error("Passed = false, want true on exit 0")
	}
	if !strings.Contains(res.Logs, head) || !strings.Contains(res.Logs, tail) {
		t.Errorf("bounded logs lost an end: head present = %v, tail present = %v (%d bytes)",
			strings.Contains(res.Logs, head), strings.Contains(res.Logs, tail), len(res.Logs))
	}
	if !strings.Contains(res.Logs, fmt.Sprintf("%d bytes total", total)) {
		t.Errorf("marker does not name the true output size %d (logs %d bytes)", total, len(res.Logs))
	}
	m := regexp.MustCompile(`full output: ([^\]]+)\]`).FindStringSubmatch(res.Logs)
	if m == nil {
		t.Fatalf("marker does not name the complete record (logs %d bytes)", len(res.Logs))
	}
	if m[1] != res.DumpPath {
		t.Errorf("marker names %q, want the dump path %q", m[1], res.DumpPath)
	}
	if dumpRe := regexp.MustCompile(`^\.daedalus/test-output/\d{8}-\d{6}\.log$`); !dumpRe.MatchString(res.DumpPath) {
		t.Fatalf("DumpPath = %q, want the default-dir dump a green round writes with dumping off", res.DumpPath)
	}
	data, err := os.ReadFile(filepath.Join(wt, res.DumpPath))
	if err != nil {
		t.Fatalf("the dump (%q) is not readable: %v", res.DumpPath, err)
	}
	if record := string(data); len(record) != total || !strings.Contains(record, head) || !strings.Contains(record, tail) {
		t.Errorf("the dump is not the complete record: %d bytes, want %d (head or tail missing)", len(record), total)
	}
	if strings.Contains(res.Logs, dir) {
		t.Errorf("marker names the task log %q no context created: %q", dir, firstLine(res.Logs))
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("a run outside an activity context created task logs %v", entries)
	}
}

// gitInfoExclude resolves the repository's .git/info/exclude path the way
// the activity does — through git, so a linked worktree's gitdir indirection
// is honored — for assertions on what the dump exclusion wrote.
func gitInfoExclude(t *testing.T, wt string) string {
	t.Helper()
	out, err := exec.Command("git", "-C", wt, "rev-parse", "--git-path", "info/exclude").CombinedOutput()
	if err != nil {
		t.Fatalf("rev-parse --git-path info/exclude: %v: %s", err, out)
	}
	path := strings.TrimSpace(string(out))
	if !filepath.IsAbs(path) {
		path = filepath.Join(wt, path)
	}
	return path
}

// TestRunTestSuiteActivityOutputDump pins the suite-output dump contract
// with dumping on: the complete combined output lands at
// <dir>/<timestamp>.log inside the worktree and DumpPath names it
// worktree-relative; a same-second collision gains a -2 suffix, never an
// overwrite; and a failed dump is best-effort — DumpPath empty, the
// verdict untouched. A real git repository backs the enabled case, so the
// .git/info/exclude side effect is asserted too. The dumping-off contract
// — every round dumps to the default dir — is pinned by
// TestRunTestSuiteActivityDumpsToDefaultDir.
func TestRunTestSuiteActivityOutputDump(t *testing.T) {
	t.Run("enabled writes the complete record, excluded from status", func(t *testing.T) {
		newStubLog(t)
		wt := gitRepo(t)
		res, err := RunTestSuiteActivity(context.Background(), TestRunInput{
			WorktreePath: wt,
			Command:      "echo 'suite green'; echo 'on stderr' >&2",
			OutputDir:    ".daedalus/test-output",
		})
		if err != nil {
			t.Fatalf("RunTestSuiteActivity: %v", err)
		}
		if !res.Passed {
			t.Error("Passed = false, want true")
		}
		dumpRe := regexp.MustCompile(`^\.daedalus/test-output/\d{8}-\d{6}\.log$`)
		if !dumpRe.MatchString(res.DumpPath) {
			t.Fatalf("DumpPath = %q, want a worktree-relative <timestamp>.log under .daedalus/test-output", res.DumpPath)
		}
		data, err := os.ReadFile(filepath.Join(wt, res.DumpPath))
		if err != nil {
			t.Fatalf("read dump: %v", err)
		}
		if !strings.Contains(string(data), "suite green") || !strings.Contains(string(data), "on stderr") {
			t.Errorf("dump %q lacks the complete combined output (stdout or stderr missing)", data)
		}
		// The complete output still travels the task-log-free unit path
		// when it fits the transport.
		if !strings.Contains(res.Logs, "suite green") {
			t.Errorf("logs %q should contain suite output", res.Logs)
		}
		// The dir never joins the deliverable diff: excluded via
		// .git/info/exclude, exactly once, and git agrees.
		excl := gitInfoExclude(t, wt)
		data, err = os.ReadFile(excl)
		if err != nil {
			t.Fatalf("read exclude: %v", err)
		}
		if got := strings.Count(string(data), ".daedalus/test-output\n"); got != 1 {
			t.Errorf("exclude file carries the dir %d times, want exactly once: %q", got, data)
		}
		if out, err := exec.Command("git", "-C", wt, "check-ignore", "-q",
			filepath.Join(".daedalus", "test-output", "x.log")).CombinedOutput(); err != nil {
			t.Errorf("git check-ignore the dumped log failed: %v: %s", err, out)
		}
		if out, err := exec.Command("git", "-C", wt, "status", "--porcelain").CombinedOutput(); err != nil || strings.TrimSpace(string(out)) != "" {
			t.Errorf("git status after the dump = %q (%v), want a clean tree", out, err)
		}
	})

	t.Run("same-second collision gains -2, never overwrites", func(t *testing.T) {
		newStubLog(t)
		wt := t.TempDir()
		dir := filepath.Join(wt, ".daedalus", "test-output")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		var res TestResult
		var err error
		for attempt := 0; ; attempt++ {
			if attempt == 8 {
				t.Fatal("no same-second collision produced in 8 attempts")
			}
			// Pre-occupy the exact <timestamp>.log the dump would take if
			// it ended this second; a second rollover between here and the
			// dump would dodge the collision, so retry.
			base := time.Now().Format("20060102-150405")
			preExisting := filepath.Join(dir, base+".log")
			if err := os.WriteFile(preExisting, []byte("pre-existing\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			res, err = RunTestSuiteActivity(context.Background(), TestRunInput{
				WorktreePath: wt,
				Command:      "echo 'suite green'",
				OutputDir:    ".daedalus/test-output",
			})
			if err != nil {
				t.Fatalf("RunTestSuiteActivity: %v", err)
			}
			if filepath.Base(res.DumpPath) == base+"-2.log" {
				break
			}
		}
		// The occupied name kept its original content, and the dump landed
		// beside it under the -2 suffix.
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		var dumped bool
		for _, e := range entries {
			data, err := os.ReadFile(filepath.Join(dir, e.Name()))
			if err != nil {
				t.Fatal(err)
			}
			if string(data) == "pre-existing\n" {
				continue
			}
			if !strings.Contains(string(data), "suite green") {
				t.Errorf("dump file %s = %q, want the suite output", e.Name(), data)
			}
			dumped = true
		}
		if !dumped {
			t.Fatalf("no dump file written beside the occupied name: DumpPath %q, entries %v", res.DumpPath, entries)
		}
		if !strings.HasSuffix(res.DumpPath, "-2.log") {
			t.Errorf("DumpPath = %q, want the -2 collision suffix", res.DumpPath)
		}
	})

	t.Run("failed dump is best-effort", func(t *testing.T) {
		newStubLog(t)
		wt := t.TempDir()
		// A regular file where the dump dir's parent would go makes
		// MkdirAll fail — the dump gives up, the suite stays green.
		if err := os.WriteFile(filepath.Join(wt, "blocker"), []byte("in the way"), 0o644); err != nil {
			t.Fatal(err)
		}
		res, err := RunTestSuiteActivity(context.Background(), TestRunInput{
			WorktreePath: wt,
			Command:      "echo 'suite green'",
			OutputDir:    "blocker/nested",
		})
		if err != nil {
			t.Fatalf("a failed dump must not fail the suite, got %v", err)
		}
		if res.DumpPath != "" {
			t.Errorf("DumpPath = %q, want empty after the failed dump", res.DumpPath)
		}
		if !res.Passed || !strings.Contains(res.Logs, "suite green") {
			t.Errorf("result = %+v, want the ordinary green result with its logs", res)
		}
	})
}

// TestRunTestSuiteActivityDumpsToDefaultDir pins the default-dir record
// contract with dumping off: every round — green and red — dumps its
// complete combined output into the worktree's default
// .daedalus/test-output dir (a round whose full record no jailed round
// can read starves triage), DumpPath names it worktree-relative, the
// dump stays best-effort — a failed write leaves DumpPath empty and the
// ordinary verdict untouched, whatever color the round ran — and the
// dump never joins the deliverable diff (the default dir is excluded
// from `git status`).
func TestRunTestSuiteActivityDumpsToDefaultDir(t *testing.T) {
	t.Run("green round dumps with dumping off", func(t *testing.T) {
		newStubLog(t)
		wt := gitRepo(t)
		res, err := RunTestSuiteActivity(context.Background(), TestRunInput{
			WorktreePath: wt,
			Command:      "echo 'suite green'",
		})
		if err != nil {
			t.Fatalf("RunTestSuiteActivity: %v", err)
		}
		if !res.Passed {
			t.Error("Passed = false, want true on exit 0")
		}
		dumpRe := regexp.MustCompile(`^\.daedalus/test-output/\d{8}-\d{6}\.log$`)
		if !dumpRe.MatchString(res.DumpPath) {
			t.Fatalf("DumpPath = %q, want a worktree-relative <timestamp>.log under the default .daedalus/test-output dir", res.DumpPath)
		}
		data, err := os.ReadFile(filepath.Join(wt, res.DumpPath))
		if err != nil {
			t.Fatalf("read dump: %v", err)
		}
		if !strings.Contains(string(data), "suite green") {
			t.Errorf("dump %q lacks the complete combined output", data)
		}
		// The output fits the transport, so Logs carries it complete too.
		if !strings.Contains(res.Logs, "suite green") {
			t.Errorf("logs %q should contain suite output", res.Logs)
		}
		// The dump never joins the deliverable diff: the every-round dump
		// keeps the default dir out of `git status` via .git/info/exclude,
		// so even a stage-everything round cannot pick the file up.
		if out, err := exec.Command("git", "-C", wt, "status", "--porcelain").CombinedOutput(); err != nil || strings.TrimSpace(string(out)) != "" {
			t.Errorf("git status after the default dump = %q (%v), want a clean tree", out, err)
		}
	})

	t.Run("red round dumps with dumping off", func(t *testing.T) {
		newStubLog(t)
		wt := t.TempDir()
		res, err := RunTestSuiteActivity(context.Background(), TestRunInput{
			WorktreePath: wt,
			Command:      "echo 'HEAD of a red suite'; echo 'FAIL: TestBoom' >&2; exit 2",
		})
		if err != nil {
			t.Fatalf("RunTestSuiteActivity: %v", err)
		}
		if res.Passed {
			t.Error("Passed = true, want false on non-zero exit")
		}
		dumpRe := regexp.MustCompile(`^\.daedalus/test-output/\d{8}-\d{6}\.log$`)
		if !dumpRe.MatchString(res.DumpPath) {
			t.Fatalf("DumpPath = %q, want a worktree-relative <timestamp>.log under the default .daedalus/test-output dir", res.DumpPath)
		}
		data, err := os.ReadFile(filepath.Join(wt, res.DumpPath))
		if err != nil {
			t.Fatalf("read dump: %v", err)
		}
		if !strings.Contains(string(data), "HEAD of a red suite") || !strings.Contains(string(data), "FAIL: TestBoom") {
			t.Errorf("dump %q lacks the complete combined output (stdout or stderr missing)", data)
		}
		// The output fits the transport, so Logs carries it complete too.
		if !strings.Contains(res.Logs, "FAIL: TestBoom") {
			t.Errorf("logs %q should contain failure output", res.Logs)
		}
	})

	t.Run("failed default dump on a green round is best-effort", func(t *testing.T) {
		newStubLog(t)
		wt := t.TempDir()
		// A regular file where the default dump dir would go makes MkdirAll
		// fail — the dump gives up, the suite stays green.
		if err := os.WriteFile(filepath.Join(wt, ".daedalus"), []byte("in the way"), 0o644); err != nil {
			t.Fatal(err)
		}
		res, err := RunTestSuiteActivity(context.Background(), TestRunInput{
			WorktreePath: wt,
			Command:      "echo 'suite green'",
		})
		if err != nil {
			t.Fatalf("a failed dump must not fail the suite, got %v", err)
		}
		if res.DumpPath != "" {
			t.Errorf("DumpPath = %q, want empty after the failed dump", res.DumpPath)
		}
		if !res.Passed || !strings.Contains(res.Logs, "suite green") {
			t.Errorf("result = %+v, want the ordinary green result with its logs", res)
		}
	})

	t.Run("failed default dump on a red round is best-effort", func(t *testing.T) {
		newStubLog(t)
		wt := t.TempDir()
		// A regular file where the default dump dir's parent would go makes
		// MkdirAll fail — the dump gives up, the suite stays red.
		if err := os.WriteFile(filepath.Join(wt, ".daedalus"), []byte("in the way"), 0o644); err != nil {
			t.Fatal(err)
		}
		res, err := RunTestSuiteActivity(context.Background(), TestRunInput{
			WorktreePath: wt,
			Command:      "echo 'FAIL: TestBoom' >&2; exit 1",
		})
		if err != nil {
			t.Fatalf("a failed dump must not fail the suite, got %v", err)
		}
		if res.DumpPath != "" {
			t.Errorf("DumpPath = %q, want empty after the failed dump", res.DumpPath)
		}
		if res.Passed || !strings.Contains(res.Logs, "FAIL: TestBoom") {
			t.Errorf("result = %+v, want the ordinary red result with its logs", res)
		}
	})
}

// TestRunTestSuiteActivityHugeOutputDumpNamesWorktreeRecord pins the
// over-limit contract with dumping on: the marker names the worktree dump
// — readable by a jailed agent — instead of the task log, and the dump
// file itself holds the complete record the result lost.
func TestRunTestSuiteActivityHugeOutputDumpNamesWorktreeRecord(t *testing.T) {
	dir := useTaskLogDir(t)
	command, head, tail, total := hugeSuiteCommand(1)
	wt := t.TempDir()

	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(RunTestSuiteActivity)
	v, err := env.ExecuteActivity(RunTestSuiteActivity, TestRunInput{
		WorktreePath: wt,
		Command:      command,
		OutputDir:    ".daedalus/test-output",
	})
	if err != nil {
		t.Fatalf("a failing suite must not be a system error, got %v", err)
	}
	var res TestResult
	if err := v.Get(&res); err != nil {
		t.Fatalf("decode TestResult: %v", err)
	}
	if res.Passed {
		t.Error("Passed = true, want false on non-zero exit")
	}
	m := regexp.MustCompile(`full output: ([^\]]+)\]`).FindStringSubmatch(res.Logs)
	if m == nil {
		t.Fatalf("marker does not name the full record: %q", firstLine(res.Logs))
	}
	if m[1] != res.DumpPath {
		t.Errorf("marker names %q, want the dump path %q", m[1], res.DumpPath)
	}
	if strings.Contains(res.Logs, dir) {
		t.Errorf("marker falls back to the task log %q despite a written dump: %q", dir, firstLine(res.Logs))
	}
	data, err := os.ReadFile(filepath.Join(wt, res.DumpPath))
	if err != nil {
		t.Fatalf("the dump (%q) is not readable: %v", res.DumpPath, err)
	}
	record := string(data)
	if !strings.Contains(record, head) || !strings.Contains(record, tail) {
		t.Errorf("the dump lacks the complete record (head or tail missing): %d bytes, want %d", len(record), total)
	}
}

// TestTestConcurrency pins the env parsing behind the test-suite cap:
// positive values pass through; unset, malformed, and non-positive values
// fall back to the config default.
func TestTestConcurrency(t *testing.T) {
	cases := []struct {
		env  string
		set  bool
		want int
	}{
		{"", false, config.DefaultMaxConcurrentTests},
		{"1", true, 1},
		{"4", true, 4},
		{"not-a-number", true, config.DefaultMaxConcurrentTests},
		{"0", true, config.DefaultMaxConcurrentTests},
		{"-3", true, config.DefaultMaxConcurrentTests},
	}
	for _, tc := range cases {
		if tc.set {
			t.Setenv("DAEDALUS_MAX_CONCURRENT_TESTS", tc.env)
		} else {
			t.Setenv("DAEDALUS_MAX_CONCURRENT_TESTS", "")
		}
		if got := testConcurrency(); got != tc.want {
			t.Errorf("testConcurrency() with env %q = %d, want %d", tc.env, got, tc.want)
		}
	}
}

// waitCmdActivity starts the argv command with the round's usual process
// containment and waits through waitCommand — the exact shape the jailed
// round and both test activities use, exposed so the drain can be driven
// from the activity test environment.
func waitCmdActivity(ctx context.Context, argv []string) error {
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	setProcessGroup(cmd)
	if err := cmd.Start(); err != nil {
		return err
	}
	return waitCommand(ctx, cmd)
}

// executeWithStop runs waitCmdActivity inside a real activity context whose
// worker stop channel is pre-closed (the state a restarting worker's
// activities observe), with shutdownDrainGrace set to grace.
func executeWithStop(t *testing.T, grace time.Duration, argv []string) (time.Duration, error) {
	t.Helper()
	old := shutdownDrainGrace
	shutdownDrainGrace = grace
	t.Cleanup(func() { shutdownDrainGrace = old })

	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestActivityEnvironment()
	stop := make(chan struct{})
	close(stop) // the worker is already stopping when the activity starts
	env.SetWorkerStopChannel(stop)
	env.RegisterActivity(waitCmdActivity)

	start := time.Now()
	_, err := env.ExecuteActivity(waitCmdActivity, argv)
	return time.Since(start), err
}

// TestWaitCommandPlain pins waitCommand outside a real activity context —
// the unit-test path where the SDK declines to report a stop channel: it is
// exactly cmd.Wait, success and failure alike.
func TestWaitCommandPlain(t *testing.T) {
	cmd := exec.Command("true")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start true: %v", err)
	}
	if err := waitCommand(context.Background(), cmd); err != nil {
		t.Errorf("waitCommand(clean exit) = %v, want nil", err)
	}

	cmd = exec.Command("sh", "-c", "exit 3")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start sh: %v", err)
	}
	err := waitCommand(context.Background(), cmd)
	if _, ok := errors.AsType[*exec.ExitError](err); !ok {
		t.Errorf("waitCommand(exit 3) = %v, want an *exec.ExitError", err)
	}
}

// TestWaitCommandContextCancelReaps pins the activity-cancellation branch:
// when the round's context is cancelled (an activity timeout, a server
// cancel) CommandContext's group kill lands and waitCommand reaps the exit
// immediately — it must not block on the child's full lifetime.
func TestWaitCommandContextCancelReaps(t *testing.T) {
	if !signalsPermitted() {
		t.Skip("environment forbids signals; the cancel kill cannot be verified here")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	cmd := exec.CommandContext(ctx, "sleep", "30")
	setProcessGroup(cmd)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start sleep: %v", err)
	}
	start := time.Now()
	err := waitCommand(ctx, cmd)
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("waitCommand(canceled ctx) returned after %v — the cancel kill did not reap the child", elapsed)
	}
	if _, ok := errors.AsType[*exec.ExitError](err); !ok {
		t.Errorf("waitCommand(canceled ctx) = %v, want the reaped ExitError from the cancel kill", err)
	}
}

// TestWaitCommandDrainsOnWorkerStop pins the shutdown drain: once the
// activity worker begins stopping, a round finishing inside the drain grace
// still reports success, and a round that exceeds it is group-killed and
// its death reported through the normal wait status — never a silent exit
// leaving Temporal a ghost attempt.
func TestWaitCommandDrainsOnWorkerStop(t *testing.T) {
	if !signalsPermitted() {
		t.Skip("environment forbids signals; the drain kill cannot be verified here")
	}

	t.Run("a round finishing inside the grace still succeeds", func(t *testing.T) {
		elapsed, err := executeWithStop(t, 5*time.Second, []string{"sleep", "0.3"})
		if err != nil {
			t.Errorf("waitCommand(stop, finish within grace) = %v, want nil", err)
		}
		if elapsed >= 5*time.Second {
			t.Errorf("round took %v — it should have finished on its own, not been killed at the grace", elapsed)
		}
	})

	t.Run("a round exceeding the grace is killed and reported", func(t *testing.T) {
		elapsed, err := executeWithStop(t, 250*time.Millisecond, []string{"sleep", "30"})
		if err == nil {
			t.Fatal("waitCommand(stop, grace expired) = nil, want the kill's ExitError")
		}
		if !strings.Contains(err.Error(), "killed") {
			t.Errorf("waitCommand(stop, grace expired) = %v, want a signal-death status", err)
		}
		if elapsed < 200*time.Millisecond {
			t.Errorf("round returned after %v — earlier than the drain grace, so the kill fired without waiting", elapsed)
		}
		if elapsed > 10*time.Second {
			t.Errorf("round returned after %v — the grace kill did not fire; the drain outlived the worker window", elapsed)
		}
	})
}

// TestSlotStats pins the worker slot state the daemon publishes next to its
// pid file and `daedalus report` surfaces: busy counts held semaphore slots,
// total is the process-wide cap, and waiting counts rounds queued for a
// slot.
func TestSlotStats(t *testing.T) {
	lim := agentLimiter()

	busy, total, waiting := SlotStats()
	if busy != len(lim) {
		t.Errorf("SlotStats busy = %d, want %d", busy, len(lim))
	}
	if total != cap(lim) {
		t.Errorf("SlotStats total = %d, want the limiter cap %d", total, cap(lim))
	}
	if waiting != 0 {
		t.Errorf("SlotStats waiting with no queued rounds = %d, want 0", waiting)
	}

	// A held slot shows up as busy and a queued round as waiting.
	lim <- struct{}{}
	t.Cleanup(func() { <-lim })
	agentWaiters.Add(1)
	t.Cleanup(func() { agentWaiters.Add(-1) })

	busy, _, waiting = SlotStats()
	if busy != len(lim) {
		t.Errorf("SlotStats busy with one held slot = %d, want %d", busy, len(lim))
	}
	if waiting != 1 {
		t.Errorf("SlotStats waiting with one queued round = %d, want 1", waiting)
	}
}

// gitRepo turns a temp dir into a minimal git repository — the stand-in for
// a real worktree (aider's scratch-dir exclusion needs one).
func gitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if out, err := exec.Command("git", "-C", dir, "init", "-q").CombinedOutput(); err != nil {
		t.Fatalf("git init: %v: %s", err, out)
	}
	return dir
}

// TestRunJailedAgentActivityPi pins the pi path: DAEDALUS_AGENT switches to
// pi's headless flags and --mode json output mode (whose event schema is
// parsed by its own branch — thinking, text, session id, and usage all
// captured from pi's event shapes).
func TestRunJailedAgentActivityPi(t *testing.T) {
	scrubBugFilingEnv(t)
	home := piTestHome(t)
	nodeRoot := stubPiNode(t)
	log := newStubLog(t)
	script := `printf '%s\n' ` +
		`'{"type":"session","id":"sess-pi-9"}' ` +
		`'{"type":"message_update","usage":{"input":100,"output":20,"cacheRead":5,"cacheWrite":7,"cost":{"total":0.42}}}' ` +
		`'{"type":"message_end","message":{"content":[{"type":"thinking","thinking":"plan via pi"},{"type":"text","text":"did it via pi"}]}}'; exit 0`
	stubBin(t, "ai-jail", script)
	t.Setenv("DAEDALUS_AGENT", "pi")

	result, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "fix the bug",
	})
	if err != nil {
		t.Fatalf("RunJailedAgentActivity: %v", err)
	}
	if result.Thinking != "plan via pi" {
		t.Errorf("result.Thinking = %q, want the stream's thinking block", result.Thinking)
	}
	if result.Text != "did it via pi" {
		t.Errorf("result.Text = %q, want the stream's text block", result.Text)
	}
	if result.SessionID != "sess-pi-9" {
		t.Errorf("result.SessionID = %q, want the session header's id", result.SessionID)
	}
	if result.Usage.CostUSD != 0.42 || result.Usage.InputTokens != 100 || result.Usage.OutputTokens != 20 ||
		result.Usage.CacheReadTokens != 5 || result.Usage.CacheWriteTokens != 7 {
		t.Errorf("result.Usage = %+v, want pi's message_update figures", result.Usage)
	}

	calls := readCalls(t, log)
	if len(calls) != 1 {
		t.Fatalf("ai-jail called %d times, want 1", len(calls))
	}
	assertArgs(t, calls[0].Args, slices.Concat(
		[]string{"--worktree", "--no-save-config", "--allow-host", "api.openai.com"},
		roundEnvRiders(calls[0].Env),
		[]string{
			"--mask",
			".claude/settings.json",
			"--mask",
			".claude/settings.local.json",
			"--mask",
			homeClaudeMask(t),
			// ai-jail 3.x defaults agent-state mounting off, so pi's state
			// tree mounts explicitly, read-write at the host path pi
			// resolves it from (piJailMounts), and the managed node runtime
			// pi's launcher chain needs rides as the second map.
			"--rw-map",
			filepath.Join(home, ".pi") + ":" + filepath.Join(home, ".pi"),
			"--rw-map",
			nodeRoot + ":" + nodeRoot,
			"--",
			"pi",
			"--mode",
			"json",
			"-p",
		},
	), "ai-jail")
	// pi implementing rounds carry the edit-discipline guardrail, appended
	// to the round's prompt (reviewers and every other agent get the bare
	// prompt).
	if calls[0].Stdin != "fix the bug"+piEditGuardrail {
		t.Errorf("ai-jail stdin = %q, want the prompt with the pi edit guardrail", calls[0].Stdin)
	}
}

// TestRunJailedAgentActivityAider pins the aider path: its doc-verified
// flag set reaches ai-jail, the prompt rides a staged --message-file (aider
// has no stdin mode) whose content is the prompt and which is cleaned up
// after the round, stdin still carries the prompt, a set SessionID is
// ignored (aider has no session-id mechanism), plain chat output is
// taken as-is, and the resolved uv install is mapped into the jail before
// the "--" separator. With no OPENAI_MODEL in the round env, no model
// wiring rides along: no --model flags and no model files staged.
func TestRunJailedAgentActivityAider(t *testing.T) {
	binDir, venv, pyTree := fakeAiderInstall(t, "tree")
	t.Setenv("OPENAI_MODEL", "")
	log := newStubLog(t)
	stubBin(t, "ai-jail", `prev=
for a in "$@"; do
  [ "$prev" = "--message-file" ] && cat "$a"
  prev=$a
done
exit 0`)
	t.Setenv("DAEDALUS_AGENT", "aider")
	wt := gitRepo(t)

	result, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: wt,
		Prompt:       "fix the bug",
		SessionID:    "sess-7",
	})
	if err != nil {
		t.Fatalf("RunJailedAgentActivity: %v", err)
	}
	if result.Text != "fix the bug" {
		t.Errorf("result.Text = %q, want the staged prompt file's content", result.Text)
	}

	calls := readCalls(t, log)
	if len(calls) != 1 {
		t.Fatalf("ai-jail called %d times, want 1", len(calls))
	}
	if calls[0].Stdin != "fix the bug" {
		t.Errorf("ai-jail stdin = %q, want the prompt (the stdin transport is unchanged)", calls[0].Stdin)
	}
	if contains(calls[0].Args, "sess-7") {
		t.Errorf("aider round passed resume state it cannot use: %v", calls[0].Args)
	}
	// The install mounts ride ai-jail's own flags, before the "--"
	// separator — source and destination are identical (the venv's
	// absolute paths are baked into its scripts, so the jail must see the
	// install where the host has it): the launcher's bin dir, the tool
	// venv, and the uv python tree the venv interpreter symlinks into.
	sep := slices.Index(calls[0].Args, "--")
	if sep < 0 {
		t.Fatalf("ai-jail args carry no -- separator: %v", calls[0].Args)
	}
	var maps []string
	for i, a := range calls[0].Args {
		if a == "--map" {
			if i > sep {
				t.Errorf("--map at %d sits after the -- separator at %d", i, sep)
			}
			maps = append(maps, calls[0].Args[i+1])
		}
	}
	pyRoot := filepath.Dir(pyTree)
	wantMaps := []string{binDir + ":" + binDir, venv + ":" + venv, pyRoot + ":" + pyRoot}
	if !slices.Equal(maps, wantMaps) {
		t.Errorf("mount args = %v, want %v", maps, wantMaps)
	}
	if calls[0].Env["OPENAI_API_BASE"] != "" {
		t.Errorf("round env carries OPENAI_API_BASE=%q with no openai model configured", calls[0].Env["OPENAI_API_BASE"])
	}
	mi := slices.Index(calls[0].Args, "--message-file")
	if mi < 0 {
		t.Fatalf("aider args %v carry no --message-file", calls[0].Args)
	}
	promptFile := calls[0].Args[mi+1]
	if !strings.HasPrefix(promptFile, filepath.Join(wt, ".daedalus-aider", "prompt-")) {
		t.Errorf("--message-file = %q, want a staged file under %s", promptFile, filepath.Join(wt, ".daedalus-aider"))
	}
	if _, err := os.Stat(promptFile); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("staged prompt file %q survived the round, want it removed", promptFile)
	}
	assertArgs(t, calls[0].Args[mi:], []string{
		"--message-file", promptFile,
		"--yes-always",
		"--no-auto-commits",
		"--no-gitignore",
		"--chat-history-file", ".daedalus-aider/chat.history.md",
		"--input-history-file", ".daedalus-aider/input.history",
	}, "aider flag set")
	for _, name := range []string{"model.metadata.json", "model.settings.yml"} {
		if _, err := os.Stat(filepath.Join(wt, ".daedalus-aider", name)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("model file %s staged with no OPENAI_MODEL configured (err %v)", name, err)
		}
	}
}

// TestRunJailedPiThinkingFlag pins the thinking toggle's argv seam: only
// DAEDALUS_THINKING=off — what an explicit thinking: false exports at
// worker startup — appends --thinking off to a jailed pi round, after the
// headless flags; unset (or any other value) sends no thinking flag so pi
// follows its host default, and no other agent ever sees the flag.
func TestRunJailedPiThinkingFlag(t *testing.T) {
	for _, c := range []struct {
		name     string
		thinking string
		set      bool
		agent    string
		wantFlag bool
	}{
		{"off appends the flag", "off", true, "pi", true},
		{"on stays on the host default", "on", true, "pi", false},
		{"unset stays on the host default", "", false, "pi", false},
		{"garbage value ignored", "sometimes", true, "pi", false},
		{"off does not leak to claude", "off", true, "claude", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			piTestHome(t)
			if c.agent == "pi" {
				// A pi round resolves the node runtime before launch —
				// against a stub layout, never the ambient PATH.
				stubPiNode(t)
			}
			if c.set {
				t.Setenv("DAEDALUS_THINKING", c.thinking)
			}
			t.Setenv("DAEDALUS_AGENT", c.agent)
			log := newStubLog(t)
			stubBin(t, "ai-jail", "echo OUTPUT; exit 0")

			_, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
				WorktreePath: t.TempDir(),
				Prompt:       "fix the bug",
			})
			if err != nil {
				t.Fatalf("RunJailedAgentActivity: %v", err)
			}

			calls := readCalls(t, log)
			if len(calls) != 1 {
				t.Fatalf("ai-jail called %d times, want 1", len(calls))
			}
			args := calls[0].Args
			if !c.wantFlag {
				if slices.Contains(args, "--thinking") {
					t.Errorf("args %v carry a thinking flag, want the agent's host default", args)
				}
				return
			}
			n := len(args)
			if n < 2 || args[n-2] != "--thinking" || args[n-1] != "off" {
				t.Errorf("thinking-off args = %v, want --thinking off appended after the headless flags", args)
			}
		})
	}
}

// TestRunJailedAgentActivityAiderSlim pins the slim wiring on a live
// round: DAEDALUS_SLIM=1 (what runWorker exports for slim: true) makes an
// aider round's child environment carry AIDER_WEAK_MODEL/AIDER_EDITOR_MODEL
// pinned to AIDER_MODEL, while a claude round under the same exports is
// untouched — the pinning is aider's wiring alone.
func TestRunJailedAgentActivityAiderSlim(t *testing.T) {
	t.Setenv("DAEDALUS_SLIM", "1")
	t.Setenv("AIDER_MODEL", "glm-small")
	t.Setenv("AIDER_WEAK_MODEL", "")
	t.Setenv("AIDER_EDITOR_MODEL", "")
	t.Setenv("DAEDALUS_AGENT", "aider")
	// The fake uv-tools install keeps the test off the host's real aider —
	// only the env pinning is under test, and the suite must not require
	// aider to be installed (see backlog/bugs/aider-slim-test-needs-host-aider.md).
	fakeAiderInstall(t, "tree")
	log := newStubLog(t)
	stubBin(t, "ai-jail", "echo OUTPUT; exit 0")

	if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: gitRepo(t),
		Prompt:       "fix the bug",
	}); err != nil {
		t.Fatalf("RunJailedAgentActivity (aider): %v", err)
	}
	calls := readCalls(t, log)
	if len(calls) != 1 {
		t.Fatalf("ai-jail called %d times, want 1", len(calls))
	}
	if got := calls[0].Env["AIDER_WEAK_MODEL"]; got != "glm-small" {
		t.Errorf("slim aider AIDER_WEAK_MODEL = %q, want pinned to AIDER_MODEL", got)
	}
	if got := calls[0].Env["AIDER_EDITOR_MODEL"]; got != "glm-small" {
		t.Errorf("slim aider AIDER_EDITOR_MODEL = %q, want pinned to AIDER_MODEL", got)
	}

	// A claude round under the same exports gets no pinning.
	t.Setenv("DAEDALUS_AGENT", "claude")
	log = newStubLog(t)
	stubBin(t, "ai-jail", "echo OUTPUT; exit 0")
	if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
		WorktreePath: t.TempDir(),
		Prompt:       "fix the bug",
	}); err != nil {
		t.Fatalf("RunJailedAgentActivity (claude): %v", err)
	}
	calls = readCalls(t, log)
	if len(calls) != 1 {
		t.Fatalf("ai-jail called %d times, want 1", len(calls))
	}
	if got := calls[0].Env["AIDER_WEAK_MODEL"]; got != "" {
		t.Errorf("claude round AIDER_WEAK_MODEL = %q, want untouched by slim", got)
	}
	if got := calls[0].Env["AIDER_EDITOR_MODEL"]; got != "" {
		t.Errorf("claude round AIDER_EDITOR_MODEL = %q, want untouched by slim", got)
	}
}

// TestExcludeAiderArtifacts pins the scratch-dir exclusion: .daedalus-aider/
// is created and hidden from git via info/exclude — never a tracked
// .gitignore entry — with the pattern appended exactly once, and a pre-
// existing exclude file without a trailing newline is not corrupted.
func TestExcludeAiderArtifacts(t *testing.T) {
	excludeFile := func(wt string) string {
		t.Helper()
		out, err := exec.Command("git", "-C", wt, "rev-parse", "--git-common-dir").CombinedOutput()
		if err != nil {
			t.Fatalf("rev-parse --git-common-dir: %v: %s", err, out)
		}
		dir := strings.TrimSpace(string(out))
		if !filepath.IsAbs(dir) {
			dir = filepath.Join(wt, dir)
		}
		return filepath.Join(dir, "info", "exclude")
	}

	wt := gitRepo(t)
	if err := excludeAiderArtifacts(wt); err != nil {
		t.Fatalf("excludeAiderArtifacts: %v", err)
	}
	if st, err := os.Stat(filepath.Join(wt, ".daedalus-aider")); err != nil || !st.IsDir() {
		t.Fatalf(".daedalus-aider dir = %v, %v; want a directory", st, err)
	}
	want := ".daedalus-aider/\n"
	data, err := os.ReadFile(excludeFile(wt))
	if err != nil {
		t.Fatalf("read exclude: %v", err)
	}
	if !strings.HasSuffix(string(data), want) || strings.Count(string(data), want) != 1 {
		t.Fatalf("exclude file = %q, want the pattern appended exactly once", data)
	}
	// Idempotent: a second round in the same worktree appends nothing.
	if err := excludeAiderArtifacts(wt); err != nil {
		t.Fatalf("second excludeAiderArtifacts: %v", err)
	}
	data, err = os.ReadFile(excludeFile(wt))
	if err != nil {
		t.Fatalf("reread exclude: %v", err)
	}
	if !strings.HasSuffix(string(data), want) || strings.Count(string(data), want) != 1 {
		t.Errorf("exclude file after a second call = %q, want still the one pattern", data)
	}
	// The exclusion is effective: git ignores the staged prompts.
	if out, err := exec.Command("git", "-C", wt, "check-ignore", "-q",
		filepath.Join(".daedalus-aider", "prompt-1.md")).CombinedOutput(); err != nil {
		t.Errorf("git check-ignore .daedalus-aider/prompt-1.md failed: %v: %s", err, out)
	}

	// A pre-existing exclude entry without a trailing newline gets one
	// before the pattern is appended.
	wt2 := gitRepo(t)
	excl := excludeFile(wt2)
	if err := os.MkdirAll(filepath.Dir(excl), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(excl, []byte("other-artifact/"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := excludeAiderArtifacts(wt2); err != nil {
		t.Fatalf("excludeAiderArtifacts: %v", err)
	}
	data, err = os.ReadFile(excl)
	if err != nil {
		t.Fatalf("read exclude: %v", err)
	}
	if string(data) != "other-artifact/\n.daedalus-aider/\n" {
		t.Errorf("exclude file = %q, want both entries newline-separated", data)
	}
}

// TestParsePiStream pins pi's --mode json parser: the session header line
// carries the conversation id, and the last message_end carrying content is
// the round's final message — intermediate narration and empty turns do not
// dilute it. Non-JSON lines are skipped like the claude parser's.
func TestParsePiStream(t *testing.T) {
	thinking, text, session := parsePiStream(strings.Join([]string{
		`not json at all`,
		`{"type":"session","id":"sess-9"}`,
		`{"type":"message_end","message":{"content":[{"type":"text","text":"draft step"}]}}`,
		`{"type":"message_end","message":{"content":[{"type":"thinking","thinking":"why"},{"type":"text","text":"final answer"}]}}`,
		`{"type":"message_end","message":{"content":[]}}`,
		`{"type":"other"}`,
	}, "\n"))
	if session != "sess-9" {
		t.Errorf("session = %q, want the session header's id", session)
	}
	if thinking != "why" {
		t.Errorf("thinking = %q, want the last message_end's thinking", thinking)
	}
	if text != "final answer" {
		t.Errorf("text = %q, want the last message_end carrying content", text)
	}
}

// TestParsePiUsage pins the usage extraction: usage rides message_update
// events cumulatively, so the last one seen is the round's final figure; a
// stream without message_update events reports a zero Usage.
func TestParsePiUsage(t *testing.T) {
	usage := parsePiUsage(strings.Join([]string{
		`{"type":"session","id":"sess-9"}`,
		`{"type":"message_update","usage":{"input":10,"output":2,"cost":{"total":0.01}}}`,
		`{"type":"message_end","message":{"content":[{"type":"text","text":"hi"}]}}`,
		`{"type":"message_update","usage":{"input":110,"output":22,"cacheRead":5,"cacheWrite":7,"cost":{"total":0.42}}}`,
	}, "\n"))
	if usage.CostUSD != 0.42 || usage.InputTokens != 110 || usage.OutputTokens != 22 ||
		usage.CacheReadTokens != 5 || usage.CacheWriteTokens != 7 {
		t.Errorf("parsePiUsage = %+v, want the last message_update's figures", usage)
	}

	if got := parsePiUsage(`{"type":"message_end","message":{"content":[{"type":"text","text":"hi"}]}}`); got != (Usage{}) {
		t.Errorf("parsePiUsage without message_update = %+v, want the zero Usage", got)
	}
}

// TestParseRoundOutput pins the per-CLI dispatch: pi reads its own event
// schema, claude's stream-json is its own parse, hands reads its own
// typed event protocol, and the plain-text CLIs (opencode, codex, aider)
// yield nothing — the caller's cue to take the raw stdout.
func TestParseRoundOutput(t *testing.T) {
	piOut := `{"type":"session","id":"sess-p"}` + "\n" +
		`{"type":"message_update","usage":{"input":3,"output":4,"cost":{"total":0.5}}}` + "\n" +
		`{"type":"message_end","message":{"content":[{"type":"text","text":"pi reply"}]}}`
	thinking, text, session, usage := parseRoundOutput("pi", piOut)
	if text != "pi reply" || session != "sess-p" || thinking != "" || usage.CostUSD != 0.5 {
		t.Errorf("parseRoundOutput(pi) = %q, %q, %q, %+v; want pi's reply, session, and cost", thinking, text, session, usage)
	}

	thinking, text, session, usage = parseRoundOutput("claude",
		`{"type":"result","subtype":"success","result":"claude reply","session_id":"sess-c","total_cost_usd":0.2,"duration_ms":900}`)
	if text != "claude reply" || session != "sess-c" || thinking != "" || usage.CostUSD != 0.2 {
		t.Errorf("parseRoundOutput(claude) = %q, %q, %q, %+v; want claude's reply, session, and cost", thinking, text, session, usage)
	}

	handsOut := `{"round_id":"r","seq":0,"kind":"started","payload":{"session":"sess-h"}}` + "\n" +
		`{"round_id":"r","seq":1,"kind":"usage","payload":{"input_tokens":7,"output_tokens":3,"cost_dollars":0.11}}` + "\n" +
		`{"round_id":"r","seq":2,"kind":"delivered","payload":{"payload":{"summary":"hands reply"}}}`
	thinking, text, session, usage = parseRoundOutput("hands", handsOut)
	if text != "hands reply" || session != "sess-h" || thinking != "" || usage.CostUSD != 0.11 || usage.InputTokens != 7 {
		t.Errorf("parseRoundOutput(hands) = %q, %q, %q, %+v; want hands's delivery, session, and summed usage", thinking, text, session, usage)
	}

	for _, agent := range []string{"opencode", "codex", "aider"} {
		thinking, text, session, usage = parseRoundOutput(agent, "plain markdown reply\n")
		if thinking != "" || text != "" || session != "" || usage != (Usage{}) {
			t.Errorf("parseRoundOutput(%s) = %q, %q, %q, %+v; want all empty (raw stdout is the text)", agent, thinking, text, session, usage)
		}
	}
}

// TestNativeTestsAIDiscoveryPi pins that a pi-default worker's discovery
// round resolves to pi — the jailed CLI, not claude — and that the command
// is extracted from the round's plain output (discovery rounds run without
// output-mode flags, so the raw-stdout fallback is what carries the reply).
func TestNativeTestsAIDiscoveryPi(t *testing.T) {
	scrubBugFilingEnv(t)
	home := piTestHome(t)
	nodeRoot := stubPiNode(t)
	log := newStubLog(t)
	stubBin(t, "ai-jail", "echo 'make check'; exit 0")
	stubBin(t, "sh", "echo 'suite green'; exit 0")
	t.Setenv("DAEDALUS_AGENT", "pi")
	// The Makefile's `check:` target backs the reply, so the existence
	// probe passes (check is a rule static detection ignores — only
	// `test:`, test-ui, test-api are claimed — keeping static detection
	// out of the discovery path).
	wt := t.TempDir()
	if err := os.WriteFile(filepath.Join(wt, "Makefile"), []byte("check:\n\techo 'suite green'\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	result, err := RunNativeTestsActivity(context.Background(), wt, "")
	if err != nil {
		t.Fatalf("RunNativeTestsActivity: %v", err)
	}
	if !result.Passed {
		t.Error("Passed = false, want true")
	}
	if result.Command != "sh -c make check" {
		t.Errorf("Command = %q, want the pi-discovered command", result.Command)
	}
	calls := readCalls(t, log)
	if len(calls) != 2 {
		t.Fatalf("called %d times, want 2 (discovery + test run)", len(calls))
	}
	assertArgs(t, calls[0].Args, slices.Concat(
		[]string{"--worktree", "--no-save-config", "--allow-host", "api.openai.com"},
		roundEnvRiders(calls[0].Env),
		[]string{
			"--mask",
			".claude/settings.json",
			"--mask",
			".claude/settings.local.json",
			"--mask",
			homeClaudeMask(t),
			// pi's state tree mounts explicitly (piJailMounts) — the
			// discovery round jails pi like any other, node runtime root
			// and all.
			"--rw-map",
			filepath.Join(home, ".pi") + ":" + filepath.Join(home, ".pi"),
			"--rw-map",
			nodeRoot + ":" + nodeRoot,
			"--",
			"pi",
			"-p",
		},
	), "discovery jail")
}

// TestNativeTestsAIDiscoveryPlainText pins the plain-text fallback: a CLI
// whose output has no structured events (opencode) still gets its raw
// stdout extracted as the discovered command, and the reply is trusted
// once the probe verifies its runner exists.
func TestNativeTestsAIDiscoveryPlainText(t *testing.T) {
	scrubBugFilingEnv(t)
	// The opencode data-dir bridge is exercised for its hermeticity side
	// effect only; the jail argv itself is pinned by the override siblings.
	opencodeTestEnv(t)
	newStubLog(t)
	stubBin(t, "ai-jail", "echo 'make check'; exit 0")
	stubBin(t, "sh", "echo 'suite green'; exit 0")
	t.Setenv("DAEDALUS_AGENT", "opencode")
	// `check:` — a rule static detection ignores — keeps the discovery
	// path live while the Makefile still backs the probed reply.
	wt := t.TempDir()
	if err := os.WriteFile(filepath.Join(wt, "Makefile"), []byte("check:\n\techo 'suite green'\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	result, err := RunNativeTestsActivity(context.Background(), wt, "")
	if err != nil {
		t.Fatalf("RunNativeTestsActivity: %v", err)
	}
	if !result.Passed {
		t.Error("Passed = false, want true")
	}
	if result.Command != "sh -c make check" {
		t.Errorf("Command = %q, want the raw reply as the discovered command", result.Command)
	}
}

// TestRunJailedReviewerActivityBugDir pins the env channel the bug-filing
// toggle reaches the reviewer prompt on: the activity reads DAEDALUS_BUG_DIR
// from the worker process (exported at startup iff bug_filing is enabled)
// and hands it to the prompt builder, so an enabled config's dir lands in
// the bug policy and an absent env keeps the file-filing instruction out.
func TestRunJailedReviewerActivityBugDir(t *testing.T) {
	for _, tc := range []struct {
		name    string
		env     string
		want    string
		notWant string
	}{
		{name: "enabled", env: "docs/known-bugs", want: "a file under docs/known-bugs/ (create the folder if missing; trigger, impact, where it lives)"},
		{name: "off", env: "", notWant: "file under"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.env != "" {
				t.Setenv(config.BugDirEnv, tc.env)
			} else {
				t.Setenv(config.BugDirEnv, "")
			}
			log := newStubLog(t)
			stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M foo.go\n'; fi
exit 0`)
			stubBin(t, "ai-jail", `printf 'Looks good.\nAPPROVED\n'; exit 0`)

			res, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
				WorktreePath: t.TempDir(),
				Focus:        "the implementation",
			})
			if err != nil {
				t.Fatalf("RunJailedReviewerActivity: %v", err)
			}
			if !res.Approved {
				t.Error("Approved = false, want true")
			}
			calls := readCalls(t, log)
			if len(calls) != 7 {
				t.Fatalf("%d subprocess calls, want 7 (diff digest's add/diff HEAD/reset, then the prompt diff's add/diff HEAD/reset, then ai-jail)", len(calls))
			}
			if tc.want != "" && !strings.Contains(calls[6].Stdin, tc.want) {
				t.Errorf("reviewer prompt should carry the bug dir %q, got %q", tc.want, calls[6].Stdin)
			}
			if tc.notWant != "" && strings.Contains(calls[6].Stdin, tc.notWant) {
				t.Errorf("reviewer prompt should not carry a file-filing instruction, got %q", calls[6].Stdin)
			}
		})
	}
}

// TestRunJailedAgentActivityBugMirror pins the implementing round's
// post-round mirror wiring: the activity mirrors each file under the bug
// dir (read from DAEDALUS_BUG_DIR) into the host mirror (read from
// DAEDALUS_BUG_MIRROR) on every exit path — including a round whose
// ai-jail fails, since a round cut off at its ceiling may already have
// filed files — and an absent mirror env mirrors nothing.
func TestRunJailedAgentActivityBugMirror(t *testing.T) {
	fileBug := func(t *testing.T, wt string) {
		t.Helper()
		bug := filepath.Join(wt, "backlog", "bugs", "issue-1.md")
		if err := os.MkdirAll(filepath.Dir(bug), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(bug, []byte("trigger: x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("mirrors filed bugs after the round", func(t *testing.T) {
		newStubLog(t)
		stubBin(t, "ai-jail", "echo done; exit 0")
		t.Setenv(config.BugDirEnv, "backlog/bugs")
		mirror := filepath.Join(t.TempDir(), "mirror")
		t.Setenv(config.BugMirrorEnv, mirror)
		wt := t.TempDir()
		fileBug(t, wt)

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}
		data, err := os.ReadFile(filepath.Join(mirror, "issue-1.md"))
		if err != nil {
			t.Fatalf("read mirrored bug file: %v", err)
		}
		if string(data) != "trigger: x\n" {
			t.Errorf("mirrored content = %q, want the filed bug file's content", data)
		}
	})

	t.Run("mirrors after a failed round too", func(t *testing.T) {
		newStubLog(t)
		stubBin(t, "ai-jail", "exit 1")
		t.Setenv(config.BugDirEnv, "backlog/bugs")
		mirror := filepath.Join(t.TempDir(), "mirror")
		t.Setenv(config.BugMirrorEnv, mirror)
		wt := t.TempDir()
		fileBug(t, wt)

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "fix the bug",
		}); err == nil {
			t.Fatal("RunJailedAgentActivity = nil error, want the ai-jail failure")
		}
		if _, err := os.Stat(filepath.Join(mirror, "issue-1.md")); err != nil {
			t.Errorf("mirrored bug file missing after a failed round: %v", err)
		}
	})

	t.Run("no mirror env mirrors nothing", func(t *testing.T) {
		newStubLog(t)
		stubBin(t, "ai-jail", "echo done; exit 0")
		t.Setenv(config.BugDirEnv, "backlog/bugs")
		t.Setenv(config.BugMirrorEnv, "")
		mirror := filepath.Join(t.TempDir(), "mirror")
		wt := t.TempDir()
		fileBug(t, wt)

		if _, err := RunJailedAgentActivity(context.Background(), AgentRunInput{
			WorktreePath: wt,
			Prompt:       "fix the bug",
		}); err != nil {
			t.Fatalf("RunJailedAgentActivity: %v", err)
		}
		if _, err := os.Stat(mirror); !os.IsNotExist(err) {
			t.Errorf("mirror dir created with mirroring off: %v", err)
		}
	})
}

// TestRunJailedReviewerActivityBugMirror pins the reviewer round's mirror
// wiring: the reviewer's prompt carries the bug policy, so its filed files
// mirror onto the host the same way the implementing round's do.
func TestRunJailedReviewerActivityBugMirror(t *testing.T) {
	newStubLog(t)
	stubBin(t, "git", `if [ "$3" = "diff" ]; then printf 'M foo.go\n'; fi
exit 0`)
	stubBin(t, "ai-jail", `printf 'Looks good.\nAPPROVED\n'; exit 0`)
	t.Setenv(config.BugDirEnv, "backlog/bugs")
	mirror := filepath.Join(t.TempDir(), "mirror")
	t.Setenv(config.BugMirrorEnv, mirror)

	wt := t.TempDir()
	bug := filepath.Join(wt, "backlog", "bugs", "review-found.md")
	if err := os.MkdirAll(filepath.Dir(bug), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bug, []byte("trigger: y\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	res, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
		WorktreePath: wt,
		Focus:        "the implementation",
	})
	if err != nil {
		t.Fatalf("RunJailedReviewerActivity: %v", err)
	}
	if !res.Approved {
		t.Error("Approved = false, want true")
	}
	data, err := os.ReadFile(filepath.Join(mirror, "review-found.md"))
	if err != nil {
		t.Fatalf("read mirrored bug file: %v", err)
	}
	if string(data) != "trigger: y\n" {
		t.Errorf("mirrored content = %q, want the filed bug file's content", data)
	}
}

// TestRunTestSuiteActivityOutputMirror pins the suite dump's mirror
// wiring: with dumping on and DAEDALUS_TEST_OUTPUT_MIRROR set, the dump
// is copied into the host mirror under its dump name (best-effort — the
// verdict is untouched either way); with the env absent, or dumping off,
// nothing is mirrored — including the default-dir dump every round writes
// with dumping off (the mirror env is only exported when test_output is
// on).
func TestRunTestSuiteActivityOutputMirror(t *testing.T) {
	t.Run("enabled mirrors the dump", func(t *testing.T) {
		newStubLog(t)
		mirror := filepath.Join(t.TempDir(), "mirror")
		t.Setenv(config.TestOutputMirrorEnv, mirror)

		res, err := RunTestSuiteActivity(context.Background(), TestRunInput{
			WorktreePath: t.TempDir(),
			Command:      "echo 'suite green'",
			OutputDir:    ".daedalus/test-output",
		})
		if err != nil {
			t.Fatalf("RunTestSuiteActivity: %v", err)
		}
		if !res.Passed {
			t.Error("Passed = false, want true")
		}
		data, err := os.ReadFile(filepath.Join(mirror, filepath.Base(res.DumpPath)))
		if err != nil {
			t.Fatalf("read mirrored dump: %v", err)
		}
		if !strings.Contains(string(data), "suite green") {
			t.Errorf("mirrored dump %q lacks the suite output", data)
		}
	})

	t.Run("no mirror env mirrors nothing", func(t *testing.T) {
		newStubLog(t)
		mirror := filepath.Join(t.TempDir(), "mirror")
		t.Setenv(config.TestOutputMirrorEnv, "")

		if _, err := RunTestSuiteActivity(context.Background(), TestRunInput{
			WorktreePath: t.TempDir(),
			Command:      "echo 'suite green'",
			OutputDir:    ".daedalus/test-output",
		}); err != nil {
			t.Fatalf("RunTestSuiteActivity: %v", err)
		}
		if _, err := os.Stat(mirror); !os.IsNotExist(err) {
			t.Errorf("mirror dir created with mirroring off: %v", err)
		}
	})

	t.Run("dumping off mirrors nothing", func(t *testing.T) {
		newStubLog(t)
		mirror := filepath.Join(t.TempDir(), "mirror")
		t.Setenv(config.TestOutputMirrorEnv, mirror)

		res, err := RunTestSuiteActivity(context.Background(), TestRunInput{
			WorktreePath: t.TempDir(),
			Command:      "echo 'suite green'",
		})
		if err != nil {
			t.Fatalf("RunTestSuiteActivity: %v", err)
		}
		// The green round still dumps to the default dir — it just never
		// mirrors, the mirror env being exported only when test_output is on.
		if res.DumpPath == "" {
			t.Errorf("DumpPath = %q, want the default-dir dump a green round writes with dumping off", res.DumpPath)
		}
		if _, err := os.Stat(mirror); !os.IsNotExist(err) {
			t.Errorf("mirror dir created with dumping off: %v", err)
		}
	})

	t.Run("config-off red dump mirrors nothing", func(t *testing.T) {
		newStubLog(t)
		mirror := filepath.Join(t.TempDir(), "mirror")
		t.Setenv(config.TestOutputMirrorEnv, mirror)

		res, err := RunTestSuiteActivity(context.Background(), TestRunInput{
			WorktreePath: t.TempDir(),
			Command:      "echo red; exit 1",
		})
		if err != nil {
			t.Fatalf("RunTestSuiteActivity: %v", err)
		}
		if res.Passed || res.DumpPath == "" {
			t.Errorf("result = %+v, want a red round whose default-dir dump was written", res)
		}
		if _, err := os.Stat(mirror); !os.IsNotExist(err) {
			t.Errorf("mirror dir created for the config-off red dump: %v", err)
		}
	})
}
