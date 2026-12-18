package main

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	historypb "go.temporal.io/api/history/v1"
	workflowservice "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ozzono/daedalus/internal/activities"
	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/workflows"
)

// boolPtr is a literal for the config's pointer toggles.
func boolPtr(b bool) *bool { return &b }

// TestVerifyBranch pins the ref check that gates resume paths on the
// preserved branch: an existing branch resolves silently, and a missing one
// fails with an error naming both the branch and the repository.
func TestVerifyBranch(t *testing.T) {
	repo := initGitRepo(t)
	if out, err := exec.Command("git", "-C", repo, "-c", "user.email=test@example.com", "-c", "user.name=test",
		"commit", "--allow-empty", "--quiet", "-m", "seed").CombinedOutput(); err != nil {
		t.Fatalf("seed commit in %s: %v: %s", repo, err, out)
	}
	out, err := exec.Command("git", "-C", repo, "rev-parse", "--abbrev-ref", "HEAD").Output()
	if err != nil {
		t.Fatalf("read current branch of %s: %v", repo, err)
	}
	branch := strings.TrimSpace(string(out))

	if err := verifyBranch(repo, branch); err != nil {
		t.Errorf("verifyBranch(%q) on an existing branch: %v", branch, err)
	}

	err = verifyBranch(repo, "feat/missing-branch")
	if err == nil {
		t.Fatal("verifyBranch on a missing branch should error")
	}
	if !strings.Contains(err.Error(), "feat/missing-branch") || !strings.Contains(err.Error(), repo) {
		t.Errorf("error = %v, want it to name the branch and the repository", err)
	}
}

// TestSharedTestQueueInput pins the config → PipelineInput resolution of
// the shared_test_queue toggle: it always yields a concrete boolean — a nil
// field would mean "a pre-field replay" to the run, so an absent key must
// resolve to an explicit true (the shared routing), never to nil.
func TestSharedTestQueueInput(t *testing.T) {
	falseVal := false
	for _, c := range []struct {
		name  string
		field *bool
		want  bool
	}{
		{"absent", nil, true},
		{"explicit true", boolPtr(true), true},
		{"explicit false", &falseVal, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := sharedTestQueueInput(config.Config{SharedTestQueue: c.field})
			if got == nil {
				t.Fatal("sharedTestQueueInput returned nil, want a concrete value the run can route by")
			}
			if *got != c.want {
				t.Errorf("sharedTestQueueInput = %v, want %v", *got, c.want)
			}
		})
	}
}

// dirtyGitRepo seeds a repo with one commit and then leaves the tree dirty
// in every way `git status --porcelain` reports — an unstaged modification,
// a staged addition, and an untracked file.
func dirtyGitRepo(t *testing.T) string {
	t.Helper()
	repo := initGitRepo(t)
	git := func(args ...string) {
		t.Helper()
		full := append([]string{"-C", repo, "-c", "user.email=test@example.com", "-c", "user.name=test"}, args...)
		if out, err := exec.Command("git", full...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	write := func(name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(repo, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("tracked.txt", "v1\n")
	git("add", "tracked.txt")
	git("commit", "--quiet", "-m", "seed")
	write("tracked.txt", "v2\n") // unstaged modification
	write("staged.txt", "s\n")   // staged addition
	git("add", "staged.txt")
	write("untracked.txt", "u\n") // untracked file
	return repo
}

// TestConfirmCleanRepo pins run's repo preflight: a clean tree passes
// silently, a dirty one has its full state printed and needs an affirmative
// answer — only y/yes proceeds, so any other answer, or a closed stdin,
// cancels with nothing started — and a repo git cannot read is an error
// naming the path.
func TestConfirmCleanRepo(t *testing.T) {
	t.Run("a clean repo passes silently", func(t *testing.T) {
		repo := initGitRepo(t)
		out := captureStdout(t, func() {
			if err := confirmCleanRepo(repo); err != nil {
				t.Errorf("confirmCleanRepo(clean): %v", err)
			}
		})
		if out != "" {
			t.Errorf("clean repo printed %q, want no output at all", out)
		}
	})

	t.Run("a dirty repo prints its state and y/yes proceeds", func(t *testing.T) {
		for _, answer := range []string{"y\n", "YES\n", "  yes  \n"} {
			repo := dirtyGitRepo(t)
			swapStdin(t, answer)
			out := captureStdout(t, func() {
				if err := confirmCleanRepo(repo); err != nil {
					t.Errorf("confirmCleanRepo(answer %q): %v", answer, err)
				}
			})
			if !strings.Contains(out, `Type "y" to proceed`) {
				t.Errorf("dirty-repo output %q should carry the confirm prompt", out)
			}
			for _, want := range []string{"uncommitted changes", "tracked.txt", "staged.txt", "untracked.txt"} {
				if !strings.Contains(out, want) {
					t.Errorf("dirty-repo output %q should carry %q", out, want)
				}
			}
		}
	})

	t.Run("any other answer cancels with nothing started", func(t *testing.T) {
		for _, answer := range []string{"n\n", "\n"} {
			repo := dirtyGitRepo(t)
			swapStdin(t, answer)
			var err error
			captureStdout(t, func() { err = confirmCleanRepo(repo) })
			if err == nil || !strings.Contains(err.Error(), "nothing was started") {
				t.Errorf("confirmCleanRepo(answer %q) = %v, want the nothing-started cancel", answer, err)
			}
		}
	})

	t.Run("a closed stdin cancels", func(t *testing.T) {
		repo := dirtyGitRepo(t)
		swapStdin(t, "")
		var err error
		captureStdout(t, func() { err = confirmCleanRepo(repo) })
		if err == nil || !strings.Contains(err.Error(), "no confirmation given") {
			t.Errorf("confirmCleanRepo(EOF) = %v, want the no-confirmation cancel", err)
		}
	})

	t.Run("a repo git cannot read is an error naming the path", func(t *testing.T) {
		notRepo := t.TempDir()
		err := confirmCleanRepo(notRepo)
		if err == nil || !strings.Contains(err.Error(), notRepo) {
			t.Errorf("confirmCleanRepo(%s) = %v, want an error naming the path", notRepo, err)
		}
	})
}

// TestEnsureWorkerActive pins run's worker preflight: a live worker passes
// without starting anything, a failed start comes back wrapped as a
// preflight error, and a freshly spawned daemon that dies at boot is a
// clean startup error naming the log — with the spawn itself untyped (both
// pollers), since a run always needs the main-queue poller.
func TestEnsureWorkerActive(t *testing.T) {
	pfqConfig := func(t *testing.T) (config.Config, string) {
		t.Helper()
		path := writeQueueConfig(t, "pfq")
		cfg, err := config.Load(path)
		if err != nil {
			t.Fatal(err)
		}
		return cfg, path
	}

	t.Run("a live worker passes without starting one", func(t *testing.T) {
		useDaemonDir(t)
		noDaemonSpawn(t)
		writeLivePidFile(t, "pfq")
		cfg, _ := pfqConfig(t)
		out := captureStdout(t, func() {
			if err := ensureWorkerActive(cfg, "unused-config.yaml"); err != nil {
				t.Errorf("ensureWorkerActive(live worker): %v", err)
			}
		})
		if out != "" {
			t.Errorf("live worker printed %q, want nothing", out)
		}
	})

	t.Run("a failed start is wrapped as a preflight error", func(t *testing.T) {
		useDaemonDir(t)
		// The daemon's log path occupied by a directory: workerStart's log
		// open fails before anything is spawned.
		if err := os.Mkdir(filepath.Join(daemonDir, "worker-pfq.log"), 0o755); err != nil {
			t.Fatal(err)
		}
		cfg, _ := pfqConfig(t)
		var err error
		out := captureStdout(t, func() { err = ensureWorkerActive(cfg, "unused-config.yaml") })
		if !strings.Contains(out, "starting it") {
			t.Errorf("output %q should announce the attempted start", out)
		}
		if err == nil || !strings.HasPrefix(err.Error(), "worker preflight:") {
			t.Errorf("ensureWorkerActive(start failure) = %v, want a worker-preflight-wrapped error", err)
		}
	})

	t.Run("a daemon that dies at boot fails cleanly and comes up untyped", func(t *testing.T) {
		useDaemonDir(t)
		// The spawned child reports its argv into the daemon log and exits —
		// so the boot the preflight waits for never comes up, and the argv
		// proves the daemon a run starts carries no -t.
		t.Setenv(reexecDumpArgsEnv, "1")
		cfg, cfgPath := pfqConfig(t)
		var err error
		out := captureStdout(t, func() { err = ensureWorkerActive(cfg, cfgPath) })
		if !strings.Contains(out, "starting it") {
			t.Errorf("output %q should announce the start", out)
		}
		if err == nil {
			t.Fatal("ensureWorkerActive(child dies at boot) = nil, want an error")
		}
		_, logFile, _ := daemonPaths("pfq")
		if !strings.Contains(err.Error(), "exited during startup") || !strings.Contains(err.Error(), logFile) {
			t.Errorf("err = %v, want the exited-during-startup diagnosis naming the log %s", err, logFile)
		}
		if got := daemonArgv(t, logFile); !reflect.DeepEqual(got, []string{"worker", "foreground", "-c", cfgPath}) {
			t.Errorf("daemon argv = %v, want untyped worker foreground -c %s", got, cfgPath)
		}
	})
}

// TestIssueIDGate pins the submit-time charset gate: every id travels
// verbatim into the workflow id and from there into NotifyDependents'
// single-quoted Temporal visibility filter, whose string literals have no
// escape — so exactly the token classes (letters, digits, '.', '_', '-')
// pass, the empty id passes (the run-scoped spelling has no issue component
// to guard), and each hazard class fails loud naming the id and the
// offending character. The gate fires first in startPipelineFolders, so a
// rejection costs no repo confirm, worker preflight, or daemon dial.
func TestIssueIDGate(t *testing.T) {
	for _, c := range []struct {
		name   string
		id     string
		reject string // the id+character fragment the error must carry; empty when the gate passes
	}{
		{name: "lowercase", id: "feature"},
		{name: "uppercase", id: "Feature"},
		{name: "digit", id: "42"},
		{name: "dot", id: "fix.parser"},
		{name: "underscore", id: "fix_parser"},
		{name: "dash", id: "fix-parser"},
		{name: "every class composed", id: "Fix.Parser_2-beta"},
		{name: "empty id passes", id: ""},
		{name: "single quote breaks the filter literal", id: "ba'd", reject: `"ba'd": character "'"`},
		{name: "space", id: "my issue", reject: `"my issue": character " "`},
		{name: "tab", id: "my\tissue", reject: `"my\tissue": character "\t"`},
		{name: "path separator", id: "a/b", reject: `"a/b": character "/"`},
		{name: "glob metachar", id: "iss*e", reject: `"iss*e": character "*"`},
		{name: "non-ascii", id: "café", reject: `"café": character "é"`},
		{name: "control character", id: "a\x7fb", reject: `"a\x7fb": character "\x7f"`},
	} {
		if got := issueIDGate(c.id); c.reject == "" {
			if got != nil {
				t.Errorf("issueIDGate(%q) = %v, want nil", c.id, got)
			}
			continue
		} else if got == nil {
			t.Errorf("issueIDGate(%q) = nil, want the charset rejection", c.id)
			continue
		} else if !strings.Contains(got.Error(), c.reject) {
			t.Errorf("issueIDGate(%q) error %q should carry %q", c.id, got, c.reject)
		}
	}
	// The rejection names the fix and why: the rename guidance plus the
	// dependent-wakeup filter the charset protects.
	err := issueIDGate("iss*e")
	if err == nil ||
		!strings.Contains(err.Error(), "rename the issue and rerun") ||
		!strings.Contains(err.Error(), "dependent-wakeup search filter") {
		t.Errorf("issueIDGate rejection = %v, want the fix and the filter mechanism named", err)
	}
}

// TestStartPipelinePreflight pins the preflights' place in startPipeline's
// sequence: a dirty repo cancels before the worker check runs — no daemon
// file is ever touched — and a clean repo reaches the worker preflight with
// the config path the run loaded, which must travel to the daemon re-exec
// so the started worker serves that config.
func TestStartPipelinePreflight(t *testing.T) {
	cfgPath := writeQueueConfig(t, "pfq")
	cfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("a dirty repo cancels before the worker check", func(t *testing.T) {
		useDaemonDir(t)
		repo := dirtyGitRepo(t)
		swapStdin(t, "") // if the confirm were ever reached, EOF declines
		var err error
		captureStdout(t, func() {
			err = startPipeline(cfg, cfgPath, defaultWorkflowName, repo, "42", "prompt", false, "", "")
		})
		if err == nil || !strings.Contains(err.Error(), "nothing was started") {
			t.Errorf("startPipeline(dirty repo) = %v, want the confirm-cancel error", err)
		}
		if _, perr := os.Stat(filepath.Join(daemonDir, "worker-pfq.pid")); !os.IsNotExist(perr) {
			t.Errorf("worker pid file exists after a dirty-repo cancel (%v) — the worker check must not run before the repo confirm", perr)
		}
	})

	t.Run("a clean repo proceeds to the worker preflight with the loaded config", func(t *testing.T) {
		useDaemonDir(t)
		t.Setenv(reexecDumpArgsEnv, "1")
		repo := initGitRepo(t)
		var err error
		captureStdout(t, func() {
			err = startPipeline(cfg, cfgPath, defaultWorkflowName, repo, "42", "prompt", false, "", "")
		})
		if err == nil || !strings.Contains(err.Error(), "worker preflight:") {
			t.Errorf("startPipeline(clean repo, no worker) = %v, want the worker preflight error", err)
		}
		_, logFile, _ := daemonPaths("pfq")
		if got := daemonArgv(t, logFile); !reflect.DeepEqual(got, []string{"worker", "foreground", "-c", cfgPath}) {
			t.Errorf("daemon argv = %v, want worker foreground -c %s", got, cfgPath)
		}
	})
}

// TestResolveFolderGrants pins the submit-time folder-grant validation: the
// -folder grants plus the -f task file's containing folder resolve to
// cleaned absolute paths, keep argument order (flags first, the task
// folder last), and collapse duplicates (the same folder via -f and
// -folder included). Every unusable grant fails here rather than at the
// first round: a missing path, a plain file, the filesystem root, a colon
// (the path composes into ai-jail's --rw-map <source>:<dest> spec), two
// grants sharing a basename (the second would shadow the first inside
// .daedalus-folders), and a glob-metachar task directory — taken
// literally, it cannot be granted.
func TestResolveFolderGrants(t *testing.T) {
	host := t.TempDir()
	shared := filepath.Join(host, "shared")
	notes := filepath.Join(host, "notes")
	other := filepath.Join(host, "other")
	for _, dir := range []string{shared, notes, other, filepath.Join(other, "notes")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	relShared, err := filepath.Rel(cwd, shared)
	if err != nil {
		t.Fatal(err)
	}

	// Flag grants plus the task file's folder, in order; a relative flag
	// grant resolves against the process working directory.
	got, err := resolveFolderGrants([]string{shared, relShared}, filepath.Join(notes, "task.md"))
	if err != nil {
		t.Fatalf("resolveFolderGrants: %v", err)
	}
	if want := []string{shared, notes}; !reflect.DeepEqual(got, want) {
		t.Errorf("resolveFolderGrants = %v, want %v", got, want)
	}

	// The task file's folder dedupes against an explicit grant of the same
	// folder.
	got, err = resolveFolderGrants([]string{notes}, filepath.Join(notes, "task.md"))
	if err != nil {
		t.Fatalf("resolveFolderGrants: %v", err)
	}
	if want := []string{notes}; !reflect.DeepEqual(got, want) {
		t.Errorf("resolveFolderGrants = %v, want the single collapsed grant %v", got, want)
	}

	// No grants and no task file — the no-grants run.
	if got, err := resolveFolderGrants(nil, ""); err != nil || got != nil {
		t.Errorf("resolveFolderGrants(nil, \"\") = %v, %v, want nil/nil", got, err)
	}

	const (
		basenameErr = "share the basename"
		rootErr     = "filesystem root"
		colonErr    = "--rw-map"
		notDirErr   = "is not a directory"
		metaErr     = "glob metachars"
	)
	for _, c := range []struct {
		name       string
		flagDirs   []string
		taskFile   string
		wantSubstr string
	}{
		{"two grants sharing a basename", []string{notes, filepath.Join(other, "notes")}, "", basenameErr},
		{"filesystem root", []string{"/"}, "", rootErr},
		{"missing folder", []string{filepath.Join(host, "gone")}, "", "no such file or directory"},
		{"plain file", nil, "", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			dirs := c.flagDirs
			if c.name == "plain file" {
				file := filepath.Join(host, "brief.md")
				if err := os.WriteFile(file, []byte("x\n"), 0o644); err != nil {
					t.Fatal(err)
				}
				dirs = []string{file}
				c.wantSubstr = notDirErr
			}
			_, err := resolveFolderGrants(dirs, c.taskFile)
			if err == nil || !strings.Contains(err.Error(), c.wantSubstr) {
				t.Errorf("resolveFolderGrants(%v, %q) err = %v, want it to name %q", dirs, c.taskFile, err, c.wantSubstr)
			}
		})
	}

	// A colon in a grant composes into the mount spec and is refused.
	coloned := filepath.Join(host, "co:lon")
	if err := os.MkdirAll(coloned, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := resolveFolderGrants([]string{coloned}, ""); err == nil || !strings.Contains(err.Error(), colonErr) {
		t.Errorf("resolveFolderGrants(colon dir) err = %v, want it to name %q", err, colonErr)
	}

	// A glob-metachar task directory is taken literally and refused.
	if _, err := resolveFolderGrants(nil, filepath.Join(notes, "[x]/task.md")); err == nil || !strings.Contains(err.Error(), metaErr) {
		t.Errorf("resolveFolderGrants(metachar task dir) err = %v, want it to name %q", err, metaErr)
	}
}

// startedInputEvent builds the WorkflowExecutionStarted event carrying in as
// the pipeline's input payload — the record `readPriorRun` decodes the
// resumed run's frozen policy and skip-key flag from.
func startedInputEvent(t *testing.T, in workflows.PipelineInput) *historypb.HistoryEvent {
	t.Helper()
	payload, err := converter.GetDefaultDataConverter().ToPayload(in)
	if err != nil {
		t.Fatalf("encode pipeline input: %v", err)
	}
	return &historypb.HistoryEvent{
		EventId: 1,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
			WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
				WorkflowType: &commonpb.WorkflowType{Name: "FeatureDevWorkflow"},
				Input:        &commonpb.Payloads{Payloads: []*commonpb.Payload{payload}},
			},
		},
	}
}

// TestReadPriorRunBaselineValidation pins the two facts `continue` derives
// from an aborted attempt's history and combines into the new run's
// BaselineValidated — the gate-skip key (gateGreen ||
// prev.BaselineValidated): gateGreen is readPriorRun's report of any
// native-suite execution completing green, and prev is the started input's
// recorded flag, threaded forward from an earlier continue link. A history
// holding neither re-gates on the next continue; either alone skips it.
func TestReadPriorRunBaselineValidation(t *testing.T) {
	at := time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)
	// A started input every subtest decodes: issue 42, never validated
	// unless the subtest says otherwise.
	prior := func() workflows.PipelineInput {
		return workflows.PipelineInput{RepoPath: "/repo", IssueID: "42", Prompt: "implement the feature"}
	}

	t.Run("a gate-parked attempt stays unvalidated", func(t *testing.T) {
		// The gate's red completion is exactly what parked this attempt:
		// a suite execution that completed with Passed false validates
		// nothing. A reviewer verdict still rides along for the opening
		// prompt (the reviewer branch now sits in the same completion
		// switch the suite branch joined).
		c := &fakeHistoryClient{histories: map[string][]*historypb.HistoryEvent{
			"wf": {
				startedInputEvent(t, prior()),
				scheduledEvent(2, at, "RunTestSuiteActivity"),
				completedEvent(t, 2, at, activities.TestResult{Passed: false, Logs: "--- FAIL: TestBase"}),
				scheduledEvent(4, at, "RunJailedReviewerActivity"),
				completedEvent(t, 4, at, activities.ReviewResult{Comments: "the finding"}),
			},
		}}
		prev, lastReview, gateGreen, err := readPriorRun(c, "wf")
		if err != nil {
			t.Fatalf("readPriorRun: %v", err)
		}
		if gateGreen || prev.BaselineValidated {
			t.Errorf("gateGreen = %v, prev.BaselineValidated = %v — a gate-parked chain must re-gate on continue", gateGreen, prev.BaselineValidated)
		}
		if prev.IssueID != "42" {
			t.Errorf("prev.IssueID = %q, want 42 (the input decodes)", prev.IssueID)
		}
		if lastReview.Comments != "the finding" {
			t.Errorf("lastReview.Comments = %q, want the finding the reviewer verdict carried", lastReview.Comments)
		}
	})

	t.Run("a green suite round validates despite a later red one", func(t *testing.T) {
		// The gate passed and a phase-2 round went red afterwards: any
		// completed green suite anywhere in the attempt's history is the
		// validation, and a later red does not un-validate it — the
		// baseline was measured green on this chain.
		c := &fakeHistoryClient{histories: map[string][]*historypb.HistoryEvent{
			"wf": {
				startedInputEvent(t, prior()),
				scheduledEvent(2, at, "RunTestSuiteActivity"),
				completedEvent(t, 2, at, activities.TestResult{Passed: true, Logs: "ok"}),
				scheduledEvent(4, at, "RunTestSuiteActivity"),
				completedEvent(t, 4, at, activities.TestResult{Passed: false, Logs: "--- FAIL: TestLater"}),
			},
		}}
		_, _, gateGreen, err := readPriorRun(c, "wf")
		if err != nil {
			t.Fatalf("readPriorRun: %v", err)
		}
		if !gateGreen {
			t.Error("gateGreen = false, want true — the gate's own pass validates the chain's first continue")
		}
	})

	t.Run("a chained continue's recorded flag survives the round trip", func(t *testing.T) {
		// Continue #2 resumes an execution whose started input already
		// carried the flag (its own predecessor threaded it in): the skip
		// records no suite of its own, so the recorded flag is the only
		// validation in the history — and it must decode back out of the
		// payload for the threading to hold a chain together.
		in := prior()
		in.BaseBranch = "aborted/issue-42"
		in.BaselineValidated = true
		c := &fakeHistoryClient{histories: map[string][]*historypb.HistoryEvent{
			"wf": {startedInputEvent(t, in)},
		}}
		prev, _, gateGreen, err := readPriorRun(c, "wf")
		if err != nil {
			t.Fatalf("readPriorRun: %v", err)
		}
		if !prev.BaselineValidated {
			t.Error("prev.BaselineValidated = false, want true — the threaded flag must survive payload encode/decode")
		}
		if gateGreen {
			t.Error("gateGreen = true, want false — a skipped gate records no suite completion")
		}
	})

	t.Run("a suite that never completed validates nothing", func(t *testing.T) {
		// The attempt died with the gate suite in flight — scheduled but
		// never completed, so its outcome was never measured.
		c := &fakeHistoryClient{histories: map[string][]*historypb.HistoryEvent{
			"wf": {
				startedInputEvent(t, prior()),
				scheduledEvent(2, at, "RunTestSuiteActivity"),
			},
		}}
		_, _, gateGreen, err := readPriorRun(c, "wf")
		if err != nil {
			t.Fatalf("readPriorRun: %v", err)
		}
		if gateGreen {
			t.Error("gateGreen = true, want false — a suite that never completed measured nothing")
		}
	})

	t.Run("an undecodable suite result fails toward re-gating", func(t *testing.T) {
		// A suite completion whose payload no longer decodes (a pre-field
		// worker's shape) is not read as green: the decode miss is
		// swallowed, so the continue re-runs the gate instead of skipping
		// it on a result nobody can vouch for.
		c := &fakeHistoryClient{histories: map[string][]*historypb.HistoryEvent{
			"wf": {
				startedInputEvent(t, prior()),
				scheduledEvent(2, at, "RunTestSuiteActivity"),
				completedEvent(t, 2, at, "not a TestResult"),
			},
		}}
		_, _, gateGreen, err := readPriorRun(c, "wf")
		if err != nil {
			t.Fatalf("readPriorRun: %v", err)
		}
		if gateGreen {
			t.Error("gateGreen = true, want false — an undecodable result must not read as a green suite")
		}
	})
}

// continueFrontend is the gRPC face `continuePipeline` dials: canned
// histories per workflow id for readPriorRun's walk, and a captured start
// for the dispatch under test. Everything else fails the RPC.
type continueFrontend struct {
	workflowservice.UnimplementedWorkflowServiceServer

	histories map[string][]*historypb.HistoryEvent
	starts    []*workflowservice.StartWorkflowExecutionRequest
}

func (f *continueFrontend) GetSystemInfo(_ context.Context, _ *workflowservice.GetSystemInfoRequest) (*workflowservice.GetSystemInfoResponse, error) {
	return &workflowservice.GetSystemInfoResponse{Capabilities: &workflowservice.GetSystemInfoResponse_Capabilities{}}, nil
}

func (f *continueFrontend) StartWorkflowExecution(_ context.Context, req *workflowservice.StartWorkflowExecutionRequest) (*workflowservice.StartWorkflowExecutionResponse, error) {
	f.starts = append(f.starts, req)
	return &workflowservice.StartWorkflowExecutionResponse{RunId: "run-1"}, nil
}

func (f *continueFrontend) GetWorkflowExecutionHistory(_ context.Context, req *workflowservice.GetWorkflowExecutionHistoryRequest) (*workflowservice.GetWorkflowExecutionHistoryResponse, error) {
	id := req.GetExecution().GetWorkflowId()
	events, ok := f.histories[id]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no history for %s", id)
	}
	return &workflowservice.GetWorkflowExecutionHistoryResponse{
		History: &historypb.History{Events: events},
	}, nil
}

// serveContinueFake serves the fake on a loopback port and returns the
// config pointing at it; Dial connects eagerly, so the server listens
// before continuePipeline runs.
func serveContinueFake(t *testing.T, fake *continueFrontend) config.Config {
	return serveContinueFakeConfig(t, fake, "")
}

// serveContinueFakeConfig serves fake on a loopback port and returns a
// Load-resolved config pointing at it, extraYAML's overrides carried.
// continuePipeline's input contract is a resolved config — the
// round-timeout fields are non-nil pointers only after Load — so the
// harness builds its config the way production does, never as a bare
// literal.
func serveContinueFakeConfig(t *testing.T, fake *continueFrontend, extraYAML string) config.Config {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("bind the fake frontend: %v", err)
	}
	srv := grpc.NewServer()
	workflowservice.RegisterWorkflowServiceServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(extraYAML), 0o600); err != nil {
		t.Fatalf("write the harness config: %v", err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("load the harness config: %v", err)
	}
	cfg.Temporal.Host = lis.Addr().String()
	cfg.Temporal.TaskQueue = "continue-q"
	return cfg
}

// dispatchedInput decodes the PipelineInput a captured continue start carried.
func dispatchedInput(t *testing.T, req *workflowservice.StartWorkflowExecutionRequest) workflows.PipelineInput {
	t.Helper()
	ps := req.GetInput().GetPayloads()
	if len(ps) != 1 {
		t.Fatalf("continue start carried %d input payloads, want 1", len(ps))
	}
	var in workflows.PipelineInput
	if err := converter.GetDefaultDataConverter().FromPayload(ps[0], &in); err != nil {
		t.Fatalf("decode the dispatched input: %v", err)
	}
	return in
}

// TestContinuePipelineSkipPreflightThreading pins the skipped run's twin
// key at the dispatch itself. Continue's CLI rejects the flag, so the
// restarted run's SkipPreflight has exactly one source: the started input
// readPriorRun decodes, threaded by continuePipeline's
// `SkipPreflight: prev.SkipPreflight`. The decode half alone does not pin
// the seam — a dispatch that drops the field still decodes history
// correctly — so the capture is the pin: a chain opened under
// --skip-preflight that died before any green suite round (its red
// baseline recorded like every gate execution — gateGreen false,
// BaselineValidated false) restarts with the recorded flag in the new
// run's input, and a plain prior — every pre-field chain — restarts with
// it unset.
func TestContinuePipelineSkipPreflightThreading(t *testing.T) {
	at := time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)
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

	// continueRun dispatches a continue of workflow wf whose history
	// carries a prior input with (or without) the recorded flag and, for
	// the skipped chain, its red baseline — the
	// died-before-any-green-round shape — and returns the input the
	// restart was dispatched with. cfgYAML is the harness config's body:
	// "" means defaults, the load path resolution production continues run
	// under.
	continueRun := func(t *testing.T, skip bool, cfgYAML string) workflows.PipelineInput {
		t.Helper()
		in := workflows.PipelineInput{RepoPath: repo, IssueID: "42", Prompt: "implement the feature", BaseBranch: "aborted/issue-42"}
		in.SkipPreflight = skip
		history := []*historypb.HistoryEvent{startedInputEvent(t, in)}
		if skip {
			history = append(history,
				scheduledEvent(2, at, "RunTestSuiteActivity"),
				completedEvent(t, 2, at, activities.TestResult{Passed: false, Logs: "--- FAIL: TestBase"}))
		}
		fake := &continueFrontend{histories: map[string][]*historypb.HistoryEvent{"wf": history}}
		cfg := serveContinueFakeConfig(t, fake, cfgYAML)
		captureStdout(t, func() {
			if err := continuePipeline(cfg, "wf", "carry on", true, ""); err != nil {
				t.Fatalf("continuePipeline: %v", err)
			}
		})
		if len(fake.starts) != 1 {
			t.Fatalf("continue issued %d starts, want 1", len(fake.starts))
		}
		return dispatchedInput(t, fake.starts[0])
	}

	t.Run("the skipped chain's flag lands in the restarted input", func(t *testing.T) {
		got := continueRun(t, true, "")
		if !got.SkipPreflight {
			t.Error("dispatched SkipPreflight = false, want true — the recorded flag must ride the restarted run's input")
		}
		if got.BaselineValidated {
			t.Error("dispatched BaselineValidated = true, want false — the chain died before any green round; the recorded flag is its only skip evidence")
		}
	})

	t.Run("a plain prior continues without the skip", func(t *testing.T) {
		if got := continueRun(t, false, ""); got.SkipPreflight {
			t.Error("dispatched SkipPreflight = true, want false — a chain without the flag continues gated, as before")
		}
	})

	t.Run("the resolved round ceilings ride the restarted input", func(t *testing.T) {
		got := continueRun(t, false, "")
		if got.TestTimeout != config.DefaultTestsTimeout || got.AgentRunTimeout != config.DefaultAgentRunTimeout ||
			got.ReviewTimeout != config.DefaultReviewTimeout || got.CleanupTimeout != config.DefaultCleanupTimeout {
			t.Errorf("dispatched round timeouts = %v/%v/%v/%v, want Load's defaults — the continue seam resolves the config like start, never dispatching zero ceilings",
				got.TestTimeout, got.AgentRunTimeout, got.ReviewTimeout, got.CleanupTimeout)
		}
		if got.SlimParseSalvageTimeout != config.DefaultSlimParseSalvageTimeout {
			t.Errorf("dispatched parse salvage timeout = %v, want the default %v — the continue seam resolves the config like start, never dispatching a zero ceiling",
				got.SlimParseSalvageTimeout, config.DefaultSlimParseSalvageTimeout)
		}
	})

	t.Run("an explicit 0s restarts under the unlimited sentinel", func(t *testing.T) {
		got := continueRun(t, false, "tests_timeout: 0s\nagent_run_timeout: 0s\nreview_timeout: 0s\ncleanup_timeout: 0s\nslim:\n  parse_salvage_timeout: 0s\n")
		if got.TestTimeout != config.UnlimitedTimeout || got.AgentRunTimeout != config.UnlimitedTimeout ||
			got.ReviewTimeout != config.UnlimitedTimeout || got.CleanupTimeout != config.UnlimitedTimeout {
			t.Errorf("dispatched round timeouts = %v/%v/%v/%v, want the UnlimitedTimeout sentinel for every explicit 0s",
				got.TestTimeout, got.AgentRunTimeout, got.ReviewTimeout, got.CleanupTimeout)
		}
		if got.SlimParseSalvageTimeout != config.UnlimitedTimeout {
			t.Errorf("dispatched parse salvage timeout = %v, want the UnlimitedTimeout sentinel for the explicit 0s", got.SlimParseSalvageTimeout)
		}
	})

	t.Run("a continue never re-consults the config's plan-review policy", func(t *testing.T) {
		got := continueRun(t, false, "slim:\n  parse_salvage_timeout: 45m\n  disable_plan_review: true\n")
		if got.SlimParseSalvageTimeout != 45*time.Minute {
			t.Errorf("dispatched parse salvage timeout = %v, want the explicit 45m — the ceiling resolves from the config like start", got.SlimParseSalvageTimeout)
		}
		if got.DisablePlanReview != nil {
			t.Errorf("dispatched DisablePlanReview = %v, want nil — the policy is frozen at the prior run's start, never re-consulted from the config", *got.DisablePlanReview)
		}
	})
}

// TestContinuePipelinePlanReviewPolicyThreading pins the plan-review
// policy's frozen-at-start carry: the restarted run keeps the aborted
// attempt's recorded DisablePlanReview — the chain answers "who judged the
// plan?" consistently across its restarts — while a plain prior (every
// pre-field chain) restarts with it unset, and the config's own policy is
// never consulted for a prior that carries the field.
func TestContinuePipelinePlanReviewPolicyThreading(t *testing.T) {
	repo := initGitRepo(t)
	git := func(args ...string) {
		t.Helper()
		full := append([]string{"-C", repo, "-c", "user.email=test@example.com", "-c", "user.name=test"}, args...)
		if out, err := exec.Command("git", full...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	git("commit", "--allow-empty", "--quiet", "-m", "seed")
	git("branch", "aborted/issue-42")

	continueWith := func(t *testing.T, prior workflows.PipelineInput) workflows.PipelineInput {
		t.Helper()
		prior.RepoPath = repo
		prior.BaseBranch = "aborted/issue-42"
		fake := &continueFrontend{histories: map[string][]*historypb.HistoryEvent{"wf": {startedInputEvent(t, prior)}}}
		cfg := serveContinueFakeConfig(t, fake, "")
		captureStdout(t, func() {
			if err := continuePipeline(cfg, "wf", "carry on", true, ""); err != nil {
				t.Fatalf("continuePipeline: %v", err)
			}
		})
		if len(fake.starts) != 1 {
			t.Fatalf("continue issued %d starts, want 1", len(fake.starts))
		}
		return dispatchedInput(t, fake.starts[0])
	}

	t.Run("the recorded opt-out rides the restart", func(t *testing.T) {
		skip := true
		got := continueWith(t, workflows.PipelineInput{IssueID: "42", Prompt: "implement the feature", DisablePlanReview: &skip})
		if got.DisablePlanReview == nil || !*got.DisablePlanReview {
			t.Errorf("dispatched DisablePlanReview = %v, want the aborted attempt's recorded true", got.DisablePlanReview)
		}
	})

	t.Run("a plain prior continues with the review", func(t *testing.T) {
		got := continueWith(t, workflows.PipelineInput{IssueID: "42", Prompt: "implement the feature"})
		if got.DisablePlanReview != nil {
			t.Errorf("dispatched DisablePlanReview = %v, want nil — a pre-field prior keeps the review", *got.DisablePlanReview)
		}
	})
}
